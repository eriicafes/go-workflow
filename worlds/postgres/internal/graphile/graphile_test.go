package graphile

import (
	"cmp"
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// testSchema returns a pool and the name of a schema that is dropped when the
// test ends.
func testSchema(t *testing.T) (*pgxpool.Pool, string) {
	t.Helper()
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, cmp.Or(os.Getenv("DATABASE_URL"), "postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable"))
	if err != nil {
		t.Fatal(err)
	}
	schema := "graphile_test_" + strings.ToLower(rand.Text())
	t.Cleanup(func() {
		if _, err := pool.Exec(ctx, "DROP SCHEMA IF EXISTS "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
		pool.Close()
	})
	return pool, schema
}

func migrateTo(t *testing.T, pool *pgxpool.Pool, schema string, version int) error {
	t.Helper()
	return pgx.BeginFunc(context.Background(), pool, func(tx pgx.Tx) error {
		return migrate(context.Background(), tx, schema, version)
	})
}

func testQueue(t *testing.T) *Queue {
	t.Helper()
	pool, schema := testSchema(t)
	if err := migrateTo(t, pool, schema, latest); err != nil {
		t.Fatal(err)
	}
	return New(pool, schema)
}

func add(t *testing.T, queue *Queue, job NewJob) int64 {
	t.Helper()
	job.Task, job.Mode = cmp.Or(job.Task, "flows"), cmp.Or(job.Mode, PreserveRunAt)
	if job.Payload == nil {
		job.Payload = []byte(`{}`)
	}
	job.MaxAttempts = cmp.Or(job.MaxAttempts, 25)
	id, _, err := queue.Add(context.Background(), queue.pool, job)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func claim(t *testing.T, queue *Queue, limit int) []Job {
	t.Helper()
	jobs, err := queue.Claim(context.Background(), "flows", limit)
	if err != nil {
		t.Fatal(err)
	}
	return jobs
}

func TestMigrateFinishesAnOlderSchema(t *testing.T) {
	t.Parallel()
	pool, schema := testSchema(t)
	ctx := context.Background()
	if err := migrateTo(t, pool, schema, 11); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "SELECT "+schema+`.add_job('flows', '{"n":1}')`); err != nil {
		t.Fatal(err)
	}
	// Again once it is current, which changes nothing.
	for range 2 {
		if err := migrateTo(t, pool, schema, latest); err != nil {
			t.Fatal(err)
		}
	}
	var applied int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM "+schema+".migrations").Scan(&applied); err != nil || applied != latest {
		t.Fatalf("migrations = %d, %v", applied, err)
	}
	if jobs := claim(t, New(pool, schema), 10); len(jobs) != 1 || strings.ReplaceAll(string(jobs[0].Payload), " ", "") != `{"n":1}` {
		t.Fatalf("jobs of the older schema = %+v", jobs)
	}
}

func TestMigrateRefusesALaterBreakingVersion(t *testing.T) {
	t.Parallel()
	for breaking, refused := range map[bool]bool{false: false, true: true} {
		pool, schema := testSchema(t)
		if err := migrateTo(t, pool, schema, latest); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(context.Background(), "INSERT INTO "+schema+".migrations (id, breaking) VALUES ($1, $2)", latest+1, breaking); err != nil {
			t.Fatal(err)
		}
		if err := migrateTo(t, pool, schema, latest); (err != nil) != refused {
			t.Errorf("a later version, breaking %v: %v", breaking, err)
		}
	}
}

func TestClaimOrder(t *testing.T) {
	t.Parallel()
	queue := testQueue(t)
	first := add(t, queue, NewJob{Key: "first"})
	second := add(t, queue, NewJob{Key: "second"})
	urgent := add(t, queue, NewJob{Key: "urgent", Priority: -1})
	add(t, queue, NewJob{Key: "later", Delay: time.Hour})
	add(t, queue, NewJob{Key: "other", Task: "other"})
	var claimed []int64
	for range 4 {
		for _, job := range claim(t, queue, 1) {
			claimed = append(claimed, job.ID)
		}
	}
	if want := []int64{urgent, first, second}; !slices.Equal(claimed, want) {
		t.Fatalf("claimed %v, want %v", claimed, want)
	}
}

func TestConcurrentClaimsTakeEachJobOnce(t *testing.T) {
	t.Parallel()
	queue := testQueue(t)
	const jobs = 60
	for i := range jobs {
		add(t, queue, NewJob{Key: fmt.Sprint(i)})
	}
	var mu sync.Mutex
	claims := map[int64]int{}
	var workers sync.WaitGroup
	for range 6 {
		workers.Go(func() {
			for {
				claimed, err := queue.Claim(context.Background(), "flows", 3)
				if err != nil {
					t.Error(err)
				}
				if len(claimed) == 0 {
					return
				}
				mu.Lock()
				for _, job := range claimed {
					claims[job.ID]++
				}
				mu.Unlock()
			}
		})
	}
	workers.Wait()
	// A claim skips the rows another is locking, so a worker may have stopped
	// before the last jobs.
	for _, job := range claim(t, queue, jobs) {
		claims[job.ID]++
	}
	if len(claims) != jobs {
		t.Fatalf("claimed %d jobs, want %d", len(claims), jobs)
	}
	for id, count := range claims {
		if count != 1 {
			t.Errorf("job %d claimed %d times", id, count)
		}
	}
}

func TestAddByKey(t *testing.T) {
	t.Parallel()
	queue := testQueue(t)
	held := add(t, queue, NewJob{Key: "key", Payload: []byte(`{"n":1}`)})
	id, payload, err := queue.Add(context.Background(), queue.pool, NewJob{Task: "flows", Key: "key", Payload: []byte(`{"n":2}`), Mode: UnsafeDedupe, MaxAttempts: 25})
	if err != nil || id != held || strings.ReplaceAll(string(payload), " ", "") != `{"n":1}` {
		t.Fatalf("deduplicated = %d %s %v, want job %d", id, payload, err, held)
	}
	add(t, queue, NewJob{Key: "key", Payload: []byte(`{"n":3}`)})
	jobs := claim(t, queue, 10)
	if len(jobs) != 1 || strings.ReplaceAll(string(jobs[0].Payload), " ", "") != `{"n":3}` {
		t.Fatalf("replaced = %+v", jobs)
	}
}

func TestSettlingNeedsTheLock(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for name, settle := range map[string]func(*Queue, Job) (bool, error){
		"complete": func(q *Queue, job Job) (bool, error) { return q.Complete(ctx, job) },
		"fail":     func(q *Queue, job Job) (bool, error) { return q.Fail(ctx, job, "failed", 0) },
		"release":  func(q *Queue, job Job) (bool, error) { return q.Release(ctx, job) },
		"renew":    func(q *Queue, job Job) (bool, error) { return q.Renew(ctx, job) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			queue := testQueue(t)
			add(t, queue, NewJob{Key: "key"})
			job := claim(t, queue, 1)[0]
			other := job
			other.WorkerID = newWorkerID()
			if held, err := settle(queue, other); err != nil || held {
				t.Fatalf("settled by another worker = %v, %v", held, err)
			}
			if held, err := settle(queue, job); err != nil || !held {
				t.Fatalf("settled = %v, %v", held, err)
			}
		})
	}
}

func TestReleaseMakesAJobDueNowAndFailLater(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	queue := testQueue(t)
	add(t, queue, NewJob{Key: "key", MaxAttempts: 2})
	if _, err := queue.Release(ctx, claim(t, queue, 1)[0]); err != nil {
		t.Fatal(err)
	}
	jobs := claim(t, queue, 1)
	if len(jobs) != 1 || jobs[0].Attempts != 2 {
		t.Fatalf("claimed after the release = %+v", jobs)
	}
	if _, err := queue.Fail(ctx, jobs[0], "failed", time.Minute); err != nil {
		t.Fatal(err)
	}
	var wait float64
	var available bool
	if err := queue.pool.QueryRow(ctx, queue.q(`SELECT extract(epoch FROM run_at - now()), is_available FROM graphile_worker._private_jobs`)).Scan(&wait, &available); err != nil {
		t.Fatal(err)
	}
	if wait < 50 || available {
		t.Fatalf("failed on its last attempt: due in %.0fs, available %v", wait, available)
	}
}

func TestReleaseStale(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	queue := testQueue(t)
	add(t, queue, NewJob{Key: "stale"})
	add(t, queue, NewJob{Key: "live"})
	jobs := claim(t, queue, 2)
	if _, err := queue.pool.Exec(ctx, queue.q(`UPDATE graphile_worker._private_jobs SET locked_at = now() - interval '1 hour' WHERE id = $1`), jobs[0].ID); err != nil {
		t.Fatal(err)
	}
	if released, err := queue.ReleaseStale(ctx, "flows", time.Minute); err != nil || released != 1 {
		t.Fatalf("released = %d, %v", released, err)
	}
	if again := claim(t, queue, 10); len(again) != 1 || again[0].ID != jobs[0].ID {
		t.Fatalf("claimed again = %+v", again)
	}
}
