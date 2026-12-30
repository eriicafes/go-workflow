package postgresworld

import (
	"bytes"
	"cmp"
	"context"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/nativecore/nativecoretest"
	"github.com/eriicafes/go-workflow/worlds"
	testingworld "github.com/eriicafes/go-workflow/worlds/testing"
	"github.com/eriicafes/go-workflow/worlds/worldkit"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oklog/ulid/v2"
)

const testPublicURL = "http://localhost/v1/workflow"

var schemaSequence atomic.Int64

func TestConformance(t *testing.T) {
	t.Parallel()
	testingworld.Conformance(t, func(t *testing.T) worlds.World { return newTestWorld(t) })
}

func TestConformanceDelivery(t *testing.T) {
	t.Parallel()
	testingworld.ConformanceDelivery(t, func(t *testing.T, executor worlds.Executor) worlds.World {
		url, schema := testSchema(t)
		return openWorld(t, testPool(t, url, schema), Config{Executor: executor})
	})
}

func TestConformanceShared(t *testing.T) {
	t.Parallel()
	testingworld.ConformanceShared(t, func(t *testing.T) (worlds.World, worlds.World) {
		url, schema := testSchema(t)
		return testWorld(t, testPool(t, url, schema), Config{}), testWorld(t, testPool(t, url, schema), Config{})
	})
}

func TestWorldVectors(t *testing.T) {
	t.Parallel()
	testingworld.WorldVectors(t, func(t *testing.T, now func() time.Time) worlds.World {
		url, schema := testSchema(t)
		return testWorld(t, testPool(t, url, schema), Config{Now: now})
	}, nil)
}

// TestOpenRequiresAURL clears the environment Open falls back to, so it
// cannot run in parallel.
func TestOpenRequiresAURL(t *testing.T) {
	t.Setenv("WORKFLOW_POSTGRES_URL", "")
	t.Setenv("DATABASE_URL", "")
	if _, err := Open(context.Background(), Config{}); err == nil {
		t.Fatal("Open without URL succeeded")
	}
}

func TestConfigValidation(t *testing.T) {
	url, schema := testSchema(t)
	pool := testPool(t, url, schema)
	for _, config := range []Config{{BaseURL: "/relative"}, {PublicURL: "/relative"}} {
		config.Pool, config.Schema, config.GraphileSchema = pool, schema, schema+"_jobs"
		if _, err := Open(context.Background(), config); err == nil {
			t.Errorf("Open with %+v succeeded", config)
		}
	}
}

// TestWhichWorldsRunWorkers checks what delivers a World's jobs: nothing with
// SkipWorkers or its variable, else the executor, else the app at BaseURL or
// WORKFLOW_LOCAL_BASE_URL, else nothing. A World without workers leaves the
// jobs of the active runs to others.
func TestWhichWorldsRunWorkers(t *testing.T) {
	executor := worlds.Functions{}
	app := make(chan string, 100)
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) { app <- request.URL.Path }))
	defer server.Close()
	for _, test := range []struct {
		name          string
		config        Config
		skip, baseURL string
		// delivers is what delivers: the executor, the app, or nothing.
		delivers string
	}{
		{name: "nothing set"},
		{name: "executor", config: Config{Executor: executor}, delivers: "executor"},
		{name: "base URL", config: Config{BaseURL: server.URL}, delivers: "app"},
		{name: "base URL variable", baseURL: server.URL, delivers: "app"},
		{name: "executor over base URL", config: Config{Executor: executor, BaseURL: server.URL}, delivers: "executor"},
		{name: "skipped executor", config: Config{Executor: executor, SkipWorkers: true}},
		{name: "skipped base URL", config: Config{BaseURL: server.URL, SkipWorkers: true}},
		{name: "skip variable", config: Config{Executor: executor}, skip: "1"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("WORKFLOW_POSTGRES_SKIP_WORKERS", test.skip)
			t.Setenv("WORKFLOW_LOCAL_BASE_URL", test.baseURL)
			url, schema := testSchema(t)
			pool := testPool(t, url, schema)
			executed := make(chan struct{}, 100)
			if test.config.Executor != nil {
				test.config.Executor = executorAdapter(func(context.Context, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
					executed <- struct{}{}
					return worlds.QueueHandlerResult{}, nil
				})
			}
			world := openWorld(t, pool, test.config)
			if _, err := world.Queue(context.Background(), flowInput("wrun_worker", worlds.QueueOptions{})); err != nil {
				t.Fatal(err)
			}
			timeout := 10 * time.Second
			if test.delivers == "" {
				timeout = 300 * time.Millisecond
			}
			got := ""
			select {
			case <-executed:
				got = "executor"
			case path := <-app:
				got = "app"
				if path != worldkit.FlowPath {
					t.Errorf("posted to %s", path)
				}
			case <-time.After(timeout):
			}
			if got != test.delivers {
				t.Fatalf("delivered by %q, want %q", got, test.delivers)
			}
			if got == "" {
				if jobs := count(t, world, `SELECT count(*) FROM _private_jobs WHERE locked_at IS NULL AND attempts = 0`); jobs != 1 {
					t.Fatalf("jobs left = %d", jobs)
				}
			}
		})
	}
}

// TestOpenContextBoundsOnlyTheOpening checks a World delivers after the
// context it was opened with ends.
func TestOpenContextBoundsOnlyTheOpening(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	executed := make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(context.Background())
	world, err := Open(ctx, Config{Pool: testPool(t, url, schema), Schema: schema, GraphileSchema: schema + "_jobs", Executor: executorAdapter(func(context.Context, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		executed <- struct{}{}
		return worlds.QueueHandlerResult{}, nil
	})})
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	defer world.Close()
	if _, err := world.Queue(context.Background(), flowInput("wrun_later", worlds.QueueOptions{})); err != nil {
		t.Fatal(err)
	}
	select {
	case <-executed:
	case <-time.After(10 * time.Second):
		t.Fatal("no delivery after the opening context ended")
	}
}

// TestConfigDefaults checks the poll interval and concurrency a World uses
// when its Config sets none: the environment's, or 500ms and 50.
func TestConfigDefaults(t *testing.T) {
	url, schema := testSchema(t)
	pool := testPool(t, url, schema)
	open := func() *World {
		t.Helper()
		world, err := Open(context.Background(), Config{Pool: pool, Schema: schema})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(world.Close)
		return world
	}
	t.Setenv("GRAPHILE_WORKER_SCHEMA", schema+"_jobs")
	t.Setenv("WORKFLOW_POSTGRES_JOB_PREFIX", "")
	t.Setenv("WORKFLOW_POSTGRES_DEPLOYMENT_ID", "")
	t.Setenv("WORKFLOW_POSTGRES_POLL_INTERVAL_MS", "")
	t.Setenv("WORKFLOW_POSTGRES_WORKER_CONCURRENCY", "")
	if world := open(); world.interval != 500*time.Millisecond || world.concurrency != 50 || world.flowsTask != "workflow_flows" || world.appPrefix != "workflow_" {
		t.Fatalf("defaults = %v, %d, %q, %q", world.interval, world.concurrency, world.flowsTask, world.appPrefix)
	}
	t.Setenv("WORKFLOW_POSTGRES_JOB_PREFIX", "app_")
	t.Setenv("WORKFLOW_POSTGRES_DEPLOYMENT_ID", "dpl_1")
	if world := open(); world.flowsTask != "app_dpl_1_flows" || world.appPrefix != "app_" {
		t.Fatalf("task from the environment = %q, prefix %q", world.flowsTask, world.appPrefix)
	}
	t.Setenv("WORKFLOW_POSTGRES_POLL_INTERVAL_MS", "125")
	t.Setenv("WORKFLOW_POSTGRES_WORKER_CONCURRENCY", "7")
	if world := open(); world.interval != 125*time.Millisecond || world.concurrency != 7 {
		t.Fatalf("defaults from the environment = %v, %d", world.interval, world.concurrency)
	}
	// A value that is not a positive integer is ignored.
	t.Setenv("WORKFLOW_POSTGRES_POLL_INTERVAL_MS", "soon")
	t.Setenv("WORKFLOW_POSTGRES_WORKER_CONCURRENCY", "-1")
	if world := open(); world.interval != 500*time.Millisecond || world.concurrency != 50 {
		t.Fatalf("defaults over an invalid environment = %v, %d", world.interval, world.concurrency)
	}
}

func TestJobLockStaleDefaults(t *testing.T) {
	for value, want := range map[string]time.Duration{"": 5 * time.Minute, "0": -1, "8": 8 * time.Second, "0.5": 5 * time.Minute, "-3": 5 * time.Minute, "soon": 5 * time.Minute} {
		t.Setenv("WORKFLOW_POSTGRES_JOB_LOCK_STALE_SECONDS", value)
		if got := jobLockStaleEnv(); got != want {
			t.Errorf("default for %q = %v, want %v", value, got, want)
		}
	}
}

type countInput struct{ N int }

type countOutput struct{ N int }

func (countInput) Workflow(countOutput) {}

// executeOnce counts the executions of executeOnceStep by input.
var executeOnce struct {
	sync.Mutex
	counts map[int]int
}

func executeOnceStep(_ context.Context, n int) (int, error) {
	executeOnce.Lock()
	executeOnce.counts[n]++
	executeOnce.Unlock()
	return n * 2, nil
}

// TestPoolSize checks what bounds the World's own pool.
func TestPoolSize(t *testing.T) {
	const url = "postgres://localhost:1/none"
	for _, test := range []struct {
		name, url, env string
		configured     int
		want           int32
	}{
		{name: "default", url: url, want: 10},
		{name: "connection string", url: url + "?pool_max_conns=7", want: 7},
		{name: "variable", url: url + "?pool_max_conns=7", env: "20", want: 20},
		{name: "configured", url: url, env: "20", configured: 30, want: 30},
		{name: "invalid variable", url: url, env: "many", want: 10},
	} {
		t.Setenv("WORKFLOW_POSTGRES_MAX_POOL_SIZE", test.env)
		pool, err := openPool(context.Background(), test.url, test.configured, true)
		if err != nil {
			t.Fatal(err)
		}
		pool.Close()
		if got := pool.Config().MaxConns; got != test.want {
			t.Errorf("%s: pool size = %d, want %d", test.name, got, test.want)
		}
	}
}

// TestShutdownGraceDefault checks the variable's grace, 0 included.
func TestShutdownGraceDefault(t *testing.T) {
	for value, want := range map[string]time.Duration{"": 5 * time.Second, "0": 0, "250": 250 * time.Millisecond, "-1": 5 * time.Second, "soon": 5 * time.Second} {
		t.Setenv("WORKFLOW_POSTGRES_SHUTDOWN_GRACE_MS", value)
		if got := shutdownGraceEnv(); got != want {
			t.Errorf("grace with %q = %v, want %v", value, got, want)
		}
	}
}

// TestCloseLetsDeliveriesFinish checks Close waits for a delivery within the
// shutdown grace, and cancels one that outlives it and releases its job.
func TestCloseLetsDeliveriesFinish(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name     string
		grace    time.Duration
		finishes bool
	}{
		{name: "within the grace", grace: 30 * time.Second, finishes: true},
		{name: "past the grace", grace: 50 * time.Millisecond},
		{name: "no grace", grace: -1},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			url, schema := testSchema(t)
			pool := testPool(t, url, schema)
			started, finish := make(chan struct{}), make(chan struct{})
			outcome := make(chan error, 1)
			world := openWorld(t, pool, Config{ShutdownGrace: test.grace, Executor: executorAdapter(func(ctx context.Context, _ worlds.QueuePayload, _ worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
				close(started)
				select {
				case <-finish:
				case <-ctx.Done():
				}
				outcome <- ctx.Err()
				return worlds.QueueHandlerResult{}, ctx.Err()
			})})
			if _, err := world.Queue(context.Background(), flowInput("wrun_closing", worlds.QueueOptions{})); err != nil {
				t.Fatal(err)
			}
			<-started
			closed := make(chan struct{})
			go func() {
				world.Close()
				close(closed)
			}()
			if test.finishes {
				select {
				case <-closed:
					t.Fatal("Close did not wait for the delivery")
				case <-time.After(200 * time.Millisecond):
				}
				close(finish)
			}
			select {
			case <-closed:
			case <-time.After(20 * time.Second):
				t.Fatal("Close did not return")
			}
			if err := <-outcome; (err == nil) != test.finishes {
				t.Errorf("delivery ended with %v", err)
			}
			var left, locked int
			if err := pool.QueryRow(context.Background(), `SELECT count(*), count(locked_at) FROM _private_jobs`).Scan(&left, &locked); err != nil {
				t.Fatal(err)
			}
			if want := map[bool]int{true: 0, false: 1}[test.finishes]; left != want || locked != 0 {
				t.Errorf("jobs left = %d, %d locked; want %d released", left, locked, want)
			}
		})
	}
}

// TestStartWorkersExecuteOnce runs two workers in separate Worlds over
// separate pools and checks every step executes exactly once.
func TestStartWorkersExecuteOnce(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	executeOnce.Lock()
	executeOnce.counts = map[int]int{}
	executeOnce.Unlock()
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input countInput) (countOutput, error) {
		value, err := workflow.Step(ctx, executeOnceStep, input.N)
		return countOutput{N: value}, err
	})
	workflow.RegisterStep(registry, executeOnceStep)
	a := openWorld(t, testPool(t, url, schema), Config{Executor: registry, QueueConcurrency: 3})
	b := openWorld(t, testPool(t, url, schema), Config{Executor: registry, QueueConcurrency: 3})

	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), a), 30*time.Second)
	defer cancel()
	const runs = 12
	handles := make([]*workflow.Run[countOutput], runs)
	for i := range handles {
		run, err := workflow.Start(ctx, countInput{N: i})
		if err != nil {
			t.Fatal(err)
		}
		handles[i] = run
	}
	for i, run := range handles {
		result, err := run.Value(ctx)
		if err != nil {
			t.Fatalf("run %d: %v", i, err)
		}
		if result.N != i*2 {
			t.Fatalf("run %d result = %d", i, result.N)
		}
	}
	// Deliveries may still be settling after the runs turned terminal.
	var pending int
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if err := a.pool.QueryRow(ctx, `SELECT count(*) FROM _private_jobs`).Scan(&pending); err != nil {
			t.Fatal(err)
		}
		if pending == 0 {
			break
		}
	}
	if pending != 0 {
		t.Fatalf("queue rows after completion = %d", pending)
	}
	a.Close()
	b.Close()
	executeOnce.Lock()
	defer executeOnce.Unlock()
	for i := range runs {
		if executeOnce.counts[i] != 1 {
			t.Fatalf("step %d executed %d times", i, executeOnce.counts[i])
		}
	}
}

func TestWorkersBackOffFailedDelivery(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	world := openWorld(t, testPool(t, url, schema), Config{Executor: worlds.Functions{}})
	ctx := context.Background()
	queued, err := world.Queue(ctx, flowInput("wrun_missing", worlds.QueueOptions{}))
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(30 * time.Second)
	var attempts int
	var notBefore time.Time
	var leased bool
	for time.Now().Before(deadline) {
		if err := world.pool.QueryRow(ctx, `SELECT attempts, run_at, locked_at IS NOT NULL FROM _private_jobs WHERE key = $1`, queued.MessageID).Scan(&attempts, &notBefore, &leased); err != nil {
			t.Fatal(err)
		}
		if attempts == 1 && !leased {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if attempts != 1 || leased || time.Until(notBefore) < 500*time.Millisecond {
		t.Fatalf("after failure attempts=%d leased=%v notBefore in %v", attempts, leased, time.Until(notBefore))
	}
	time.Sleep(200 * time.Millisecond)
	if err := world.pool.QueryRow(ctx, `SELECT attempts FROM _private_jobs WHERE key = $1`, queued.MessageID).Scan(&attempts); err != nil || attempts != 1 {
		t.Fatalf("redelivered before backoff: attempts=%d err=%v", attempts, err)
	}
}

func TestRunsWaitUsesNotifications(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	waiter := testWorld(t, testPool(t, url, schema), Config{PollInterval: time.Minute})
	writer := testWorld(t, testPool(t, url, schema), Config{})
	ctx := context.Background()
	runID := worlds.NewRunID()
	if _, err := writer.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "notify"}); err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(200 * time.Millisecond)
		_, _ = writer.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCompleted}})
	}()
	started := time.Now()
	run, err := waiter.RunsWaitForTerminalStatus(ctx, worlds.RunsWaitForTerminalStatusInput{RunID: runID, Timeout: 30 * time.Second})
	if err != nil || run.Status != worlds.StatusCompleted {
		t.Fatalf("run = %#v err=%v", run, err)
	}
	if elapsed := time.Since(started); elapsed > 10*time.Second {
		t.Fatalf("wait took %v; notification not delivered", elapsed)
	}

	go func() {
		time.Sleep(200 * time.Millisecond)
		_ = writer.StreamsWrite(ctx, worlds.StreamsWriteInput{RunID: runID, Name: "out", Chunk: []byte("x")})
	}()
	started = time.Now()
	chunks, err := waiter.StreamsGetChunks(ctx, worlds.StreamsGetChunksInput{RunID: runID, Name: "out", Wait: 30 * time.Second})
	if err != nil || len(chunks.Data) != 1 {
		t.Fatalf("chunks = %#v err=%v", chunks, err)
	}
	if elapsed := time.Since(started); elapsed > 10*time.Second {
		t.Fatalf("stream wait took %v; notification not delivered", elapsed)
	}
}

// TestConcurrentForcedClaims races forced claims across two instances: run
// locks are taken in run ID order, so every claim succeeds and each one after
// the first displaces exactly one live owner.
func TestConcurrentForcedClaims(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	a := testWorld(t, testPool(t, url, schema), Config{})
	b := testWorld(t, testPool(t, url, schema), Config{})
	ctx := context.Background()
	const claimants = 8
	runs := make([]worlds.RunID, claimants)
	for i := range runs {
		runs[i] = worlds.NewRunID()
		if _, err := a.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runs[i], WorkflowName: "force"}); err != nil {
			t.Fatal(err)
		}
	}
	var group sync.WaitGroup
	errs := make(chan error, claimants)
	for i, runID := range runs {
		world := a
		if i%2 == 1 {
			world = b
		}
		group.Go(func() {
			_, err := world.EventsCreate(ctx, worlds.EventsCreateInput{
				RunID: runID,
				Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: fmt.Sprintf("hook_%d", i), Data: marshalData(protocol.HookCreatedData{Token: "forced", Force: true, IsWebhook: true})},
			})
			errs <- err
		})
	}
	group.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	var forced, holders int
	if err := a.pool.QueryRow(ctx, `SELECT count(*) FROM workflow_events WHERE type = $1`, worlds.EventTypeHookDisposed).Scan(&forced); err != nil {
		t.Fatal(err)
	}
	if err := a.pool.QueryRow(ctx, `SELECT count(*) FROM workflow_hooks WHERE token = 'forced' AND claims_token`).Scan(&holders); err != nil {
		t.Fatal(err)
	}
	if forced != claimants-1 || holders != 1 {
		t.Fatalf("hook_disposed events = %d, token holders = %d", forced, holders)
	}
}

// testSchema connects to DATABASE_URL, defaulting to a local Postgres on
// port 5432, and creates an empty schema dropped at cleanup, so tests sharing
// one database run in parallel without seeing each other's rows.
func testSchema(t testing.TB) (string, string) {
	t.Helper()
	url := cmp.Or(os.Getenv("DATABASE_URL"), "postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable")
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatalf("Postgres is not reachable (set DATABASE_URL): %v", err)
	}
	defer conn.Close(ctx)
	schema := fmt.Sprintf("go_workflow_test_%d_%d", time.Now().UnixNano(), schemaSequence.Add(1))
	if _, err := conn.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		conn, err := pgx.Connect(ctx, url)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close(ctx)
		if _, err := conn.Exec(ctx, "DROP SCHEMA IF EXISTS "+schema+", "+schema+"_jobs CASCADE"); err != nil {
			t.Error(err)
		}
	})
	return url, schema
}

func testPool(t testing.TB, url, schema string) *pgxpool.Pool {
	t.Helper()
	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	config.ConnConfig.RuntimeParams["search_path"] = schema + "," + schema + "_jobs"
	config.MaxConns = 4
	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// testWorld returns a World on pool that runs no workers.
func testWorld(t testing.TB, pool *pgxpool.Pool, config Config) *World {
	t.Helper()
	config.SkipWorkers = true
	return openWorld(t, pool, config)
}

func openWorld(t testing.TB, pool *pgxpool.Pool, config Config) *World {
	t.Helper()
	config.Pool, config.PublicURL = pool, testPublicURL
	if config.Schema == "" {
		// The tests' tables live in the pool's test schemas.
		config.Schema, config.GraphileSchema, _ = strings.Cut(pool.Config().ConnConfig.RuntimeParams["search_path"], ",")
	}
	if config.PollInterval == 0 {
		config.PollInterval = 50 * time.Millisecond
	}
	world, err := Open(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(world.Close)
	return world
}

func newTestWorld(t testing.TB) *World {
	url, schema := testSchema(t)
	return testWorld(t, testPool(t, url, schema), Config{})
}

// The queue takes a message due any time ahead, so it declares no limit and
// long waits hop as the Workflow SDK's do.
func TestFeaturesDeclareNoQueueLimit(t *testing.T) {
	if features := (&World{}).Features(); features.MaxQueueDelayMs != 0 {
		t.Fatalf("features = %+v", features)
	}
}

// executorAdapter is a worlds.Executor that executes deliveries with a
// function, without the runtime.
type executorAdapter func(context.Context, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error)

func (f executorAdapter) Execute(ctx context.Context, _ worlds.Runtime, message worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
	return f(ctx, message, meta)
}

// TestSDKOpenReadsTheURLFromTheEnvironment sets the environment, so it does
// not run in parallel.
//
// SDK: packages/world-postgres/src/reenqueue.test.ts > re-enqueue active runs on start > falls back to DATABASE_URL when WORKFLOW_POSTGRES_URL is unset
// SDK: packages/world-postgres/src/reenqueue.test.ts > re-enqueue active runs on start > prefers WORKFLOW_POSTGRES_URL over DATABASE_URL
// SDK: packages/world-postgres/src/reenqueue.test.ts > re-enqueue active runs on start > falls back to POSTGRES_URL when WORKFLOW_POSTGRES_URL and DATABASE_URL are unset
func TestSDKOpenReadsTheURLFromTheEnvironment(t *testing.T) {
	url, schema := testSchema(t)
	open := func() error {
		t.Helper()
		world, err := Open(context.Background(), Config{Schema: schema, GraphileSchema: schema + "_jobs"})
		if err == nil {
			world.Close()
		}
		return err
	}
	t.Setenv("WORKFLOW_POSTGRES_URL", "")
	t.Setenv("DATABASE_URL", url)
	if err := open(); err != nil {
		t.Fatalf("Open with DATABASE_URL: %v", err)
	}
	t.Setenv("WORKFLOW_POSTGRES_URL", url)
	t.Setenv("DATABASE_URL", "postgres://nobody@127.0.0.1:1/none?sslmode=disable&connect_timeout=1")
	if err := open(); err != nil {
		t.Fatalf("Open with WORKFLOW_POSTGRES_URL: %v", err)
	}
	t.Setenv("WORKFLOW_POSTGRES_URL", "")
	t.Setenv("DATABASE_URL", "")
	t.Setenv("POSTGRES_URL", url)
	if err := open(); err != nil {
		t.Fatalf("Open with POSTGRES_URL: %v", err)
	}
}

// TestSDKPollIntervalDefaultsAndOverride sets the environment, so it does not
// run in parallel.
//
// SDK: packages/world-postgres/src/queue.test.ts > postgres queue http execution > defaults pollInterval to 500ms and honors an override from config
func TestSDKPollIntervalDefaultsAndOverride(t *testing.T) {
	url, schema := testSchema(t)
	pool := testPool(t, url, schema)
	t.Setenv("WORKFLOW_POSTGRES_POLL_INTERVAL_MS", "")
	for configured, want := range map[time.Duration]time.Duration{0: 500 * time.Millisecond, 2 * time.Second: 2 * time.Second} {
		world, err := Open(context.Background(), Config{Pool: pool, Schema: schema, GraphileSchema: schema + "_jobs", PollInterval: configured})
		if err != nil {
			t.Fatal(err)
		}
		world.Close()
		if world.interval != want {
			t.Fatalf("poll interval with %s configured = %s, want %s", configured, world.interval, want)
		}
	}
}

// SDK: packages/world-postgres/src/reenqueue.test.ts > re-enqueue active runs on start > does not close a caller-owned pool
func TestSDKCloseLeavesACallerOwnedPoolOpen(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	pool := testPool(t, url, schema)
	world, err := Open(context.Background(), Config{Pool: pool, Schema: schema, GraphileSchema: schema + "_jobs"})
	if err != nil {
		t.Fatal(err)
	}
	world.Close()
	if err := pool.Ping(context.Background()); err != nil {
		t.Fatalf("the caller's pool was closed: %v", err)
	}
}

// TestMain compiles the native core before any test's deadline starts.
func TestMain(m *testing.M) { nativecoretest.Main(m) }

// marshalData returns value, an event's data as its protocol type, as a World
// holds it. Data already encoded, or none, is returned as it is.
func marshalData(value any) []byte {
	switch value := value.(type) {
	case nil:
		return nil
	case []byte:
		return value
	}
	data, err := protocol.Marshal(value)
	if err != nil {
		panic(err)
	}
	return data
}

func TestNewResolvesRunKeysFromItsKeyList(t *testing.T) {
	t.Setenv("WORKFLOW_POSTGRES_ENCRYPTION_KEYS", "")
	url, schema := testSchema(t)
	pool := testPool(t, url, schema)
	entries := testKeyList()
	world := testWorld(t, pool, Config{EncryptionKeys: entries})
	runID := runIDAt(t0.Add(day))
	key, err := world.EncryptionKeyForRun(context.Background(), runID, "")
	if err != nil {
		t.Fatal(err)
	}
	if want := resolveKey(t, mustResolver(t, entries), runID); len(key) != 32 || string(key) != string(want) {
		t.Fatalf("key = %x, want %x", key, want)
	}

	t.Setenv("WORKFLOW_POSTGRES_ENCRYPTION_KEYS", `[{"id":"k1"}]`)
	if _, err := Open(context.Background(), Config{Pool: pool, Schema: schema, GraphileSchema: schema + "_jobs"}); err == nil {
		t.Fatal("New with a malformed key list succeeded")
	}
}

const day = 24 * time.Hour

var t0 = time.Date(2027, 1, 15, 0, 0, 0, 0, time.UTC)

// SDK: packages/world-postgres/src/encryption.test.ts > createKeyListResolver > stores runs created before the oldest entry unencrypted
func TestSDKEncryptionKeysStoreRunsBeforeTheOldestEntryUnencrypted(t *testing.T) {
	resolve := mustResolver(t, testKeyList())
	if key := resolveKey(t, resolve, runIDAt(t0.Add(-time.Millisecond))); key != nil {
		t.Fatalf("key = %x, want none", key)
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > createKeyListResolver > uses the newest entry whose from is at or before the run creation time
func TestSDKEncryptionKeysUseTheNewestEntryAtOrBeforeTheRun(t *testing.T) {
	entries := testKeyList()
	resolve := mustResolver(t, entries)
	onlyK1 := mustResolver(t, entries[1:])
	onlyK2 := mustResolver(t, []worlds.EncryptionKeyEntry{{ID: "k2", From: t0, Key: entries[0].Key}})
	early, late := runIDAt(t0), runIDAt(t0.Add(30*day))
	if !bytes.Equal(resolveKey(t, resolve, early), resolveKey(t, onlyK1, early)) {
		t.Fatal("a run at the first entry's from does not use it")
	}
	if !bytes.Equal(resolveKey(t, resolve, late), resolveKey(t, onlyK2, late)) {
		t.Fatal("a run at the second entry's from does not use it")
	}
	if bytes.Equal(resolveKey(t, resolve, late), resolveKey(t, onlyK1, late)) {
		t.Fatal("a later run uses the older entry")
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > createKeyListResolver > derives a distinct 32-byte key per run, the same in every process
func TestSDKEncryptionKeysDeriveADistinctKeyPerRun(t *testing.T) {
	entries := testKeyList()
	resolve := mustResolver(t, entries)
	a, b := runIDAt(t0.Add(day)), runIDAt(t0.Add(day))
	keyA := resolveKey(t, resolve, a)
	if len(keyA) != 32 {
		t.Fatalf("key is %d bytes, want 32", len(keyA))
	}
	if bytes.Equal(keyA, resolveKey(t, resolve, b)) {
		t.Fatal("two runs share a key")
	}
	if !bytes.Equal(resolveKey(t, mustResolver(t, entries), a), keyA) {
		t.Fatal("another resolver of the same list derives another key")
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > createKeyListResolver > matches HKDF-SHA256(root, zero salt, "workflow-postgres|<runId>")
func TestSDKEncryptionKeysMatchTheSDKDerivation(t *testing.T) {
	entries := testKeyList()
	runID := runIDAt(t0.Add(day))
	want, err := hkdf.Key(sha256.New, entries[1].Key, make([]byte, 32), "workflow-postgres|"+string(runID), 32)
	if err != nil {
		t.Fatal(err)
	}
	if got := resolveKey(t, mustResolver(t, entries), runID); !bytes.Equal(got, want) {
		t.Fatalf("key = %x, want %x", got, want)
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > createKeyListResolver > stores runs under a null entry unencrypted and keeps older entries
func TestSDKEncryptionKeysStoreRunsUnderANilEntryUnencrypted(t *testing.T) {
	entries := testKeyList()
	withOff := mustResolver(t, []worlds.EncryptionKeyEntry{{ID: "off", From: t0.Add(10 * day)}, entries[1]})
	if key := resolveKey(t, withOff, runIDAt(t0.Add(10*day))); key != nil {
		t.Fatalf("key = %x, want none", key)
	}
	older := runIDAt(t0.Add(day))
	if !bytes.Equal(resolveKey(t, withOff, older), resolveKey(t, mustResolver(t, entries), older)) {
		t.Fatal("an older run loses its entry")
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > createKeyListResolver > accepts from as a Date or epoch milliseconds, and raw key bytes
func TestSDKEncryptionKeysReadFromAsEpochMilliseconds(t *testing.T) {
	entries := testKeyList()
	runID := runIDAt(t0.Add(day))
	millis := mustResolver(t, parseKeyList(t, `[{"id":"k1","from":%d,"key":%q}]`, t0.UnixMilli(), base64.StdEncoding.EncodeToString(entries[1].Key)))
	if !bytes.Equal(resolveKey(t, millis, runID), resolveKey(t, mustResolver(t, entries), runID)) {
		t.Fatal("from in epoch milliseconds reads as another time")
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > createKeyListResolver > reads an ISO from with an offset, or a bare date, as an absolute time
func TestSDKEncryptionKeysReadAnISOFromAsAnAbsoluteTime(t *testing.T) {
	key := base64.StdEncoding.EncodeToString(randomKey(t))
	runID := runIDAt(t0)
	utc := mustResolver(t, parseKeyList(t, `[{"id":"k1","from":%d,"key":%q}]`, t0.UnixMilli(), key))
	for _, from := range []string{"2027-01-15", "2027-01-15T00:00:00Z", "2027-01-15T01:00:00+01:00", "2027-01-15t00:00z"} {
		resolve := mustResolver(t, parseKeyList(t, `[{"id":"k1","from":%q,"key":%q}]`, from, key))
		if !bytes.Equal(resolveKey(t, resolve, runID), resolveKey(t, utc, runID)) {
			t.Fatalf("from %s reads as another time", from)
		}
		if got := resolveKey(t, resolve, runIDAt(t0.Add(-time.Millisecond))); got != nil {
			t.Fatalf("from %s covers an earlier run", from)
		}
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > createKeyListResolver > stores IDs without a ULID time unencrypted
func TestSDKEncryptionKeysStoreIDsWithoutAULIDTimeUnencrypted(t *testing.T) {
	resolve := mustResolver(t, testKeyList())
	for _, runID := range []worlds.RunID{"wrun_test", "not-a-run-id"} {
		if key := resolveKey(t, resolve, runID); key != nil {
			t.Fatalf("key of %s = %x, want none", runID, key)
		}
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > createKeyListResolver > rejects %s
func TestSDKEncryptionKeysRejectAMalformedList(t *testing.T) {
	key := base64.StdEncoding.EncodeToString(randomKey(t))
	short := base64.StdEncoding.EncodeToString(randomKey(t)[:16])
	ms := t0.UnixMilli()
	for name, list := range map[string]string{
		"a key that is not base64":    `[{"id":"k","from":1,"key":"not base64!"}]`,
		"a key that is not 32 bytes":  `[{"id":"k","from":1,"key":"` + short + `"}]`,
		"a missing key":               `[{"id":"k","from":1}]`,
		"an invalid from":             `[{"id":"k","from":"soon","key":"` + key + `"}]`,
		"a from without a timezone":   `[{"id":"k","from":"2027-01-15T00:00:00","key":"` + key + `"}]`,
		"a from in a non-ISO format":  `[{"id":"k","from":"Jan 15 2027","key":"` + key + `"}]`,
		"a missing id":                `[{"from":1,"key":"` + key + `"}]`,
		"a duplicate id":              `[{"id":"k","from":1,"key":"` + key + `"},{"id":"k","from":2,"key":"` + key + `"}]`,
		"a duplicate from":            `[{"id":"a","from":` + jsonNumber(ms) + `,"key":"` + key + `"},{"id":"b","from":"2027-01-15","key":"` + key + `"}]`,
		"an entry that is not object": `[1]`,
	} {
		entries, err := keyList.Parse(list)
		if err == nil {
			_, err = keyList.Resolver(entries)
		}
		if err == nil || !strings.Contains(err.Error(), "invalid Postgres World encryption keys") {
			t.Errorf("%s: err = %v, want an invalid key list", name, err)
		}
	}
	if _, err := keyList.Resolver([]worlds.EncryptionKeyEntry{{ID: "k", From: t0, Key: make([]byte, 16)}}); err == nil {
		t.Error("a 16-byte Key is accepted")
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > parseEncryptionKeysEnv > treats an unset or blank variable as no keys
func TestSDKEncryptionKeysTreatABlankVariableAsNoKeys(t *testing.T) {
	for _, value := range []string{"", "  "} {
		if entries, err := keyList.Parse(value); entries != nil || err != nil {
			t.Fatalf("%q: entries = %v err = %v, want none", value, entries, err)
		}
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > parseEncryptionKeysEnv > rejects invalid JSON and non-array values
func TestSDKEncryptionKeysRejectInvalidJSONAndNonArrays(t *testing.T) {
	if _, err := keyList.Parse("[{"); err == nil || !strings.Contains(err.Error(), "not valid JSON") {
		t.Fatalf("err = %v, want not valid JSON", err)
	}
	if _, err := keyList.Parse(`{"id":"k"}`); err == nil || !strings.Contains(err.Error(), "JSON array") {
		t.Fatalf("err = %v, want a JSON array", err)
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > toWorldKeyFunction > passes both call shapes to the resolver as a run ID and deploymentId
func TestSDKEncryptionKeyFuncReceivesTheRunIDAndDeploymentID(t *testing.T) {
	t.Setenv("WORKFLOW_POSTGRES_ENCRYPTION_KEYS", "")
	var calls []string
	resolve, err := encryptionKeyFunc(Config{EncryptionKeyForRun: func(_ context.Context, runID worlds.RunID, deploymentID string) ([]byte, error) {
		calls = append(calls, string(runID)+" "+deploymentID)
		return make([]byte, 32), nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	world := &World{encryptionKey: resolve}
	if _, err := world.EncryptionKeyForRun(context.Background(), "wrun_a", "v1"); err != nil {
		t.Fatal(err)
	}
	if len(calls) != 1 || calls[0] != "wrun_a v1" {
		t.Fatalf("calls = %q", calls)
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > createWorld encryption configuration > has no getEncryptionKeyForRun without keys or a callback
func TestSDKEncryptionKeysLeaveRunsUnencryptedWithoutKeys(t *testing.T) {
	t.Setenv("WORKFLOW_POSTGRES_ENCRYPTION_KEYS", "")
	resolve, err := encryptionKeyFunc(Config{})
	if err != nil || resolve != nil {
		t.Fatalf("resolve set = %v err = %v, want none", resolve != nil, err)
	}
	key, err := (&World{}).EncryptionKeyForRun(context.Background(), runIDAt(t0), "")
	if key != nil || err != nil {
		t.Fatalf("key = %x err = %v, want none", key, err)
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > createWorld encryption configuration > reads WORKFLOW_POSTGRES_ENCRYPTION_KEYS even when a config is passed
func TestSDKEncryptionKeysReadTheEnvironment(t *testing.T) {
	key := base64.StdEncoding.EncodeToString(randomKey(t))
	t.Setenv("WORKFLOW_POSTGRES_ENCRYPTION_KEYS", `[{"id":"k1","from":`+jsonNumber(t0.UnixMilli())+`,"key":"`+key+`"}]`)
	resolve, err := encryptionKeyFunc(Config{Schema: "custom"})
	if err != nil {
		t.Fatal(err)
	}
	if got := resolveKey(t, resolve, runIDAt(t0)); len(got) != 32 {
		t.Fatalf("key = %x, want 32 bytes", got)
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > createWorld encryption configuration > uses a getEncryptionKeyForRun callback
func TestSDKEncryptionKeysUseAnEncryptionKeyFunc(t *testing.T) {
	t.Setenv("WORKFLOW_POSTGRES_ENCRYPTION_KEYS", "")
	want := bytes.Repeat([]byte{7}, 32)
	resolve, err := encryptionKeyFunc(Config{EncryptionKeyForRun: func(context.Context, worlds.RunID, string) ([]byte, error) { return want, nil }})
	if err != nil {
		t.Fatal(err)
	}
	if got := resolveKey(t, resolve, "wrun_x"); !bytes.Equal(got, want) {
		t.Fatalf("key = %x, want %x", got, want)
	}
}

// SDK: packages/world-postgres/src/encryption.test.ts > createWorld encryption configuration > refuses to start with a malformed key list or with a callback and keys
func TestSDKEncryptionKeysRefuseAMalformedListOrAFuncAndKeys(t *testing.T) {
	t.Setenv("WORKFLOW_POSTGRES_ENCRYPTION_KEYS", `[{"id":"k1"}]`)
	if _, err := encryptionKeyFunc(Config{}); err == nil || !strings.Contains(err.Error(), "invalid Postgres World encryption keys") {
		t.Fatalf("err = %v, want an invalid key list", err)
	}
	t.Setenv("WORKFLOW_POSTGRES_ENCRYPTION_KEYS", "")
	_, err := encryptionKeyFunc(Config{
		EncryptionKeys:      testKeyList(),
		EncryptionKeyForRun: func(context.Context, worlds.RunID, string) ([]byte, error) { return nil, nil },
	})
	if err == nil || !strings.Contains(err.Error(), "not both") {
		t.Fatalf("err = %v, want not both", err)
	}
}

// testKeyList returns two root keys, k2 from 30 days after t0 and k1 from t0,
// newest first.
func testKeyList() []worlds.EncryptionKeyEntry {
	return []worlds.EncryptionKeyEntry{
		{ID: "k2", From: t0.Add(30 * day), Key: randomKey(nil)},
		{ID: "k1", From: t0, Key: randomKey(nil)},
	}
}

func mustResolver(t *testing.T, entries []worlds.EncryptionKeyEntry) worlds.EncryptionKeyFunc {
	t.Helper()
	resolve, err := keyList.Resolver(entries)
	if err != nil {
		t.Fatal(err)
	}
	return resolve
}

func resolveKey(t *testing.T, resolve worlds.EncryptionKeyFunc, runID worlds.RunID) []byte {
	t.Helper()
	key, err := resolve(context.Background(), runID, "")
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func parseKeyList(t *testing.T, format string, args ...any) []worlds.EncryptionKeyEntry {
	t.Helper()
	var entries []worlds.EncryptionKeyEntry
	if err := json.Unmarshal([]byte(fmt.Sprintf(format, args...)), &entries); err != nil {
		t.Fatal(err)
	}
	return entries
}

func runIDAt(at time.Time) worlds.RunID {
	return worlds.RunID("wrun_" + ulid.MustNew(ulid.Timestamp(at), rand.Reader).String())
}

func randomKey(t *testing.T) []byte {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil && t != nil {
		t.Fatal(err)
	}
	return key
}

func jsonNumber(value int64) string {
	return fmt.Sprintf("%d", value)
}

// timeOf returns the time at names.
