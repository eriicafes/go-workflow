package postgresworld

import (
	"cmp"
	"context"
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
	"github.com/eriicafes/go-workflow/worlds"
	testingworld "github.com/eriicafes/go-workflow/worlds/testing"
	"github.com/eriicafes/go-workflow/worlds/worldkit"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const testBaseURL = "http://localhost/v1/workflow"

var schemaSequence atomic.Int64

func TestConformance(t *testing.T) {
	t.Parallel()
	testingworld.Conformance(t, func(t *testing.T) worlds.World { return newTestWorld(t) })
}

func TestConformanceDelivery(t *testing.T) {
	t.Parallel()
	testingworld.ConformanceDelivery(t, func(t *testing.T, executor worlds.Executor) worlds.World {
		url, schema := testSchema(t)
		return startedWorld(t, testPool(t, url, schema), Config{}, executor)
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
	if _, err := Open(context.Background(), Config{BaseURL: testBaseURL}, nil); err == nil {
		t.Fatal("Open without URL succeeded")
	}
}

func TestConfigValidation(t *testing.T) {
	if _, err := New(context.Background(), nil, Config{BaseURL: testBaseURL}, nil); err == nil {
		t.Fatal("New without pool succeeded")
	}
	url, schema := testSchema(t)
	pool := testPool(t, url, schema)
	t.Setenv("PORT", "8080")
	world, err := New(context.Background(), pool, Config{}, nil)
	if err != nil {
		t.Fatalf("New without base URL: %v", err)
	}
	world.Close()
	if world.baseURL != "http://localhost:8080" || world.flowURL != "http://localhost:8080/.well-known/workflow/v1/flow" {
		t.Fatalf("default URLs = %q, %q", world.baseURL, world.flowURL)
	}
	if _, err := New(context.Background(), pool, Config{BaseURL: "/relative"}, nil); err == nil {
		t.Fatal("New with relative base URL succeeded")
	}
}

// TestConfigDefaults checks the poll interval and concurrency a World uses
// when its Config sets none: the environment's, or 500ms and 50.
func TestConfigDefaults(t *testing.T) {
	url, schema := testSchema(t)
	pool := testPool(t, url, schema)
	open := func() *World {
		t.Helper()
		world, err := New(context.Background(), pool, Config{BaseURL: testBaseURL, Schema: schema}, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(world.Close)
		return world
	}
	t.Setenv("WORKFLOW_POSTGRES_POLL_INTERVAL_MS", "")
	t.Setenv("WORKFLOW_POSTGRES_WORKER_CONCURRENCY", "")
	if world := open(); world.interval != 500*time.Millisecond || world.concurrency != 50 {
		t.Fatalf("defaults = %v, %d", world.interval, world.concurrency)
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
	a := startedWorld(t, testPool(t, url, schema), Config{Concurrency: 3}, registry)
	b := startedWorld(t, testPool(t, url, schema), Config{Concurrency: 3}, registry)

	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(a)), 30*time.Second)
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
		if err := a.pool.QueryRow(ctx, `SELECT count(*) FROM workflow_queue`).Scan(&pending); err != nil {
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

func TestStartBacksOffFailedDelivery(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	queued, err := world.Queue(ctx, flowInput("wrun_missing", worlds.QueueOptions{}))
	if err != nil {
		t.Fatal(err)
	}
	if err := world.Start(ctx); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(30 * time.Second)
	var attempts int
	var notBefore time.Time
	var leased bool
	for time.Now().Before(deadline) {
		if err := world.pool.QueryRow(ctx, `SELECT deliveries, not_before, lease_until IS NOT NULL FROM workflow_queue WHERE id = $1`, queued.MessageID).Scan(&attempts, &notBefore, &leased); err != nil {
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
	if err := world.pool.QueryRow(ctx, `SELECT deliveries FROM workflow_queue WHERE id = $1`, queued.MessageID).Scan(&attempts); err != nil || attempts != 1 {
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
	if _, err := writer.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "notify"}); err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(200 * time.Millisecond)
		_, _ = writer.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCompleted}})
	}()
	started := time.Now()
	run, err := waiter.RunsWaitForTerminalStatus(ctx, worlds.RunsWaitForTerminalStatusParams{RunID: runID, Timeout: 30 * time.Second})
	if err != nil || run.Status != worlds.StatusCompleted {
		t.Fatalf("run = %#v err=%v", run, err)
	}
	if elapsed := time.Since(started); elapsed > 10*time.Second {
		t.Fatalf("wait took %v; notification not delivered", elapsed)
	}

	go func() {
		time.Sleep(200 * time.Millisecond)
		_ = writer.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: runID, Name: "out", Chunk: []byte("x")})
	}()
	started = time.Now()
	chunks, err := waiter.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: "out", Wait: 30 * time.Second})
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
		if _, err := a.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runs[i], WorkflowName: "force"}); err != nil {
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
			_, err := world.EventsCreate(ctx, worlds.EventsCreateParams{
				RunID: runID,
				Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: fmt.Sprintf("hook_%d", i), Data: jsonData(worlds.EventTypeHookCreated, `{"token":"forced","force":true}`)},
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
		if _, err := conn.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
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
	config.ConnConfig.RuntimeParams["search_path"] = schema
	config.MaxConns = 4
	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// testWorld returns a World on pool that fails each run it executes as
// unregistered, once started.
func testWorld(t testing.TB, pool *pgxpool.Pool, config Config) *World {
	t.Helper()
	return openWorld(t, pool, config, worlds.Functions{})
}

// startedWorld returns a started World on pool that executes deliveries
// with executor.
func startedWorld(t *testing.T, pool *pgxpool.Pool, config Config, executor worlds.Executor) *World {
	t.Helper()
	world := openWorld(t, pool, config, executor)
	if err := world.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	return world
}

func openWorld(t testing.TB, pool *pgxpool.Pool, config Config, executor worlds.Executor) *World {
	t.Helper()
	config.BaseURL = testBaseURL
	if config.Schema == "" {
		// The tests' tables live in the pool's test schema.
		config.Schema = pool.Config().ConnConfig.RuntimeParams["search_path"]
	}
	if config.PollInterval == 0 {
		config.PollInterval = 50 * time.Millisecond
	}
	world, err := New(context.Background(), pool, config, executor)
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
	if features := (&World{}).Features(); features.MaxQueueDelay != 0 {
		t.Fatalf("features = %+v", features)
	}
}

func TestAWorldWithoutAnExecutorDeliversToTheFlowRoute(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	pool := testPool(t, url, schema)
	delivered := make(chan worlds.QueuePayload, 1)
	app := httptest.NewUnstartedServer(nil)
	world := openWorld(t, pool, Config{FlowURL: "http://" + app.Listener.Addr().String() + worldkit.FlowPath}, nil)
	app.Config.Handler = Flow(world, executorAdapter(func(_ context.Context, message worlds.QueuePayload, _ worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		select {
		case delivered <- message:
		default:
		}
		return worlds.QueueHandlerResult{}, nil
	}))
	app.Start()
	t.Cleanup(app.Close)
	if err := world.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := world.Queue(context.Background(), flowInput("wrun_flow", worlds.QueueOptions{})); err != nil {
		t.Fatal(err)
	}
	select {
	case message := <-delivered:
		if message.WorkflowInvoke == nil || message.WorkflowInvoke.RunID != "wrun_flow" {
			t.Fatalf("delivered %+v", message)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no delivery reached the flow route")
	}
}

func TestTheFlowRouteRefusesADeliveryWithoutTheQueueKey(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	a, b := testWorld(t, testPool(t, url, schema), Config{}), testWorld(t, testPool(t, url, schema), Config{})
	if a.queueKey == "" || a.queueKey != b.queueKey {
		t.Fatalf("queue keys %q and %q, want one key per database", a.queueKey, b.queueKey)
	}
	flow := Flow(a, executorAdapter(func(context.Context, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		return worlds.QueueHandlerResult{}, nil
	}))
	for key, want := range map[string]int{"": http.StatusUnauthorized, strings.Repeat("a", 43): http.StatusUnauthorized, b.queueKey: http.StatusOK} {
		request := httptest.NewRequest(http.MethodPost, worldkit.FlowPath, strings.NewReader(`{"runId":"wrun_1"}`))
		request.Header.Set("x-vqs-queue-name", worlds.WorkflowQueuePrefix+"test")
		request.Header.Set("x-vqs-message-id", "msg_1")
		if key != "" {
			request.Header.Set("x-workflow-auth", key)
		}
		recorder := httptest.NewRecorder()
		flow.ServeHTTP(recorder, request)
		if recorder.Code != want {
			t.Errorf("key %q: %d %s, want %d", key, recorder.Code, recorder.Body, want)
		}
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
func TestSDKOpenReadsTheURLFromTheEnvironment(t *testing.T) {
	url, schema := testSchema(t)
	open := func() error {
		t.Helper()
		world, err := Open(context.Background(), Config{BaseURL: testBaseURL, Schema: schema}, nil)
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
		world, err := New(context.Background(), pool, Config{BaseURL: testBaseURL, Schema: schema, PollInterval: configured}, nil)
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
	world, err := New(context.Background(), pool, Config{BaseURL: testBaseURL, Schema: schema}, nil)
	if err != nil {
		t.Fatal(err)
	}
	world.Close()
	if err := pool.Ping(context.Background()); err != nil {
		t.Fatalf("the caller's pool was closed: %v", err)
	}
}
