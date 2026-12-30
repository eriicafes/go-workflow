package postgresworld

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/worldkit"
)

func TestAWorldWithoutAnExecutorDeliversToTheFlowRoute(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	pool := testPool(t, url, schema)
	delivered := make(chan worlds.QueuePayload, 1)
	app := httptest.NewUnstartedServer(nil)
	world := openWorld(t, pool, Config{BaseURL: "http://" + app.Listener.Addr().String()})
	app.Config.Handler = Handler(world, executorAdapter(func(_ context.Context, message worlds.QueuePayload, _ worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		select {
		case delivered <- message:
		default:
		}
		return worlds.QueueHandlerResult{}, nil
	}))
	app.Start()
	t.Cleanup(app.Close)
	if _, err := world.Queue(context.Background(), flowInput("wrun_flow", worlds.QueueOptions{})); err != nil {
		t.Fatal(err)
	}
	select {
	case message := <-delivered:
		if message.WorkflowInvoke == nil || message.WorkflowInvoke.RunID != "wrun_flow" {
			t.Fatalf("delivered %+v", message)
		}
	case <-time.After(30 * time.Second):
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
		request.Header.Set("x-vqs-queue-name", worlds.WorkflowQueueName("test"))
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

// TestWorkersWaitForTheApp checks a job queued before the app listens is
// delivered once, on its first attempt, when the app does.
func TestWorkersWaitForTheApp(t *testing.T) {
	t.Parallel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_ = listener.Close()
	url, schema := testSchema(t)
	world := openWorld(t, testPool(t, url, schema), Config{BaseURL: "http://" + address})
	if _, err := world.Queue(context.Background(), flowInput("wrun_early", worlds.QueueOptions{})); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	if attempts := count(t, world, `SELECT max(attempts) FROM _private_jobs`); attempts != 0 {
		t.Fatalf("attempts before the app listens = %d", attempts)
	}
	attempts := make(chan int, 1)
	if listener, err = net.Listen("tcp", address); err != nil {
		t.Fatal(err)
	}
	app := &http.Server{Handler: Handler(world, executorAdapter(func(_ context.Context, _ worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		attempts <- meta.Attempt
		return worlds.QueueHandlerResult{}, nil
	}))}
	go func() { _ = app.Serve(listener) }()
	defer app.Close()
	select {
	case attempt := <-attempts:
		if attempt != 1 {
			t.Fatalf("attempt = %d", attempt)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("no delivery after the app listened")
	}
}

// TestCloseEndsTheWaitForTheApp checks a World closes while its workers wait.
func TestCloseEndsTheWaitForTheApp(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	world := openWorld(t, testPool(t, url, schema), Config{BaseURL: "http://127.0.0.1:1"})
	closed := make(chan struct{})
	go func() { world.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(30 * time.Second):
		t.Fatal("Close did not return")
	}
}
