package postgresworld

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/core"
	"github.com/eriicafes/go-workflow/worlds"
)

func TestAWorldWithoutAnExecutorDeliversToTheFlowRoute(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	pool := testPool(t, url, schema)
	delivered := make(chan worlds.QueuePayload, 1)
	app := httptest.NewUnstartedServer(nil)
	world := openWorld(t, pool, Config{FlowURL: "http://" + app.Listener.Addr().String() + core.FlowPath}, nil)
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
		request := httptest.NewRequest(http.MethodPost, core.FlowPath, strings.NewReader(`{"runId":"wrun_1"}`))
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
