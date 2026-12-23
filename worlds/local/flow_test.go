package localworld_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/core"
	"github.com/eriicafes/go-workflow/worlds"
	localworld "github.com/eriicafes/go-workflow/worlds/local"
)

func TestAWorldWithoutAnExecutorDeliversToTheFlowRoute(t *testing.T) {
	dir := t.TempDir()
	delivered := make(chan worlds.QueuePayload, 1)
	app := httptest.NewUnstartedServer(nil)
	world, err := localworld.Open(localworld.Config{Dir: dir, FlowURL: "http://" + app.Listener.Addr().String() + core.FlowPath}, nil)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle(core.FlowPath, localworld.Flow(world, executorFunc(func(_ context.Context, _ worlds.Runtime, message worlds.QueuePayload, _ worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		select {
		case delivered <- message:
		default:
		}
		return worlds.QueueHandlerResult{}, nil
	})))
	app.Config.Handler = mux
	app.Start()
	t.Cleanup(app.Close)
	if err := world.Prepare(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = world.Close() })

	ctx := workflow.NewContext(context.Background(), workflow.NewClient(world))
	run, err := workflow.Start(ctx, pinnedRun{}, workflow.StartOptions{})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case message := <-delivered:
		if message.WorkflowInvoke == nil || string(message.WorkflowInvoke.RunID) != run.ID() {
			t.Fatalf("delivered %+v, want the run's flow", message)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no delivery reached the flow route")
	}
	key, err := os.ReadFile(filepath.Join(dir, "queue-auth-key"))
	if err != nil || len(strings.TrimSpace(string(key))) != 43 {
		t.Fatalf("queue key file = %q, %v", key, err)
	}
	if info, err := os.Stat(filepath.Join(dir, "queue-auth-key")); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("queue key file mode = %v, %v", info.Mode(), err)
	}
}

func TestTheFlowRouteRefusesADeliveryWithoutTheQueueKey(t *testing.T) {
	world := startWorld(t, localworld.Config{Dir: t.TempDir()}, nil)
	flow := localworld.Flow(world, executorFunc(func(context.Context, worlds.Runtime, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		t.Fatal("executed a delivery without the queue key")
		return worlds.QueueHandlerResult{}, nil
	}))
	for _, key := range []string{"", strings.Repeat("a", 43)} {
		request := deliveryRequest()
		if key != "" {
			request.Header.Set("x-workflow-auth", key)
		}
		recorder := httptest.NewRecorder()
		flow.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusUnauthorized || recorder.Header().Get("x-workflow-auth-refused") != "1" || !strings.Contains(recorder.Body.String(), "QUEUE_AUTH_REFUSED") {
			t.Fatalf("key %q: %d %v %s", key, recorder.Code, recorder.Header(), recorder.Body)
		}
	}
	health := httptest.NewRecorder()
	flow.ServeHTTP(health, httptest.NewRequest(http.MethodGet, core.FlowPath+"?__health", nil))
	if health.Code != http.StatusOK || !strings.Contains(health.Body.String(), `"healthy":true`) {
		t.Fatalf("health check = %d %s", health.Code, health.Body)
	}
}

func TestTheFlowRouteAcceptsAKeyAnotherProcessWrote(t *testing.T) {
	dir := t.TempDir()
	world := startWorld(t, localworld.Config{Dir: dir}, nil)
	executed := false
	flow := localworld.Flow(world, executorFunc(func(context.Context, worlds.Runtime, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		executed = true
		return worlds.QueueHandlerResult{}, nil
	}))
	// Another process of the app started later and wrote its own key.
	newer := strings.Repeat("b", 43)
	if err := os.WriteFile(filepath.Join(dir, "queue-auth-key"), []byte(newer+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	request := deliveryRequest()
	request.Header.Set("x-workflow-auth", newer)
	recorder := httptest.NewRecorder()
	flow.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK || !executed {
		t.Fatalf("delivery with the newer key = %d %s", recorder.Code, recorder.Body)
	}
}

func TestQueueAuthOffServesEveryDelivery(t *testing.T) {
	t.Setenv("WORKFLOW_QUEUE_AUTH", "off")
	world := startWorld(t, localworld.Config{Dir: t.TempDir()}, nil)
	flow := localworld.Flow(world, executorFunc(func(context.Context, worlds.Runtime, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		return worlds.QueueHandlerResult{}, nil
	}))
	recorder := httptest.NewRecorder()
	flow.ServeHTTP(recorder, deliveryRequest())
	if recorder.Code != http.StatusOK {
		t.Fatalf("delivery without a key = %d %s", recorder.Code, recorder.Body)
	}
}

// deliveryRequest returns a flow delivery without a queue key.
func deliveryRequest() *http.Request {
	request := httptest.NewRequest(http.MethodPost, core.FlowPath, strings.NewReader(`{"runId":"wrun_1"}`))
	request.Header.Set("x-vqs-queue-name", worlds.WorkflowQueuePrefix+"test")
	request.Header.Set("x-vqs-message-id", "msg_1")
	return request
}

type executorFunc func(context.Context, worlds.Runtime, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error)

func (f executorFunc) Execute(ctx context.Context, runtime worlds.Runtime, message worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
	return f(ctx, runtime, message, meta)
}
