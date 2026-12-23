package remoteworld_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	remoteworld "github.com/eriicafes/go-workflow/worlds/remote"
)

func TestTheFlowRouteReadsTheDeliveryVector(t *testing.T) {
	vector := remoteVector(t, "delivery.json")
	world := connect(t)
	request := vector["request"].(map[string]any)
	expect := vector["expect"].(map[string]any)
	for _, item := range vector["outcomes"].([]any) {
		outcome := item.(map[string]any)
		var got worlds.QueuePayload
		var gotMeta worlds.QueueMeta
		executor := executorFunc(func(_ context.Context, _ worlds.Runtime, message worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
			got, gotMeta = message, meta
			switch {
			case outcome["throws"] == true:
				return worlds.QueueHandlerResult{}, errors.New("the handler threw")
			case outcome["handler"] != nil:
				seconds := outcome["handler"].(map[string]any)["timeoutSeconds"].(float64)
				return worlds.RedeliverAfter(time.Duration(seconds) * time.Second), nil
			}
			return worlds.QueueHandlerResult{}, nil
		})
		recorder := httptest.NewRecorder()
		remoteworld.Flow(world, executor).ServeHTTP(recorder, vectorRequest(request))
		if recorder.Code != int(outcome["status"].(float64)) {
			t.Fatalf("status = %d, want %v: %s", recorder.Code, outcome["status"], recorder.Body)
		}
		if body, ok := outcome["body"]; ok {
			var answer any
			if err := json.Unmarshal(recorder.Body.Bytes(), &answer); err != nil || !jsonEqual(answer, body) {
				t.Fatalf("body = %s, want %v", recorder.Body, body)
			}
		}
		message := expect["message"].(map[string]any)
		metadata := expect["metadata"].(map[string]any)
		invoke := got.WorkflowInvoke
		if invoke == nil || string(invoke.RunID) != message["runId"] || invoke.TraceCarrier["traceparent"] != "00-x" {
			t.Fatalf("message = %+v", invoke)
		}
		created := time.Date(2025, time.March, 26, 10, 15, 5, 76_000_000, time.UTC)
		if gotMeta.QueueName != metadata["queueName"] || gotMeta.MessageID != metadata["messageId"] || float64(gotMeta.Attempt) != metadata["attempt"] || gotMeta.DeliveryCount != 3 || !gotMeta.CreatedAt.Equal(created) {
			t.Fatalf("meta = %+v", gotMeta)
		}
	}
}

func TestTheFlowRouteRefusesTheRefusedDeliveryVector(t *testing.T) {
	vector := remoteVector(t, "delivery-refused.json")
	flow := remoteworld.Flow(connect(t), executorFunc(func(context.Context, worlds.Runtime, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		t.Fatal("executed a refused delivery")
		return worlds.QueueHandlerResult{}, nil
	}))
	for _, item := range vector["cases"].([]any) {
		refused := item.(map[string]any)
		refused["body"] = `{"runId":"wrun_1"}`
		recorder := httptest.NewRecorder()
		flow.ServeHTTP(recorder, vectorRequest(refused))
		if recorder.Code != int(refused["status"].(float64)) {
			t.Errorf("%v: status = %d, want %v", refused["headers"], recorder.Code, refused["status"])
		}
	}
}

type executorFunc func(context.Context, worlds.Runtime, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error)

func (f executorFunc) Execute(ctx context.Context, runtime worlds.Runtime, message worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
	return f(ctx, runtime, message, meta)
}

// connect returns a remote World of a test server with the token.
func connect(t *testing.T) *remoteworld.World {
	t.Helper()
	_, served := serve(t, nil)
	world, err := remoteworld.Connect(context.Background(), remoteworld.Config{BaseURL: "https://app.example.com", URL: served, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	return world
}

// remoteVector returns a World Remote vector, read from
// WORLD_REMOTE_VECTORS or the workflow-sdk-native checkout beside this
// module.
func remoteVector(t *testing.T, file string) map[string]any {
	t.Helper()
	directory := os.Getenv("WORLD_REMOTE_VECTORS")
	if directory == "" {
		directory = filepath.Join("..", "..", "..", "workflow-sdk-native", "spec", "vectors", "world-remote")
	}
	data, err := os.ReadFile(filepath.Join(directory, file))
	if errors.Is(err, os.ErrNotExist) {
		t.Skipf("no World Remote vector %s in %s", file, directory)
	}
	if err != nil {
		t.Fatal(err)
	}
	var vector map[string]any
	if err := json.Unmarshal(data, &vector); err != nil {
		t.Fatal(err)
	}
	return vector
}

// vectorRequest returns the request a vector describes.
func vectorRequest(vector map[string]any) *http.Request {
	body, _ := vector["body"].(string)
	request := httptest.NewRequest(vector["method"].(string), "/.well-known/workflow/v1/flow", strings.NewReader(body))
	for name, value := range vector["headers"].(map[string]any) {
		request.Header.Set(name, value.(string))
	}
	return request
}

func jsonEqual(a, b any) bool {
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	return string(x) == string(y)
}
