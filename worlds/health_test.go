package worlds_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/internal/core"
	"github.com/eriicafes/go-workflow/internal/localtest"
	"github.com/eriicafes/go-workflow/worlds"
)

func TestFunctionsAnswerAWorkflowSDKHealthCheck(t *testing.T) {
	world := localtest.New(t, worlds.Functions{})
	defer world.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var probe worlds.QueuePayload
	if err := json.Unmarshal([]byte(`{"__healthCheck":true,"correlationId":"probe_01"}`), &probe); err != nil {
		t.Fatal(err)
	}
	if check := probe.HealthCheck; check == nil || check.CorrelationID != "probe_01" || check.ProbeRunID != "" {
		t.Fatalf("health check = %+v", probe)
	}
	meta := worlds.QueueMeta{QueueName: "__wkf_workflow_health_check", MessageID: "msg_01"}
	if _, err := (worlds.Functions{}).Execute(ctx, core.NewRuntime(world), probe, meta); err != nil {
		t.Fatal(err)
	}
	chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: worlds.HealthCheckRunID("probe_01"), Name: worlds.HealthCheckStreamName("probe_01"), Wait: time.Second})
	if err != nil || len(chunks.Data) != 1 || !chunks.Done {
		t.Fatalf("answer = %+v, %v, want one chunk, done", chunks, err)
	}
	var answer map[string]any
	if err := json.Unmarshal(chunks.Data[0].Data, &answer); err != nil {
		t.Fatal(err)
	}
	if answer["healthy"] != true || answer["correlationId"] != "probe_01" || answer["specVersion"] != float64(worlds.SpecVersion) || answer["timestamp"] == nil {
		t.Fatalf("answer = %v", answer)
	}
	// A message that is no run's, health check or lock tick does not read.
	if err := json.Unmarshal([]byte(`{"other":true}`), &probe); err == nil {
		t.Fatalf("message = %+v, want an error", probe)
	}
}

func TestWithHealthCheckAnswersTheHealthQuery(t *testing.T) {
	handler := worlds.WithHealthCheck(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTeapot)
	}))
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/.well-known/workflow/v1/flow?__health", nil))
	var body map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if recorder.Code != http.StatusOK || recorder.Header().Get("Content-Type") != "application/json" || recorder.Header().Get("Access-Control-Allow-Origin") != "*" ||
		len(body) != 3 || body["healthy"] != true || body["endpoint"] != "/.well-known/workflow/v1/flow" || body["specVersion"] != float64(worlds.SpecVersion) {
		t.Fatalf("health = %d %v %s", recorder.Code, recorder.Header(), recorder.Body)
	}
	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodOptions, "/.well-known/workflow/v1/flow?__health", nil))
	if recorder.Code != http.StatusNoContent {
		t.Fatalf("preflight = %d", recorder.Code)
	}
	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/.well-known/workflow/v1/flow", nil))
	if recorder.Code != http.StatusTeapot {
		t.Fatalf("flow request = %d, want the wrapped handler's", recorder.Code)
	}
}
