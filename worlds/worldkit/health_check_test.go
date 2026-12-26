package worldkit_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/worldkit"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

func TestWithHealthCheckAnswersTheHealthQuery(t *testing.T) {
	world := testsupport.New(t, nil, testsupport.HoldQueue())
	handler := worldkit.WithHealthCheck(world, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTeapot)
	}))
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/.well-known/workflow/v1/flow?__health", nil))
	var body map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if recorder.Code != http.StatusOK || recorder.Header().Get("Content-Type") != "application/json" || recorder.Header().Get("Access-Control-Allow-Origin") != "*" ||
		len(body) != 4 || body["healthy"] != true || body["endpoint"] != "/.well-known/workflow/v1/flow" || body["specVersion"] != float64(worlds.DeclaredSpecVersion(world)) || body["workflowCoreVersion"] == "" {
		t.Fatalf("health = %d %v %s", recorder.Code, recorder.Header(), recorder.Body)
	}
	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodOptions, "/.well-known/workflow/v1/flow?__health", nil))
	if recorder.Code != http.StatusNoContent || recorder.Header().Get("Access-Control-Allow-Methods") != "POST, OPTIONS, GET, HEAD" {
		t.Fatalf("preflight = %d %v", recorder.Code, recorder.Header())
	}
	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/.well-known/workflow/v1/flow", nil))
	if recorder.Code != http.StatusTeapot {
		t.Fatalf("flow request = %d, want the wrapped handler's", recorder.Code)
	}
}

func TestHealthCheckIsAnsweredThroughTheQueue(t *testing.T) {
	world := testsupport.New(t, nil)
	result, err := worldkit.HealthCheck(context.Background(), world, worldkit.HealthCheckOptions{Timeout: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Healthy || result.Format != protocol.HealthCheckFormatJson || result.SpecVersion != worlds.DeclaredSpecVersion(world) ||
		result.WorkflowCoreVersion == "" || result.Capabilities == nil || !result.Capabilities.Locks || result.Latency <= 0 {
		t.Fatalf("result = %+v", result)
	}
}

func TestHealthCheckTimesOutWithoutAnAnswer(t *testing.T) {
	world := testsupport.New(t, nil, testsupport.HoldQueue())
	_, err := worldkit.HealthCheck(context.Background(), world, worldkit.HealthCheckOptions{Timeout: 300 * time.Millisecond})
	if err == nil || err.Error() != "workflow: health check timed out after 300ms" {
		t.Fatalf("err = %v", err)
	}
	if len(world.Held()) != 1 || world.Held()[0].Message.HealthCheck == nil {
		t.Fatalf("held = %+v", world.Held())
	}
}
