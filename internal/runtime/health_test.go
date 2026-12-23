package runtime_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/internal/localtest"
	"github.com/eriicafes/go-workflow/internal/runtime"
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
	if _, err := (worlds.Functions{}).Execute(ctx, runtime.NewRuntime(world), probe, meta); err != nil {
		t.Fatal(err)
	}
	chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runtime.HealthCheckRunID("probe_01"), Name: runtime.HealthCheckStreamName("probe_01"), Wait: time.Second})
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
