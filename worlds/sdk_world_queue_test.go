package worlds_test

import (
	"testing"

	"github.com/eriicafes/go-workflow/worlds"
)

// SDK: packages/world/src/queue.test.ts > orchestratorRunIdOf > names the run of an orchestrator delivery
func TestSDKARunsFlowsAreSerialized(t *testing.T) {
	for _, invoke := range []worlds.WorkflowInvokePayload{
		{RunID: "wrun_a"},
		{RunID: "wrun_a", RunInput: &worlds.RunInput{WorkflowName: "w"}},
	} {
		message := worlds.QueuePayload{WorkflowInvoke: &invoke}
		if !message.SerializedFlow() || message.RunID() != "wrun_a" {
			t.Errorf("message %+v is not wrun_a's serialized flow", invoke)
		}
	}
}

// SDK: packages/world/src/queue.test.ts > orchestratorRunIdOf > leaves step messages and health checks unserialized
func TestSDKStepDeliveriesAreNotSerialized(t *testing.T) {
	for _, message := range []worlds.QueuePayload{
		{WorkflowInvoke: &worlds.WorkflowInvokePayload{RunID: "wrun_a", StepID: "step_1"}},
		{HealthCheck: &worlds.HealthCheckPayload{CorrelationID: "c"}},
		{LockTick: &worlds.LockTickPayload{ID: "tick", DeploymentID: "dpl"}},
	} {
		if message.SerializedFlow() {
			t.Errorf("message %+v is a serialized flow", message)
		}
	}
}
