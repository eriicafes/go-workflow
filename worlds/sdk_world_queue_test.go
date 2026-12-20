package worlds_test

import (
	"encoding/json"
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

// SDK: packages/world/src/lock-ticks.test.ts > lock tick queue > is one reserved queue inside the workflow topics, under the namespace
func TestSDKTheLockTickQueueIsAReservedWorkflowQueueUnderItsNamespace(t *testing.T) {
	if worlds.LockTickQueueID != "$lock-ticks" {
		t.Fatalf("LockTickQueueID = %q, want $lock-ticks", worlds.LockTickQueueID)
	}
	for _, test := range []struct{ queue, want string }{
		{worlds.WorkflowQueueName("w"), "__wkf_workflow_$lock-ticks"},
		{"__custom_wkf_workflow_w", "__custom_wkf_workflow_$lock-ticks"},
		{"__envns_wkf_workflow_w", "__envns_wkf_workflow_$lock-ticks"},
	} {
		got := worlds.LockTickQueueName(test.queue)
		if got != test.want {
			t.Errorf("LockTickQueueName(%q) = %q, want %q", test.queue, got, test.want)
		}
		// A workflow queue's name, of no workflow.
		if name, ok := worlds.QueueWorkflowName(got); ok || name != worlds.LockTickQueueID {
			t.Errorf("QueueWorkflowName(%q) = %q, %v, want the lock tick queue", got, name, ok)
		}
	}
}

// SDK: packages/world/src/lock-ticks.test.ts > lock tick queue > recognizes its own name only
func TestSDKTheLockTickQueueIsRecognizedByItsOwnNameOnly(t *testing.T) {
	isLockTickQueue := func(name string) bool { return worlds.LockTickQueueName(name) == name }
	for _, name := range []string{"__wkf_workflow_$lock-ticks", "__ns_wkf_workflow_$lock-ticks"} {
		if !isLockTickQueue(name) {
			t.Errorf("%q is not the lock tick queue", name)
		}
	}
	for _, other := range []string{
		"__wkf_workflow_lock-ticks",
		"__wkf_workflow_-lock-ticks",
		"__wkf_workflow_$lock-ticks2",
		"__wkf_workflow_workflow//./src/a//b",
		"__wkf_lock_ticks",
	} {
		if isLockTickQueue(other) {
			t.Errorf("%q is the lock tick queue", other)
		}
	}
}

// SDK: packages/world/src/lock-ticks.test.ts > lock tick queue > parses a tick message, and nothing else, as a tick
func TestSDKALockTickMessageIsReadAsATickOnly(t *testing.T) {
	var tick worlds.QueuePayload
	if err := json.Unmarshal([]byte(`{"__lockTick":true,"id":"lt:1","deploymentId":"dpl_1"}`), &tick); err != nil {
		t.Fatal(err)
	}
	if tick.LockTick == nil || *tick.LockTick != (worlds.LockTickPayload{ID: "lt:1", DeploymentID: "dpl_1"}) || tick.WorkflowInvoke != nil {
		t.Fatalf("tick = %+v, want lock tick lt:1 of dpl_1", tick)
	}
	if encoded, err := json.Marshal(tick); err != nil || string(encoded) != `{"__lockTick":true,"id":"lt:1","deploymentId":"dpl_1"}` {
		t.Fatalf("encoded = %s, %v", encoded, err)
	}
	var refused worlds.QueuePayload
	if err := json.Unmarshal([]byte(`{"__lockTick":true,"id":"a b","deploymentId":"dpl_1"}`), &refused); err == nil {
		t.Fatalf("a tick of ID \"a b\" = %+v, want an error", refused)
	}
	// It is never read as a run's message, nor a run's message as it.
	if tick.RunID() != "" || tick.SerializedFlow() {
		t.Fatalf("tick has run %q, serialized %v", tick.RunID(), tick.SerializedFlow())
	}
	var run worlds.QueuePayload
	if err := json.Unmarshal([]byte(`{"runId":"wrun_1"}`), &run); err != nil || run.LockTick != nil || run.WorkflowInvoke == nil {
		t.Fatalf("run message = %+v, %v, want a run's message", run, err)
	}
}
