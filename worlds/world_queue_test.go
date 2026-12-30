package worlds_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
)

// refusingQueue refuses the deliveries of the run refuse names with cause.
type refusingQueue struct {
	*testsupport.AppendOnlyWorld
	refuse worlds.RunID
	cause  error
}

func (q refusingQueue) Queue(ctx context.Context, input worlds.QueueInput) (worlds.QueueResult, error) {
	if input.Message.RunID() == q.refuse {
		return worlds.QueueResult{}, q.cause
	}
	return q.AppendOnlyWorld.Queue(ctx, input)
}

func (q refusingQueue) QueueBatch(ctx context.Context, input worlds.QueueBatchInput) ([]worlds.QueueBatchResult, error) {
	return worlds.QueueEach(ctx, q.Queue, input), nil
}

// shortQueue answers a batch with one result too few.
type shortQueue struct{ *testsupport.AppendOnlyWorld }

func (q shortQueue) QueueBatch(ctx context.Context, input worlds.QueueBatchInput) ([]worlds.QueueBatchResult, error) {
	results, err := q.AppendOnlyWorld.QueueBatch(ctx, input)
	return results[:len(results)-1], err
}

func TestQueueBatchReportsEachItemsOutcome(t *testing.T) {
	ctx := context.Background()
	manual := testsupport.New(t, nil, testsupport.HoldQueue())
	defer manual.Close()
	items := worlds.QueueBatchInput{QueueName: worlds.WorkflowQueueName("w")}
	for _, runID := range []worlds.RunID{"wrun_a", "wrun_b", "wrun_c"} {
		items.Items = append(items.Items, worlds.QueueBatchItem{Message: worlds.QueuePayload{WorkflowInvoke: &worlds.WorkflowInvokePayload{RunID: runID}}})
	}

	// A refused item is reported in its own result, in the order of the
	// items, and the others are stored.
	busy := &worlds.ThrottleError{}
	world := refusingQueue{AppendOnlyWorld: manual, refuse: "wrun_b", cause: busy}
	results, err := world.QueueBatch(ctx, items)
	if err != nil || len(results) != 3 || results[0].Err != nil || results[0].MessageID == "" || !errors.Is(results[1].Err, busy) || !results[1].Retryable || results[1].MessageID != "" || results[2].Err != nil || results[2].MessageID == "" {
		t.Fatalf("batch = %+v, %v, want the second item refused retryably", results, err)
	}
	if queued := manual.Queued(); len(queued) != 2 || queued[0].Message.RunID() != "wrun_a" || queued[1].Message.RunID() != "wrun_c" {
		t.Fatalf("queued = %+v, want the two stored items", queued)
	}
	// A failure that is not transient is not retryable.
	refused := errors.New("refused")
	world.cause = refused
	if results, _ := world.QueueBatch(ctx, items); !errors.Is(results[1].Err, refused) || results[1].Retryable {
		t.Fatalf("batch = %+v, want the second item refused for good", results)
	}

	// QueueAll turns a batch that was not stored whole into one error.
	var failed *worlds.QueueBatchError
	if _, err := worlds.QueueAll(ctx, world, items); !errors.As(err, &failed) || failed.Failed != 1 || failed.Total != 3 || failed.Retryable || !errors.Is(err, refused) {
		t.Fatalf("QueueAll = %v, want one of three refused for good", err)
	}
	if results, err := worlds.QueueAll(ctx, manual, items); err != nil || len(results) != 3 {
		t.Fatalf("QueueAll of a stored batch = %+v, %v", results, err)
	}
	// An answer that leaves an item out says nothing about it, so the batch
	// is to be sent again.
	if _, err := worlds.QueueAll(ctx, shortQueue{manual}, items); !errors.As(err, &failed) || !failed.Retryable || failed.Failed != 3 {
		t.Fatalf("QueueAll of a short answer = %v, want a retryable failure of the batch", err)
	}
	if results, err := worlds.QueueAll(ctx, manual, worlds.QueueBatchInput{}); err != nil || results != nil {
		t.Fatalf("QueueAll of nothing = %+v, %v", results, err)
	}
}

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

// TestHealthCheckReadsTheEarlierNameOfItsProbe checks a health check that
// names its probe runId, as callers released before probeRunId do, probes
// that run.
func TestHealthCheckReadsTheEarlierNameOfItsProbe(t *testing.T) {
	var payload worlds.QueuePayload
	if err := payload.UnmarshalJSON([]byte(`{"__healthCheck":true,"correlationId":"c","runId":"wrun_a"}`)); err != nil {
		t.Fatal(err)
	}
	if payload.HealthCheck == nil || payload.HealthCheck.ProbeRunID != "wrun_a" {
		t.Fatalf("payload = %+v, want a health check probing wrun_a", payload)
	}
}

// TestQueuesAreNamedUnderTheirNamespace checks the queue names of the
// namespaces an app and a run name.
func TestQueuesAreNamedUnderTheirNamespace(t *testing.T) {
	t.Setenv("WORKFLOW_QUEUE_NAMESPACE", "")
	if got := worlds.WorkflowQueueName("w"); got != "__wkf_workflow_w" {
		t.Errorf("queue without a namespace = %q", got)
	}
	t.Setenv("WORKFLOW_QUEUE_NAMESPACE", "app")
	if got := worlds.WorkflowQueueName("w"); got != "__app_wkf_workflow_w" {
		t.Errorf("queue of the environment's namespace = %q", got)
	}
	if got := worlds.WorkflowQueuePrefix("eve"); got != "__eve_wkf_workflow_" {
		t.Errorf("prefix of a named namespace = %q", got)
	}
	for namespace, valid := range map[string]bool{"": true, "eve": true, "eve2": true, "2eve": false, "Eve": false, "e_ve": false} {
		if err := worlds.CheckQueueNamespace(namespace); (err == nil) != valid {
			t.Errorf("CheckQueueNamespace(%q) = %v", namespace, err)
		}
		recorded := namespace
		if !valid {
			recorded = ""
		}
		if got := worlds.RunQueueNamespace(map[string]any{worlds.ExecutionContextQueueNamespace: namespace}); got != recorded {
			t.Errorf("namespace of a run that records %q = %q", namespace, got)
		}
	}
}

// queueNames records the queue of each message sent.
type queueNames struct {
	*testsupport.AppendOnlyWorld
	names *[]string
}

func (q queueNames) Queue(_ context.Context, input worlds.QueueInput) (worlds.QueueResult, error) {
	*q.names = append(*q.names, input.QueueName)
	return worlds.QueueResult{}, nil
}

// TestARunsMessagesTravelOnItsNamespace checks a run's start and wakes go to
// the namespace it records, whatever this process's is.
func TestARunsMessagesTravelOnItsNamespace(t *testing.T) {
	t.Setenv("WORKFLOW_QUEUE_NAMESPACE", "app")
	ctx := context.Background()
	for recorded, want := range map[string]string{"eve": "__eve_wkf_workflow_w", "": "__app_wkf_workflow_w"} {
		var names []string
		world := queueNames{testsupport.New(t, nil), &names}
		input := worlds.EventsCreateRunInput{RunID: worlds.NewRunID(), WorkflowName: "w", Input: []byte(`[]`)}
		if recorded != "" {
			input.ExecutionContext = map[string]any{worlds.ExecutionContextQueueNamespace: recorded}
		}
		if err := worlds.StartRun(ctx, world, input); err != nil {
			t.Fatal(err)
		}
		if _, err := worlds.WakeRun(ctx, world, input.RunID, nil); err != nil {
			t.Fatal(err)
		}
		if len(names) != 2 || names[0] != want || names[1] != want {
			t.Errorf("queues of a run that records %q = %q, want %q", recorded, names, want)
		}
	}
}
