package localworld

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// SDK: packages/world/src/recovery.test.ts > reenqueueActiveRuns > marks each message as a recovery after the queue lost its messages, and only then
func TestRecoveryReleasesOrphanedInlineSteps(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	deliveries := make(chan delivery, 10)
	world := queueWorld(t, Config{Dir: dir}, func(context.Context, delivery) (worlds.QueueHandlerResult, error) {
		return worlds.QueueHandlerResult{}, nil
	})
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "orphans"}); err != nil {
		t.Fatal(err)
	}
	resumeAt := time.Now().Add(200 * time.Millisecond).UTC().Truncate(time.Millisecond)
	inline, _ := worlds.MarshalEventData(worlds.EventTypeStepStarted, worlds.DataStepStarted{StepName: "inline", Input: []byte(`[]`), Inline: true})
	for _, event := range []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeRunStarted},
		// An inline step a dead process was running, and a queued step,
		// which is left to its message.
		{EventType: worlds.EventTypeStepStarted, CorrelationID: "step_inline", Data: inline},
		{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_queued", Data: jsonData(worlds.EventTypeStepCreated, `{"stepName":"queued"}`)},
		{EventType: worlds.EventTypeStepStarted, CorrelationID: "step_queued"},
		{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_a", Data: jsonData(worlds.EventTypeWaitCreated, `{"resumeAt":"`+resumeAt.Format(time.RFC3339Nano)+`"}`)},
	} {
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: event}); err != nil {
			t.Fatalf("%s: %v", event.EventType, err)
		}
	}
	if err := world.Close(); err != nil {
		t.Fatal(err)
	}
	// The steps were started by a process that is gone.
	previous := bootedAt
	bootedAt = time.Now()
	defer func() { bootedAt = previous }()

	reopened, err := Open(Config{Dir: dir}, nil)
	if err != nil {
		t.Fatal(err)
	}
	reopened.execute = testExecutor(func(_ context.Context, input delivery) (worlds.QueueHandlerResult, error) {
		deliveries <- input
		return worlds.QueueHandlerResult{}, nil
	}).bind()
	if err := reopened.Prepare(ctx); err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	page, err := reopened.EventsList(ctx, worlds.EventsListParams{RunID: runID})
	if err != nil {
		t.Fatal(err)
	}
	var released []string
	var release worlds.Event
	for _, event := range page.Data {
		if event.EventType == worlds.EventTypeStepRetrying {
			released, release = append(released, event.CorrelationID), event
		}
	}
	if len(released) != 1 || released[0] != "step_inline" {
		t.Fatalf("released %q, want the inline step", released)
	}
	// The release names the step and a fixed error, and nothing else.
	var fields map[string]json.RawMessage
	if err := worlds.UnmarshalEventData(release.EventType, release.Data, &fields); err != nil || len(fields) != 2 || string(fields["stepName"]) != `"inline"` {
		t.Fatalf("release data = %s err=%v, want its stepName and error alone", release.Data, err)
	}
	var result worlds.DataStepResult
	const payload = `devl[["Error",1],{"name":2,"message":3},"Error","The process running this step exited before it finished."]`
	if err := worlds.UnmarshalEventData(release.EventType, release.Data, &result); err != nil || string(result.Error) != payload {
		t.Fatalf("release error = %q err=%v", result.Error, err)
	}
	if decoded := worlds.DecodeErrorPayload(result.Error, nil); decoded == nil || decoded.Message != orphanedStepMessage {
		t.Fatalf("decoded release error = %#v", decoded)
	}
	step, err := reopened.StepsGet(ctx, worlds.StepsGetParams{RunID: runID, StepID: "step_inline"})
	if err != nil || step.Status != worlds.StatusPending || len(step.Error) == 0 || step.RetryAfter != nil {
		t.Fatalf("released step = %#v err=%v", step, err)
	}
	// The recovery flow, then the open wait's backstop wake.
	recovery := receive(t, deliveries)
	queueName := worlds.WorkflowQueueName("orphans")
	if !recovery.invoke().Recovery || recovery.Message.RunID() != runID || recovery.QueueName != queueName {
		t.Fatalf("first delivery = %+v, want the recovery flow", recovery)
	}
	wake := receive(t, deliveries)
	if wake.invoke().Recovery || wake.Message.RunID() != runID || wake.QueueName != queueName || time.Now().Before(resumeAt) {
		t.Fatalf("second delivery = %+v, want the wait's backstop", wake)
	}
}

// TestRecoveryReleasesWhatAnEndedRunHolds checks recovery finishes the
// release of a run whose end committed without the reclaims that follow
// it, and wakes the run its slot handed on to.
func TestRecoveryReleasesWhatAnEndedRunHolds(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	deliveries := make(chan delivery, 10)
	world := queueWorld(t, Config{MaxRunEndRecords: 1}, func(_ context.Context, input delivery) (worlds.QueueHandlerResult, error) {
		deliveries <- input
		return worlds.QueueHandlerResult{}, nil
	})
	holder, waiter := newCallRun(t, world), newCallRun(t, world)
	for index := range 3 {
		commitCall(t, world, holder, newLockCall(fmt.Sprintf("key_%d", index), 1, time.Hour))
	}
	waiting := commitCall(t, world, waiter, newLockCall("key_2", 1, time.Hour))
	if _, err := claimToken(world, holder, "hook_a", "token_a", worlds.DataHookCreated{}, worlds.EventsCreateParams{}); err != nil {
		t.Fatal(err)
	}
	// The end commits alone, as if its process stopped right after.
	page, err := world.EventsList(ctx, worlds.EventsListParams{RunID: holder})
	if err != nil {
		t.Fatal(err)
	}
	stopped := &stopsAfterCommit{World: world}
	if _, err := runtime.CreateEvent(ctx, stopped, worlds.EventsCreateParams{RunID: holder, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCompleted, Data: jsonData(worlds.EventTypeRunCompleted, `{"output":null}`)}, InBand: true, ExpectedSeqInBand: page.Snapshot.SeqInBand}); err != nil {
		t.Fatal(err)
	}
	if open := scalar[int](t, world, "SELECT count(*) FROM lock_calls WHERE run_id = ? AND closed IS NULL", string(holder)); open == 0 {
		t.Fatal("the end released every call, want some left to recovery")
	}
	if err := world.recoverReclaims(ctx); err != nil {
		t.Fatal(err)
	}
	if open := scalar[int](t, world, "SELECT count(*) FROM lock_calls WHERE run_id = ? AND closed IS NULL", string(holder)); open != 0 {
		t.Fatalf("%d calls of the ended run left open", open)
	}
	if hooks := scalar[int](t, world, "SELECT count(*) FROM hooks WHERE run_id = ?", string(holder)); hooks != 0 {
		t.Fatalf("%d hooks of the ended run left", hooks)
	}
	woken := receive(t, deliveries)
	if invoke := woken.Message.WorkflowInvoke; invoke == nil || invoke.RunID != waiter {
		t.Fatalf("delivered %+v, want a wake of the waiter", woken.Message)
	}
	if _, err := writeCall(world, waiter, lockAcquired(t, world, waiter, waiting)); err != nil {
		t.Fatalf("claim of the handed slot: %v", err)
	}
}

// stopsAfterCommit is a World whose process stops once a transaction
// committed: every later transaction fails.
type stopsAfterCommit struct {
	*World
	committed bool
}

func (w *stopsAfterCommit) Transact(ctx context.Context, write func(worlds.StoreReader) (protocol.StoreCommit, error)) error {
	if w.committed {
		return errors.New("stopped")
	}
	err := w.World.Transact(ctx, write)
	w.committed = err == nil
	return err
}
