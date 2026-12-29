package postgresworld

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// TestRunEndReleasesTheRestThroughReclaims checks a run that ends holding
// more lock calls and hooks than Config.MaxRunEndRecords lets its end
// release has them released right after, and its end answers with every
// slot that handed on.
func TestRunEndReleasesTheRestThroughReclaims(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	world := testWorld(t, testPool(t, url, schema), Config{MaxRunEndRecords: 2})
	holder, waiter := startRun(t, world, "dpl_1"), startRun(t, world, "dpl_1")
	createLocksAndHooks(t, world, holder, 5)
	if _, err := writeInBand(t, world, waiter, worlds.EventTypeLockCreated, "lock_w", lockCreated("key_4", 1)); err != nil {
		t.Fatal(err)
	}
	ended, err := writeInBand(t, world, holder, worlds.EventTypeRunCompleted, "", worlds.DataRunCompleted{})
	if err != nil {
		t.Fatal(err)
	}
	if len(ended.LockHandoffs) != 1 || ended.LockHandoffs[0].RunID != waiter || ended.LockHandoffs[0].CorrelationID != "lock_w" {
		t.Fatalf("run end handoffs = %+v, want lock_w alone", ended.LockHandoffs)
	}
	checkReleased(t, world, holder)
}

// TestDisposalIsItsHookDisposed checks a hook's disposal is its
// hook_disposed: a payload sent to a hook a forced claim took from a running
// run is redirected to the hook that took it, and one sent to a hook taken
// from a finished run, whose log records no hook_disposed, finds no hook.
func TestDisposalIsItsHookDisposed(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	create := func(runID worlds.RunID, hookID, token string, force bool, retention time.Duration) {
		t.Helper()
		data := worlds.DataHookCreated{Token: token, Force: force}
		if retention > 0 {
			data.TokenRetentionUntil = new(time.Now().Add(retention).UTC())
		}
		encoded, _ := worlds.MarshalEventData(worlds.EventTypeHookCreated, data)
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: hookID, Data: encoded}}); err != nil {
			t.Fatal(err)
		}
	}
	receive := func(runID worlds.RunID, hookID, token string) error {
		data, _ := worlds.MarshalEventData(worlds.EventTypeHookReceived, worlds.DataHookReceived{Payload: []byte(`"x"`), Token: token})
		_, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookReceived, CorrelationID: hookID, Data: data}})
		return err
	}
	newRun := func() worlds.RunID {
		t.Helper()
		runID := worlds.NewRunID()
		if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "w", Input: []byte(`"in"`)}); err != nil {
			t.Fatal(err)
		}
		return runID
	}

	running, claimant := newRun(), newRun()
	create(running, "hook_running", "token-running", false, 0)
	create(claimant, "hook_claimant", "token-running", true, 0)
	if claimed, ok := errors.AsType[*worlds.HookForceClaimedError](receive(running, "hook_running", "token-running")); !ok || claimed.RunID != claimant || claimed.HookID != "hook_claimant" {
		t.Fatalf("payload to a hook taken from a running run = %v, want a redirect to the claimant", claimed)
	}

	finished, taker := newRun(), newRun()
	create(finished, "hook_finished", "token-finished", false, time.Hour)
	completed, _ := worlds.MarshalEventData(worlds.EventTypeRunCompleted, worlds.DataRunCompleted{})
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: finished, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCompleted, Data: completed}}); err != nil {
		t.Fatal(err)
	}
	create(taker, "hook_taker", "token-finished", true, 0)
	if disposals := count(t, world, `SELECT count(*) FROM workflow_events WHERE run_id = $1 AND type = 'hook_disposed'`, finished); disposals != 0 {
		t.Fatalf("finished run's log has %d hook_disposed", disposals)
	}
	if _, ok := errors.AsType[*worlds.HookNotFoundError](receive(finished, "hook_finished", "token-finished")); !ok {
		t.Fatal("payload to a hook taken from a finished run found a hook")
	}
}

// helpers

// createLocksAndHooks has the run make n lock calls, each on its own key,
// and create n hooks.
func createLocksAndHooks(t *testing.T, world *World, runID worlds.RunID, n int) {
	t.Helper()
	for index := range n {
		if _, err := writeInBand(t, world, runID, worlds.EventTypeLockCreated, fmt.Sprintf("lock_%d", index), lockCreated(fmt.Sprintf("key_%d", index), 1)); err != nil {
			t.Fatal(err)
		}
		hook := worlds.DataHookCreated{Token: fmt.Sprintf("token_%s_%d", runID, index)}
		if _, err := writeInBand(t, world, runID, worlds.EventTypeHookCreated, fmt.Sprintf("hook_%d", index), hook); err != nil {
			t.Fatal(err)
		}
	}
}

// endAlone commits the run's run_completed without the reclaims that
// follow it, as a process that stopped right after would, and fails the
// test unless it left something to release.
func endAlone(t *testing.T, world *World, runID worlds.RunID) {
	t.Helper()
	stopped := &stopsAfterCommit{World: world}
	if _, err := runtime.CreateEvent(context.Background(), stopped, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCompleted, Data: jsonData(worlds.EventTypeRunCompleted, `{"output":null}`)}, InBand: true, ExpectedSeqInBand: new(seqInBand(t, world, runID))}); err != nil || stopped.reclaim == nil {
		t.Fatalf("end err = %v reclaim = %v, want a reclaim left", err, stopped.reclaim)
	}
}

// stopsAfterCommit is a World whose process stops once a transaction
// committed: every later transaction fails. reclaim is the run the commit
// left to runs.reclaim.
type stopsAfterCommit struct {
	*World
	committed bool
	reclaim   *protocol.RunID
}

func (w *stopsAfterCommit) Transact(ctx context.Context, write func(worlds.StoreReader) (protocol.StoreCommit, error)) error {
	if w.committed {
		return errors.New("stopped")
	}
	err := w.World.Transact(ctx, func(read worlds.StoreReader) (protocol.StoreCommit, error) {
		commit, err := write(read)
		w.reclaim = commit.Reclaim
		return commit, err
	})
	w.committed = err == nil
	return err
}

// checkReleased fails the test unless the run holds no open lock call,
// hook or token.
func checkReleased(t *testing.T, world *World, runID worlds.RunID) {
	t.Helper()
	if open := count(t, world, `SELECT count(*) FROM workflow_lock_calls WHERE run_id = $1 AND closed_reason IS NULL`, runID); open != 0 {
		t.Fatalf("%d calls of the ended run left open", open)
	}
	if hooks := count(t, world, `SELECT count(*) FROM workflow_hooks WHERE run_id = $1`, runID); hooks != 0 {
		t.Fatalf("%d hooks of the ended run left", hooks)
	}
	if tokens := count(t, world, `SELECT count(*) FROM workflow_hooks WHERE run_id = $1 AND claims_token`, runID); tokens != 0 {
		t.Fatalf("%d tokens of the ended run left", tokens)
	}
}
