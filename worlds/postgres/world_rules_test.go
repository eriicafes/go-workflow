package postgresworld

import (
	"context"
	"fmt"
	"testing"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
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
	call, err := runtime.RulesCreate(worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCompleted, Data: []byte(`{"output":null}`)}, InBand: true, ExpectedSeqInBand: seqInBand(t, world, runID)})
	if err != nil {
		t.Fatal(err)
	}
	if decision, err := world.commitCall(context.Background(), call); err != nil || decision.ReclaimPending == nil {
		t.Fatalf("end = %+v err = %v, want a reclaim pending", decision, err)
	}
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
	if tokens := count(t, world, `SELECT count(*) FROM workflow_hook_tokens WHERE run_id = $1`, runID); tokens != 0 {
		t.Fatalf("%d tokens of the ended run left", tokens)
	}
}
