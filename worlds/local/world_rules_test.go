package localworld

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
)

// TestRunEndReleasesTheRestThroughReclaims checks a run that ends holding
// more lock calls and hooks than Config.MaxRunEndRecords lets its end
// release has them released right after, and its end answers with every
// slot that handed on.
func TestRunEndReleasesTheRestThroughReclaims(t *testing.T) {
	t.Parallel()
	world := storageWorld(t, Config{MaxRunEndRecords: 2})
	holder, waiter := startedRun(t, world), startedRun(t, world)
	for index := range 5 {
		if _, err := writeInBand(t, world, holder, lockCreated(t, fmt.Sprintf("lock_%d", index), fmt.Sprintf("key_%d", index), time.Hour)); err != nil {
			t.Fatal(err)
		}
		if _, err := claimToken(world, holder, fmt.Sprintf("hook_%d", index), fmt.Sprintf("token_%d", index), worlds.DataHookCreated{}, worlds.EventsCreateParams{}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := writeInBand(t, world, waiter, lockCreated(t, "lock_w", "key_4", time.Hour)); err != nil {
		t.Fatal(err)
	}
	ended := appendEvent(t, world, holder, worlds.EventTypeRunCompleted, "", []byte(`{"output":null}`))
	if len(ended.LockHandoffs) != 1 || ended.LockHandoffs[0].RunID != waiter || ended.LockHandoffs[0].CorrelationID != "lock_w" {
		t.Fatalf("run end handoffs = %+v, want lock_w alone", ended.LockHandoffs)
	}
	if open := scalar[int](t, world, "SELECT count(*) FROM lock_calls WHERE run_id = ? AND closed IS NULL", string(holder)); open != 0 {
		t.Fatalf("%d calls of the ended run left open", open)
	}
	if hooks := scalar[int](t, world, "SELECT count(*) FROM hooks WHERE run_id = ?", string(holder)); hooks != 0 {
		t.Fatalf("%d hooks of the ended run left", hooks)
	}
	if tokens := scalar[int](t, world, "SELECT count(*) FROM hook_tokens WHERE run_id = ?", string(holder)); tokens != 0 {
		t.Fatalf("%d tokens of the ended run left", tokens)
	}
}

// TestADecisionOnAChangedRecordIsDecidedAgain checks the rules' reads on a
// snapshot are found changed once another write changed a record they read,
// and that a write deciding on that snapshot commits what the rules decide
// on the records as they are: the second step_created of a step is
// refused as a conflict.
func TestADecisionOnAChangedRecordIsDecidedAgain(t *testing.T) {
	t.Parallel()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	call, err := runtime.RulesCreate(worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_a", Data: jsonData(worlds.EventTypeStepCreated, `{"stepName":"a","input":"aW4="}`)}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	var reads recordedReads
	if err := world.read(ctx, func(s *store) error {
		reads.store = rulesStore{s}
		_, err := runtime.Decide(ctx, &reads, runtime.NewRulesStart(call, s.clock(), s.tag, world.limits))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	unchanged := func() bool {
		t.Helper()
		var same bool
		if err := world.write(ctx, func(s *store) error {
			var err error
			same, err = reads.unchanged(ctx, rulesStore{s})
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return same
	}
	if !unchanged() {
		t.Fatal("the records read are changed before any write")
	}
	appendEvent(t, world, runID, worlds.EventTypeStepCreated, "step_a", []byte(`{"stepName":"a","input":"aW4="}`))
	if unchanged() {
		t.Fatal("the records read are unchanged after the step was created")
	}
	_, err = world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_a", Data: jsonData(worlds.EventTypeStepCreated, `{"stepName":"a","input":"aW4="}`)}})
	if !errors.Is(err, worlds.ErrEntityConflict) {
		t.Fatalf("second step_created err = %v, want ErrEntityConflict", err)
	}
	if created := scalar[int](t, world, "SELECT count(*) FROM events WHERE run_id = ? AND event_type = 'step_created'", string(runID)); created != 1 {
		t.Fatalf("%d step_created stored, want 1", created)
	}
}

// TestConcurrentWritesDecideOnTheRecordsTheyCommitOn checks writes that
// race on the same records each commit a decision on the records as they
// commit: runs racing for one hook token leave it to one of them, and
// steps created at once in one run take distinct slots. A decision held
// open throughout has each write that starts while no other write to its
// run decides decide on a snapshot first.
func TestConcurrentWritesDecideOnTheRecordsTheyCommitOn(t *testing.T) {
	t.Parallel()
	world := storageWorld(t, Config{})
	const writers = 16
	runs := make([]worlds.RunID, writers)
	for i := range runs {
		runs[i] = startedRun(t, world)
	}
	world.deciding.begin("")
	defer world.deciding.end("")
	var wg sync.WaitGroup
	conflicts := make([]bool, writers)
	errs := make(chan error, 2*writers)
	for i := range writers {
		wg.Go(func() {
			result, err := claimToken(world, runs[i], fmt.Sprintf("hook_%d", i), "shared", worlds.DataHookCreated{}, worlds.EventsCreateParams{})
			if err != nil {
				errs <- err
				return
			}
			conflicts[i] = result.Event != nil && result.Event.EventType == worlds.EventTypeHookConflict
		})
		wg.Go(func() {
			if _, err := world.EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: runs[0], Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCreated, CorrelationID: fmt.Sprintf("step_%d", i), Data: jsonData(worlds.EventTypeStepCreated, `{"stepName":"s","input":"aW4="}`)}}); err != nil {
				errs <- err
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	owners := 0
	for _, conflict := range conflicts {
		if !conflict {
			owners++
		}
	}
	if owners != 1 {
		t.Fatalf("%d runs hold the token, want 1", owners)
	}
	if holders := scalar[int](t, world, "SELECT count(*) FROM hook_tokens WHERE token = 'shared'"); holders != 1 {
		t.Fatalf("%d token rows, want 1", holders)
	}
	if steps := scalar[int](t, world, "SELECT count(DISTINCT seq) FROM events WHERE run_id = ? AND event_type = 'step_created'", string(runs[0])); steps != writers {
		t.Fatalf("%d step_created slots, want %d", steps, writers)
	}
}
