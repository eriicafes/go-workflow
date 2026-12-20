package testworld

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// Ported from world-local's locks.test.ts: a lock_created asks its key for
// a slot in the write and commits the decision in its place, a
// lock_acquired claims a slot handed to a waiting call, a lock_released
// gives one back, and a run that ends gives back every call it made.

func TestLockCreatedHoldsAFreeKeyAtOnce(t *testing.T) {
	w := NewManual(nil)
	defer w.Close()
	runID := newCallRun(t, w)
	held := commit(t, w, runID, lockCreated("db", 1, time.Hour))
	if held.EventType != worlds.EventTypeLockAcquired {
		t.Fatalf("committed %s, want lock_acquired", held.EventType)
	}
	data := decode[worlds.DataLockAcquired](t, held.Data)
	if *data.Key != "db" || *data.Concurrency != 1 || *data.LeaseTTLMs != uint64(time.Hour.Milliseconds()) || *data.FencingToken != 1 {
		t.Fatalf("lock_acquired = %+v", data)
	}
	if !data.LeaseExpiresAt.Equal(data.HeldAt.Add(time.Hour)) {
		t.Fatalf("lease expires at %s, held at %s", data.LeaseExpiresAt, data.HeldAt)
	}
	// The request's creatorMessageId is not part of a held call.
	if fields := decode[map[string]any](t, held.Data); fields["creatorMessageId"] != nil {
		t.Fatalf("lock_acquired keeps creatorMessageId: %s", held.Data)
	}
}

func TestLockCreatedSetsNoMaximumConcurrency(t *testing.T) {
	w := NewManual(nil)
	defer w.Close()
	runID := newCallRun(t, w)
	for _, concurrency := range []uint64{257, 1 << 31, 1<<53 - 1} {
		key := fmt.Sprintf("big:%d", concurrency)
		created := lockCreated(key, concurrency, time.Hour)
		held := commit(t, w, runID, created)
		if held.EventType != worlds.EventTypeLockAcquired {
			t.Fatalf("concurrency %d committed %s", concurrency, held.EventType)
		}
		released := commit(t, w, runID, lockReleased(created.CorrelationID, tokenOf(t, held)))
		if data := decode[worlds.DataLockReleased](t, released.Data); !*data.Released {
			t.Fatalf("release = %s", released.Data)
		}
	}
}

func TestLockCreatedWaitsWithRetryAt(t *testing.T) {
	w := NewManual(nil)
	defer w.Close()
	runID := newCallRun(t, w)
	commit(t, w, runID, lockCreated("db", 1, time.Hour))
	before := time.Now()
	waiting := commit(t, w, runID, lockCreated("db", 1, time.Hour))
	if waiting.EventType != worlds.EventTypeLockCreated {
		t.Fatalf("committed %s, want lock_created", waiting.EventType)
	}
	data := decode[worlds.DataLockCreated](t, waiting.Data)
	if data.RetryAt == nil || !data.RetryAt.After(before) {
		t.Fatalf("retryAt = %v", data.RetryAt)
	}
	// Kept, so the creating message arms the call's backstop.
	if data.CreatorMessageID != "msg_1" {
		t.Fatalf("creatorMessageId = %q", data.CreatorMessageID)
	}
}

func TestLockReleasedHandsTheSlotToTheWaitersInOrder(t *testing.T) {
	w := NewManual(nil)
	defer w.Close()
	a, b, c := newCallRun(t, w), newCallRun(t, w), newCallRun(t, w)
	heldCall := lockCreated("db", 1, time.Hour)
	held := commit(t, w, a, heldCall)
	first := commit(t, w, b, lockCreated("db", 1, time.Hour))
	second := commit(t, w, c, lockCreated("db", 1, time.Hour))
	if first.EventType != worlds.EventTypeLockCreated || second.EventType != worlds.EventTypeLockCreated {
		t.Fatalf("waiters committed %s and %s", first.EventType, second.EventType)
	}

	released := commit(t, w, a, lockReleased(heldCall.CorrelationID, tokenOf(t, held)))
	if string(released.Data) != `{"fencingToken":1,"leaseExpired":false,"released":true}` {
		t.Fatalf("lock_released = %s", released.Data)
	}
	// The first waiter, not the second, with where to wake it.
	want := []worlds.LockHandoff{{RunID: b, CorrelationID: correlationOf(t, w, b, first), FencingToken: 2, DeploymentID: "dpl_lock", WorkflowName: "lockWorkflow"}}
	if !reflect.DeepEqual(released.LockHandoffs, want) {
		t.Fatalf("handoffs = %+v, want %+v", released.LockHandoffs, want)
	}

	claimed := commit(t, w, b, lockAcquired(t, w, b, first))
	data := decode[worlds.DataLockAcquired](t, claimed.Data)
	if claimed.EventType != worlds.EventTypeLockAcquired || *data.CreatedSlot != slotOf(t, first) || *data.Key != "db" || *data.FencingToken != 2 {
		t.Fatalf("claim committed %s %s", claimed.EventType, claimed.Data)
	}
	next := commit(t, w, b, lockReleased(correlationOf(t, w, b, first), 2))
	if len(next.LockHandoffs) != 1 || next.LockHandoffs[0].RunID != c || next.LockHandoffs[0].FencingToken != 3 {
		t.Fatalf("handoffs = %+v", next.LockHandoffs)
	}
	if token := tokenOf(t, commit(t, w, c, lockAcquired(t, w, c, second))); token != 3 {
		t.Fatalf("token = %d, want 3", token)
	}
}

func TestLockAcquiredWhileWaitingIsTooEarly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := NewManual(nil)
		defer w.Close()
		runID := newCallRun(t, w)
		commit(t, w, runID, lockCreated("db", 1, time.Hour))
		waiting := commit(t, w, runID, lockCreated("db", 1, time.Hour))

		_, err := write(w, runID, lockAcquired(t, w, runID, waiting))
		early, ok := errors.AsType[*worlds.TooEarlyError](err)
		if !ok {
			t.Fatalf("claim = %v, want a *TooEarlyError", err)
		}
		if early.RetryAt == nil || !early.RetryAt.After(time.Now()) {
			t.Fatalf("retryAt = %v", early.RetryAt)
		}
		if want := max(time.Second, ceilSeconds(early.RetryAt.Sub(time.Now()))); early.RetryAfter != want {
			t.Fatalf("retryAfter = %s, want %s", early.RetryAfter, want)
		}
		// The waiting call is named the tick that serves its key.
		if early.LockTick == nil || !worlds.IsLockTickID(early.LockTick.ID) {
			t.Fatalf("lock tick = %+v", early.LockTick)
		}
		// Nothing was committed: the call is still the lock_created.
		if events := w.events[runID]; events[len(events)-1].EventID != waiting.EventID {
			t.Fatalf("log ends with %s", events[len(events)-1].EventType)
		}
	})
}

func TestLockAcquiredRefusesACallItDoesNotName(t *testing.T) {
	w := NewManual(nil)
	defer w.Close()
	runID := newCallRun(t, w)
	commit(t, w, runID, lockCreated("db", 1, time.Hour))
	waiting := commit(t, w, runID, lockCreated("db", 1, time.Hour))
	other := commit(t, w, runID, lockCreated("db", 1, time.Hour))
	claim := lockAcquired(t, w, runID, waiting)

	for _, slot := range []uint64{1, slotOf(t, other), 999} {
		_, err := write(w, runID, withData(t, claim, map[string]any{"createdSlot": slot}))
		expectLockRefused(t, err, worlds.LockAcquiredWithoutCreated)
	}
	// A call the run never created.
	unknown := claim
	unknown.CorrelationID = "lock_unknown"
	_, err := write(w, runID, unknown)
	expectLockRefused(t, err, worlds.LockCallUnknown)
	// Asked for with another key than it was created with.
	_, err = write(w, runID, withData(t, claim, map[string]any{"createdSlot": slotOf(t, waiting), "key": "other"}))
	expectLockRefused(t, err, worlds.LockRequestMismatch)
}

func TestLockAcquiredRefusesACallAlreadyAcquired(t *testing.T) {
	w := NewManual(nil)
	defer w.Close()
	a, b := newCallRun(t, w), newCallRun(t, w)
	heldCall := lockCreated("db", 1, time.Hour)
	held := commit(t, w, a, heldCall)
	waiting := commit(t, w, b, lockCreated("db", 1, time.Hour))
	commit(t, w, a, lockReleased(heldCall.CorrelationID, tokenOf(t, held)))
	commit(t, w, b, lockAcquired(t, w, b, waiting))
	_, err := write(w, b, lockAcquired(t, w, b, waiting))
	expectRefusal(t, err, worlds.ErrEntityConflict, "already acquired")
}

func TestLockReleasedByToken(t *testing.T) {
	w := NewManual(nil)
	defer w.Close()
	runID := newCallRun(t, w)
	call := lockCreated("db", 1, time.Hour)
	held := commit(t, w, runID, call)
	release := lockReleased(call.CorrelationID, tokenOf(t, held))

	_, err := write(w, runID, lockReleased(call.CorrelationID, tokenOf(t, held)+1))
	expectLockRefused(t, err, worlds.LockNotHeld)
	want := `{"fencingToken":1,"leaseExpired":false,"released":true}`
	if released := commit(t, w, runID, release); string(released.Data) != want {
		t.Fatalf("release = %s", released.Data)
	}
	// Its retry converges on the same answer and frees nothing more.
	if released := commit(t, w, runID, release); string(released.Data) != want {
		t.Fatalf("retried release = %s", released.Data)
	}
	_, err = write(w, runID, lockReleased("lock_unknown", 1))
	expectLockRefused(t, err, worlds.LockCallUnknown)
	// The key is free again.
	if again := commit(t, w, runID, lockCreated("db", 1, time.Hour)); again.EventType != worlds.EventTypeLockAcquired {
		t.Fatalf("committed %s, want lock_acquired", again.EventType)
	}
}

func TestLockReleasedAfterTheLeaseRanOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := NewManual(nil)
		defer w.Close()
		runID := newCallRun(t, w)
		call := lockCreated("db", 1, time.Minute)
		held := commit(t, w, runID, call)
		time.Sleep(time.Minute)
		released := commit(t, w, runID, lockReleased(call.CorrelationID, tokenOf(t, held)))
		if string(released.Data) != `{"fencingToken":1,"leaseExpired":true,"released":false}` {
			t.Fatalf("release = %s", released.Data)
		}
	})
}

func TestLockReleasedLongAfterAnotherWriteExpiredTheLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := NewManual(nil)
		defer w.Close()
		a, b := newCallRun(t, w), newCallRun(t, w)
		call := lockCreated("db", 1, time.Minute)
		held := commit(t, w, a, call)
		// Another run's write, past the lease, closes it and takes the slot.
		time.Sleep(time.Minute)
		if taken := commit(t, w, b, lockCreated("db", 1, time.Hour)); taken.EventType != worlds.EventTypeLockAcquired {
			t.Fatalf("committed %s, want lock_acquired", taken.EventType)
		}
		if _, open := w.lockStates["db"].Entries.Get(worlds.LockEntryID(a, call.CorrelationID)); open {
			t.Fatal("the expired call is still open")
		}
		// Weeks later, the run releases: what the World kept with its run
		// answers.
		time.Sleep(30 * 24 * time.Hour)
		released := commit(t, w, a, lockReleased(call.CorrelationID, tokenOf(t, held)))
		if string(released.Data) != `{"fencingToken":1,"leaseExpired":true,"released":false}` {
			t.Fatalf("release = %s", released.Data)
		}
	})
}

func TestLockKeyStateKeepsOnlyItsOpenCalls(t *testing.T) {
	w := NewManual(nil)
	defer w.Close()
	for range 50 {
		runID := newCallRun(t, w)
		call := lockCreated("busy", 1, time.Hour)
		held := commit(t, w, runID, call)
		commit(t, w, runID, lockReleased(call.CorrelationID, tokenOf(t, held)))
	}
	state := w.lockStates["busy"]
	if len(state.Entries) != 0 || state.LastToken != 50 {
		t.Fatalf("state = %+v, want no entries and token 50", state)
	}
}

func TestLockCreatedRecordsTheCallWithItsRun(t *testing.T) {
	w := NewManual(nil)
	defer w.Close()
	runID := newCallRun(t, w)
	call := lockCreated("db", 1, time.Hour)
	commit(t, w, runID, call)
	recorded := w.lockCalls[runID][call.CorrelationID]
	if recorded == nil || recorded.call != (worlds.LockCall{Key: "db", Concurrency: 1, LeaseTTL: time.Hour}) {
		t.Fatalf("recorded = %+v", recorded)
	}
}

func TestLockCreatedTwiceTakesNoSecondSlot(t *testing.T) {
	w := NewManual(nil)
	defer w.Close()
	runID := newCallRun(t, w)
	call := lockCreated("db", 2, time.Hour)
	commit(t, w, runID, call)
	_, err := write(w, runID, call)
	expectRefusal(t, err, worlds.ErrEntityConflict, "already exists")
	// The key's second slot is still free.
	if second := commit(t, w, runID, lockCreated("db", 2, time.Hour)); second.EventType != worlds.EventTypeLockAcquired {
		t.Fatalf("committed %s, want lock_acquired", second.EventType)
	}
}

func TestLockCreatedFailsWhenTheWaitlistIsFull(t *testing.T) {
	w := NewManual(nil)
	defer w.Close()
	runID := newCallRun(t, w)
	heldCall := lockCreated("full", 1, time.Hour)
	commit(t, w, runID, heldCall)
	// The waitlist filled to its cap by other runs: a small cap, so the
	// decision only compares the two.
	w.maxLockWaiters = 50
	state := w.lockStates["full"]
	for index := range w.maxLockWaiters {
		state.LastSeq++
		state.Entries = append(state.Entries, worlds.LockEntry{RunID: worlds.RunID(fmt.Sprintf("wrun_waiter%d", index)), CorrelationID: "lock_w", Status: worlds.LockEntryQueued, Concurrency: 1, LeaseTTL: time.Hour, Seq: state.LastSeq})
	}
	w.lockStates["full"] = state

	failedCall := lockCreated("full", 1, time.Hour)
	failed := commit(t, w, runID, failedCall)
	data := decode[worlds.DataLockFailed](t, failed.Data)
	if failed.EventType != worlds.EventTypeLockFailed || *data.Key != "full" || data.Reason != "waitlist_full" {
		t.Fatalf("committed %s %s", failed.EventType, failed.Data)
	}
	// It took no place in the queue; when its run ends, it is closed anyway,
	// so nothing it asked for later takes a slot.
	complete(t, w, runID)
	if closed := w.lockCalls[runID][failedCall.CorrelationID].closed; closed == nil || closed.Reason != worlds.LockClosedReclaimed {
		t.Fatalf("failed call closed = %+v", closed)
	}
	if closed := w.lockCalls[runID][heldCall.CorrelationID].closed; closed == nil || closed.Reason != worlds.LockClosedReclaimed || closed.FencingToken != 1 {
		t.Fatalf("held call closed = %+v", closed)
	}
	for _, correlationID := range []string{failedCall.CorrelationID, heldCall.CorrelationID} {
		if _, open := w.lockStates["full"].Entries.Get(worlds.LockEntryID(runID, correlationID)); open {
			t.Fatalf("call %s is still open", correlationID)
		}
	}
}

func TestLockAcquiredFailsForACallWhoseEntryEnded(t *testing.T) {
	w := NewManual(nil)
	defer w.Close()
	runID := newCallRun(t, w)
	commit(t, w, runID, lockCreated("db", 1, time.Hour))
	waiting := commit(t, w, runID, lockCreated("db", 1, time.Hour))
	correlationID := correlationOf(t, w, runID, waiting)
	// Its call withdrawn behind its back: its entry leaves the key's state
	// and its run keeps how it ended.
	state := w.lockStates["db"]
	state.Entries = state.Entries[:1]
	w.lockStates["db"] = state
	w.lockCalls[runID][correlationID].closed = &worlds.LockClosedCall{RunID: runID, CorrelationID: correlationID, Reason: worlds.LockClosedWithdrawn, ClosedAt: time.Now()}

	failed := commit(t, w, runID, lockAcquired(t, w, runID, waiting))
	fields := decode[map[string]any](t, failed.Data)
	if failed.EventType != worlds.EventTypeLockFailed || fields["createdSlot"] != float64(slotOf(t, waiting)) || fields["key"] != "db" || fields["reason"] != "withdrawn" {
		t.Fatalf("committed %s %s", failed.EventType, failed.Data)
	}
}

func TestLockCallsAreReclaimedWhenTheirRunEnds(t *testing.T) {
	w := NewManual(nil)
	defer w.Close()
	a, b := newCallRun(t, w), newCallRun(t, w)
	heldCall := lockCreated("db", 1, time.Hour)
	commit(t, w, a, heldCall)
	// Run a also waits on another key behind b: its place is dropped too.
	commit(t, w, b, lockCreated("other", 1, time.Hour))
	queuedOnOther := commit(t, w, a, lockCreated("other", 1, time.Hour))
	waiting := commit(t, w, b, lockCreated("db", 1, time.Hour))

	ended := complete(t, w, a)
	want := []worlds.LockHandoff{{RunID: b, CorrelationID: correlationOf(t, w, b, waiting), FencingToken: 2, DeploymentID: "dpl_lock", WorkflowName: "lockWorkflow"}}
	if !reflect.DeepEqual(ended.LockHandoffs, want) {
		t.Fatalf("handoffs = %+v, want %+v", ended.LockHandoffs, want)
	}
	for _, correlationID := range []string{heldCall.CorrelationID, correlationOf(t, w, a, queuedOnOther)} {
		if closed := w.lockCalls[a][correlationID].closed; closed == nil || closed.Reason != worlds.LockClosedReclaimed {
			t.Fatalf("call %s closed = %+v", correlationID, closed)
		}
	}
	if token := tokenOf(t, commit(t, w, b, lockAcquired(t, w, b, waiting))); token != 2 {
		t.Fatalf("token = %d, want 2", token)
	}
	// The ended run's late writes take nothing.
	_, err := write(w, a, lockAcquired(t, w, a, queuedOnOther))
	expectRefusal(t, err, worlds.ErrEntityConflict, "terminal state")
	_, err = write(w, a, lockCreated("db", 1, time.Hour))
	expectRefusal(t, err, worlds.ErrEntityConflict, "terminal state")
}

func TestLockCallsAreReclaimedWhenTheRunIsCancelledOutOfBand(t *testing.T) {
	w := NewManual(nil)
	defer w.Close()
	a, b := newCallRun(t, w), newCallRun(t, w)
	commit(t, w, a, lockCreated("db", 1, time.Hour))
	waiting := commit(t, w, b, lockCreated("db", 1, time.Hour))
	cancelled, err := w.EventsCreate(context.Background(), worlds.EventsCreateInput{RunID: a, Event: worlds.EventsCreateEvent{EventType: worlds.EventTypeRunCancelled}})
	if err != nil {
		t.Fatal(err)
	}
	if len(cancelled.LockHandoffs) != 1 || cancelled.LockHandoffs[0].RunID != b || cancelled.LockHandoffs[0].CorrelationID != correlationOf(t, w, b, waiting) {
		t.Fatalf("handoffs = %+v", cancelled.LockHandoffs)
	}
}

func TestLockEventsTheWorldMayNotDecide(t *testing.T) {
	w := NewManual(nil)
	defer w.Close()
	older := newCallRun(t, w)
	w.mu.Lock()
	run := w.runs[older]
	run.SpecVersion = worlds.SpecVersionRateLimits
	w.runs[older] = run
	w.mu.Unlock()
	_, err := write(w, older, lockCreated("db", 1, time.Hour))
	expectRefusal(t, err, worlds.ErrEventInvalid, "spec version 11")

	runID := newCallRun(t, w)
	_, err = w.EventsCreate(context.Background(), worlds.EventsCreateInput{RunID: runID, Event: lockCreated("db", 1, time.Hour)})
	expectRefusal(t, err, worlds.ErrEventInvalid, "in band")
	_, err = write(w, runID, worlds.EventsCreateEvent{EventType: worlds.EventTypeLockFailed, CorrelationID: "lock_x", Data: []byte(`{"reason":"waitlist_full"}`)})
	expectRefusal(t, err, worlds.ErrEventInvalid, "only by the world")
	for _, bad := range []map[string]any{{"key": ""}, {"concurrency": 0}, {"leaseTtlMs": 1000}} {
		_, err := write(w, runID, withData(t, lockCreated("db", 1, time.Hour), bad))
		expectRefusal(t, err, worlds.ErrLockCallInvalid, "lock")
	}
	// None of those took a slot.
	if held := commit(t, w, runID, lockCreated("db", 1, time.Hour)); held.EventType != worlds.EventTypeLockAcquired {
		t.Fatalf("committed %s, want lock_acquired", held.EventType)
	}
}

func TestLockCreatedRefusesAReservedKeyUnlessAllowed(t *testing.T) {
	w := NewManual(nil)
	defer w.Close()
	runID := newCallRun(t, w)
	_, err := write(w, runID, lockCreated("$sdk.internal", 1, time.Hour))
	expectRefusal(t, err, worlds.ErrLockCallInvalid, `reserved prefix "$"`)
	// The refused call took no slot and recorded nothing.
	if len(w.lockStates["$sdk.internal"].Entries) != 0 {
		t.Fatalf("state = %+v", w.lockStates["$sdk.internal"])
	}
	allowed := commit(t, w, runID, withData(t, lockCreated("$sdk.internal", 1, time.Hour), map[string]any{"allowReservedKey": true}))
	if allowed.EventType != worlds.EventTypeLockAcquired || strings.Contains(string(allowed.Data), "allowReservedKey") {
		t.Fatalf("committed %s %s", allowed.EventType, allowed.Data)
	}
	// Only a leading $ is reserved.
	if held := commit(t, w, runID, lockCreated("a$b", 1, time.Hour)); held.EventType != worlds.EventTypeLockAcquired {
		t.Fatalf("committed %s, want lock_acquired", held.EventType)
	}
}

func TestLockKeysAreIndependent(t *testing.T) {
	w := NewManual(nil)
	defer w.Close()
	runID := newCallRun(t, w)
	if held := commit(t, w, runID, lockCreated("db", 1, time.Hour)); held.EventType != worlds.EventTypeLockAcquired {
		t.Fatalf("committed %s", held.EventType)
	}
	other := commit(t, w, runID, lockCreated("cache", 1, time.Hour))
	// Each key counts its own tokens.
	if tokenOf(t, other) != 1 {
		t.Fatalf("token = %d, want 1", tokenOf(t, other))
	}
	if waiting := commit(t, w, runID, lockCreated("db", 1, time.Hour)); waiting.EventType != worlds.EventTypeLockCreated {
		t.Fatalf("committed %s, want lock_created", waiting.EventType)
	}
}

func TestLockWritesNameTheTickOfTheirKey(t *testing.T) {
	w := NewManual(nil)
	defer w.Close()
	a, b := newCallRun(t, w), newCallRun(t, w)
	call := lockCreated("db", 1, time.Hour)
	held, err := write(w, a, call)
	if err != nil || held.LockTick != nil {
		t.Fatalf("a call held at once = %+v, %v, want no tick", held, err)
	}
	waiting, err := write(w, b, lockCreated("db", 1, time.Hour))
	if err != nil || waiting.LockTick == nil || !worlds.IsLockTickID(waiting.LockTick.ID) || waiting.LockTick.At.Before(time.Now().Add(-time.Second)) {
		t.Fatalf("a waiting call = %+v, %v, want a tick", waiting, err)
	}
	// Any lock answer names it while the deployment has calls waiting.
	released, err := write(w, a, lockReleased(call.CorrelationID, tokenOf(t, held)))
	if err != nil || len(released.LockHandoffs) != 1 || released.LockTick != nil {
		t.Fatalf("release = %+v, %v, want a handoff and no tick", released, err)
	}
}

// newCallRun creates a running run that may make rate limit and lock calls.
func newCallRun(t *testing.T, w *World) worlds.RunID {
	t.Helper()
	runID := worlds.NewRunID()
	if _, err := w.EventsCreateRun(context.Background(), worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "lockWorkflow", DeploymentID: "dpl_lock", Input: []byte(`[]`)}); err != nil {
		t.Fatal(err)
	}
	commit(t, w, runID, worlds.EventsCreateEvent{EventType: worlds.EventTypeRunStarted})
	return runID
}

// write appends event to the run in band, at the run's current count.
func write(w *World, runID worlds.RunID, event worlds.EventsCreateEvent) (worlds.EventResult, error) {
	page, err := w.EventsList(context.Background(), worlds.EventsListInput{RunID: runID})
	if err != nil {
		return worlds.EventResult{}, err
	}
	count := page.Snapshot.InBandCount
	return w.EventsCreate(context.Background(), worlds.EventsCreateInput{RunID: runID, Event: event, Options: worlds.EventsCreateOptions{InBandCount: &count}})
}

// commit writes event in band and fails the test unless it commits.
func commit(t *testing.T, w *World, runID worlds.RunID, event worlds.EventsCreateEvent) worlds.EventResult {
	t.Helper()
	result, err := write(w, runID, event)
	if err != nil {
		t.Fatalf("%s %s: %v", event.EventType, event.CorrelationID, err)
	}
	return result
}

// complete completes the run in band.
func complete(t *testing.T, w *World, runID worlds.RunID) worlds.EventResult {
	t.Helper()
	return commit(t, w, runID, worlds.EventsCreateEvent{EventType: worlds.EventTypeRunCompleted, Data: []byte(`{"output":null}`)})
}

// calls numbers the calls the tests make.
var calls atomic.Int64

// nextCall returns a new call's correlation ID with prefix.
func nextCall(prefix string) string {
	return fmt.Sprintf("%s_%026d", prefix, calls.Add(1))
}

// lockCreated returns a new lock call's lock_created request.
func lockCreated(key string, concurrency uint64, lease time.Duration) worlds.EventsCreateEvent {
	data, _ := json.Marshal(worlds.DataLockCreated{Key: key, Concurrency: concurrency, LeaseTTLMs: uint64(lease.Milliseconds()), CreatorMessageID: "msg_1", LockTicks: true})
	return worlds.EventsCreateEvent{EventType: worlds.EventTypeLockCreated, CorrelationID: nextCall("lock"), Data: data, SpecVersion: worlds.SpecVersionLocks}
}

// lockAcquired returns the lock_acquired a waiting call writes once woken.
func lockAcquired(t *testing.T, w *World, runID worlds.RunID, waiting worlds.EventResult) worlds.EventsCreateEvent {
	t.Helper()
	slot := slotOf(t, waiting)
	data, _ := json.Marshal(worlds.DataLockAcquired{CreatedSlot: &slot, LockTicks: true})
	return worlds.EventsCreateEvent{EventType: worlds.EventTypeLockAcquired, CorrelationID: correlationOf(t, w, runID, waiting), Data: data, SpecVersion: worlds.SpecVersionLocks}
}

// lockReleased returns a lock call's lock_released of token.
func lockReleased(correlationID string, token uint64) worlds.EventsCreateEvent {
	data, _ := json.Marshal(worlds.DataLockReleased{FencingToken: token})
	return worlds.EventsCreateEvent{EventType: worlds.EventTypeLockReleased, CorrelationID: correlationID, Data: data, SpecVersion: worlds.SpecVersionLocks}
}

// withData returns event with fields set in its Data.
func withData(t *testing.T, event worlds.EventsCreateEvent, fields map[string]any) worlds.EventsCreateEvent {
	t.Helper()
	merged := decode[map[string]any](t, event.Data)
	if event.EventType == worlds.EventTypeLockAcquired || event.EventType == worlds.EventTypeRateAcquired {
		merged = map[string]any{}
	}
	for key, value := range fields {
		merged[key] = value
	}
	data, err := json.Marshal(merged)
	if err != nil {
		t.Fatal(err)
	}
	event.Data = data
	return event
}

// slotOf returns the slot of a committed event.
func slotOf(t *testing.T, result worlds.EventResult) uint64 {
	t.Helper()
	slot, err := worlds.EventSlot(result.EventID)
	if err != nil {
		t.Fatal(err)
	}
	return slot
}

// correlationOf returns the correlation ID of a committed event.
func correlationOf(t *testing.T, w *World, runID worlds.RunID, result worlds.EventResult) string {
	t.Helper()
	event, err := w.EventsGet(context.Background(), worlds.EventsGetInput{RunID: runID, EventID: result.EventID})
	if err != nil {
		t.Fatal(err)
	}
	return event.CorrelationID
}

// tokenOf returns the fencing token of a committed lock_acquired.
func tokenOf(t *testing.T, result worlds.EventResult) uint64 {
	t.Helper()
	if result.EventType != worlds.EventTypeLockAcquired {
		t.Fatalf("committed %s, want lock_acquired", result.EventType)
	}
	return *decode[worlds.DataLockAcquired](t, result.Data).FencingToken
}

// decode returns data decoded as T.
func decode[T any](t *testing.T, data []byte) T {
	t.Helper()
	var value T
	if err := json.Unmarshal(data, &value); err != nil {
		t.Fatalf("decode %s: %v", data, err)
	}
	return value
}

// expectRefusal fails the test unless err matches target and its message
// holds message.
func expectRefusal(t *testing.T, err, target error, message string) {
	t.Helper()
	if !errors.Is(err, target) || !strings.Contains(err.Error(), message) {
		t.Fatalf("err = %v, want %v with %q", err, target, message)
	}
}

// expectLockRefused fails the test unless err is a *worlds.LockRefusedError
// with code, matching worlds.ErrEventInvalid.
func expectLockRefused(t *testing.T, err error, code string) {
	t.Helper()
	refused, ok := errors.AsType[*worlds.LockRefusedError](err)
	if !ok || refused.Code != code || !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("err = %v, want a lock refusal %s", err, code)
	}
}
