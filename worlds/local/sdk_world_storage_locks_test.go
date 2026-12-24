package localworld

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// SDK: packages/world-local/src/storage/locks.test.ts > locks on the Local World > keeps each tag (project and environment) to its own keys
func TestSDKLockKeysAreKeptToTheirTag(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	tenantA := storageWorld(t, Config{Dir: dir, Tag: "tenant-a"})
	tenantB := storageWorld(t, Config{Dir: dir, Tag: "tenant-b"})
	untagged := storageWorld(t, Config{Dir: dir})
	a := startedRun(t, tenantA)
	for world, runID := range map[*World]worlds.RunID{tenantA: a, tenantB: startedRun(t, tenantB), untagged: startedRun(t, untagged)} {
		held, err := writeInBand(t, world, runID, lockCreated(t, "lock_a", "db", time.Hour))
		if err != nil || held.EventType != worlds.EventTypeLockAcquired {
			t.Fatalf("tag %q = %+v err=%v, want lock_acquired", world.tag, held, err)
		}
	}
	if waiting, err := writeInBand(t, tenantA, a, lockCreated(t, "lock_b", "db", time.Hour)); err != nil || waiting.EventType != worlds.EventTypeLockCreated {
		t.Fatalf("second call of tenant-a = %+v err=%v, want lock_created", waiting, err)
	}
	for _, tag := range []string{"tenant-a", "tenant-b", ""} {
		var state worlds.LockKeyState
		if err := untagged.read(context.Background(), func(s *store) error {
			var err error
			state, err = s.getLockState("db", tag)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if state.LastToken != 1 {
			t.Errorf("tag %q has token %d, want 1", tag, state.LastToken)
		}
	}
}

// Ported from world-local's locks.test.ts: a lock_created asks its key for
// a slot in the write and commits the decision in its place, a
// lock_acquired claims a slot handed to a waiting call, a lock_released
// gives one back, and a run that ends gives back every call it made.

// SDK: packages/world-local/src/storage/locks.test.ts > locks on the Local World > commits lock_acquired in place of a call that holds a slot at once
func TestSDKLockCreatedHoldsAFreeKeyAtOnce(t *testing.T) {
	w := callWorld(t)
	runID := newCallRun(t, w)
	held := commitCall(t, w, runID, newLockCall("db", 1, time.Hour))
	if held.EventType != worlds.EventTypeLockAcquired {
		t.Fatalf("committed %s, want lock_acquired", held.EventType)
	}
	data := decode[worlds.DataLockAcquired](t, held.EventType, held.Data)
	if *data.Key != "db" || *data.Concurrency != 1 || *data.LeaseTTLMs != uint64(time.Hour.Milliseconds()) || *data.FencingToken != 1 {
		t.Fatalf("lock_acquired = %+v", data)
	}
	if !data.LeaseExpiresAt.Equal(data.HeldAt.Add(time.Hour)) {
		t.Fatalf("lease expires at %s, held at %s", data.LeaseExpiresAt, data.HeldAt)
	}
	// The request's creatorMessageId is not part of a held call.
	if fields := decode[map[string]any](t, held.EventType, held.Data); fields["creatorMessageId"] != nil {
		t.Fatalf("lock_acquired keeps creatorMessageId: %s", held.Data)
	}
}

// SDK: packages/world-local/src/storage/locks.test.ts > locks on the Local World > sets no maximum concurrency of its own
func TestSDKLockCreatedSetsNoMaximumConcurrency(t *testing.T) {
	w := callWorld(t)
	runID := newCallRun(t, w)
	for _, concurrency := range []uint64{257, 1 << 31, 1<<53 - 1} {
		key := fmt.Sprintf("big:%d", concurrency)
		created := newLockCall(key, concurrency, time.Hour)
		held := commitCall(t, w, runID, created)
		if held.EventType != worlds.EventTypeLockAcquired {
			t.Fatalf("concurrency %d committed %s", concurrency, held.EventType)
		}
		released := commitCall(t, w, runID, lockReleased(created.CorrelationID, tokenOf(t, held)))
		if data := decode[worlds.DataLockReleased](t, released.EventType, released.Data); !*data.Released {
			t.Fatalf("release = %s", released.Data)
		}
	}
}

// SDK: packages/world-local/src/storage/locks.test.ts > locks on the Local World > commits lock_created with retryAt for a call that has to wait
func TestSDKLockCreatedWaitsWithRetryAt(t *testing.T) {
	w := callWorld(t)
	runID := newCallRun(t, w)
	commitCall(t, w, runID, newLockCall("db", 1, time.Hour))
	before := time.Now()
	waiting := commitCall(t, w, runID, newLockCall("db", 1, time.Hour))
	if waiting.EventType != worlds.EventTypeLockCreated {
		t.Fatalf("committed %s, want lock_created", waiting.EventType)
	}
	data := decode[worlds.DataLockCreated](t, waiting.EventType, waiting.Data)
	if data.RetryAt == nil || !data.RetryAt.After(before) {
		t.Fatalf("retryAt = %v", data.RetryAt)
	}
	// Kept, so the creating message arms the call's backstop.
	if data.CreatorMessageID != "msg_1" {
		t.Fatalf("creatorMessageId = %q", data.CreatorMessageID)
	}
}

// SDK: packages/world-local/src/storage/locks.test.ts > locks on the Local World > hands a released slot to the waiters in order, and returns the handoffs
func TestSDKLockReleasedHandsTheSlotToTheWaitersInOrder(t *testing.T) {
	w := callWorld(t)
	a, b, c := newCallRun(t, w), newCallRun(t, w), newCallRun(t, w)
	heldCall := newLockCall("db", 1, time.Hour)
	held := commitCall(t, w, a, heldCall)
	first := commitCall(t, w, b, newLockCall("db", 1, time.Hour))
	second := commitCall(t, w, c, newLockCall("db", 1, time.Hour))
	if first.EventType != worlds.EventTypeLockCreated || second.EventType != worlds.EventTypeLockCreated {
		t.Fatalf("waiters committed %s and %s", first.EventType, second.EventType)
	}

	released := commitCall(t, w, a, lockReleased(heldCall.CorrelationID, tokenOf(t, held)))
	if jsonView(t, released.EventType, released.Data) != `{"fencingToken":1,"leaseExpired":false,"released":true}` {
		t.Fatalf("lock_released = %s", released.Data)
	}
	// The first waiter, not the second, with where to wake it.
	want := []worlds.LockHandoff{{RunID: b, CorrelationID: correlationOf(t, w, b, first), FencingToken: 2, DeploymentID: "dpl_lock", WorkflowName: "lockWorkflow"}}
	if !reflect.DeepEqual(released.LockHandoffs, want) {
		t.Fatalf("handoffs = %+v, want %+v", released.LockHandoffs, want)
	}

	claimed := commitCall(t, w, b, lockAcquired(t, w, b, first))
	data := decode[worlds.DataLockAcquired](t, claimed.EventType, claimed.Data)
	if claimed.EventType != worlds.EventTypeLockAcquired || *data.CreatedSlot != slotOf(t, first) || *data.Key != "db" || *data.FencingToken != 2 {
		t.Fatalf("claim committed %s %s", claimed.EventType, claimed.Data)
	}
	next := commitCall(t, w, b, lockReleased(correlationOf(t, w, b, first), 2))
	if len(next.LockHandoffs) != 1 || next.LockHandoffs[0].RunID != c || next.LockHandoffs[0].FencingToken != 3 {
		t.Fatalf("handoffs = %+v", next.LockHandoffs)
	}
	if token := tokenOf(t, commitCall(t, w, c, lockAcquired(t, w, c, second))); token != 3 {
		t.Fatalf("token = %d, want 3", token)
	}
}

// SDK: packages/world-local/src/storage/locks.test.ts > locks on the Local World > refuses a lock_acquired with TooEarlyError while the call still waits
func TestSDKLockAcquiredWhileWaitingIsTooEarly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		commitCall(t, w, runID, newLockCall("db", 1, time.Hour))
		waiting := commitCall(t, w, runID, newLockCall("db", 1, time.Hour))

		_, err := writeCall(w, runID, lockAcquired(t, w, runID, waiting))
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
		if last := lastEvent(t, w, runID); last.EventID != waiting.EventID {
			t.Fatalf("log ends with %s", last.EventType)
		}
	})
}

// SDK: packages/world-local/src/storage/locks.test.ts > locks on the Local World > refuses a lock_acquired whose createdSlot is not its own lock_created
func TestSDKLockAcquiredRefusesACallItDoesNotName(t *testing.T) {
	w := callWorld(t)
	runID := newCallRun(t, w)
	commitCall(t, w, runID, newLockCall("db", 1, time.Hour))
	waiting := commitCall(t, w, runID, newLockCall("db", 1, time.Hour))
	other := commitCall(t, w, runID, newLockCall("db", 1, time.Hour))
	claim := lockAcquired(t, w, runID, waiting)

	for _, slot := range []uint64{1, slotOf(t, other), 999} {
		_, err := writeCall(w, runID, withCallData(t, claim, map[string]any{"createdSlot": slot}))
		expectLockRefused(t, err, worlds.LockAcquiredWithoutCreated)
	}
	// A call the run never created.
	unknown := claim
	unknown.CorrelationID = "lock_unknown"
	_, err := writeCall(w, runID, unknown)
	expectLockRefused(t, err, worlds.LockCallUnknown)
	// Asked for with another key than it was created with.
	_, err = writeCall(w, runID, withCallData(t, claim, map[string]any{"createdSlot": slotOf(t, waiting), "key": "other"}))
	expectLockRefused(t, err, worlds.LockRequestMismatch)
}

// SDK: packages/world-local/src/storage/locks.test.ts > locks on the Local World > refuses a lock_acquired for a call already acquired
func TestSDKLockAcquiredRefusesACallAlreadyAcquired(t *testing.T) {
	w := callWorld(t)
	a, b := newCallRun(t, w), newCallRun(t, w)
	heldCall := newLockCall("db", 1, time.Hour)
	held := commitCall(t, w, a, heldCall)
	waiting := commitCall(t, w, b, newLockCall("db", 1, time.Hour))
	commitCall(t, w, a, lockReleased(heldCall.CorrelationID, tokenOf(t, held)))
	commitCall(t, w, b, lockAcquired(t, w, b, waiting))
	_, err := writeCall(w, b, lockAcquired(t, w, b, waiting))
	expectRefusal(t, err, worlds.ErrEntityConflict, "already acquired")
}

// SDK: packages/world-local/src/storage/locks.test.ts > locks on the Local World > releases by token, accepts a retried release, and refuses a wrong token
func TestSDKLockReleasedByToken(t *testing.T) {
	w := callWorld(t)
	runID := newCallRun(t, w)
	call := newLockCall("db", 1, time.Hour)
	held := commitCall(t, w, runID, call)
	release := lockReleased(call.CorrelationID, tokenOf(t, held))

	_, err := writeCall(w, runID, lockReleased(call.CorrelationID, tokenOf(t, held)+1))
	expectLockRefused(t, err, worlds.LockNotHeld)
	want := `{"fencingToken":1,"leaseExpired":false,"released":true}`
	if released := commitCall(t, w, runID, release); jsonView(t, released.EventType, released.Data) != want {
		t.Fatalf("release = %s", released.Data)
	}
	// Its retry converges on the same answer and frees nothing more.
	if released := commitCall(t, w, runID, release); jsonView(t, released.EventType, released.Data) != want {
		t.Fatalf("retried release = %s", released.Data)
	}
	_, err = writeCall(w, runID, lockReleased("lock_unknown", 1))
	expectLockRefused(t, err, worlds.LockCallUnknown)
	// The key is free again.
	if again := commitCall(t, w, runID, newLockCall("db", 1, time.Hour)); again.EventType != worlds.EventTypeLockAcquired {
		t.Fatalf("committed %s, want lock_acquired", again.EventType)
	}
}

// SDK: packages/world-local/src/storage/locks.test.ts > locks on the Local World > reports a release after the lease ran out
func TestSDKLockReleasedAfterTheLeaseRanOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		call := newLockCall("db", 1, time.Minute)
		held := commitCall(t, w, runID, call)
		time.Sleep(time.Minute)
		released := commitCall(t, w, runID, lockReleased(call.CorrelationID, tokenOf(t, held)))
		if jsonView(t, released.EventType, released.Data) != `{"fencingToken":1,"leaseExpired":true,"released":false}` {
			t.Fatalf("release = %s", released.Data)
		}
	})
}

// SDK: packages/world-local/src/storage/locks.test.ts > locks on the Local World > answers a release long after another write expired the lease
func TestSDKLockReleasedLongAfterAnotherWriteExpiredTheLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		a, b := newCallRun(t, w), newCallRun(t, w)
		call := newLockCall("db", 1, time.Minute)
		held := commitCall(t, w, a, call)
		// Another run's write, past the lease, closes it and takes the slot.
		time.Sleep(time.Minute)
		if taken := commitCall(t, w, b, newLockCall("db", 1, time.Hour)); taken.EventType != worlds.EventTypeLockAcquired {
			t.Fatalf("committed %s, want lock_acquired", taken.EventType)
		}
		if _, open := lockStateOf(t, w, "db").Entries.Get(worlds.LockEntryID(a, call.CorrelationID)); open {
			t.Fatal("the expired call is still open")
		}
		// Weeks later, the run releases: what the World kept with its run
		// answers.
		time.Sleep(30 * 24 * time.Hour)
		released := commitCall(t, w, a, lockReleased(call.CorrelationID, tokenOf(t, held)))
		if jsonView(t, released.EventType, released.Data) != `{"fencingToken":1,"leaseExpired":true,"released":false}` {
			t.Fatalf("release = %s", released.Data)
		}
	})
}

// SDK: packages/world-local/src/storage/locks.test.ts > locks on the Local World > keeps a key state to its open calls, so a write costs the same however many calls came before
func TestSDKLockKeyStateKeepsOnlyItsOpenCalls(t *testing.T) {
	w := callWorld(t)
	for range 50 {
		runID := newCallRun(t, w)
		call := newLockCall("busy", 1, time.Hour)
		held := commitCall(t, w, runID, call)
		commitCall(t, w, runID, lockReleased(call.CorrelationID, tokenOf(t, held)))
	}
	state := lockStateOf(t, w, "busy")
	if len(state.Entries) != 0 || state.LastToken != 50 {
		t.Fatalf("state = %+v, want no entries and token 50", state)
	}
}

// SDK: packages/world-local/src/storage/locks.test.ts > locks on the Local World > records what each call asked for with its run
func TestSDKLockCreatedRecordsTheCallWithItsRun(t *testing.T) {
	w := callWorld(t)
	runID := newCallRun(t, w)
	call := newLockCall("db", 1, time.Hour)
	commitCall(t, w, runID, call)
	recorded := lockCallOf(t, w, runID, call.CorrelationID)
	if recorded == nil || recorded.call != (worlds.LockCall{Key: "db", Concurrency: 1, LeaseTTL: time.Hour}) {
		t.Fatalf("recorded = %+v", recorded)
	}
}

// SDK: packages/world-local/src/storage/locks.test.ts > locks on the Local World > refuses a second lock_created for a call, taking no second slot
func TestSDKLockCreatedTwiceTakesNoSecondSlot(t *testing.T) {
	w := callWorld(t)
	runID := newCallRun(t, w)
	call := newLockCall("db", 2, time.Hour)
	commitCall(t, w, runID, call)
	_, err := writeCall(w, runID, call)
	expectRefusal(t, err, worlds.ErrEntityConflict, "already exists")
	// The key's second slot is still free.
	if second := commitCall(t, w, runID, newLockCall("db", 2, time.Hour)); second.EventType != worlds.EventTypeLockAcquired {
		t.Fatalf("committed %s, want lock_acquired", second.EventType)
	}
}

// SDK: packages/world-local/src/storage/locks.test.ts > locks on the Local World > commits lock_failed in place of a call when the waitlist is full
func TestSDKLockCreatedFailsWhenTheWaitlistIsFull(t *testing.T) {
	if raceEnabled {
		t.Skip("fills the waitlist to its cap, which the race detector makes take a minute")
	}
	t.Parallel()
	w := callWorld(t)
	runID := newCallRun(t, w)
	heldCall := newLockCall("full", 1, time.Hour)
	commitCall(t, w, runID, heldCall)
	// The waitlist filled to its cap by other runs.
	state := lockStateOf(t, w, "full")
	for index := range maxLockWaiters {
		state.LastSeq++
		state.Entries = append(state.Entries, worlds.LockEntry{RunID: worlds.RunID(fmt.Sprintf("wrun_waiter%d", index)), CorrelationID: "lock_w", Status: worlds.LockEntryQueued, Concurrency: 1, LeaseTTL: time.Hour, Seq: state.LastSeq})
	}
	setLockState(t, w, "full", state)

	failedCall := newLockCall("full", 1, time.Hour)
	failed := commitCall(t, w, runID, failedCall)
	data := decode[worlds.DataLockFailed](t, failed.EventType, failed.Data)
	if failed.EventType != worlds.EventTypeLockFailed || *data.Key != "full" || data.Reason != "waitlist_full" {
		t.Fatalf("committed %s %s", failed.EventType, failed.Data)
	}
	// It took no place in the queue; when its run ends, it is closed anyway,
	// so nothing it asked for later takes a slot.
	complete(t, w, runID)
	if closed := lockCallOf(t, w, runID, failedCall.CorrelationID).closed; closed == nil || closed.Reason != worlds.LockClosedReclaimed {
		t.Fatalf("failed call closed = %+v", closed)
	}
	if closed := lockCallOf(t, w, runID, heldCall.CorrelationID).closed; closed == nil || closed.Reason != worlds.LockClosedReclaimed || closed.FencingToken != 1 {
		t.Fatalf("held call closed = %+v", closed)
	}
	for _, correlationID := range []string{failedCall.CorrelationID, heldCall.CorrelationID} {
		if _, open := lockStateOf(t, w, "full").Entries.Get(worlds.LockEntryID(runID, correlationID)); open {
			t.Fatalf("call %s is still open", correlationID)
		}
	}
}

// SDK: packages/world-local/src/storage/locks.test.ts > locks on the Local World > commits lock_failed for a waiting call whose entry ended
func TestSDKLockAcquiredFailsForACallWhoseEntryEnded(t *testing.T) {
	w := callWorld(t)
	runID := newCallRun(t, w)
	commitCall(t, w, runID, newLockCall("db", 1, time.Hour))
	waiting := commitCall(t, w, runID, newLockCall("db", 1, time.Hour))
	correlationID := correlationOf(t, w, runID, waiting)
	// Its call withdrawn behind its back: its entry leaves the key's state
	// and its run keeps how it ended.
	state := lockStateOf(t, w, "db")
	state.Entries = state.Entries[:1]
	setLockState(t, w, "db", state)
	closeLockCall(t, w, worlds.LockClosedCall{RunID: runID, CorrelationID: correlationID, Reason: worlds.LockClosedWithdrawn, ClosedAt: time.Now()})

	failed := commitCall(t, w, runID, lockAcquired(t, w, runID, waiting))
	fields := decode[map[string]any](t, failed.EventType, failed.Data)
	if failed.EventType != worlds.EventTypeLockFailed || fields["createdSlot"] != float64(slotOf(t, waiting)) || fields["key"] != "db" || fields["reason"] != "withdrawn" {
		t.Fatalf("committed %s %s", failed.EventType, failed.Data)
	}
}

// SDK: packages/world-local/src/storage/locks.test.ts > locks on the Local World > reclaims a run that ends, handing its slot to a waiter of another run
func TestSDKLockCallsAreReclaimedWhenTheirRunEnds(t *testing.T) {
	w := callWorld(t)
	a, b := newCallRun(t, w), newCallRun(t, w)
	heldCall := newLockCall("db", 1, time.Hour)
	commitCall(t, w, a, heldCall)
	// Run a also waits on another key behind b: its place is dropped too.
	commitCall(t, w, b, newLockCall("other", 1, time.Hour))
	queuedOnOther := commitCall(t, w, a, newLockCall("other", 1, time.Hour))
	waiting := commitCall(t, w, b, newLockCall("db", 1, time.Hour))

	ended := complete(t, w, a)
	want := []worlds.LockHandoff{{RunID: b, CorrelationID: correlationOf(t, w, b, waiting), FencingToken: 2, DeploymentID: "dpl_lock", WorkflowName: "lockWorkflow"}}
	if !reflect.DeepEqual(ended.LockHandoffs, want) {
		t.Fatalf("handoffs = %+v, want %+v", ended.LockHandoffs, want)
	}
	for _, correlationID := range []string{heldCall.CorrelationID, correlationOf(t, w, a, queuedOnOther)} {
		if closed := lockCallOf(t, w, a, correlationID).closed; closed == nil || closed.Reason != worlds.LockClosedReclaimed {
			t.Fatalf("call %s closed = %+v", correlationID, closed)
		}
	}
	if token := tokenOf(t, commitCall(t, w, b, lockAcquired(t, w, b, waiting))); token != 2 {
		t.Fatalf("token = %d, want 2", token)
	}
	// The ended run's late writes take nothing.
	_, err := writeCall(w, a, lockAcquired(t, w, a, queuedOnOther))
	expectRefusal(t, err, worlds.ErrEntityConflict, "terminal state")
	_, err = writeCall(w, a, newLockCall("db", 1, time.Hour))
	expectRefusal(t, err, worlds.ErrEntityConflict, "terminal state")
}

// SDK: packages/world-local/src/storage/locks.test.ts > locks on the Local World > reclaims a run cancelled out of band
func TestSDKLockCallsAreReclaimedWhenTheRunIsCancelledOutOfBand(t *testing.T) {
	w := callWorld(t)
	a, b := newCallRun(t, w), newCallRun(t, w)
	commitCall(t, w, a, newLockCall("db", 1, time.Hour))
	waiting := commitCall(t, w, b, newLockCall("db", 1, time.Hour))
	cancelled, err := w.EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: a, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCancelled}})
	if err != nil {
		t.Fatal(err)
	}
	if len(cancelled.LockHandoffs) != 1 || cancelled.LockHandoffs[0].RunID != b || cancelled.LockHandoffs[0].CorrelationID != correlationOf(t, w, b, waiting) {
		t.Fatalf("handoffs = %+v", cancelled.LockHandoffs)
	}
}

// SDK: packages/world-local/src/storage/locks.test.ts > locks on the Local World > refuses lock events it may not decide
func TestSDKLockEventsTheWorldMayNotDecide(t *testing.T) {
	w := callWorld(t)
	older := newCallRun(t, w)
	setSpecVersion(t, w, older, worlds.SpecVersionRateLimits)
	_, err := writeCall(w, older, newLockCall("db", 1, time.Hour))
	expectRefusal(t, err, worlds.ErrEventInvalid, "spec version 11")

	runID := newCallRun(t, w)
	_, err = w.EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: runID, Event: newLockCall("db", 1, time.Hour)})
	expectRefusal(t, err, worlds.ErrEventInvalid, "(in-band)")
	_, err = writeCall(w, runID, worlds.EventsCreateRequest{EventType: worlds.EventTypeLockFailed, CorrelationID: "lock_x", Data: jsonData(worlds.EventTypeLockFailed, `{"reason":"waitlist_full"}`)})
	expectRefusal(t, err, worlds.ErrEventInvalid, "only by the World")
	for _, bad := range []map[string]any{{"key": ""}, {"concurrency": 0}, {"leaseTtlMs": 1000}} {
		_, err := writeCall(w, runID, withCallData(t, newLockCall("db", 1, time.Hour), bad))
		expectRefusal(t, err, worlds.ErrLockCallInvalid, "lock")
	}
	// None of those took a slot.
	if held := commitCall(t, w, runID, newLockCall("db", 1, time.Hour)); held.EventType != worlds.EventTypeLockAcquired {
		t.Fatalf("committed %s, want lock_acquired", held.EventType)
	}
}

// SDK: packages/world-local/src/storage/locks.test.ts > locks on the Local World > refuses a reserved $ key unless the call opts in
func TestSDKLockCreatedRefusesAReservedKeyUnlessAllowed(t *testing.T) {
	w := callWorld(t)
	runID := newCallRun(t, w)
	_, err := writeCall(w, runID, newLockCall("$sdk.internal", 1, time.Hour))
	expectRefusal(t, err, worlds.ErrLockCallInvalid, `reserved prefix "$"`)
	// The refused call took no slot and recorded nothing.
	if state := lockStateOf(t, w, "$sdk.internal"); len(state.Entries) != 0 {
		t.Fatalf("state = %+v", state)
	}
	allowed := commitCall(t, w, runID, withCallData(t, newLockCall("$sdk.internal", 1, time.Hour), map[string]any{"allowReservedKey": true}))
	if allowed.EventType != worlds.EventTypeLockAcquired || strings.Contains(string(allowed.Data), "allowReservedKey") {
		t.Fatalf("committed %s %s", allowed.EventType, allowed.Data)
	}
	// Only a leading $ is reserved.
	if held := commitCall(t, w, runID, newLockCall("a$b", 1, time.Hour)); held.EventType != worlds.EventTypeLockAcquired {
		t.Fatalf("committed %s, want lock_acquired", held.EventType)
	}
}

// SDK: packages/world-local/src/storage/locks.test.ts > locks on the Local World > keeps two keys independent
func TestSDKLockKeysAreIndependent(t *testing.T) {
	w := callWorld(t)
	runID := newCallRun(t, w)
	if held := commitCall(t, w, runID, newLockCall("db", 1, time.Hour)); held.EventType != worlds.EventTypeLockAcquired {
		t.Fatalf("committed %s", held.EventType)
	}
	other := commitCall(t, w, runID, newLockCall("cache", 1, time.Hour))
	// Each key counts its own tokens.
	if tokenOf(t, other) != 1 {
		t.Fatalf("token = %d, want 1", tokenOf(t, other))
	}
	if waiting := commitCall(t, w, runID, newLockCall("db", 1, time.Hour)); waiting.EventType != worlds.EventTypeLockCreated {
		t.Fatalf("committed %s, want lock_created", waiting.EventType)
	}
}

// ceilSeconds returns d rounded up to the second, as a too_early answer
// gives its retry.
func ceilSeconds(d time.Duration) time.Duration {
	return (d + time.Second - 1).Truncate(time.Second)
}

// maxLockWaiters is the most calls the World rules let wait on one key.
const maxLockWaiters = 100_000
