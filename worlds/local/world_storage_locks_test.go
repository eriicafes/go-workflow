package localworld

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// TestLockCallsHoldQueueAndHandOff checks a lock_created commits
// lock_acquired while the key has a free slot and lock_created with RetryAt
// and the key's tick once it has none, that a claim before the slot is
// refused too early, and that a release hands the slot to the waiting call,
// whose claim then holds it under the next fencing token.
func TestLockCallsHoldQueueAndHandOff(t *testing.T) {
	t.Parallel()
	world := storageWorld(t, Config{})
	holder, waiter := startedRun(t, world), startedRun(t, world)
	held, err := writeInBand(t, world, holder, lockCreated(t, "lock_a", "key", time.Hour))
	if err != nil || held.EventType != worlds.EventTypeLockAcquired || held.LockTick != nil {
		t.Fatalf("holder = %+v err=%v, want lock_acquired and no tick", held, err)
	}
	var holding worlds.DataLockAcquired
	if err := json.Unmarshal(held.Data, &holding); err != nil || holding.FencingToken == nil || *holding.FencingToken != 1 {
		t.Fatalf("holder data = %s err=%v", held.Data, err)
	}
	queued, err := writeInBand(t, world, waiter, lockCreated(t, "lock_b", "key", time.Hour))
	if err != nil || queued.EventType != worlds.EventTypeLockCreated || queued.LockTick == nil || !worlds.IsLockTickID(queued.LockTick.ID) {
		t.Fatalf("waiter = %+v err=%v, want lock_created with a tick", queued, err)
	}
	var waiting worlds.DataLockCreated
	if err := json.Unmarshal(queued.Data, &waiting); err != nil || waiting.RetryAt == nil || waiting.CreatorMessageID != "msg" {
		t.Fatalf("waiter data = %s err=%v", queued.Data, err)
	}
	slot, _ := worlds.EventSlot(queued.EventID)
	claim := callEvent(t, worlds.EventTypeLockAcquired, "lock_b", worlds.DataLockAcquired{CreatedSlot: &slot})
	_, err = writeInBand(t, world, waiter, claim)
	early, ok := errors.AsType[*worlds.TooEarlyError](err)
	if !ok || early.RetryAfter < time.Second || early.RetryAt == nil || early.LockTick == nil || early.LockTick.ID != queued.LockTick.ID {
		t.Fatalf("early claim = %v, want too early with the tick", err)
	}
	released, err := writeInBand(t, world, holder, callEvent(t, worlds.EventTypeLockReleased, "lock_a", worlds.DataLockReleased{FencingToken: 1}))
	if err != nil || len(released.LockHandoffs) != 1 {
		t.Fatalf("release = %+v err=%v, want one handoff", released, err)
	}
	if handoff := released.LockHandoffs[0]; handoff.RunID != waiter || handoff.CorrelationID != "lock_b" || handoff.FencingToken != 2 || handoff.WorkflowName != "storage" {
		t.Fatalf("handoff = %+v", handoff)
	}
	var data worlds.DataLockReleased
	if err := json.Unmarshal(released.Data, &data); err != nil || data.Released == nil || !*data.Released || data.LeaseExpired == nil || *data.LeaseExpired {
		t.Fatalf("release data = %s err=%v", released.Data, err)
	}
	acquired, err := writeInBand(t, world, waiter, claim)
	if err != nil || acquired.EventType != worlds.EventTypeLockAcquired {
		t.Fatalf("claim = %+v err=%v", acquired, err)
	}
	var claimed worlds.DataLockAcquired
	if err := json.Unmarshal(acquired.Data, &claimed); err != nil || claimed.FencingToken == nil || *claimed.FencingToken != 2 || claimed.CreatedSlot == nil || *claimed.CreatedSlot != slot {
		t.Fatalf("claim data = %s err=%v", acquired.Data, err)
	}
	if _, err := writeInBand(t, world, waiter, claim); !errors.Is(err, worlds.ErrEntityConflict) {
		t.Fatalf("second claim = %v, want ErrEntityConflict", err)
	}
}

// TestLockWritesAreRefused checks the lock writes a World refuses, and that
// a refused release leaves the key held.
func TestLockWritesAreRefused(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	if _, err := writeInBand(t, world, runID, lockCreated(t, "lock_held", "key", time.Hour)); err != nil {
		t.Fatal(err)
	}
	finished := startedRun(t, world)
	if _, err := writeInBand(t, world, finished, lockCreated(t, "lock_ended", "other", time.Hour)); err != nil {
		t.Fatal(err)
	}
	appendEvent(t, world, finished, worlds.EventTypeRunCancelled, "", nil)
	reserved := lockRequest("$key", time.Hour)
	zero := uint64(0)
	heldSlot := uint64(1)
	for name, refusal := range map[string]struct {
		runID   worlds.RunID
		event   worlds.EventsCreateRequest
		matches error
		code    string
	}{
		"reserved key":             {runID, callEvent(t, worlds.EventTypeLockCreated, "lock_a", reserved), worlds.ErrEventInvalid, ""},
		"repeated call":            {runID, lockCreated(t, "lock_held", "other", time.Hour), worlds.ErrEntityConflict, ""},
		"not held":                 {runID, callEvent(t, worlds.EventTypeLockReleased, "lock_held", worlds.DataLockReleased{FencingToken: 7}), worlds.ErrEventInvalid, worlds.LockNotHeld},
		"no token":                 {runID, callEvent(t, worlds.EventTypeLockReleased, "lock_held", worlds.DataLockReleased{FencingToken: 0}), worlds.ErrEventInvalid, ""},
		"unknown call":             {runID, callEvent(t, worlds.EventTypeLockReleased, "lock_b", worlds.DataLockReleased{FencingToken: 1}), worlds.ErrEventInvalid, worlds.LockCallUnknown},
		"acquired without created": {runID, callEvent(t, worlds.EventTypeLockAcquired, "lock_held", worlds.DataLockAcquired{CreatedSlot: &heldSlot}), worlds.ErrEventInvalid, worlds.LockAcquiredWithoutCreated},
		"acquired at no slot":      {runID, callEvent(t, worlds.EventTypeLockAcquired, "lock_held", worlds.DataLockAcquired{CreatedSlot: &zero}), worlds.ErrEventInvalid, worlds.LockAcquiredWithoutCreated},
		"lock_failed":              {runID, callEvent(t, worlds.EventTypeLockFailed, "lock_c", worlds.DataLockFailed{Reason: "expired"}), worlds.ErrEventInvalid, ""},
		"finished run":             {finished, lockCreated(t, "lock_d", "other", time.Hour), worlds.ErrEntityConflict, ""},
	} {
		_, err := writeInBand(t, world, refusal.runID, refusal.event)
		if !errors.Is(err, refusal.matches) {
			t.Errorf("%s = %v, want %v", name, err, refusal.matches)
		}
		if lock, ok := errors.AsType[*worlds.LockRefusedError](err); refusal.code != "" && (!ok || lock.Code != refusal.code) {
			t.Errorf("%s = %v, want code %s", name, err, refusal.code)
		}
	}
	queued, err := writeInBand(t, world, runID, lockCreated(t, "lock_queued", "key", time.Hour))
	if err != nil || queued.EventType != worlds.EventTypeLockCreated {
		t.Fatalf("queued call = %+v err=%v", queued, err)
	}
	queuedSlot, _ := worlds.EventSlot(queued.EventID)
	otherKey := "other"
	_, err = writeInBand(t, world, runID, callEvent(t, worlds.EventTypeLockAcquired, "lock_queued", worlds.DataLockAcquired{CreatedSlot: &queuedSlot, Key: &otherKey}))
	if lock, ok := errors.AsType[*worlds.LockRefusedError](err); !ok || lock.Code != worlds.LockRequestMismatch || !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("claim on another key = %v, want %s", err, worlds.LockRequestMismatch)
	}
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: lockCreated(t, "lock_e", "other", time.Hour)}); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("out-of-band lock_created = %v, want ErrEventInvalid", err)
	}
	batch, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchParams{RunID: runID, InBand: true, ExpectedSeqInBand: seqInBand(t, world, runID), Events: []worlds.EventsCreateRequest{lockCreated(t, "lock_f", "other", time.Hour)}})
	if !errors.Is(err, worlds.ErrEventInvalid) && (len(batch.Results) != 1 || !errors.Is(batch.Results[0].Err, worlds.ErrEventInvalid)) {
		t.Fatalf("lock_created in a batch = %+v err=%v, want ErrEventInvalid", batch, err)
	}
	state := lockState(t, world, "key")
	if len(state.Entries) != 2 || state.Entries[0].Status != worlds.LockEntryHeld || state.Entries[0].CorrelationID != "lock_held" {
		t.Fatalf("key state = %+v, want lock_held still holding and lock_queued waiting", state)
	}
}

// TestRunEndReclaimsItsLocks checks the write that ends a run frees the
// slots its calls held and hands them to waiting calls of other runs.
func TestRunEndReclaimsItsLocks(t *testing.T) {
	t.Parallel()
	world := storageWorld(t, Config{})
	holder, waiter := startedRun(t, world), startedRun(t, world)
	if _, err := writeInBand(t, world, holder, lockCreated(t, "lock_a", "key", time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := writeInBand(t, world, holder, lockCreated(t, "lock_b", "key", time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := writeInBand(t, world, waiter, lockCreated(t, "lock_c", "key", time.Hour)); err != nil {
		t.Fatal(err)
	}
	ended := appendEvent(t, world, holder, worlds.EventTypeRunCancelled, "", nil)
	if len(ended.LockHandoffs) != 1 || ended.LockHandoffs[0].RunID != waiter || ended.LockHandoffs[0].CorrelationID != "lock_c" {
		t.Fatalf("run end handoffs = %+v, want lock_c alone", ended.LockHandoffs)
	}
	state := lockState(t, world, "key")
	if len(state.Entries) != 1 || state.Entries[0].RunID != waiter || state.Entries[0].Status != worlds.LockEntryGranted {
		t.Fatalf("key state = %+v, want lock_c granted", state)
	}
	if open := scalar[int](t, world, "SELECT count(*) FROM lock_calls WHERE run_id = ? AND closed IS NULL", string(holder)); open != 0 {
		t.Fatalf("%d calls of the ended run left open", open)
	}
	if _, err := writeInBand(t, world, holder, lockCreated(t, "lock_d", "key", time.Hour)); !errors.Is(err, worlds.ErrEntityConflict) {
		t.Fatalf("lock_created after the end = %v, want ErrEntityConflict", err)
	}
}

// lockRequest returns a call of one slot on key leased for lease.
func lockRequest(key string, lease time.Duration) worlds.DataLockCreated {
	return worlds.DataLockCreated{Key: key, Concurrency: 1, LeaseTTLMs: uint64(lease.Milliseconds()), CreatorMessageID: "msg", LockTicks: true}
}

// lockCreated returns the lock_created of lockRequest.
func lockCreated(t *testing.T, correlationID, key string, lease time.Duration) worlds.EventsCreateRequest {
	t.Helper()
	return callEvent(t, worlds.EventTypeLockCreated, correlationID, lockRequest(key, lease))
}

// lockState returns the state of the untagged key.
func lockState(t *testing.T, world *World, key string) worlds.LockKeyState {
	t.Helper()
	var state worlds.LockKeyState
	if err := world.read(context.Background(), func(s *store) error {
		var err error
		state, err = s.getLockState(key, "")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return state
}
