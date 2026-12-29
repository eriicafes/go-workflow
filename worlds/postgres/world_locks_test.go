package postgresworld

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// TestLockCallsHoldQueueAndHandOff takes a key's one slot, queues a second
// call behind it, refuses that call's claim while it waits, and hands it the
// slot when the first gives it back.
func TestLockCallsHoldQueueAndHandOff(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	holder, waiter := startRun(t, world, "dpl_1"), startRun(t, world, "dpl_1")

	held, err := writeInBand(t, world, holder, worlds.EventTypeLockCreated, "lock_a", lockCreated("key", 1))
	if err != nil {
		t.Fatal(err)
	}
	var acquired worlds.DataLockAcquired
	if held.EventType != worlds.EventTypeLockAcquired || worlds.UnmarshalEventData(held.EventType, held.Data, &acquired) != nil || acquired.FencingToken == nil || *acquired.FencingToken != 1 || held.LockTick != nil {
		t.Fatalf("free key's answer = %s %s tick %v", held.EventType, held.Data, held.LockTick)
	}

	queued, err := writeInBand(t, world, waiter, worlds.EventTypeLockCreated, "lock_b", lockCreated("key", 1))
	if err != nil {
		t.Fatal(err)
	}
	var created worlds.DataLockCreated
	if queued.EventType != worlds.EventTypeLockCreated || worlds.UnmarshalEventData(queued.EventType, queued.Data, &created) != nil || created.RetryAt == nil || created.CreatorMessageID != "msg_creator" {
		t.Fatalf("held key's answer = %s %s", queued.EventType, queued.Data)
	}
	if queued.LockTick == nil || !worlds.IsLockTickID(queued.LockTick.ID) || queued.LockTick.At.Before(time.Now().Add(-time.Second)) {
		t.Fatalf("waiting call's tick = %+v", queued.LockTick)
	}
	createdSlot := slotOfResult(t, queued)
	otherKey, otherConcurrency, otherLease := "other", uint64(2), uint64(1)
	for name, claim := range map[string]worlds.DataLockAcquired{
		"key":         {CreatedSlot: &createdSlot, Key: &otherKey},
		"concurrency": {CreatedSlot: &createdSlot, Concurrency: &otherConcurrency},
		"lease":       {CreatedSlot: &createdSlot, LeaseTTLMs: &otherLease},
	} {
		_, err := writeInBand(t, world, waiter, worlds.EventTypeLockAcquired, "lock_b", claim)
		checkLockRefused(t, "claim with another "+name, err, worlds.LockRequestMismatch)
	}

	_, err = writeInBand(t, world, waiter, worlds.EventTypeLockAcquired, "lock_b", worlds.DataLockAcquired{CreatedSlot: &createdSlot, LockTicks: true})
	early, ok := errors.AsType[*worlds.TooEarlyError](err)
	if !ok || early.RetryAt == nil || early.RetryAfter < time.Second || early.LockTick == nil || early.LockTick.ID != queued.LockTick.ID {
		t.Fatalf("waiting claim = %v", err)
	}

	released, err := writeInBand(t, world, holder, worlds.EventTypeLockReleased, "lock_a", worlds.DataLockReleased{FencingToken: 1})
	if err != nil {
		t.Fatal(err)
	}
	var release worlds.DataLockReleased
	if worlds.UnmarshalEventData(released.EventType, released.Data, &release) != nil || release.Released == nil || !*release.Released || release.LeaseExpired == nil || *release.LeaseExpired {
		t.Fatalf("release = %s", released.Data)
	}
	if len(released.LockHandoffs) != 1 || released.LockHandoffs[0].RunID != waiter || released.LockHandoffs[0].FencingToken != 2 ||
		released.LockHandoffs[0].WorkflowName != "w" || released.LockHandoffs[0].DeploymentID != "dpl_1" {
		t.Fatalf("release handoffs = %+v", released.LockHandoffs)
	}

	claimed, err := writeInBand(t, world, waiter, worlds.EventTypeLockAcquired, "lock_b", worlds.DataLockAcquired{CreatedSlot: &createdSlot})
	if err != nil {
		t.Fatal(err)
	}
	acquired = worlds.DataLockAcquired{}
	if claimed.EventType != worlds.EventTypeLockAcquired || worlds.UnmarshalEventData(claimed.EventType, claimed.Data, &acquired) != nil || *acquired.FencingToken != 2 || *acquired.CreatedSlot != createdSlot || claimed.LockTick != nil {
		t.Fatalf("claim = %s %s tick %v", claimed.EventType, claimed.Data, claimed.LockTick)
	}
	if _, err := writeInBand(t, world, waiter, worlds.EventTypeLockAcquired, "lock_b", worlds.DataLockAcquired{CreatedSlot: &createdSlot}); !errors.Is(err, worlds.ErrEntityConflict) {
		t.Fatalf("second claim = %v, want an entity conflict", err)
	}
}

// TestLockReleaseAnswersFromTheClosedCall checks a release repeated after
// the call ended still learns how, and a token never held is refused.
func TestLockReleaseAnswersFromTheClosedCall(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	runID := startRun(t, world, "")
	if _, err := writeInBand(t, world, runID, worlds.EventTypeLockCreated, "lock", lockCreated("key", 2)); err != nil {
		t.Fatal(err)
	}
	_, err := writeInBand(t, world, runID, worlds.EventTypeLockReleased, "lock", worlds.DataLockReleased{FencingToken: 7})
	checkLockRefused(t, "release of a token never held", err, worlds.LockNotHeld)
	for range 2 {
		released, err := writeInBand(t, world, runID, worlds.EventTypeLockReleased, "lock", worlds.DataLockReleased{FencingToken: 1})
		var release worlds.DataLockReleased
		if err != nil || worlds.UnmarshalEventData(released.EventType, released.Data, &release) != nil || !*release.Released || *release.LeaseExpired {
			t.Fatalf("release = %s err=%v", released.Data, err)
		}
	}
	if reason := count(t, world, `SELECT count(*) FROM workflow_lock_calls WHERE run_id = $1 AND closed_reason = 'released' AND fencing_token = 1`, runID); reason != 1 {
		t.Fatalf("closed calls = %d", reason)
	}
}

// TestLockCallsAreReclaimedWhenTheirRunEnds ends a run holding a key's slot
// and checks the write that ends it closes its calls and hands the slot to
// the call waiting.
func TestLockCallsAreReclaimedWhenTheirRunEnds(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	holder, waiter := startRun(t, world, ""), startRun(t, world, "")
	if _, err := writeInBand(t, world, holder, worlds.EventTypeLockCreated, "lock", lockCreated("key", 1)); err != nil {
		t.Fatal(err)
	}
	if _, err := writeInBand(t, world, waiter, worlds.EventTypeLockCreated, "lock", lockCreated("key", 1)); err != nil {
		t.Fatal(err)
	}
	ended, err := world.EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: holder, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCancelled}})
	if err != nil {
		t.Fatal(err)
	}
	if len(ended.LockHandoffs) != 1 || ended.LockHandoffs[0].RunID != waiter || ended.LockHandoffs[0].FencingToken != 2 {
		t.Fatalf("run end handoffs = %+v", ended.LockHandoffs)
	}
	if calls := count(t, world, `SELECT count(*) FROM workflow_lock_calls WHERE run_id = $1 AND closed_reason IS NULL`, holder); calls != 0 {
		t.Fatalf("ended run keeps %d open lock calls", calls)
	}
	state := lockState(t, world, "key")
	if entry, ok := state.Entries.Get(worlds.LockEntryID(waiter, "lock")); len(state.Entries) != 1 || !ok || entry.Status != worlds.LockEntryGranted {
		t.Fatalf("key state = %+v", state)
	}
}

// TestLockWritesAreRefused checks the lock writes refused before any key is
// touched.
func TestLockWritesAreRefused(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	runID := startRun(t, world, "")
	data, _ := worlds.MarshalEventData(worlds.EventTypeLockCreated, lockCreated("key", 1))
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeLockCreated, CorrelationID: "lock", Data: data}}); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("out-of-band lock_created = %v", err)
	}
	if _, err := writeInBand(t, world, runID, worlds.EventTypeLockFailed, "lock", worlds.DataLockFailed{Reason: "expired"}); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("lock_failed = %v", err)
	}
	if _, err := writeInBand(t, world, runID, worlds.EventTypeLockCreated, "lock", lockCreated("$reserved", 1)); !errors.Is(err, worlds.ErrEventInvalid) || !errors.Is(err, worlds.ErrLockCallInvalid) {
		t.Fatalf("reserved key = %v", err)
	}
	_, err := writeInBand(t, world, runID, worlds.EventTypeLockAcquired, "lock", worlds.DataLockAcquired{CreatedSlot: new(uint64(1))})
	checkLockRefused(t, "claim without a call", err, worlds.LockCallUnknown)
	_, err = writeInBand(t, world, runID, worlds.EventTypeLockReleased, "lock", worlds.DataLockReleased{FencingToken: 1})
	checkLockRefused(t, "release without a call", err, worlds.LockCallUnknown)
	if _, err := writeInBand(t, world, runID, worlds.EventTypeLockCreated, "lock", lockCreated("key", 1)); err != nil {
		t.Fatal(err)
	}
	for _, slot := range []uint64{0, 1} {
		_, err := writeInBand(t, world, runID, worlds.EventTypeLockAcquired, "lock", worlds.DataLockAcquired{CreatedSlot: &slot})
		checkLockRefused(t, "claim naming a slot without the call's lock_created", err, worlds.LockAcquiredWithoutCreated)
	}
	if _, err := writeInBand(t, world, runID, worlds.EventTypeLockCreated, "lock", lockCreated("key", 1)); !errors.Is(err, worlds.ErrEntityConflict) {
		t.Fatalf("second lock_created = %v", err)
	}
	if _, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchParams{RunID: runID, Events: []worlds.EventsCreateRequest{{EventType: worlds.EventTypeLockReleased, CorrelationID: "lock", Data: jsonData(worlds.EventTypeLockReleased, `{"fencingToken":1}`)}}}); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("batched lock write = %v", err)
	}
	older := startRun(t, world, "")
	if _, err := world.pool.Exec(ctx, `UPDATE workflow_runs SET spec_version = $2 WHERE id = $1`, older, worlds.SpecVersionRateLimits); err != nil {
		t.Fatal(err)
	}
	if _, err := writeInBand(t, world, older, worlds.EventTypeLockCreated, "lock", lockCreated("key", 1)); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("lock_created on a spec 10 run = %v", err)
	}
	if calls := count(t, world, `SELECT count(*) FROM workflow_lock_calls`); calls != 1 {
		t.Fatalf("refused writes left %d lock calls", calls)
	}
}

// TestLocksTickHandsOnASlotWhoseLeaseRanOut runs a tick once the holder's
// lease has run out, with no write on the key, and checks it hands the slot
// to the waiting call and names the next tick only while that call waits.
func TestLocksTickHandsOnASlotWhoseLeaseRanOut(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	holder, waiter, other := startRun(t, world, "dpl_1"), startRun(t, world, "dpl_1"), startRun(t, world, "dpl_2")
	// A lease of a minute runs out before a near-head backstop.
	short := lockCreated("key", 1)
	short.LeaseTTLMs = uint64(time.Minute.Milliseconds())
	if _, err := writeInBand(t, world, holder, worlds.EventTypeLockCreated, "lock", short); err != nil {
		t.Fatal(err)
	}
	queued, err := writeInBand(t, world, waiter, worlds.EventTypeLockCreated, "lock", lockCreated("key", 1))
	if err != nil || queued.LockTick == nil {
		t.Fatalf("waiting call's answer = %+v err=%v", queued, err)
	}
	// The holder's lease runs out first, so the tick is due then.
	state := lockState(t, world, "key")
	lease := state.Entries[0].LeaseExpiresAt
	if at := queued.LockTick.At; at.After(lease) || at.Before(lease.Add(-time.Second)) {
		t.Fatalf("tick at %v, lease runs out at %v", at, lease)
	}
	// Another deployment's waiter is served by another tick.
	elsewhere, err := writeInBand(t, world, other, worlds.EventTypeLockCreated, "lock", lockCreated("key", 1))
	if err != nil || elsewhere.LockTick == nil || elsewhere.LockTick.ID == queued.LockTick.ID {
		t.Fatalf("other deployment's tick = %+v err=%v", elsewhere.LockTick, err)
	}

	tick, err := world.LocksTick(ctx, worlds.LocksTickParams{ID: queued.LockTick.ID, DeploymentID: "dpl_1"})
	if err != nil || len(tick.LockHandoffs) != 0 || tick.Next == nil {
		t.Fatalf("tick before the lease ran out = %+v err=%v", tick, err)
	}
	state.Entries[0].LeaseExpiresAt = time.Now().Add(-time.Second)
	setLockState(t, world, "key", state)
	tick, err = world.LocksTick(ctx, worlds.LocksTickParams{ID: queued.LockTick.ID, DeploymentID: "dpl_1"})
	if err != nil || len(tick.LockHandoffs) != 1 || tick.LockHandoffs[0].RunID != waiter || tick.Next == nil {
		t.Fatalf("tick after the lease ran out = %+v err=%v", tick, err)
	}
	if reason := count(t, world, `SELECT count(*) FROM workflow_lock_calls WHERE run_id = $1 AND closed_reason = 'expired'`, holder); reason != 1 {
		t.Fatal("the holder's call was not closed as expired")
	}
	createdSlot := slotOfResult(t, queued)
	if _, err := writeInBand(t, world, waiter, worlds.EventTypeLockAcquired, "lock", worlds.DataLockAcquired{CreatedSlot: &createdSlot}); err != nil {
		t.Fatal(err)
	}
	// No call of dpl_1 waits any more, so its tick names no next.
	tick, err = world.LocksTick(ctx, worlds.LocksTickParams{ID: queued.LockTick.ID, DeploymentID: "dpl_1"})
	if err != nil || len(tick.LockHandoffs) != 0 || tick.Next != nil {
		t.Fatalf("tick with no waiter = %+v err=%v", tick, err)
	}
	for _, id := range []string{"lk:unknown", "not a tick"} {
		if _, err := world.LocksTick(ctx, worlds.LocksTickParams{ID: id}); !errors.Is(err, worlds.ErrEventInvalid) {
			t.Fatalf("tick %q = %v", id, err)
		}
	}
}

// startRun creates a run of workflow w on deploymentID.
func startRun(t *testing.T, world *World, deploymentID string) worlds.RunID {
	t.Helper()
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(context.Background(), worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "w", DeploymentID: deploymentID, Input: []byte(`"in"`)}); err != nil {
		t.Fatal(err)
	}
	return runID
}

// writeInBand appends an in-band event of data, fenced with the run's
// current in-band count.
func writeInBand(t *testing.T, world *World, runID worlds.RunID, eventType worlds.EventType, correlationID string, data any) (worlds.EventResult, error) {
	t.Helper()
	encoded, err := worlds.MarshalEventData(eventType, data)
	if err != nil {
		t.Fatal(err)
	}
	count := seqInBand(t, world, runID)
	return world.EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: eventType, CorrelationID: correlationID, Data: encoded}, InBand: true, ExpectedSeqInBand: new(count)})
}

// seqInBand returns the run's in-band position.
func seqInBand(t *testing.T, world *World, runID worlds.RunID) int {
	t.Helper()
	page, err := world.EventsList(context.Background(), worlds.EventsListParams{RunID: runID})
	if err != nil {
		t.Fatal(err)
	}
	return page.Snapshot.SeqInBand
}

// lockCreated returns a lock_created request on key.
func lockCreated(key string, concurrency uint64) worlds.DataLockCreated {
	return worlds.DataLockCreated{Key: key, Concurrency: concurrency, LeaseTTLMs: uint64(time.Hour.Milliseconds()), CreatorMessageID: "msg_creator", LockTicks: true}
}

// slotOfResult returns the slot of the event a write appended.
func slotOfResult(t *testing.T, result worlds.EventResult) uint64 {
	t.Helper()
	slot, err := worlds.EventSlot(result.EventID)
	if err != nil {
		t.Fatal(err)
	}
	return slot
}

// lockState returns key's stored state.
func lockState(t *testing.T, world *World, key string) worlds.LockKeyState {
	t.Helper()
	var raw string
	if err := world.pool.QueryRow(context.Background(), `SELECT state::text FROM workflow_lock_keys WHERE key = $1`, key).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var state worlds.LockKeyState
	if err := json.Unmarshal([]byte(raw), &state); err != nil {
		t.Fatal(err)
	}
	return state
}

// setLockState stores key's state.
func setLockState(t *testing.T, world *World, key string, state worlds.LockKeyState) {
	t.Helper()
	encoded, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := world.pool.Exec(context.Background(), `UPDATE workflow_lock_keys SET state = $2 WHERE key = $1`, key, string(encoded)); err != nil {
		t.Fatal(err)
	}
}

// checkLockRefused fails t unless err is a *worlds.LockRefusedError with
// code that matches worlds.ErrEventInvalid.
func checkLockRefused(t *testing.T, name string, err error, code string) {
	t.Helper()
	if refused, ok := errors.AsType[*worlds.LockRefusedError](err); !ok || refused.Code != code || !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("%s = %v, want a lock refusal %s", name, err, code)
	}
}
