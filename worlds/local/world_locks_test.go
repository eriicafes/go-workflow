package localworld

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"runtime/debug"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// TestLocksTickHandsOnASlotWhoseLeaseRanOut checks a tick closes a lease
// that ran out, hands the slot to the waiting call and names the next tick
// while that call has yet to claim it, and that the call then holds it.
func TestLocksTickHandsOnASlotWhoseLeaseRanOut(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	holder, waiter := startedRun(t, world), startedRun(t, world)
	if _, err := writeInBand(t, world, holder, lockCreated(t, "lock_a", "key", time.Minute)); err != nil {
		t.Fatal(err)
	}
	queued, err := writeInBand(t, world, waiter, lockCreated(t, "lock_b", "key", time.Hour))
	if err != nil || queued.LockTick == nil {
		t.Fatalf("waiter = %+v err=%v, want a tick", queued, err)
	}
	tick := worlds.LocksTickParams{ID: queued.LockTick.ID}
	if early, err := world.LocksTick(ctx, tick); err != nil || len(early.LockHandoffs) != 0 || early.Next == nil {
		t.Fatalf("tick before the lease runs out = %+v err=%v, want no handoff and a next tick", early, err)
	}
	// The holder's lease ran out a second ago.
	if err := world.write(ctx, func(s *store) error {
		state, err := s.getLockState("key", "")
		if err != nil {
			return err
		}
		state.Entries[0].LeaseExpiresAt = s.clock().Add(-time.Second)
		return s.setLockState("key", "", state)
	}); err != nil {
		t.Fatal(err)
	}
	result, err := world.LocksTick(ctx, tick)
	if err != nil || len(result.LockHandoffs) != 1 || result.LockHandoffs[0].RunID != waiter || result.LockHandoffs[0].CorrelationID != "lock_b" {
		t.Fatalf("tick = %+v err=%v, want lock_b handed the slot", result, err)
	}
	if result.Next == nil || result.Next.ID != tick.ID {
		t.Fatalf("next tick = %+v, want the tick again while lock_b has not claimed", result.Next)
	}
	slot, _ := worlds.EventSlot(queued.EventID)
	claimed, err := writeInBand(t, world, waiter, callEvent(t, worlds.EventTypeLockAcquired, "lock_b", worlds.DataLockAcquired{CreatedSlot: &slot}))
	if err != nil || claimed.EventType != worlds.EventTypeLockAcquired {
		t.Fatalf("claim = %+v err=%v", claimed, err)
	}
	if last, err := world.LocksTick(ctx, tick); err != nil || len(last.LockHandoffs) != 0 || last.Next != nil {
		t.Fatalf("tick with nothing waiting = %+v err=%v, want it to end", last, err)
	}
}

// TestLocksTickOfAnUnknownOrMalformedID checks a tick the World never named
// and a malformed ID are refused.
func TestLocksTickOfAnUnknownOrMalformedID(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	if _, err := world.LocksTick(ctx, worlds.LocksTickParams{ID: "lt_unknown"}); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("unknown tick = %v, want ErrEventInvalid", err)
	}
	if _, err := world.LocksTick(ctx, worlds.LocksTickParams{ID: "lt/../x"}); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("malformed tick = %v, want ErrEventInvalid", err)
	}
}

// TestLockTickDeliveriesRunOneAtATime checks the queue runs one delivery of
// a tick at a time, while another tick's run beside it.
func TestLockTickDeliveriesRunOneAtATime(t *testing.T) {
	t.Parallel()
	release, done := make(chan struct{}), make(chan struct{})
	deliveries := make(chan delivery, 10)
	world := queueWorld(t, Config{}, func(_ context.Context, input delivery) (worlds.QueueHandlerResult, error) {
		deliveries <- input
		if input.Message.LockTick.ID == "lt_a" {
			select {
			case <-release:
			case <-done:
			}
		}
		return worlds.QueueHandlerResult{}, nil
	})
	// Cleanups run last first, so this frees a blocked delivery before the
	// World closes.
	t.Cleanup(func() { close(done) })
	ctx := context.Background()
	for _, id := range []string{"lt_a", "lt_a", "lt_b"} {
		if _, err := world.Queue(ctx, tickInput(id)); err != nil {
			t.Fatal(err)
		}
	}
	delivered := map[string]int{}
	for range 2 {
		delivered[receive(t, deliveries).Message.LockTick.ID]++
	}
	if delivered["lt_a"] != 1 || delivered["lt_b"] != 1 {
		t.Fatalf("delivered %v, want one lt_a beside lt_b", delivered)
	}
	waitWaiters(t, world, worlds.RunID(worlds.LockTickConcurrencyKey("lt_a")), 1)
	expectNone(t, deliveries)
	release <- struct{}{}
	if second := receive(t, deliveries); second.Message.LockTick.ID != "lt_a" {
		t.Fatalf("delivered %+v, want the second lt_a", second)
	}
}

// tickInput returns the message of tick id on the lock tick queue.
func tickInput(id string) worlds.QueueParams {
	return worlds.QueueParams{
		QueueName: worlds.LockTickQueueName(testQueue),
		Message:   worlds.QueuePayload{LockTick: &worlds.LockTickPayload{ID: id, DeploymentID: "dpl_1"}},
	}
}

// TestLocksTickServesOneDeployment checks calls of two deployments waiting on
// one key are each named a tick of their own deployment.
func TestLocksTickServesOneDeployment(t *testing.T) {
	w := callWorld(t)
	a := newCallRun(t, w)
	b := worlds.NewRunID()
	if _, err := w.EventsCreateRun(context.Background(), worlds.EventRunCreatedRequest{RunID: b, WorkflowName: "lockWorkflow", DeploymentID: "dpl_other", Input: []byte(`[]`)}); err != nil {
		t.Fatal(err)
	}
	commitCall(t, w, b, worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted})
	commitCall(t, w, a, newLockCall("db", 1, time.Hour))
	other, err := writeCall(w, b, newLockCall("db", 1, time.Hour))
	if err != nil || other.LockTick == nil {
		t.Fatalf("waiting call = %+v, %v", other, err)
	}
	waiting, err := writeCall(w, a, newLockCall("db", 1, time.Hour))
	if err != nil || waiting.LockTick == nil || waiting.LockTick.ID == other.LockTick.ID {
		t.Fatalf("waiting call of another deployment = %+v, %v, want a tick of its own", waiting, err)
	}
}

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
	if err := worlds.UnmarshalEventData(held.EventType, held.Data, &holding); err != nil || holding.FencingToken == nil || *holding.FencingToken != 1 {
		t.Fatalf("holder data = %s err=%v", held.Data, err)
	}
	queued, err := writeInBand(t, world, waiter, lockCreated(t, "lock_b", "key", time.Hour))
	if err != nil || queued.EventType != worlds.EventTypeLockCreated || queued.LockTick == nil || !worlds.IsLockTickID(queued.LockTick.ID) {
		t.Fatalf("waiter = %+v err=%v, want lock_created with a tick", queued, err)
	}
	var waiting worlds.DataLockCreated
	if err := worlds.UnmarshalEventData(queued.EventType, queued.Data, &waiting); err != nil || waiting.RetryAt == nil || waiting.CreatorMessageID != "msg" {
		t.Fatalf("waiter data = %s err=%v", queued.Data, err)
	}
	slot, _ := worlds.EventSlot(queued.EventID)
	claim := callEvent(t, worlds.EventTypeLockAcquired, "lock_b", worlds.DataLockAcquired{CreatedSlot: &slot, LockTicks: true})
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
	if err := worlds.UnmarshalEventData(released.EventType, released.Data, &data); err != nil || data.Released == nil || !*data.Released || data.LeaseExpired == nil || *data.LeaseExpired {
		t.Fatalf("release data = %s err=%v", released.Data, err)
	}
	acquired, err := writeInBand(t, world, waiter, claim)
	if err != nil || acquired.EventType != worlds.EventTypeLockAcquired {
		t.Fatalf("claim = %+v err=%v", acquired, err)
	}
	var claimed worlds.DataLockAcquired
	if err := worlds.UnmarshalEventData(acquired.EventType, acquired.Data, &claimed); err != nil || claimed.FencingToken == nil || *claimed.FencingToken != 2 || claimed.CreatedSlot == nil || *claimed.CreatedSlot != slot {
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
	batch, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchParams{RunID: runID, InBand: true, ExpectedSeqInBand: new(seqInBand(t, world, runID)), Events: []worlds.EventsCreateRequest{lockCreated(t, "lock_f", "other", time.Hour)}})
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

func TestLockWritesNameTheTickOfTheirKey(t *testing.T) {
	w := callWorld(t)
	a, b := newCallRun(t, w), newCallRun(t, w)
	call := newLockCall("db", 1, time.Hour)
	held, err := writeCall(w, a, call)
	if err != nil || held.LockTick != nil {
		t.Fatalf("a call held at once = %+v, %v, want no tick", held, err)
	}
	waiting, err := writeCall(w, b, newLockCall("db", 1, time.Hour))
	if err != nil || waiting.LockTick == nil || !worlds.IsLockTickID(waiting.LockTick.ID) || waiting.LockTick.At.Before(time.Now().Add(-time.Second)) {
		t.Fatalf("a waiting call = %+v, %v, want a tick", waiting, err)
	}
	// Only the lock writes that ask for ticks name them: a release hands
	// its slot on and names none.
	released, err := writeCall(w, a, lockReleased(call.CorrelationID, tokenOf(t, held)))
	if err != nil || len(released.LockHandoffs) != 1 || released.LockTick != nil {
		t.Fatalf("release = %+v, %v, want a handoff and no tick", released, err)
	}
	// Once it claims the slot, nothing waits.
	claimed, err := writeCall(w, b, lockAcquired(t, w, b, waiting))
	if err != nil || claimed.EventType != worlds.EventTypeLockAcquired || claimed.LockTick != nil {
		t.Fatalf("claim = %+v, %v, want lock_acquired and no tick", claimed, err)
	}
}

// newCallRun creates a running run that may make rate limit and lock calls.
func newCallRun(t *testing.T, w *World) worlds.RunID {
	t.Helper()
	runID := worlds.NewRunID()
	if _, err := w.EventsCreateRun(context.Background(), worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "lockWorkflow", DeploymentID: "dpl_lock", Input: []byte(`[]`)}); err != nil {
		t.Fatal(err)
	}
	commitCall(t, w, runID, worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted})
	return runID
}

// write appends event to the run in band, at the run's current count.
func writeCall(w *World, runID worlds.RunID, event worlds.EventsCreateRequest) (worlds.EventResult, error) {
	page, err := w.EventsList(context.Background(), worlds.EventsListParams{RunID: runID})
	if err != nil {
		return worlds.EventResult{}, err
	}
	count := page.Snapshot.SeqInBand
	return w.EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: runID, Event: event, InBand: true, ExpectedSeqInBand: new(count)})
}

// commit writes event in band and fails the test unless it commits.
func commitCall(t *testing.T, w *World, runID worlds.RunID, event worlds.EventsCreateRequest) worlds.EventResult {
	t.Helper()
	result, err := writeCall(w, runID, event)
	if err != nil {
		t.Fatalf("%s %s: %v", event.EventType, event.CorrelationID, err)
	}
	return result
}

// complete completes the run in band.
func complete(t *testing.T, w *World, runID worlds.RunID) worlds.EventResult {
	t.Helper()
	return commitCall(t, w, runID, worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCompleted, Data: jsonData(worlds.EventTypeRunCompleted, `{"output":null}`)})
}

// calls numbers the calls the tests make.
var calls atomic.Int64

// nextCall returns a new call's correlation ID with prefix.
func nextCall(prefix string) string {
	return fmt.Sprintf("%s_%026d", prefix, calls.Add(1))
}

// lockCreated returns a new lock call's lock_created request.
func newLockCall(key string, concurrency uint64, lease time.Duration) worlds.EventsCreateRequest {
	data, _ := worlds.MarshalEventData(worlds.EventTypeLockCreated, worlds.DataLockCreated{Key: key, Concurrency: concurrency, LeaseTTLMs: uint64(lease.Milliseconds()), CreatorMessageID: "msg_1", LockTicks: true})
	return worlds.EventsCreateRequest{EventType: worlds.EventTypeLockCreated, CorrelationID: nextCall("lock"), Data: data, SpecVersion: worlds.SpecVersionLocks}
}

// lockAcquired returns the lock_acquired a waiting call writes once woken.
func lockAcquired(t *testing.T, w *World, runID worlds.RunID, waiting worlds.EventResult) worlds.EventsCreateRequest {
	t.Helper()
	slot := slotOf(t, waiting)
	data, _ := worlds.MarshalEventData(worlds.EventTypeLockAcquired, worlds.DataLockAcquired{CreatedSlot: &slot, LockTicks: true})
	return worlds.EventsCreateRequest{EventType: worlds.EventTypeLockAcquired, CorrelationID: correlationOf(t, w, runID, waiting), Data: data, SpecVersion: worlds.SpecVersionLocks}
}

// lockReleased returns a lock call's lock_released of token.
func lockReleased(correlationID string, token uint64) worlds.EventsCreateRequest {
	data, _ := worlds.MarshalEventData(worlds.EventTypeLockReleased, worlds.DataLockReleased{FencingToken: token})
	return worlds.EventsCreateRequest{EventType: worlds.EventTypeLockReleased, CorrelationID: correlationID, Data: data, SpecVersion: worlds.SpecVersionLocks}
}

// withData returns event with fields set in its Data.
func withCallData(t *testing.T, event worlds.EventsCreateRequest, fields map[string]any) worlds.EventsCreateRequest {
	t.Helper()
	merged := decode[map[string]any](t, event.EventType, event.Data)
	if event.EventType == worlds.EventTypeLockAcquired || event.EventType == worlds.EventTypeRateAcquired {
		merged = map[string]any{}
	}
	for key, value := range fields {
		merged[key] = value
	}
	event.Data = eventData(t, event.EventType, merged)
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
	event, err := w.EventsGet(context.Background(), worlds.EventsGetParams{RunID: runID, EventID: result.EventID})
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
	return *decode[worlds.DataLockAcquired](t, result.EventType, result.Data).FencingToken
}

// decode returns data decoded as T.
func decode[T any](t *testing.T, eventType worlds.EventType, data []byte) T {
	t.Helper()
	var value T
	if err := worlds.UnmarshalEventData(eventType, data, &value); err != nil {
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

// callWorld opens a World whose deliveries do nothing, for tests that drive
// its lock and rate limit calls directly.
func callWorld(t *testing.T) *World {
	t.Helper()
	return storageWorld(t, Config{Dir: t.TempDir()})
}

// lockStateOf returns the state of the World's lock key.
func lockStateOf(t *testing.T, w *World, key string) worlds.LockKeyState {
	t.Helper()
	var state worlds.LockKeyState
	if err := w.read(context.Background(), func(s *store) error {
		var err error
		state, err = s.getLockState(key, w.tag)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return state
}

// setLockState replaces the state of the World's lock key.
func setLockState(t *testing.T, w *World, key string, state worlds.LockKeyState) {
	t.Helper()
	if err := w.write(context.Background(), func(s *store) error { return s.setLockState(key, w.tag, state) }); err != nil {
		t.Fatal(err)
	}
}

// lockCallOf returns the run's lock call as the World recorded it, or nil.
func lockCallOf(t *testing.T, w *World, runID worlds.RunID, correlationID string) *lockCall {
	t.Helper()
	var call *lockCall
	if err := w.read(context.Background(), func(s *store) error {
		var err error
		call, err = s.getLockCall(runID, correlationID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return call
}

// closeLockCall records that a lock call ended as closed says.
func closeLockCall(t *testing.T, w *World, closed worlds.LockClosedCall) {
	t.Helper()
	doc, err := json.Marshal(closed)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.write(context.Background(), func(s *store) error {
		return s.exec("UPDATE lock_calls SET closed = ? WHERE run_id = ? AND correlation_id = ?", string(doc), string(closed.RunID), closed.CorrelationID)
	}); err != nil {
		t.Fatal(err)
	}
}

// setSpecVersion changes the spec version the run was created at.
func setSpecVersion(t *testing.T, w *World, runID worlds.RunID, version int) {
	t.Helper()
	if err := w.write(context.Background(), func(s *store) error {
		run, err := s.getRun(runID)
		if err != nil {
			return err
		}
		run.SpecVersion = version
		return s.putRun(run)
	}); err != nil {
		t.Fatal(err)
	}
}

// lastEvent returns the last event of the run's log.
func lastEvent(t *testing.T, w *World, runID worlds.RunID) worlds.Event {
	t.Helper()
	page, err := w.EventsList(context.Background(), worlds.EventsListParams{RunID: runID, Pagination: worlds.PaginationOptions{SortOrder: worlds.SortOrderDescending, Limit: 1}})
	if err != nil || len(page.Data) == 0 {
		t.Fatalf("events of %s: %+v err=%v", runID, page, err)
	}
	return page.Data[0]
}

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
	if raceEnabled() {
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

// raceEnabled reports whether the race detector is on, which slows the
// tests that fill a limit by many times.
func raceEnabled() bool {
	info, ok := debug.ReadBuildInfo()
	return ok && slices.Contains(info.Settings, debug.BuildSetting{Key: "-race", Value: "true"})
}
