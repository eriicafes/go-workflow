package localworld

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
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
	// Any lock answer names it while the deployment has calls waiting,
	// a call handed a slot it has not claimed among them.
	released, err := writeCall(w, a, lockReleased(call.CorrelationID, tokenOf(t, held)))
	if err != nil || len(released.LockHandoffs) != 1 || released.LockTick == nil || released.LockTick.ID != waiting.LockTick.ID {
		t.Fatalf("release = %+v, %v, want a handoff and the key's tick", released, err)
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
	return w.EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: runID, Event: event, InBand: true, ExpectedSeqInBand: count})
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
