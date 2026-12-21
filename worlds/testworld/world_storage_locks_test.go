package testworld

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
	if _, err := w.EventsCreateRun(context.Background(), worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "lockWorkflow", DeploymentID: "dpl_lock", Input: []byte(`[]`)}); err != nil {
		t.Fatal(err)
	}
	commit(t, w, runID, worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted})
	return runID
}

// write appends event to the run in band, at the run's current count.
func write(w *World, runID worlds.RunID, event worlds.EventsCreateRequest) (worlds.EventResult, error) {
	page, err := w.EventsList(context.Background(), worlds.EventsListParams{RunID: runID})
	if err != nil {
		return worlds.EventResult{}, err
	}
	count := page.Snapshot.SeqInBand
	return w.EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: runID, Event: event, InBand: true, ExpectedSeqInBand: count})
}

// commit writes event in band and fails the test unless it commits.
func commit(t *testing.T, w *World, runID worlds.RunID, event worlds.EventsCreateRequest) worlds.EventResult {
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
	return commit(t, w, runID, worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCompleted, Data: []byte(`{"output":null}`)})
}

// calls numbers the calls the tests make.
var calls atomic.Int64

// nextCall returns a new call's correlation ID with prefix.
func nextCall(prefix string) string {
	return fmt.Sprintf("%s_%026d", prefix, calls.Add(1))
}

// lockCreated returns a new lock call's lock_created request.
func lockCreated(key string, concurrency uint64, lease time.Duration) worlds.EventsCreateRequest {
	data, _ := json.Marshal(worlds.DataLockCreated{Key: key, Concurrency: concurrency, LeaseTTLMs: uint64(lease.Milliseconds()), CreatorMessageID: "msg_1", LockTicks: true})
	return worlds.EventsCreateRequest{EventType: worlds.EventTypeLockCreated, CorrelationID: nextCall("lock"), Data: data, SpecVersion: worlds.SpecVersionLocks}
}

// lockAcquired returns the lock_acquired a waiting call writes once woken.
func lockAcquired(t *testing.T, w *World, runID worlds.RunID, waiting worlds.EventResult) worlds.EventsCreateRequest {
	t.Helper()
	slot := slotOf(t, waiting)
	data, _ := json.Marshal(worlds.DataLockAcquired{CreatedSlot: &slot, LockTicks: true})
	return worlds.EventsCreateRequest{EventType: worlds.EventTypeLockAcquired, CorrelationID: correlationOf(t, w, runID, waiting), Data: data, SpecVersion: worlds.SpecVersionLocks}
}

// lockReleased returns a lock call's lock_released of token.
func lockReleased(correlationID string, token uint64) worlds.EventsCreateRequest {
	data, _ := json.Marshal(worlds.DataLockReleased{FencingToken: token})
	return worlds.EventsCreateRequest{EventType: worlds.EventTypeLockReleased, CorrelationID: correlationID, Data: data, SpecVersion: worlds.SpecVersionLocks}
}

// withData returns event with fields set in its Data.
func withData(t *testing.T, event worlds.EventsCreateRequest, fields map[string]any) worlds.EventsCreateRequest {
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
