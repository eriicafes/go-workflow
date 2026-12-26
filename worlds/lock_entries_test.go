package worlds_test

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

const lockT0 = 1_900_000_000_000

// lockLease is the lease of the calls the tests hold.
const lockLease = time.Hour

func TestLockKeyStateKeepsItsShapeAndEntryOrderAsJSON(t *testing.T) {
	empty, err := json.Marshal(worlds.LockKeyState{})
	if err != nil || string(empty) != `{"lastToken":0,"lastSeq":0,"entries":{}}` {
		t.Fatalf("empty state = %s, %v", empty, err)
	}
	key := newLockKey()
	key.hold("b", lockT0)
	key.wait("a", lockT0+65_000)
	encoded, err := json.Marshal(key.state)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"lastToken":1,"lastSeq":1,"entries":{` +
		`"b#lock_1":{"runId":"b","correlationId":"lock_1","status":"held","concurrency":1,"leaseTtlMs":3600000,"wake":{"workflowName":"wf_b"},"fencingToken":1,"heldAtMs":1900000000000,"leaseExpiresAtMs":1900003600000},` +
		`"a#lock_1":{"runId":"a","correlationId":"lock_1","status":"queued","concurrency":1,"leaseTtlMs":3600000,"wake":{"workflowName":"wf_a"},"seq":1,"retryAtMs":1900000065000}}}`
	if string(encoded) != want {
		t.Fatalf("state = %s\nwant    %s", encoded, want)
	}
	var decoded worlds.LockKeyState
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(decoded, key.state) {
		t.Fatalf("decoded = %+v, want %+v", decoded, key.state)
	}
	closed := worlds.LockClosedCall{RunID: "b", CorrelationID: "lock_1", Reason: worlds.LockClosedReleased, FencingToken: 1, ClosedAt: lockAt(lockT0 + 1)}
	encoded, err = json.Marshal(closed)
	if err != nil || string(encoded) != `{"runId":"b","correlationId":"lock_1","reason":"released","fencingToken":1,"closedAtMs":1900000000001}` {
		t.Fatalf("closed call = %s, %v", encoded, err)
	}
	var call worlds.LockClosedCall
	if err := json.Unmarshal(encoded, &call); err != nil || !reflect.DeepEqual(call, closed) {
		t.Fatalf("decoded closed call = %+v, %v", call, err)
	}
}

// SDK: packages/world/src/locks.test.ts > the grace > caps the wait for a retry time at a near-head backstop
func TestSDKLockGraceRanOutCapsTheWaitForARetryTime(t *testing.T) {
	now := lockAt(lockT0).Add(worlds.LockNearHeadBackstop + worlds.LockRetrySlack)
	for _, retryAt := range []time.Time{lockAt(lockT0).Add(time.Hour), {}} {
		entry := worlds.LockEntry{
			RunID:         "r",
			CorrelationID: "c",
			Status:        worlds.LockEntryGranted,
			Concurrency:   1,
			LeaseTTL:      time.Minute,
			GrantedAt:     lockAt(lockT0),
			RetryAt:       retryAt,
		}
		if !worlds.LockGraceRanOut(entry, now) {
			t.Errorf("LockGraceRanOut(retry at %v) = false, want true", retryAt)
		}
	}
}

// lockKey builds one key's state as the World rules leave it, its calls
// held or queued.
type lockKey struct {
	state worlds.LockKeyState
}

func newLockKey() *lockKey { return &lockKey{} }

// hold adds run's call holding a slot from nowMs.
func (k *lockKey) hold(run string, nowMs int64) {
	k.state.LastToken++
	k.state.Entries = append(k.state.Entries, worlds.LockEntry{
		RunID:          worlds.RunID(run),
		CorrelationID:  "lock_1",
		Status:         worlds.LockEntryHeld,
		Concurrency:    1,
		LeaseTTL:       lockLease,
		Wake:           worlds.LockWake{WorkflowName: "wf_" + run},
		FencingToken:   k.state.LastToken,
		HeldAt:         lockAt(nowMs),
		LeaseExpiresAt: lockAt(nowMs).Add(lockLease),
	})
}

// wait adds run's call to the end of the queue, told to come back at
// retryAtMs.
func (k *lockKey) wait(run string, retryAtMs int64) {
	k.state.LastSeq++
	k.state.Entries = append(k.state.Entries, worlds.LockEntry{
		RunID:         worlds.RunID(run),
		CorrelationID: "lock_1",
		Status:        worlds.LockEntryQueued,
		Concurrency:   1,
		LeaseTTL:      lockLease,
		Wake:          worlds.LockWake{WorkflowName: "wf_" + run},
		Seq:           k.state.LastSeq,
		RetryAt:       lockAt(retryAtMs),
	})
}

// lockAt returns the instant ms milliseconds since the Unix epoch.
func lockAt(ms int64) time.Time {
	return time.UnixMilli(ms).UTC()
}
