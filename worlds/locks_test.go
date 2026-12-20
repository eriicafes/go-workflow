package worlds_test

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

const lockT0 = 1_900_000_000_000

func TestLockKeyStateKeepsItsShapeAndEntryOrderAsJSON(t *testing.T) {
	empty, err := json.Marshal(worlds.LockKeyState{})
	if err != nil || string(empty) != `{"lastToken":0,"lastSeq":0,"entries":{}}` {
		t.Fatalf("empty state = %s, %v", empty, err)
	}
	key := newLockKey()
	key.acquire("b", lockT0, 1)
	key.acquire("a", lockT0, 1)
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
	closed := key.closedCall("b")
	if closed != nil {
		t.Fatalf("b closed = %+v, want open", closed)
	}
	key.release("b", lockT0+1, key.token("b"))
	encoded, err = json.Marshal(*key.closedCall("b"))
	if err != nil || string(encoded) != `{"runId":"b","correlationId":"lock_1","reason":"released","fencingToken":1,"closedAtMs":1900000000001}` {
		t.Fatalf("closed call = %s, %v", encoded, err)
	}
	var call worlds.LockClosedCall
	if err := json.Unmarshal(encoded, &call); err != nil || !reflect.DeepEqual(call, *key.closedCall("b")) {
		t.Fatalf("decoded closed call = %+v, %v", call, err)
	}
}

// lockKey drives one key call by call, as a World would: the key's state,
// and each call's closed result kept beside it, passed back on its writes.
type lockKey struct {
	state  worlds.LockKeyState
	closed map[string]worlds.LockClosedCall
}

func newLockKey() *lockKey {
	return &lockKey{closed: map[string]worlds.LockClosedCall{}}
}

func (k *lockKey) keep(state worlds.LockKeyState, closed []worlds.LockClosedCall) {
	k.state = state
	for _, call := range closed {
		k.closed[worlds.LockEntryID(call.RunID, call.CorrelationID)] = call
	}
}

func (k *lockKey) closedCall(run string) *worlds.LockClosedCall {
	if call, ok := k.closed[worlds.LockEntryID(worlds.RunID(run), "lock_1")]; ok {
		return &call
	}
	return nil
}

func (k *lockKey) acquire(run string, nowMs int64, concurrency uint64) worlds.LockDecision[worlds.LockCallState] {
	decision := worlds.DecideLockAcquire(k.state, worlds.LockAcquireRequest{
		RunID:         worlds.RunID(run),
		CorrelationID: "lock_1",
		Concurrency:   concurrency,
		LeaseTTL:      worlds.DefaultLockLease,
		Wake:          worlds.LockWake{WorkflowName: "wf_" + run},
		Closed:        k.closedCall(run),
	}, lockAt(nowMs))
	k.keep(decision.State, decision.Closed)
	return decision
}

func (k *lockKey) release(run string, nowMs int64, token uint64) worlds.LockDecision[worlds.LockReleaseResult] {
	decision := worlds.DecideLockRelease(k.state, worlds.LockCallRef{RunID: worlds.RunID(run), CorrelationID: "lock_1", Closed: k.closedCall(run)}, token, lockAt(nowMs))
	k.keep(decision.State, decision.Closed)
	return decision
}

func (k *lockKey) close(run string, nowMs int64) worlds.LockDecision[struct{}] {
	decision := worlds.DecideLockClose(k.state, worlds.LockCallRef{RunID: worlds.RunID(run), CorrelationID: "lock_1", Closed: k.closedCall(run)}, worlds.LockClosedReclaimed, lockAt(nowMs))
	k.keep(decision.State, decision.Closed)
	return decision
}

// status is the call's entry status, "closed" once it ended, or "" for a
// call the key never saw.
func (k *lockKey) status(run string) string {
	if entry, ok := k.state.Entries.Get(worlds.LockEntryID(worlds.RunID(run), "lock_1")); ok {
		return string(entry.Status)
	}
	if k.closedCall(run) != nil {
		return "closed"
	}
	return ""
}

func (k *lockKey) token(run string) uint64 {
	if entry, ok := k.state.Entries.Get(worlds.LockEntryID(worlds.RunID(run), "lock_1")); ok {
		return entry.FencingToken
	}
	if call := k.closedCall(run); call != nil {
		return call.FencingToken
	}
	return 0
}

func (k *lockKey) held() int {
	held := 0
	for _, entry := range k.state.Entries {
		if entry.Status == worlds.LockEntryHeld || entry.Status == worlds.LockEntryGranted {
			held++
		}
	}
	return held
}

// lockAt returns the instant ms milliseconds since the Unix epoch.
func lockAt(ms int64) time.Time {
	return time.UnixMilli(ms).UTC()
}
