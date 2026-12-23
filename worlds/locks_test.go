package worlds_test

import (
	"encoding/json"
	"reflect"
	"strconv"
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

func TestDecideLockReleaseHandsTheSlotToTheQueuesHead(t *testing.T) {
	key := newLockKey()
	key.hold("a", lockT0)
	key.wait("b", lockT0)
	key.wait("c", lockT0)
	released := key.release("a", lockT0+1, key.token("a"))
	if released.Result != (worlds.LockReleaseResult{Released: true}) {
		t.Fatalf("release = %+v, want released", released.Result)
	}
	if len(released.Handoffs) != 1 || released.Handoffs[0].RunID != "b" || released.Handoffs[0].FencingToken != 2 {
		t.Fatalf("handoffs = %+v, want b with token 2", released.Handoffs)
	}
	if key.status("a") != "closed" || key.status("b") != "granted" || key.status("c") != "queued" {
		t.Fatalf("a is %s, b is %s and c is %s, want closed, granted and queued", key.status("a"), key.status("b"), key.status("c"))
	}
}

func TestDecideLockReleaseOnATickClosesAnExpiredLease(t *testing.T) {
	key := newLockKey()
	key.hold("a", lockT0)
	key.wait("b", lockT0)
	ticked := key.tick(lockT0 + lockLease.Milliseconds())
	if len(ticked.Closed) != 1 || ticked.Closed[0].Reason != worlds.LockClosedExpired {
		t.Fatalf("closed = %+v, want a expired", ticked.Closed)
	}
	if key.status("a") != "closed" || key.status("b") != "granted" {
		t.Fatalf("a is %s and b is %s, want closed and granted", key.status("a"), key.status("b"))
	}
}

// SDK: packages/world/src/locks.test.ts > the grace > keeps a grant until its waiter's retry time, then sends it back
func TestSDKLockGraceKeepsAGrantUntilItsWaitersRetryTime(t *testing.T) {
	key := newLockKey()
	key.hold("a", lockT0)
	key.wait("slow", lockT0+worlds.LockNearHeadBackstop.Milliseconds())
	key.wait("next", lockT0+worlds.LockNearHeadBackstop.Milliseconds())
	key.release("a", lockT0+1, key.token("a"))
	if key.status("slow") != "granted" {
		t.Fatalf("slow is %s, want granted", key.status("slow"))
	}
	// Past the grace, but not past slow's own retry time.
	key.tick(lockT0 + 1 + worlds.LockGrantGrace.Milliseconds())
	if key.status("slow") != "granted" {
		t.Fatalf("slow is %s before its retry time, want granted", key.status("slow"))
	}
	due := lockT0 + 1 + (worlds.LockNearHeadBackstop + worlds.LockRetrySlack).Milliseconds()
	key.tick(due)
	if key.status("slow") != "queued" || key.status("next") != "granted" {
		t.Fatalf("slow is %s and next is %s, want queued and granted", key.status("slow"), key.status("next"))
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

// SDK: packages/world/src/locks.test.ts > decideLockRelease > records a release already made under the token again
func TestSDKDecideLockReleaseRecordsAReleaseMadeAgain(t *testing.T) {
	key := newLockKey()
	key.hold("a", lockT0)
	token := key.token("a")
	key.release("a", lockT0+1, token)
	if got := key.release("a", lockT0+2, token).Result; got != (worlds.LockReleaseResult{Released: true}) {
		t.Fatalf("release again = %+v, want released", got)
	}
}

// SDK: packages/world/src/locks.test.ts > decideLockRelease > refuses a token the call never held
func TestSDKDecideLockReleaseRefusesATokenTheCallNeverHeld(t *testing.T) {
	key := newLockKey()
	key.hold("a", lockT0)
	notHeld := worlds.LockReleaseResult{NotHeld: true}
	if got := key.release("a", lockT0+1, 99).Result; got != notHeld {
		t.Fatalf("release of 99 = %+v, want not held", got)
	}
	if got := key.release("nobody", lockT0+1, 1).Result; got != notHeld {
		t.Fatalf("release by nobody = %+v, want not held", got)
	}
	if held := key.held(); held != 1 {
		t.Fatalf("held = %d, want 1", held)
	}
}

// SDK: packages/world/src/locks.test.ts > closed calls > leave the key state, which keeps only open calls and its counters
func TestSDKLockClosedCallsLeaveTheKeyState(t *testing.T) {
	key := newLockKey()
	for index := range int64(50) {
		run := "r" + strconv.FormatInt(index, 10)
		key.hold(run, lockT0+index)
		key.release(run, lockT0+index, key.token(run))
	}
	if key.state.LastToken != 50 || key.state.LastSeq != 0 || len(key.state.Entries) != 0 {
		t.Fatalf("state = %+v, want only the counters", key.state)
	}
	if len(key.closed) != 50 {
		t.Fatalf("closed = %d, want 50", len(key.closed))
	}
}

// SDK: packages/world/src/locks.test.ts > closed calls > answers a release long after another write expired the lease
func TestSDKLockClosedCallAnswersAReleaseLongAfterItsLeaseExpired(t *testing.T) {
	key := newLockKey()
	lease := lockLease.Milliseconds()
	key.hold("a", lockT0)
	token := key.token("a")
	key.wait("b", lockT0)
	// A write past a's lease closes a and hands b the slot.
	key.tick(lockT0 + lease)
	if _, ok := key.state.Entries.Get(worlds.LockEntryID("a", "lock_1")); ok {
		t.Fatal("a is still in the key's state")
	}
	// Weeks later, a's run releases: its kept result answers.
	late := lockT0 + lease + (30 * 24 * time.Hour).Milliseconds()
	if got := key.release("a", late, token).Result; got != (worlds.LockReleaseResult{LeaseExpired: true}) {
		t.Fatalf("late release = %+v, want the lease expired", got)
	}
	if got := key.release("a", late, token+1).Result; got != (worlds.LockReleaseResult{NotHeld: true}) {
		t.Fatalf("late release of another token = %+v, want not held", got)
	}
}

// lockKey drives one key as a World would: the key's state, and each call's
// closed result kept beside it, passed back on its writes. Calls join the
// key's state as the World rules leave them, held or queued.
type lockKey struct {
	state  worlds.LockKeyState
	closed map[string]worlds.LockClosedCall
}

func newLockKey() *lockKey {
	return &lockKey{closed: map[string]worlds.LockClosedCall{}}
}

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

func (k *lockKey) release(run string, nowMs int64, token uint64) worlds.LockDecision[worlds.LockReleaseResult] {
	decision := worlds.DecideLockRelease(k.state, worlds.LockCallRef{RunID: worlds.RunID(run), CorrelationID: "lock_1", Closed: k.closedCall(run)}, token, lockAt(nowMs))
	k.keep(decision.State, decision.Closed)
	return decision
}

// tick runs a lock tick on the key at nowMs: its housekeeping alone.
func (k *lockKey) tick(nowMs int64) worlds.LockDecision[worlds.LockReleaseResult] {
	decision := worlds.DecideLockRelease(k.state, worlds.LockCallRef{}, 0, lockAt(nowMs))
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
