package worlds_test

import (
	"encoding/json"
	"errors"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

const lockT0 = 1_900_000_000_000

func TestValidateLockCallAcceptsTheBoundsAndRefusesPastThem(t *testing.T) {
	ok := worlds.LockCall{Key: "k", Concurrency: 1, LeaseTTL: worlds.MinLockLease}
	if err := worlds.ValidateLockCall(ok, false); err != nil {
		t.Fatalf("ValidateLockCall(%+v) = %v, want nil", ok, err)
	}
	// The longest lease is 1 day.
	if worlds.MaxLockLease != 24*time.Hour {
		t.Fatalf("MaxLockLease = %v, want 24h", worlds.MaxLockLease)
	}
	longest := ok
	longest.LeaseTTL = worlds.MaxLockLease
	if err := worlds.ValidateLockCall(longest, false); err != nil {
		t.Fatalf("ValidateLockCall(%+v) = %v, want nil", longest, err)
	}
	for _, change := range []func(*worlds.LockCall){
		func(c *worlds.LockCall) { c.Key = "" },
		func(c *worlds.LockCall) { c.Key = strings.Repeat("k", worlds.MaxLockKeyBytes+1) },
		func(c *worlds.LockCall) { c.Concurrency = 0 },
		func(c *worlds.LockCall) { c.Concurrency = 1 << 53 }, // past the largest safe integer
		func(c *worlds.LockCall) { c.LeaseTTL = worlds.MinLockLease - time.Millisecond },
		func(c *worlds.LockCall) { c.LeaseTTL = worlds.MaxLockLease + time.Millisecond },
		func(c *worlds.LockCall) { c.LeaseTTL = worlds.MinLockLease + time.Microsecond },
	} {
		bad := ok
		change(&bad)
		if err := worlds.ValidateLockCall(bad, false); !errors.Is(err, worlds.ErrLockCallInvalid) {
			t.Errorf("ValidateLockCall(%+v) = %v, want ErrLockCallInvalid", bad, err)
		}
	}
}

func TestValidateLockCallShowsTheRefusedNumber(t *testing.T) {
	ok := worlds.LockCall{Key: "k", Concurrency: 1, LeaseTTL: worlds.MinLockLease}
	for _, test := range []struct {
		change func(*worlds.LockCall)
		suffix string
	}{
		{func(c *worlds.LockCall) { c.Concurrency = 0 }, "got 0"},
		{func(c *worlds.LockCall) { c.LeaseTTL = time.Millisecond }, "got 1 ms"},
		{func(c *worlds.LockCall) { c.LeaseTTL = worlds.MinLockLease + 500*time.Microsecond }, "got 60000.5 ms"},
	} {
		bad := ok
		test.change(&bad)
		err := worlds.ValidateLockCall(bad, false)
		if err == nil || !strings.HasSuffix(err.Error(), test.suffix) || !strings.HasPrefix(err.Error(), "workflow: ") {
			t.Errorf("ValidateLockCall(%+v) = %v, want a workflow error ending in %q", bad, err, test.suffix)
		}
	}
}

func TestValidateLockCallRefusesAKeyThatIsNotWellFormed(t *testing.T) {
	ok := worlds.LockCall{Key: "k", Concurrency: 1, LeaseTTL: worlds.MinLockLease}
	// Lone surrogates, and what cutting through an emoji leaves: each would
	// be U+FFFD, so two such keys would be one.
	for _, key := range []string{"x\xed\xa0\x80y", "x\xed\xb0\x80y", "\xed\xa0\xbd", "a😀"[:2], "\xff"} {
		call := ok
		call.Key = key
		err := worlds.ValidateLockCall(call, false)
		if err == nil || err.Error() != "workflow: lock key must be well-formed, it holds a lone surrogate or invalid UTF-8" {
			t.Errorf("ValidateLockCall(%q) = %v, want the well-formed refusal", key, err)
		}
	}
	for _, key := range []string{"😀", "a😀b", "é"} {
		call := ok
		call.Key = key
		if err := worlds.ValidateLockCall(call, false); err != nil {
			t.Errorf("ValidateLockCall(%q) = %v, want nil", key, err)
		}
	}
}

func TestValidateLockCallRefusesAReservedKeyUnlessTheCallOptsIn(t *testing.T) {
	ok := worlds.LockCall{Key: "k", Concurrency: 1, LeaseTTL: worlds.MinLockLease}
	// The same namespace as rate limit keys.
	if worlds.ReservedLockKeyPrefix != worlds.ReservedRateLimitKeyPrefix {
		t.Fatalf("ReservedLockKeyPrefix = %q, want %q", worlds.ReservedLockKeyPrefix, worlds.ReservedRateLimitKeyPrefix)
	}
	reserved := ok
	reserved.Key = "$sdk.internal"
	err := worlds.ValidateLockCall(reserved, false)
	want := `workflow: lock key "$sdk.internal" starts with the reserved prefix "$", which is reserved for Workflow SDK libraries: set allowReservedKey only if the caller is one`
	if !errors.Is(err, worlds.ErrLockCallInvalid) || err.Error() != want {
		t.Fatalf("ValidateLockCall(%q) = %v, want %s", reserved.Key, err, want)
	}
	if err := worlds.ValidateLockCall(reserved, true); err != nil {
		t.Fatalf("ValidateLockCall(%q, true) = %v, want nil", reserved.Key, err)
	}
	// Only a leading $ is reserved.
	for _, key := range []string{"a$b", "k$", "k"} {
		call := ok
		call.Key = key
		if err := worlds.ValidateLockCall(call, false); err != nil {
			t.Errorf("ValidateLockCall(%q) = %v, want nil", key, err)
		}
	}
	// A long key is cut in the message.
	long := ok
	long.Key = "$" + strings.Repeat("x", 200)
	if err := worlds.ValidateLockCall(long, false); err == nil || !strings.Contains(err.Error(), `lock key "$`+strings.Repeat("x", 63)+`" starts with`) {
		t.Fatalf("ValidateLockCall(long) = %v, want the key cut to 64 units", err)
	}
}

func TestValidateLockCallSetsNoUpperBoundOnConcurrency(t *testing.T) {
	for _, concurrency := range []uint64{256, 257, 1_024, 1_025, 1<<53 - 1} {
		call := worlds.LockCall{Key: "k", Concurrency: concurrency, LeaseTTL: worlds.MinLockLease}
		if err := worlds.ValidateLockCall(call, false); err != nil {
			t.Errorf("ValidateLockCall(concurrency %d) = %v, want nil", concurrency, err)
		}
	}
}

func TestDecideLockAcquireHoldsWhileThereIsRoomThenQueuesInOrder(t *testing.T) {
	key := newLockKey()
	a := key.acquire("a", lockT0, 2).Result
	if a.Status != worlds.LockCallHeld || a.FencingToken != 1 || !a.LeaseExpiresAt.Equal(lockAt(lockT0).Add(worlds.DefaultLockLease)) {
		t.Fatalf("a = %+v, want held with token 1 until the lease", a)
	}
	if b := key.acquire("b", lockT0, 2).Result; b.Status != worlds.LockCallHeld {
		t.Fatalf("b = %+v, want held", b)
	}
	if c := key.acquire("c", lockT0, 2).Result; c.Status != worlds.LockCallQueued || !c.RetryAt.Equal(lockAt(lockT0).Add(worlds.LockNearHeadBackstop)) {
		t.Fatalf("c = %+v, want queued until the near-head backstop", c)
	}
	if d := key.acquire("d", lockT0, 2).Result; d.Status != worlds.LockCallQueued {
		t.Fatalf("d = %+v, want queued", d)
	}
	if held := key.held(); held != 2 {
		t.Fatalf("held = %d, want 2", held)
	}
}

func TestDecideLockAcquireClaimsAReleasedSlotWithItsToken(t *testing.T) {
	key := newLockKey()
	key.acquire("a", lockT0, 1)
	key.acquire("b", lockT0, 1)
	key.acquire("c", lockT0, 1)
	released := key.release("a", lockT0+1, key.token("a"))
	if released.Result != (worlds.LockReleaseResult{Released: true}) {
		t.Fatalf("release = %+v, want released", released.Result)
	}
	want := []worlds.LockHandoff{{RunID: "b", CorrelationID: "lock_1", FencingToken: 2, WorkflowName: "wf_b"}}
	if !reflect.DeepEqual(released.Handoffs, want) {
		t.Fatalf("handoffs = %+v, want %+v", released.Handoffs, want)
	}
	claimed := key.acquire("b", lockT0+2, 1)
	if claimed.Result.Status != worlds.LockCallHeld || claimed.Result.FencingToken != 2 {
		t.Fatalf("claim = %+v, want held with token 2", claimed.Result)
	}
	// Claiming its own grant hands nothing to anyone.
	if len(claimed.Handoffs) != 0 {
		t.Fatalf("claim handoffs = %+v, want none", claimed.Handoffs)
	}
	if status := key.status("c"); status != "queued" {
		t.Fatalf("c is %s, want queued", status)
	}
}

func TestDecideLockAcquireConvergesOnItsOwnEntry(t *testing.T) {
	key := newLockKey()
	first := key.acquire("a", lockT0, 2).Result
	again := key.acquire("a", lockT0+1, 2).Result
	if !reflect.DeepEqual(again, first) {
		t.Fatalf("asked again = %+v, want %+v", again, first)
	}
	if held := key.held(); held != 1 {
		t.Fatalf("held = %d, want 1", held)
	}
}

func TestDecideLockAcquireAdmitsEachCallAgainstItsOwnLimitInOrder(t *testing.T) {
	key := newLockKey()
	key.acquire("a", lockT0, 2)
	// A call that asks for 1 cannot go while one slot is used.
	if b := key.acquire("b", lockT0, 1).Result; b.Status != worlds.LockCallQueued {
		t.Fatalf("b = %+v, want queued", b)
	}
	// And nobody behind it is served first.
	if c := key.acquire("c", lockT0, 2).Result; c.Status != worlds.LockCallQueued {
		t.Fatalf("c = %+v, want queued", c)
	}
	key.release("a", lockT0+1, key.token("a"))
	// b first; c, asking for 2, then fits beside it.
	if key.status("b") != "granted" || key.status("c") != "granted" {
		t.Fatalf("b is %s and c is %s, want both granted", key.status("b"), key.status("c"))
	}
	if key.token("b") != 2 || key.token("c") != 3 {
		t.Fatalf("tokens = %d, %d, want 2, 3", key.token("b"), key.token("c"))
	}
}

func TestDecideLockAcquireNeverAnswersHeldOnAnExpiredLease(t *testing.T) {
	key := newLockKey()
	key.acquire("a", lockT0, 1)
	got := key.acquire("a", lockT0+worlds.DefaultLockLease.Milliseconds(), 1).Result
	if got != (worlds.LockCallState{Status: worlds.LockCallClosed, Reason: worlds.LockClosedExpired}) {
		t.Fatalf("asked again = %+v, want closed as expired", got)
	}
}

func TestDecideLockAcquireRefusesANewCallOnceTheWaitlistIsFull(t *testing.T) {
	key := newLockKey()
	key.acquire("holder", lockT0, 1)
	// The waitlist filled to its cap, written straight into the state.
	for index := range worlds.MaxLockWaiters {
		key.state.LastSeq++
		key.state.Entries = append(key.state.Entries, worlds.LockEntry{
			RunID:         worlds.RunID("w" + strconv.Itoa(index)),
			CorrelationID: "lock_1",
			Status:        worlds.LockEntryQueued,
			Concurrency:   1,
			LeaseTTL:      worlds.DefaultLockLease,
			Seq:           key.state.LastSeq,
		})
	}
	refused := key.acquire("late", lockT0+1, 1)
	if refused.Result.Status != worlds.LockCallWaitlistFull {
		t.Fatalf("late = %+v, want waitlist_full", refused.Result)
	}
	if _, ok := refused.State.Entries.Get(worlds.LockEntryID("late", "lock_1")); ok {
		t.Fatal("the refused call has an entry")
	}
}

func TestDecideLockAcquireTakesASmallerWaitlistCap(t *testing.T) {
	key := newLockKey()
	key.acquire("holder", lockT0, 1)
	key.acquire("w0", lockT0, 1)
	key.acquire("w1", lockT0, 1)
	ask := func(maxWaiters int) worlds.LockCallStatus {
		return worlds.DecideLockAcquire(key.state, worlds.LockAcquireRequest{
			RunID:         "late",
			CorrelationID: "lock_1",
			Concurrency:   1,
			LeaseTTL:      worlds.DefaultLockLease,
			MaxWaiters:    maxWaiters,
		}, lockAt(lockT0+1)).Result.Status
	}
	if got := ask(2); got != worlds.LockCallWaitlistFull {
		t.Fatalf("with a cap of 2 = %s, want waitlist_full", got)
	}
	if got := ask(3); got != worlds.LockCallQueued {
		t.Fatalf("with a cap of 3 = %s, want queued", got)
	}
	if got := ask(0); got != worlds.LockCallQueued {
		t.Fatalf("with the default cap = %s, want queued", got)
	}
}

func TestDecideLockAcquireFreesAnExpiredLeaseForTheNextWrite(t *testing.T) {
	key := newLockKey()
	lease := worlds.DefaultLockLease.Milliseconds()
	key.acquire("a", lockT0, 1)
	key.acquire("b", lockT0, 1)
	key.acquire("c", lockT0+lease, 1)
	if key.status("a") != "closed" || key.status("b") != "granted" {
		t.Fatalf("a is %s and b is %s, want closed and granted", key.status("a"), key.status("b"))
	}
	if got := key.release("a", lockT0+lease+1, key.token("a")).Result; got != (worlds.LockReleaseResult{LeaseExpired: true}) {
		t.Fatalf("late release = %+v, want the lease expired", got)
	}
}

func TestLockGraceKeepsAGrantUntilItsWaitersRetryTime(t *testing.T) {
	key := newLockKey()
	key.acquire("a", lockT0, 1)
	key.acquire("slow", lockT0, 1)
	key.acquire("next", lockT0, 1)
	key.release("a", lockT0+1, key.token("a"))
	if key.status("slow") != "granted" {
		t.Fatalf("slow is %s, want granted", key.status("slow"))
	}
	// Past the grace, but not past slow's own retry time.
	key.acquire("next", lockT0+1+worlds.LockGrantGrace.Milliseconds(), 1)
	if key.status("slow") != "granted" {
		t.Fatalf("slow is %s before its retry time, want granted", key.status("slow"))
	}
	due := lockT0 + (worlds.LockNearHeadBackstop + worlds.LockRetrySlack).Milliseconds()
	key.acquire("next", due, 1)
	// The slot went to next, which was asking, and so holds it at once.
	if key.status("slow") != "queued" || key.status("next") != "held" {
		t.Fatalf("slow is %s and next is %s, want queued and held", key.status("slow"), key.status("next"))
	}
}

func TestLockGraceLetsAWaiterClaimItsOwnGrantHoweverLate(t *testing.T) {
	key := newLockKey()
	key.acquire("a", lockT0, 1)
	key.acquire("slow", lockT0, 1)
	key.release("a", lockT0+1, key.token("a"))
	if got := key.acquire("slow", lockT0+10*60_000, 1).Result; got.Status != worlds.LockCallHeld {
		t.Fatalf("late claim = %+v, want held", got)
	}
}

func TestLockGraceRanOutCapsTheWaitForARetryTime(t *testing.T) {
	now := lockAt(lockT0).Add(worlds.LockNearHeadBackstop + worlds.LockRetrySlack)
	for _, retryAt := range []time.Time{lockAt(lockT0).Add(time.Hour), {}} {
		entry := worlds.LockEntry{
			RunID:         "r",
			CorrelationID: "c",
			Status:        worlds.LockEntryGranted,
			Concurrency:   1,
			LeaseTTL:      worlds.MinLockLease,
			GrantedAt:     lockAt(lockT0),
			RetryAt:       retryAt,
		}
		if !worlds.LockGraceRanOut(entry, now) {
			t.Errorf("LockGraceRanOut(retry at %v) = false, want true", retryAt)
		}
	}
}

func TestDecideLockReleaseRecordsAReleaseMadeAgain(t *testing.T) {
	key := newLockKey()
	key.acquire("a", lockT0, 1)
	token := key.token("a")
	key.release("a", lockT0+1, token)
	if got := key.release("a", lockT0+2, token).Result; got != (worlds.LockReleaseResult{Released: true}) {
		t.Fatalf("release again = %+v, want released", got)
	}
}

func TestDecideLockReleaseRefusesATokenTheCallNeverHeld(t *testing.T) {
	key := newLockKey()
	key.acquire("a", lockT0, 1)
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

func TestLockClosedCallsLeaveTheKeyState(t *testing.T) {
	key := newLockKey()
	for index := range int64(50) {
		run := "r" + strconv.FormatInt(index, 10)
		key.acquire(run, lockT0+index, 1)
		key.release(run, lockT0+index, key.token(run))
	}
	if key.state.LastToken != 50 || key.state.LastSeq != 0 || len(key.state.Entries) != 0 {
		t.Fatalf("state = %+v, want only the counters", key.state)
	}
	if len(key.closed) != 50 {
		t.Fatalf("closed = %d, want 50", len(key.closed))
	}
	// Tokens still go up after every holder has left.
	if got := key.acquire("next", lockT0+100, 1).Result; got.Status != worlds.LockCallHeld || got.FencingToken != 51 {
		t.Fatalf("next = %+v, want held with token 51", got)
	}
}

func TestLockClosedCallAnswersAReleaseLongAfterItsLeaseExpired(t *testing.T) {
	key := newLockKey()
	lease := worlds.DefaultLockLease.Milliseconds()
	key.acquire("a", lockT0, 1)
	token := key.token("a")
	key.acquire("b", lockT0, 1)
	// b's write, past a's lease, closes a and hands b the slot.
	key.acquire("b", lockT0+lease, 1)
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

func TestDecideLockCloseReclaimsAHeldSlotAndHandsItOn(t *testing.T) {
	key := newLockKey()
	key.acquire("a", lockT0, 1)
	key.acquire("b", lockT0, 1)
	closed := key.close("a", lockT0+1)
	if len(closed.Handoffs) != 1 || closed.Handoffs[0].RunID != "b" {
		t.Fatalf("handoffs = %+v, want b", closed.Handoffs)
	}
	if key.status("a") != "closed" {
		t.Fatalf("a is %s, want closed", key.status("a"))
	}
}

func TestDecideLockCloseLeavesATombstoneForALaterAcquire(t *testing.T) {
	key := newLockKey()
	key.close("late", lockT0)
	if got := key.acquire("late", lockT0+1, 1).Result; got != (worlds.LockCallState{Status: worlds.LockCallClosed, Reason: worlds.LockClosedReclaimed}) {
		t.Fatalf("late acquire = %+v, want closed as reclaimed", got)
	}
	if held := key.held(); held != 0 {
		t.Fatalf("held = %d, want 0", held)
	}
}

func TestLockStateEventDataMapsEachStateToItsEvent(t *testing.T) {
	call := worlds.LockCall{Key: "k", Concurrency: 1, LeaseTTL: worlds.MinLockLease}
	eventType, data := worlds.LockStateEventData(call, worlds.LockCallState{
		Status:         worlds.LockCallHeld,
		FencingToken:   3,
		HeldAt:         lockAt(lockT0),
		LeaseExpiresAt: lockAt(lockT0 + 60_000),
	})
	acquired, ok := data.(worlds.DataLockAcquired)
	if eventType != worlds.EventTypeLockAcquired || !ok || *acquired.FencingToken != 3 || *acquired.Key != "k" || *acquired.LeaseTTLMs != 60_000 || !acquired.LeaseExpiresAt.Equal(lockAt(lockT0+60_000)) {
		t.Fatalf("held = %s %+v, want lock_acquired with the slot", eventType, data)
	}
	eventType, data = worlds.LockStateEventData(call, worlds.LockCallState{Status: worlds.LockCallQueued, RetryAt: lockAt(lockT0)})
	if created, ok := data.(worlds.DataLockCreated); eventType != worlds.EventTypeLockCreated || !ok || created.RetryAt == nil || !created.RetryAt.Equal(lockAt(lockT0)) || created.Key != "k" {
		t.Fatalf("queued = %s %+v, want lock_created with retryAt", eventType, data)
	}
	eventType, data = worlds.LockStateEventData(call, worlds.LockCallState{Status: worlds.LockCallWaitlistFull})
	if failed, ok := data.(worlds.DataLockFailed); eventType != worlds.EventTypeLockFailed || !ok || failed.Reason != "waitlist_full" {
		t.Fatalf("waitlist full = %s %+v, want lock_failed of waitlist_full", eventType, data)
	}
	eventType, data = worlds.LockStateEventData(call, worlds.LockCallState{Status: worlds.LockCallClosed, Reason: worlds.LockClosedReclaimed})
	if failed, ok := data.(worlds.DataLockFailed); eventType != worlds.EventTypeLockFailed || !ok || failed.Reason != "reclaimed" {
		t.Fatalf("closed = %s %+v, want lock_failed of reclaimed", eventType, data)
	}
}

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
