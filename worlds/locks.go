package worlds

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

// A lock key admits at most N calls at once, shared by every run of the
// project and environment. Each call asks for its own N, its concurrency,
// and is admitted against it. A call that cannot hold a slot at once waits in
// the key's queue, first come first served, until a slot is handed to it.
//
// A World that admits lock events keeps each key's holders and queue, and
// commits what it decided for a call in place of the request. The Decide
// functions are those decisions on one key's whole state: each takes the
// key's state and returns the new state, never changing its argument, and a
// World stores the result atomically, in one transaction or under one lock on
// the key.
//
// A key's state holds only its open calls, its holders, grants and waiters,
// and its counters, so a write costs the same however many calls the key has
// seen. A call that ends leaves the key's state: the decision returns it in
// LockDecision.Closed, and the World keeps it with the call for as long as
// the call's run lives, and passes it back on a later write of that call.
// That is how a retry, a replay or a late release still learns how its call
// ended.
//
// Every write on a key first does its housekeeping:
//
//  1. close holders whose lease ran out;
//  2. send a grant nobody claimed back to the end of the queue, once the
//     grace, LockGrantGrace, has run out and its waiter has also missed the
//     retry time it was given, or has not come within a near-head backstop of
//     the grant, whichever is sooner, see LockGraceRanOut;
//  3. hand free slots to the queue's heads, in order, while the head fits
//     under its own concurrency.
//
// Every slot handed to a waiter is a LockHandoff: the World returns them with
// the write that made them, and the runtime wakes the waiters' runs.

const (
	// MaxLockKeyBytes is the longest key a lock call may use, in UTF-8 bytes.
	MaxLockKeyBytes = 512
	// ReservedLockKeyPrefix starts the keys reserved for the Workflow SDK's
	// own utilities and libraries, the same namespace as rate limit keys. A
	// call may use one only when it allows reserved keys, see
	// ValidateLockCall.
	ReservedLockKeyPrefix = ReservedRateLimitKeyPrefix
	// MinLockLease and MaxLockLease bound a lock call's lease.
	MinLockLease = time.Minute
	MaxLockLease = 24 * time.Hour
	// DefaultLockLease is the lease of a call that asks for none.
	DefaultLockLease = time.Hour
	// MaxLockWaiters is the most calls that may wait on one key at once.
	MaxLockWaiters = 100_000
	// LockGrantGrace is how long a waiter handed a slot has to claim it
	// before the slot moves on.
	LockGrantGrace = time.Minute
	// LockNearHeadBackstop is the backstop of a waiter near the head of the
	// queue: a little over the grace, so a waiter whose wake was lost comes
	// for its grant before the grace can send it back.
	LockNearHeadBackstop = 65 * time.Second
	// LockRetrySlack is how long past its retry time a waiter's grant is
	// still kept for it.
	LockRetrySlack = 5 * time.Second
	// LockFarBackstop is the backstop of a waiter further back: 5 minutes,
	// plus 5 minutes for every LockBackstopSpread places from the head, up to
	// LockMaxBackstop. A waiter far back cannot be served before the ones
	// ahead of it.
	LockFarBackstop    = 5 * time.Minute
	LockBackstopSpread = 1_000
	LockMaxBackstop    = time.Hour
)

// ErrLockCallInvalid matches the error of a lock call a World refuses, see
// ValidateLockCall.
var ErrLockCallInvalid = errors.New("workflow: invalid lock call")

// LockCall is what a lock call asks for.
type LockCall struct {
	Key string
	// Concurrency is the number of calls that may hold the key at once.
	Concurrency uint64
	// LeaseTTL is how long a held slot lasts, a whole number of
	// milliseconds.
	LeaseTTL time.Duration
}

// ValidateLockCall returns an error matching ErrLockCallInvalid unless call
// is one a World accepts. It is checked on the call's lock_created request,
// by the runtime and by the World. A key in the reserved namespace, see
// ReservedLockKeyPrefix, is refused unless allowReservedKey is set; a call
// asking again for its slot was checked when it was made.
//
// Concurrency has no upper bound here: a World that has a maximum refuses a
// call above it in band, with a lock_failed of reason concurrency_too_high.
func ValidateLockCall(call LockCall, allowReservedKey bool) error {
	if call.Key == "" {
		return invalidLockCall("lock key must be a non-empty string")
	}
	if !utf8.ValidString(call.Key) {
		return invalidLockCall("lock key must be well-formed, it holds a lone surrogate or invalid UTF-8")
	}
	if len(call.Key) > MaxLockKeyBytes {
		return invalidLockCall(fmt.Sprintf("lock key is %d bytes, over the limit of %d", len(call.Key), MaxLockKeyBytes))
	}
	if !allowReservedKey && strings.HasPrefix(call.Key, ReservedLockKeyPrefix) {
		return invalidLockCall(reservedKeyMessage("lock", call.Key))
	}
	if call.Concurrency < 1 || call.Concurrency > maxSafeInteger {
		return invalidLockCall(fmt.Sprintf("lock concurrency must be a whole number of at least 1, got %d", call.Concurrency))
	}
	if call.LeaseTTL < MinLockLease || call.LeaseTTL > MaxLockLease || call.LeaseTTL%time.Millisecond != 0 {
		return invalidLockCall("lock lease must be from 1 minute to 1 day, got " + formatMs(call.LeaseTTL) + " ms")
	}
	return nil
}

// LockWake is where to wake a waiter's run: its deployment and workflow.
type LockWake struct {
	DeploymentID string `json:"deploymentId,omitempty"`
	WorkflowName string `json:"workflowName,omitempty"`
}

// LockEntryStatus is an open lock call's status.
type LockEntryStatus string

const (
	// LockEntryQueued is a call waiting in the key's queue.
	LockEntryQueued LockEntryStatus = "queued"
	// LockEntryGranted is a waiting call handed a slot it has not claimed.
	LockEntryGranted LockEntryStatus = "granted"
	// LockEntryHeld is a call holding a slot.
	LockEntryHeld LockEntryStatus = "held"
)

// LockClosedReason is how a lock call ended.
type LockClosedReason string

const (
	// LockClosedReleased is a call that gave its slot back.
	LockClosedReleased LockClosedReason = "released"
	// LockClosedExpired is a call whose lease ran out.
	LockClosedExpired LockClosedReason = "expired"
	// LockClosedReclaimed is a call whose run ended.
	LockClosedReclaimed LockClosedReason = "reclaimed"
	// LockClosedWithdrawn is a call withdrawn by its run.
	LockClosedWithdrawn LockClosedReason = "withdrawn"
)

// LockEntry is one open call on a key. Its instants are zero when absent,
// and it encodes as JSON with each instant and the lease in milliseconds.
type LockEntry struct {
	RunID         RunID
	CorrelationID string
	Status        LockEntryStatus
	Concurrency   uint64
	LeaseTTL      time.Duration
	Wake          LockWake
	// Seq is the call's place in the queue while queued: lower goes first.
	Seq          uint64
	FencingToken uint64
	GrantedAt    time.Time
	HeldAt       time.Time
	// LeaseExpiresAt is when a held slot's lease runs out.
	LeaseExpiresAt time.Time
	// RetryAt is when a waiting call was last told to come back.
	RetryAt time.Time
}

// LockEntries are a key's open calls in the order they were added. They
// encode as a JSON object keyed by LockEntryID, in that order.
type LockEntries []LockEntry

// LockKeyState is a key's state as a World stores it: its open calls and its
// counters. Its size is bounded by the key's holders and waiters, never by
// its history. The zero LockKeyState is a key's state before its first call.
type LockKeyState struct {
	// LastToken is the last fencing token handed out on the key: its
	// high-water mark, kept after every call that held a token has ended, so
	// tokens only go up.
	LastToken uint64 `json:"lastToken"`
	// LastSeq is the last place handed out in the queue.
	LastSeq uint64 `json:"lastSeq"`
	// Entries are the key's open calls.
	Entries LockEntries `json:"entries"`
}

// LockClosedCall is how one call ended, kept by the World with the call, per
// run and outside the key's state, for as long as the call's run lives. It
// encodes as JSON with ClosedAt in milliseconds.
type LockClosedCall struct {
	RunID         RunID
	CorrelationID string
	Reason        LockClosedReason
	// FencingToken is the token the call held or was granted, or 0 if it got
	// none.
	FencingToken uint64
	ClosedAt     time.Time
}

// LockCallStatus is where a call stands after a write.
type LockCallStatus string

const (
	// LockCallHeld is a call holding a slot.
	LockCallHeld LockCallStatus = "held"
	// LockCallQueued is a call waiting for a slot.
	LockCallQueued LockCallStatus = "queued"
	// LockCallWaitlistFull is a new call refused because the key's queue is
	// full.
	LockCallWaitlistFull LockCallStatus = "waitlist_full"
	// LockCallClosed is a call that ended.
	LockCallClosed LockCallStatus = "closed"
)

// LockCallState is what a call learns about itself from a write.
type LockCallState struct {
	Status LockCallStatus
	// FencingToken, HeldAt and LeaseExpiresAt describe a held slot.
	FencingToken   uint64
	HeldAt         time.Time
	LeaseExpiresAt time.Time
	// RetryAt is when a queued call comes back.
	RetryAt time.Time
	// Reason is how a closed call ended.
	Reason LockClosedReason
}

// LockDecision is the outcome of one write on a key.
type LockDecision[R any] struct {
	// State is the key's new state.
	State  LockKeyState
	Result R
	// Handoffs are the slots the write handed to waiting calls.
	Handoffs []LockHandoff
	// Closed are the calls the write ended, its own or others' whose lease
	// ran out. They have left State; the World keeps each with its call in
	// the same transaction as State.
	Closed []LockClosedCall
}

// LockAcquireRequest is a call asking its key for a slot.
type LockAcquireRequest struct {
	RunID         RunID
	CorrelationID string
	Concurrency   uint64
	LeaseTTL      time.Duration
	Wake          LockWake
	// Closed is how the call ended, if the World kept that for it.
	Closed *LockClosedCall
	// MaxWaiters is the most calls that may wait on the key, MaxLockWaiters
	// when 0.
	MaxWaiters int
}

// LockCallRef names a call releasing or closing its slot.
type LockCallRef struct {
	RunID         RunID
	CorrelationID string
	// Closed is how the call ended, if the World kept that for it.
	Closed *LockClosedCall
}

// LockReleaseResult is the outcome of a release, see DecideLockRelease.
type LockReleaseResult struct {
	// NotHeld reports a token the call never held. Released and
	// LeaseExpired are then false.
	NotHeld bool
	// Released reports that the slot was still held.
	Released bool
	// LeaseExpired reports that the slot's lease had run out.
	LeaseExpired bool
}

// LockEntryID returns the ID of a call in its key's state.
func LockEntryID(runID RunID, correlationID string) string {
	return string(runID) + "#" + correlationID
}

// Get returns the open call with the LockEntryID id.
func (entries LockEntries) Get(id string) (LockEntry, bool) {
	if index := entries.index(id); index >= 0 {
		return entries[index], true
	}
	return LockEntry{}, false
}

// DecideLockAcquire decides a call asking for a slot: a new call, its
// lock_created, or one asking again after a wake, its lock_acquired. A call
// that is still open claims its grant or keeps waiting; one that ended,
// closed as the World kept it or by this write, learns how; a new one holds
// a slot at once, waits, or is refused with a full waitlist. Decisions work
// in whole milliseconds.
func DecideLockAcquire(state LockKeyState, request LockAcquireRequest, now time.Time) LockDecision[LockCallState] {
	draft := newLockDraft(state, now)
	id := LockEntryID(request.RunID, request.CorrelationID)
	// Never answer held on its own lease that ran out.
	if own := draft.entry(id); own != nil && own.Status == LockEntryHeld && leaseRanOut(*own, draft.now) {
		draft.close(id, LockClosedExpired)
	}
	draft.housekeep(id)
	ended := draft.closedOf(id)
	if ended == nil {
		ended = request.Closed
	}
	if open := draft.entry(id); open != nil {
		if open.Status == LockEntryGranted {
			draft.hold(id)
		}
		return lockDecision(draft, draft.stateOf(id))
	}
	if ended != nil {
		return lockDecision(draft, LockCallState{Status: LockCallClosed, Reason: ended.Reason})
	}
	entry := LockEntry{
		RunID:         request.RunID,
		CorrelationID: request.CorrelationID,
		Status:        LockEntryQueued,
		Concurrency:   request.Concurrency,
		LeaseTTL:      request.LeaseTTL,
		Wake:          request.Wake,
	}
	queued := len(draft.queue())
	if queued == 0 && draft.used() < entry.Concurrency {
		draft.state.LastToken++
		entry.FencingToken = draft.state.LastToken
		draft.state.Entries = append(draft.state.Entries, entry)
		draft.hold(id)
		return lockDecision(draft, draft.stateOf(id))
	}
	maxWaiters := request.MaxWaiters
	if maxWaiters == 0 {
		maxWaiters = MaxLockWaiters
	}
	if queued >= maxWaiters {
		return lockDecision(draft, LockCallState{Status: LockCallWaitlistFull})
	}
	draft.state.Entries = append(draft.state.Entries, entry)
	draft.enqueue(id)
	return lockDecision(draft, draft.stateOf(id))
}

// DecideLockRelease decides a holder giving its slot back by fencing token.
// Released reports whether the slot was still held: a token whose lease ran
// out, or that was released already, releases nothing and says so, however
// long ago that was, as long as the World passes the call's Closed back. A
// token the call never held is refused with NotHeld.
func DecideLockRelease(state LockKeyState, call LockCallRef, fencingToken uint64, now time.Time) LockDecision[LockReleaseResult] {
	draft := newLockDraft(state, now)
	id := LockEntryID(call.RunID, call.CorrelationID)
	ended := draft.closedOf(id)
	if ended == nil {
		ended = call.Closed
	}
	result := LockReleaseResult{NotHeld: true}
	if own := draft.entry(id); own != nil {
		if own.Status == LockEntryHeld && own.FencingToken == fencingToken {
			ranOut := leaseRanOut(*own, draft.now)
			reason := LockClosedReleased
			if ranOut {
				reason = LockClosedExpired
			}
			draft.close(id, reason)
			result = LockReleaseResult{Released: !ranOut, LeaseExpired: ranOut}
		}
	} else if ended != nil && ended.FencingToken != 0 && ended.FencingToken == fencingToken &&
		(ended.Reason == LockClosedReleased || ended.Reason == LockClosedExpired) {
		// A release already made under this token, its retry, or a lease
		// that ran out and was closed by another write since.
		result = LockReleaseResult{Released: ended.Reason == LockClosedReleased, LeaseExpired: ended.Reason == LockClosedExpired}
	}
	draft.housekeep("")
	return lockDecision(draft, result)
}

// DecideLockClose ends a call in any state, with reason LockClosedReclaimed
// when its run ended or LockClosedWithdrawn. A call with no entry yet gets a
// closed one, so an acquire that lands after it takes no slot.
func DecideLockClose(state LockKeyState, call LockCallRef, reason LockClosedReason, now time.Time) LockDecision[struct{}] {
	draft := newLockDraft(state, now)
	id := LockEntryID(call.RunID, call.CorrelationID)
	if draft.entry(id) != nil {
		draft.close(id, reason)
	} else if draft.closedOf(id) == nil && call.Closed == nil {
		// No entry yet: a closed result, so an acquire landing after it,
		// which the World passes it to, takes no slot.
		draft.closed = append(draft.closed, LockClosedCall{
			RunID:         call.RunID,
			CorrelationID: call.CorrelationID,
			Reason:        reason,
			ClosedAt:      draft.now,
		})
	}
	draft.housekeep("")
	return lockDecision(draft, struct{}{})
}

// LockGraceRanOut reports whether an unclaimed grant may go back to the end
// of the queue: once the grace has run out and the earlier of two deadlines
// has passed, the retry time its waiter was last given or a near-head
// backstop from the grant, each plus LockRetrySlack.
//
// A waiter that last asked within twice its concurrency of the head was
// given a retry time no later than a near-head backstop after that ask, so it
// keeps its grant until a little past that retry time, and finds it there
// even when its wake was lost. A waiter that last asked from further back was
// given a later retry time, up to an hour; its grant is kept for only a
// little over a near-head backstop, so a lost wake does not leave a slot idle
// that long. If that waiter has not come by then, the grant goes to the next
// waiter and the late one queues again at the end.
func LockGraceRanOut(entry LockEntry, now time.Time) bool {
	grantedAt := entry.GrantedAt
	if grantedAt.IsZero() {
		grantedAt = now
	}
	if grantedAt.Add(LockGrantGrace).After(now) {
		return false
	}
	comesBy := grantedAt.Add(LockNearHeadBackstop)
	if !entry.RetryAt.IsZero() && entry.RetryAt.Before(comesBy) {
		comesBy = entry.RetryAt
	}
	return !comesBy.Add(LockRetrySlack).After(now)
}

// LockBackstop returns the backstop of a waiter position places behind the
// head of a queue, for a call of the given concurrency.
func LockBackstop(position int, concurrency uint64) time.Duration {
	if position < 0 || uint64(position) < 2*max(1, concurrency) {
		return LockNearHeadBackstop
	}
	return min(LockMaxBackstop, LockFarBackstop*time.Duration(1+position/LockBackstopSpread))
}

// LockStateEventData returns the event a World commits for a call's state,
// and its Data: a DataLockAcquired for a held call, a DataLockCreated with
// RetryAt for a queued one, and a DataLockFailed otherwise.
func LockStateEventData(call LockCall, state LockCallState) (EventType, any) {
	key, concurrency, leaseTTLMs := call.Key, call.Concurrency, uint64(call.LeaseTTL.Milliseconds())
	switch state.Status {
	case LockCallHeld:
		token, heldAt, leaseExpiresAt := state.FencingToken, state.HeldAt, state.LeaseExpiresAt
		return EventTypeLockAcquired, DataLockAcquired{
			Key:            &key,
			Concurrency:    &concurrency,
			LeaseTTLMs:     &leaseTTLMs,
			FencingToken:   &token,
			HeldAt:         &heldAt,
			LeaseExpiresAt: &leaseExpiresAt,
		}
	case LockCallQueued:
		retryAt := state.RetryAt
		return EventTypeLockCreated, DataLockCreated{
			Key:         key,
			Concurrency: concurrency,
			LeaseTTLMs:  leaseTTLMs,
			RetryAt:     &retryAt,
		}
	}
	reason := string(state.Reason)
	if state.Status == LockCallWaitlistFull {
		reason = string(LockCallWaitlistFull)
	}
	return EventTypeLockFailed, DataLockFailed{
		Reason:      reason,
		Key:         &key,
		Concurrency: &concurrency,
		LeaseTTLMs:  &leaseTTLMs,
	}
}

// MarshalJSON encodes the entries as a JSON object keyed by LockEntryID, in
// their order.
func (entries LockEntries) MarshalJSON() ([]byte, error) {
	var buffer bytes.Buffer
	buffer.WriteByte('{')
	for index, entry := range entries {
		if index > 0 {
			buffer.WriteByte(',')
		}
		key, err := json.Marshal(LockEntryID(entry.RunID, entry.CorrelationID))
		if err != nil {
			return nil, err
		}
		value, err := json.Marshal(entry)
		if err != nil {
			return nil, err
		}
		buffer.Write(key)
		buffer.WriteByte(':')
		buffer.Write(value)
	}
	buffer.WriteByte('}')
	return buffer.Bytes(), nil
}

// UnmarshalJSON decodes the entries from a JSON object, keeping its order.
func (entries *LockEntries) UnmarshalJSON(data []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	if token == nil {
		*entries = nil
		return nil
	}
	if token != json.Delim('{') {
		return errors.New("workflow: lock entries are not a JSON object")
	}
	var decoded LockEntries
	for decoder.More() {
		if _, err := decoder.Token(); err != nil {
			return err
		}
		var entry LockEntry
		if err := decoder.Decode(&entry); err != nil {
			return err
		}
		decoded = append(decoded, entry)
	}
	if _, err := decoder.Token(); err != nil {
		return err
	}
	*entries = decoded
	return nil
}

// MarshalJSON encodes the entry with its instants and lease in
// milliseconds.
func (entry LockEntry) MarshalJSON() ([]byte, error) {
	return json.Marshal(lockEntryJSON{
		RunID:            entry.RunID,
		CorrelationID:    entry.CorrelationID,
		Status:           entry.Status,
		Concurrency:      entry.Concurrency,
		LeaseTTLMs:       entry.LeaseTTL.Milliseconds(),
		Wake:             entry.Wake,
		Seq:              entry.Seq,
		FencingToken:     entry.FencingToken,
		GrantedAtMs:      msOf(entry.GrantedAt),
		HeldAtMs:         msOf(entry.HeldAt),
		LeaseExpiresAtMs: msOf(entry.LeaseExpiresAt),
		RetryAtMs:        msOf(entry.RetryAt),
	})
}

// UnmarshalJSON decodes the entry from its JSON encoding.
func (entry *LockEntry) UnmarshalJSON(data []byte) error {
	var decoded lockEntryJSON
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*entry = LockEntry{
		RunID:          decoded.RunID,
		CorrelationID:  decoded.CorrelationID,
		Status:         decoded.Status,
		Concurrency:    decoded.Concurrency,
		LeaseTTL:       time.Duration(decoded.LeaseTTLMs) * time.Millisecond,
		Wake:           decoded.Wake,
		Seq:            decoded.Seq,
		FencingToken:   decoded.FencingToken,
		GrantedAt:      timeOfMs(decoded.GrantedAtMs),
		HeldAt:         timeOfMs(decoded.HeldAtMs),
		LeaseExpiresAt: timeOfMs(decoded.LeaseExpiresAtMs),
		RetryAt:        timeOfMs(decoded.RetryAtMs),
	}
	return nil
}

// MarshalJSON encodes the closed call with ClosedAt in milliseconds.
func (call LockClosedCall) MarshalJSON() ([]byte, error) {
	return json.Marshal(lockClosedCallJSON{
		RunID:         call.RunID,
		CorrelationID: call.CorrelationID,
		Reason:        call.Reason,
		FencingToken:  call.FencingToken,
		ClosedAtMs:    call.ClosedAt.UnixMilli(),
	})
}

// UnmarshalJSON decodes the closed call from its JSON encoding.
func (call *LockClosedCall) UnmarshalJSON(data []byte) error {
	var decoded lockClosedCallJSON
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*call = LockClosedCall{
		RunID:         decoded.RunID,
		CorrelationID: decoded.CorrelationID,
		Reason:        decoded.Reason,
		FencingToken:  decoded.FencingToken,
		ClosedAt:      time.UnixMilli(decoded.ClosedAtMs).UTC(),
	}
	return nil
}

// DataLockCreated is the Data of a lock_created event: a lock call, and on
// a committed event when it asks again for its slot.
type DataLockCreated struct {
	Key string `json:"key" cbor:"key"`
	// Concurrency is the number of calls that may hold the key at once.
	Concurrency uint64 `json:"concurrency" cbor:"concurrency"`
	// LeaseTTLMs is how long a held slot lasts.
	LeaseTTLMs uint64 `json:"leaseTtlMs" cbor:"leaseTtlMs"`
	// AllowReservedKey permits a key with the reserved "$" prefix.
	AllowReservedKey bool `json:"allowReservedKey,omitempty" cbor:"allowReservedKey,omitempty"`
	// CreatorMessageID is the queued message of the flow that made the call.
	CreatorMessageID string `json:"creatorMessageId,omitempty" cbor:"creatorMessageId,omitempty"`
	// LockTicks reports that the writer arms the lock ticks the World names.
	LockTicks bool `json:"lockTicks,omitempty" cbor:"lockTicks,omitempty"`
	// RetryAt is when the call asks again for its slot. The World sets it on
	// the event it commits.
	RetryAt *time.Time `json:"retryAt,omitempty" cbor:"retryAt,omitempty"`
}

// DataLockAcquired is the Data of a lock_acquired event. An orchestrator's
// claim carries only CreatedSlot and LockTicks, and the World fills in the
// slot.
type DataLockAcquired struct {
	// CreatedSlot is the slot of the lock_created whose wait this ends.
	CreatedSlot    *uint64    `json:"createdSlot,omitempty" cbor:"createdSlot,omitempty"`
	Key            *string    `json:"key,omitempty" cbor:"key,omitempty"`
	Concurrency    *uint64    `json:"concurrency,omitempty" cbor:"concurrency,omitempty"`
	LeaseTTLMs     *uint64    `json:"leaseTtlMs,omitempty" cbor:"leaseTtlMs,omitempty"`
	FencingToken   *uint64    `json:"fencingToken,omitempty" cbor:"fencingToken,omitempty"`
	HeldAt         *time.Time `json:"heldAt,omitempty" cbor:"heldAt,omitempty"`
	LeaseExpiresAt *time.Time `json:"leaseExpiresAt,omitempty" cbor:"leaseExpiresAt,omitempty"`
	// LockTicks reports that the writer arms the lock ticks the World names.
	LockTicks bool `json:"lockTicks,omitempty" cbor:"lockTicks,omitempty"`
}

// DataLockReleased is the Data of a lock_released event.
type DataLockReleased struct {
	// FencingToken is the token of the slot given back.
	FencingToken uint64 `json:"fencingToken" cbor:"fencingToken"`
	// AcquiredSlot is the slot of the slot's lock_acquired.
	AcquiredSlot *uint64 `json:"acquiredSlot,omitempty" cbor:"acquiredSlot,omitempty"`
	// LeaseExpired and Released report whether the slot's lease had run out
	// and whether it was still held. The World sets them.
	LeaseExpired *bool `json:"leaseExpired,omitempty" cbor:"leaseExpired,omitempty"`
	Released     *bool `json:"released,omitempty" cbor:"released,omitempty"`
}

// DataLockFailed is the Data of a lock_failed event.
type DataLockFailed struct {
	// Reason is why the call failed: "waitlist_full",
	// "concurrency_too_high", "expired", "reclaimed", "released" or
	// "withdrawn".
	Reason      string  `json:"reason" cbor:"reason"`
	Key         *string `json:"key,omitempty" cbor:"key,omitempty"`
	Concurrency *uint64 `json:"concurrency,omitempty" cbor:"concurrency,omitempty"`
	LeaseTTLMs  *uint64 `json:"leaseTtlMs,omitempty" cbor:"leaseTtlMs,omitempty"`
	// MaxConcurrency is the most concurrency the World accepts, with
	// "concurrency_too_high".
	MaxConcurrency *uint64 `json:"maxConcurrency,omitempty" cbor:"maxConcurrency,omitempty"`
}

// lockDraft is the working copy one write decides on.
type lockDraft struct {
	state    LockKeyState
	handoffs []LockHandoff
	closed   []LockClosedCall
	now      time.Time
}

func newLockDraft(state LockKeyState, now time.Time) *lockDraft {
	state.Entries = slices.Clone(state.Entries)
	return &lockDraft{state: state, now: wholeMs(now)}
}

func lockDecision[R any](draft *lockDraft, result R) LockDecision[R] {
	return LockDecision[R]{State: draft.state, Result: result, Handoffs: draft.handoffs, Closed: draft.closed}
}

// entry returns the open call id, or nil.
func (d *lockDraft) entry(id string) *LockEntry {
	if index := d.state.Entries.index(id); index >= 0 {
		return &d.state.Entries[index]
	}
	return nil
}

// closedOf returns how the call id ended, if this write ended it.
func (d *lockDraft) closedOf(id string) *LockClosedCall {
	for index, call := range d.closed {
		if LockEntryID(call.RunID, call.CorrelationID) == id {
			return &d.closed[index]
		}
	}
	return nil
}

// used returns the number of slots held or granted.
func (d *lockDraft) used() uint64 {
	var used uint64
	for _, entry := range d.state.Entries {
		if entry.Status == LockEntryHeld || entry.Status == LockEntryGranted {
			used++
		}
	}
	return used
}

// queue returns the IDs of the waiters, first first.
func (d *lockDraft) queue() []string {
	var queued []LockEntry
	for _, entry := range d.state.Entries {
		if entry.Status == LockEntryQueued {
			queued = append(queued, entry)
		}
	}
	slices.SortStableFunc(queued, func(a, b LockEntry) int {
		switch {
		case a.Seq < b.Seq:
			return -1
		case a.Seq > b.Seq:
			return 1
		}
		return 0
	})
	ids := make([]string, len(queued))
	for index, entry := range queued {
		ids[index] = LockEntryID(entry.RunID, entry.CorrelationID)
	}
	return ids
}

// close ends the open call id: it leaves the key's state for closed.
func (d *lockDraft) close(id string, reason LockClosedReason) {
	index := d.state.Entries.index(id)
	entry := d.state.Entries[index]
	d.state.Entries = slices.Delete(d.state.Entries, index, index+1)
	d.closed = append(d.closed, LockClosedCall{
		RunID:         entry.RunID,
		CorrelationID: entry.CorrelationID,
		Reason:        reason,
		FencingToken:  entry.FencingToken,
		ClosedAt:      d.now,
	})
}

func (d *lockDraft) grant(id string) {
	d.state.LastToken++
	entry := d.entry(id)
	entry.Status = LockEntryGranted
	entry.FencingToken = d.state.LastToken
	entry.GrantedAt = d.now
	entry.Seq = 0
	d.handoffs = append(d.handoffs, LockHandoff{
		RunID:         entry.RunID,
		CorrelationID: entry.CorrelationID,
		FencingToken:  entry.FencingToken,
		WorkflowName:  entry.Wake.WorkflowName,
		DeploymentID:  entry.Wake.DeploymentID,
	})
}

func (d *lockDraft) hold(id string) {
	entry := d.entry(id)
	entry.Status = LockEntryHeld
	entry.HeldAt = d.now
	entry.LeaseExpiresAt = d.now.Add(entry.LeaseTTL)
	entry.GrantedAt = time.Time{}
	entry.RetryAt = time.Time{}
	// Claiming its own grant is not a handoff to anyone.
	d.handoffs = slices.DeleteFunc(d.handoffs, func(handoff LockHandoff) bool {
		return LockEntryID(handoff.RunID, handoff.CorrelationID) == id
	})
}

func (d *lockDraft) enqueue(id string) {
	d.state.LastSeq++
	entry := d.entry(id)
	entry.Status = LockEntryQueued
	entry.Seq = d.state.LastSeq
	entry.FencingToken = 0
	entry.GrantedAt = time.Time{}
}

// housekeep closes holders whose lease ran out, sends grants whose grace ran
// out back to the end of the queue, except the claiming call's, and hands
// free slots to the queue's heads.
func (d *lockDraft) housekeep(claimingID string) {
	var expired []string
	for _, entry := range d.state.Entries {
		if entry.Status == LockEntryHeld && leaseRanOut(entry, d.now) {
			expired = append(expired, LockEntryID(entry.RunID, entry.CorrelationID))
		}
	}
	for _, id := range expired {
		d.close(id, LockClosedExpired)
	}
	if len(d.queue()) > 0 {
		var lapsed []string
		for _, entry := range d.state.Entries {
			id := LockEntryID(entry.RunID, entry.CorrelationID)
			if entry.Status == LockEntryGranted && id != claimingID && LockGraceRanOut(entry, d.now) {
				lapsed = append(lapsed, id)
			}
		}
		for _, id := range lapsed {
			d.enqueue(id)
		}
	}
	// Hand free slots to the heads in order; the first head that does not
	// fit under its own limit stops the line.
	for _, head := range d.queue() {
		if d.used() >= d.entry(head).Concurrency {
			break
		}
		d.grant(head)
	}
}

// retryAt returns when the queued call id comes back.
func (d *lockDraft) retryAt(id string) time.Time {
	entry := d.entry(id)
	position := slices.Index(d.queue(), id)
	backstop := d.now.Add(LockBackstop(max(0, position), entry.Concurrency))
	// Near the front, a lease that runs out sooner could free a slot for it.
	if position >= 0 && uint64(position) < entry.Concurrency {
		var nextExpiry time.Time
		for _, held := range d.state.Entries {
			if held.Status == LockEntryHeld && !held.LeaseExpiresAt.IsZero() &&
				(nextExpiry.IsZero() || held.LeaseExpiresAt.Before(nextExpiry)) {
				nextExpiry = held.LeaseExpiresAt
			}
		}
		if !nextExpiry.IsZero() {
			soonest := nextExpiry
			if soonest.Before(d.now) {
				soonest = d.now
			}
			soonest = soonest.Add(time.Second)
			if soonest.Before(backstop) {
				return soonest
			}
		}
	}
	return backstop
}

// stateOf returns what the open call id learns about itself, recording a
// queued call's retry time.
func (d *lockDraft) stateOf(id string) LockCallState {
	entry := d.entry(id)
	switch entry.Status {
	case LockEntryHeld:
		return LockCallState{
			Status:         LockCallHeld,
			FencingToken:   entry.FencingToken,
			HeldAt:         entry.HeldAt,
			LeaseExpiresAt: entry.LeaseExpiresAt,
		}
	case LockEntryQueued:
		at := d.retryAt(id)
		entry.RetryAt = at
		return LockCallState{Status: LockCallQueued, RetryAt: at}
	}
	panic("workflow: a granted lock entry is claimed first")
}

// index returns the position of the open call id, or -1.
func (entries LockEntries) index(id string) int {
	return slices.IndexFunc(entries, func(entry LockEntry) bool {
		return LockEntryID(entry.RunID, entry.CorrelationID) == id
	})
}

// leaseRanOut reports whether a held call's lease has run out at now.
func leaseRanOut(entry LockEntry, now time.Time) bool {
	return !entry.LeaseExpiresAt.IsZero() && !entry.LeaseExpiresAt.After(now)
}

// lockEntryJSON is a LockEntry as a World stores it.
type lockEntryJSON struct {
	RunID            RunID           `json:"runId"`
	CorrelationID    string          `json:"correlationId"`
	Status           LockEntryStatus `json:"status"`
	Concurrency      uint64          `json:"concurrency"`
	LeaseTTLMs       int64           `json:"leaseTtlMs"`
	Wake             LockWake        `json:"wake"`
	Seq              uint64          `json:"seq,omitempty"`
	FencingToken     uint64          `json:"fencingToken,omitempty"`
	GrantedAtMs      *int64          `json:"grantedAtMs,omitempty"`
	HeldAtMs         *int64          `json:"heldAtMs,omitempty"`
	LeaseExpiresAtMs *int64          `json:"leaseExpiresAtMs,omitempty"`
	RetryAtMs        *int64          `json:"retryAtMs,omitempty"`
}

// lockClosedCallJSON is a LockClosedCall as a World stores it.
type lockClosedCallJSON struct {
	RunID         RunID            `json:"runId"`
	CorrelationID string           `json:"correlationId"`
	Reason        LockClosedReason `json:"reason"`
	FencingToken  uint64           `json:"fencingToken,omitempty"`
	ClosedAtMs    int64            `json:"closedAtMs"`
}

// msOf returns t in milliseconds since the Unix epoch, or nil for the zero
// time.
func msOf(t time.Time) *int64 {
	if t.IsZero() {
		return nil
	}
	ms := t.UnixMilli()
	return &ms
}

// timeOfMs returns the instant ms milliseconds since the Unix epoch, or the
// zero time for nil.
func timeOfMs(ms *int64) time.Time {
	if ms == nil {
		return time.Time{}
	}
	return time.UnixMilli(*ms).UTC()
}

// wholeMs returns t to the whole millisecond.
func wholeMs(t time.Time) time.Time {
	return time.UnixMilli(t.UnixMilli()).UTC()
}

// invalidLockCall returns the error refusing a lock call.
func invalidLockCall(message string) error {
	return callError{message: "workflow: " + message, kind: ErrLockCallInvalid}
}
