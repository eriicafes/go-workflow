package worlds

import (
	"bytes"
	"encoding/json"
	"errors"
	"slices"
	"time"
)

// A lock key admits at most N calls at once, shared by every run of the
// project and environment. Each call asks for its own N, its concurrency,
// and is admitted against it. A call that cannot hold a slot at once waits in
// the key's queue, first come first served, until a slot is handed to it.
//
// A World that admits lock events keeps each key's holders and queue, and
// commits what the runtime's World rules decided for a call or a lock tick
// in place of the request. A World stores each key's state, LockKeyState,
// atomically, in one transaction or under one lock on the key.
//
// A key's state holds only its open calls, its holders, grants and waiters,
// and its counters, so a write costs the same however many calls the key has
// seen. A call that ends leaves the key's state: the World keeps how it
// ended, a LockClosedCall, with the call for as long as the call's run
// lives. That is how a retry, a replay or a late release still learns how
// its call ended.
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
	// LockFarBackstop is the shortest backstop of a waiter further back, and
	// LockMaxBackstop the longest. A waiter far back cannot be served before
	// the ones ahead of it.
	LockFarBackstop = 5 * time.Minute
	LockMaxBackstop = time.Hour
)

// ErrLockCallInvalid matches the error of a lock call a World refuses.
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

// LockEntryID returns the ID of a call in its key's state.
func LockEntryID(runID RunID, correlationID string) string {
	return string(runID) + "#" + correlationID
}

// Get returns the open call with the LockEntryID id.
func (entries LockEntries) Get(id string) (LockEntry, bool) {
	index := slices.IndexFunc(entries, func(entry LockEntry) bool {
		return LockEntryID(entry.RunID, entry.CorrelationID) == id
	})
	if index >= 0 {
		return entries[index], true
	}
	return LockEntry{}, false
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
	// LeaseExpired reports whether the slot's lease had run out. The World
	// sets it.
	LeaseExpired *bool `json:"leaseExpired,omitempty" cbor:"leaseExpired,omitempty"`
	// Released reports whether the slot was still held. The World sets it.
	Released *bool `json:"released,omitempty" cbor:"released,omitempty"`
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
