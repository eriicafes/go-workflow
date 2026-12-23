package worlds

import (
	"errors"
	"time"
)

// ErrRateLimitCallInvalid matches the error of a rate limit call a World
// refuses.
var ErrRateLimitCallInvalid = errors.New("workflow: invalid rate limit call")

// DataRateCreated is the Data of a rate_created event: a rate limit call,
// and on a committed event the slot it waits for.
type DataRateCreated struct {
	Key string `json:"key" cbor:"key"`
	// Limit is the number of calls the key lets through per period.
	Limit    uint64 `json:"limit" cbor:"limit"`
	PeriodMs uint64 `json:"periodMs" cbor:"periodMs"`
	// ExpiresAt is the latest the call waits for its slot.
	ExpiresAt time.Time `json:"expiresAt" cbor:"expiresAt"`
	// AcquireAt is when the call's slot comes. The World sets it on the
	// event it commits.
	AcquireAt *time.Time `json:"acquireAt,omitempty" cbor:"acquireAt,omitempty"`
	// AllowReservedKey permits a key with the reserved "$" prefix.
	AllowReservedKey bool `json:"allowReservedKey,omitempty" cbor:"allowReservedKey,omitempty"`
	// Burst is the number of calls the key may save up, when more than 1.
	Burst *uint64 `json:"burst,omitempty" cbor:"burst,omitempty"`
	// CreatorMessageID is the queued message of the flow that made the call.
	CreatorMessageID string `json:"creatorMessageId,omitempty" cbor:"creatorMessageId,omitempty"`
	// LateWakes counts the times the World reserved the call again after a
	// late wake.
	LateWakes *uint32 `json:"lateWakes,omitempty" cbor:"lateWakes,omitempty"`
}

// DataRateAcquired is the Data of a rate_acquired event. An orchestrator's
// claim carries only CreatedSlot, and the World fills in the call.
type DataRateAcquired struct {
	// CreatedSlot is the slot of the rate_created whose wait this ends.
	CreatedSlot *uint64    `json:"createdSlot,omitempty" cbor:"createdSlot,omitempty"`
	Key         *string    `json:"key,omitempty" cbor:"key,omitempty"`
	Limit       *uint64    `json:"limit,omitempty" cbor:"limit,omitempty"`
	PeriodMs    *uint64    `json:"periodMs,omitempty" cbor:"periodMs,omitempty"`
	Burst       *uint64    `json:"burst,omitempty" cbor:"burst,omitempty"`
	AcquireAt   *time.Time `json:"acquireAt,omitempty" cbor:"acquireAt,omitempty"`
	ExpiresAt   *time.Time `json:"expiresAt,omitempty" cbor:"expiresAt,omitempty"`
}

// DataRateFailed is the Data of a rate_failed event.
type DataRateFailed struct {
	// Reason is why the call failed: "max_wait".
	Reason    string     `json:"reason,omitempty" cbor:"reason,omitempty"`
	Key       string     `json:"key,omitempty" cbor:"key,omitempty"`
	Limit     uint64     `json:"limit,omitempty" cbor:"limit,omitempty"`
	PeriodMs  uint64     `json:"periodMs,omitempty" cbor:"periodMs,omitempty"`
	Burst     *uint64    `json:"burst,omitempty" cbor:"burst,omitempty"`
	AcquireAt *time.Time `json:"acquireAt,omitempty" cbor:"acquireAt,omitempty"`
	ExpiresAt *time.Time `json:"expiresAt,omitempty" cbor:"expiresAt,omitempty"`
	LateWakes *uint32    `json:"lateWakes,omitempty" cbor:"lateWakes,omitempty"`
}
