package testworld

import (
	"encoding/json"
	"fmt"
	"math"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// A rate_created reserves its call's slot on its key in the write that
// commits it, and commits what the reservation decided in its place. Each
// key's next free slot is kept in rateTats, shared by every run.

// createRateLocked decides a rate_created and returns the event to commit
// in its place: rate_acquired when the slot is now, rate_created with
// acquireAt when it is later, or rate_failed past the call's deadline, when
// nothing is reserved.
func (m *World) createRateLocked(runID worlds.RunID, requested worlds.EventsCreateEvent, at time.Time) (worlds.EventType, []byte, error) {
	// One call is one rate_created request: a second for the same ID would
	// reserve another slot for a call already decided.
	if m.hasCorrelationEventAfterLocked(runID, requested.CorrelationID, 0) {
		return "", nil, fmt.Errorf("%w: rate limit call %s already exists", worlds.ErrEntityConflict, requested.CorrelationID)
	}
	var data rateData
	if err := json.Unmarshal(requested.Data, &data); err != nil {
		return "", nil, fmt.Errorf("%w: rate_created data: %v", worlds.ErrEventInvalid, err)
	}
	// The reserved namespace is checked on the request only: a call
	// reserved again was checked when it was made.
	if err := worlds.CheckRateLimitKeyAllowed(data.Key, data.AllowReservedKey); err != nil {
		return "", nil, callRefusal{err}
	}
	return m.reserveRateLocked(data, at, 0)
}

// acquireRateLocked decides a rate_acquired: it is checked against the
// rate_created its createdSlot names, and within the call's grace commits
// that event's acquireAt. A call woken past its grace is reserved again,
// and what that decided is committed in its place.
func (m *World) acquireRateLocked(runID worlds.RunID, requested worlds.EventsCreateEvent, at time.Time) (worlds.EventType, []byte, error) {
	var request worlds.DataRateAcquired
	if err := json.Unmarshal(requested.Data, &request); err != nil || request.CreatedSlot == nil || *request.CreatedSlot < 1 {
		return "", nil, fmt.Errorf("%w: rate_acquired requires eventData.createdSlot as a positive integer", worlds.ErrEventInvalid)
	}
	slot := *request.CreatedSlot
	created, ok := m.eventAtLocked(runID, slot)
	var recorded rateData
	if !ok || created.EventType != worlds.EventTypeRateCreated || created.CorrelationID != requested.CorrelationID ||
		json.Unmarshal(created.Data, &recorded) != nil || recorded.AcquireAt == nil {
		return "", nil, fmt.Errorf("%w: slot %d does not hold the rate_created of %s", worlds.ErrEntityConflict, slot, requested.CorrelationID)
	}
	// Settled: acquired, failed, or reserved again.
	if m.hasCorrelationEventAfterLocked(runID, requested.CorrelationID, slot) {
		return "", nil, fmt.Errorf("%w: %s was already acquired", worlds.ErrEntityConflict, requested.CorrelationID)
	}
	acquireAt := *recorded.AcquireAt
	now := wholeMs(time.Now())
	if wait := acquireAt.Sub(now); wait > 0 {
		return "", nil, &worlds.TooEarlyError{RetryAfter: ceilSeconds(wait)}
	}
	wake := worlds.RateWake{AcquireAt: acquireAt, ExpiresAt: recorded.ExpiresAt, Period: msDuration(recorded.PeriodMs), LateWakes: recorded.LateWakes}
	call := rateData{Key: recorded.Key, Limit: recorded.Limit, PeriodMs: recorded.PeriodMs, Burst: recorded.Burst, ExpiresAt: recorded.ExpiresAt, AcquireAt: &acquireAt}
	switch worlds.DecideRateWake(wake, now) {
	case worlds.RateWakeReserveAgain:
		// Woken past its grace: reserved again from what the call
		// recorded, with one more late wake.
		recorded.AcquireAt = nil
		return m.reserveRateLocked(recorded, at, min(recorded.LateWakes+1, worlds.RateMaxLateWakes))
	case worlds.RateWakeFail:
		// Late past its largest grace and past its deadline: it fails as a
		// call that timed out would.
		call.LateWakes, call.Reason = recorded.LateWakes, rateFailedMaxWait
		return marshalRate(worlds.EventTypeRateFailed, call)
	}
	call.CreatedSlot = &slot
	return marshalRate(worlds.EventTypeRateAcquired, call)
}

// reserveRateLocked reserves the slot of the call data asks for, for an
// event created at at, and returns the event to commit. lateWakes is the
// World's own count of the call's late wakes, never the runtime's.
func (m *World) reserveRateLocked(data rateData, at time.Time, lateWakes uint32) (worlds.EventType, []byte, error) {
	call := worlds.RateLimitCall{Key: data.Key, Limit: data.Limit, Period: msDuration(data.PeriodMs), Burst: data.Burst}
	// The burst as sent, so a 0 is refused rather than read as no burst.
	if err := worlds.ValidateRateLimitCall(call); err != nil {
		return "", nil, callRefusal{err}
	}
	if data.ExpiresAt.IsZero() {
		return "", nil, fmt.Errorf("%w: rate_created requires expiresAt as a date", worlds.ErrEventInvalid)
	}
	// Recorded only above 1, so a call reserved again keeps its burst.
	if call.Burst != nil && *call.Burst <= 1 {
		call.Burst = nil
	}
	// The World's clock, not the orchestrator's occurredAt, and a deadline
	// capped at the longest wait, and recorded capped.
	now := wholeMs(time.Now())
	expiresAt := wholeMs(data.ExpiresAt)
	if latest := now.Add(worlds.MaxRateWait); expiresAt.After(latest) {
		expiresAt = latest
	}
	tat, hasTat := m.rateTats[call.Key]
	tolerance := worlds.RateLimitTolerance(call)
	decision := worlds.DecideRateLimit(worlds.RateLimitRequest{Tat: tat, Interval: worlds.RateLimitInterval(call), Tolerance: tolerance, Now: now, Deadline: expiresAt})
	committed := rateData{Key: call.Key, Limit: call.Limit, PeriodMs: data.PeriodMs, Burst: call.Burst, ExpiresAt: expiresAt, LateWakes: lateWakes}
	if decision.Status == worlds.RateLimitDeadlineExceeded {
		wouldAcquireAt := ceilMs(decision.WouldAcquireAt)
		committed.Reason, committed.AcquireAt = rateFailedMaxWait, &wouldAcquireAt
		return marshalRate(worlds.EventTypeRateFailed, committed)
	}
	m.rateTats[call.Key] = decision.Tat
	if !decision.AcquireAt.After(now) {
		// Rounded down and capped at the event's own createdAt, so it is not
		// after the event, but never before the earliest slot the key had
		// free, rounded up as a waiting call's slot is. An in-band write's
		// createdAt is its occurredAt, from before the write reached the
		// World: capped there alone, a call made before the key's next slot
		// but granted after it would record a slot under one interval after
		// the call before it.
		acquireAt := floorMs(decision.AcquireAt)
		if createdAt := floorMs(at); createdAt.Before(acquireAt) {
			acquireAt = createdAt
		}
		if hasTat {
			if earliest := ceilMs(tat.Add(-tolerance)); earliest.After(acquireAt) {
				acquireAt = earliest
			}
		}
		committed.AcquireAt = &acquireAt
		return marshalRate(worlds.EventTypeRateAcquired, committed)
	}
	// Rounded up, so the run never wakes before its slot. The creating
	// message is kept, so it arms the wait's timer.
	acquireAt := ceilMs(decision.AcquireAt)
	committed.AcquireAt, committed.CreatorMessageID = &acquireAt, data.CreatorMessageID
	return marshalRate(worlds.EventTypeRateCreated, committed)
}

// rateFailedMaxWait is the reason of a rate_failed whose slot came after
// its deadline.
const rateFailedMaxWait = "max_wait"

// rateData is the Data of a rate_created, rate_acquired or rate_failed: the
// call a request asks for, or the one the World commits.
type rateData struct {
	Key       string     `json:"key"`
	Limit     uint64     `json:"limit"`
	PeriodMs  uint64     `json:"periodMs"`
	Burst     *uint64    `json:"burst,omitempty"`
	ExpiresAt time.Time  `json:"expiresAt"`
	AcquireAt *time.Time `json:"acquireAt,omitempty"`
	LateWakes uint32     `json:"lateWakes,omitempty"`
	// Reason is a rate_failed's.
	Reason string `json:"reason,omitempty"`
	// CreatedSlot is a rate_acquired's, after a wait.
	CreatedSlot *uint64 `json:"createdSlot,omitempty"`
	// CreatorMessageID is kept on a waiting call's rate_created.
	CreatorMessageID string `json:"creatorMessageId,omitempty"`
	// AllowReservedKey is the request's, and never committed.
	AllowReservedKey bool `json:"allowReservedKey,omitempty"`
}

// marshalRate returns eventType with data encoded.
func marshalRate(eventType worlds.EventType, data rateData) (worlds.EventType, []byte, error) {
	encoded, err := json.Marshal(data)
	if err != nil {
		return "", nil, err
	}
	return eventType, encoded, nil
}

// eventAtLocked returns the event at the 1-based slot of the run's log.
func (m *World) eventAtLocked(runID worlds.RunID, slot uint64) (worlds.Event, bool) {
	log := m.events[runID]
	if slot < 1 || slot > uint64(len(log)) {
		return worlds.Event{}, false
	}
	return log[slot-1], true
}

// hasCorrelationEventAfterLocked reports whether the run's log holds an
// event of correlation after the 1-based slot.
func (m *World) hasCorrelationEventAfterLocked(runID worlds.RunID, correlation string, slot uint64) bool {
	log := m.events[runID]
	for index := min(slot, uint64(len(log))); index < uint64(len(log)); index++ {
		if log[index].CorrelationID == correlation {
			return true
		}
	}
	return false
}

// callRefusal is a rate limit or lock call the World refuses. It matches
// worlds.ErrEventInvalid as well as its own error.
type callRefusal struct{ err error }

func (e callRefusal) Error() string      { return e.err.Error() }
func (e callRefusal) Unwrap() error      { return e.err }
func (callRefusal) Is(target error) bool { return target == worlds.ErrEventInvalid }

// msDuration returns ms milliseconds, saturating past the longest Duration.
func msDuration(ms uint64) time.Duration {
	if ms > uint64(math.MaxInt64/int64(time.Millisecond)) {
		return math.MaxInt64 / time.Millisecond * time.Millisecond
	}
	return time.Duration(ms) * time.Millisecond
}

// wholeMs returns t rounded down to the whole millisecond.
func wholeMs(t time.Time) time.Time { return time.UnixMilli(t.UnixMilli()).UTC() }

// floorMs returns t rounded down to the whole millisecond.
func floorMs(t time.Time) time.Time { return wholeMs(t) }

// ceilMs returns t rounded up to the whole millisecond.
func ceilMs(t time.Time) time.Time {
	floor := wholeMs(t)
	if floor.Before(t) {
		return floor.Add(time.Millisecond)
	}
	return floor
}

// ceilSeconds returns d rounded up to the whole second.
func ceilSeconds(d time.Duration) time.Duration {
	return (d + time.Second - 1) / time.Second * time.Second
}
