package localworld

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// Rate limit calls are decided in the write that admits them, as the Workflow
// SDK's local World decides them: a rate_created reserves its call's slot on
// its key and commits what the reservation decided in its place, and a
// rate_acquired checks the call's slot and commits it, or reserves the call
// again when it was woken past its grace. A key's next free slot is a row of
// rate_limits, written in the same transaction as the event.

// decideRateCreated reserves a rate_created's slot on its key and returns the
// event to commit in its place: rate_acquired when the slot is now,
// rate_created with AcquireAt when it is later, or rate_failed when it is
// past the call's deadline, reserving nothing. lateWakes is the World's own
// count of late wakes for a call reserved again. createdAt is the time the
// committed event records.
func (t *txn) decideRateCreated(event worlds.EventsCreateRequest, data worlds.DataRateCreated, lateWakes uint32, createdAt, now time.Time) (worlds.EventsCreateRequest, error) {
	// The burst as sent, so a 0 is refused rather than read as no burst.
	call := worlds.RateLimitCall{Key: data.Key, Limit: data.Limit, Period: msDuration(data.PeriodMs, worlds.MaxRatePeriod), Burst: data.Burst}
	if err := worlds.ValidateRateLimitCall(call); err != nil {
		return worlds.EventsCreateRequest{}, invalidCall{err}
	}
	if data.ExpiresAt.IsZero() {
		return worlds.EventsCreateRequest{}, fmt.Errorf("%w: rate_created requires expiresAt as a date", worlds.ErrEventInvalid)
	}
	// Recorded only above 1, so a call reserved again keeps its burst.
	call.Burst = nil
	if data.Burst != nil && *data.Burst > 1 {
		burst := *data.Burst
		call.Burst = &burst
	}
	// Capped at the longest wait, and recorded capped.
	expiresAt := data.ExpiresAt.UTC().Truncate(time.Millisecond)
	if latest := now.Add(worlds.MaxRateWait); expiresAt.After(latest) {
		expiresAt = latest
	}
	tat, err := t.s.getRateTat(call.Key)
	if err != nil {
		return worlds.EventsCreateRequest{}, err
	}
	tolerance := worlds.RateLimitTolerance(call)
	decision := worlds.DecideRateLimit(worlds.RateLimitRequest{Tat: tat, Interval: worlds.RateLimitInterval(call), Tolerance: tolerance, Now: now, Deadline: expiresAt})
	var wakes *uint32
	if lateWakes > 0 {
		wakes = &lateWakes
	}
	if decision.Status == worlds.RateLimitDeadlineExceeded {
		acquireAt := ceilMs(decision.WouldAcquireAt)
		return withData(event, worlds.EventTypeRateFailed, worlds.DataRateFailed{Reason: "max_wait", Key: call.Key, Limit: call.Limit, PeriodMs: data.PeriodMs, Burst: call.Burst, AcquireAt: &acquireAt, ExpiresAt: &expiresAt, LateWakes: wakes})
	}
	if err := t.s.setRateTat(call.Key, decision.Tat); err != nil {
		return worlds.EventsCreateRequest{}, err
	}
	if !decision.AcquireAt.After(now) {
		// Rounded down and capped at the event's own time, so it is not
		// after the event, but never before the earliest slot the key had
		// free, rounded up as a waiting call's slot is: an in-band write's
		// time is from before it reached the World.
		acquireAt := decision.AcquireAt.Truncate(time.Millisecond)
		if createdAt.Before(acquireAt) {
			acquireAt = createdAt
		}
		if !tat.IsZero() {
			if earliest := ceilMs(tat.Add(-tolerance)); earliest.After(acquireAt) {
				acquireAt = earliest
			}
		}
		return withData(event, worlds.EventTypeRateAcquired, worlds.DataRateAcquired{Key: &call.Key, Limit: &call.Limit, PeriodMs: &data.PeriodMs, Burst: call.Burst, AcquireAt: &acquireAt, ExpiresAt: &expiresAt})
	}
	// Rounded up, so the run never wakes before its slot.
	acquireAt := ceilMs(decision.AcquireAt)
	return withData(event, worlds.EventTypeRateCreated, worlds.DataRateCreated{Key: call.Key, Limit: call.Limit, PeriodMs: data.PeriodMs, ExpiresAt: expiresAt, AcquireAt: &acquireAt, Burst: call.Burst, CreatorMessageID: data.CreatorMessageID, LateWakes: wakes})
}

// acquireRate checks a rate_acquired against the rate_created its
// CreatedSlot names, and returns the event to commit in its place: the
// rate_acquired with the call's recorded slot, or, for a call woken past its
// grace, what reserving it again decided.
func (t *txn) acquireRate(event worlds.EventsCreateRequest, data worlds.DataRateAcquired, createdAt, now time.Time) (worlds.EventsCreateRequest, error) {
	if data.CreatedSlot == nil || *data.CreatedSlot < 1 || *data.CreatedSlot > maxSlot {
		return worlds.EventsCreateRequest{}, fmt.Errorf("%w: rate_acquired requires createdSlot as a positive integer", worlds.ErrEventInvalid)
	}
	slot := int(*data.CreatedSlot)
	var recorded worlds.DataRateCreated
	created, ok, err := t.load(slot)
	if err != nil {
		return worlds.EventsCreateRequest{}, err
	}
	if !ok || created.EventType != worlds.EventTypeRateCreated || created.CorrelationID != event.CorrelationID || json.Unmarshal(created.Data, &recorded) != nil || recorded.AcquireAt == nil {
		return worlds.EventsCreateRequest{}, fmt.Errorf("%w: slot %d does not hold the rate_created of %s", worlds.ErrEntityConflict, slot, event.CorrelationID)
	}
	// Settled: acquired, failed, or reserved again past its grace.
	if after, err := t.hasEventAfter(event.CorrelationID, slot); err != nil {
		return worlds.EventsCreateRequest{}, err
	} else if after {
		return worlds.EventsCreateRequest{}, fmt.Errorf("%w: %s was already acquired", worlds.ErrEntityConflict, event.CorrelationID)
	}
	acquireAt := *recorded.AcquireAt
	if wait := acquireAt.Sub(now); wait > 0 {
		return worlds.EventsCreateRequest{}, &worlds.TooEarlyError{RetryAfter: ceilSeconds(wait)}
	}
	var lateWakes uint32
	if recorded.LateWakes != nil {
		lateWakes = *recorded.LateWakes
	}
	period := msDuration(recorded.PeriodMs, worlds.MaxRatePeriod)
	switch worlds.DecideRateWake(worlds.RateWake{AcquireAt: acquireAt, ExpiresAt: recorded.ExpiresAt, Period: period, LateWakes: lateWakes}, now) {
	case worlds.RateWakeReserveAgain:
		// Reserved again from what the call recorded, with one more late
		// wake, and what that decided is committed in its place.
		event.EventType = worlds.EventTypeRateCreated
		return t.decideRateCreated(event, recorded, min(lateWakes+1, worlds.RateMaxLateWakes), createdAt, now)
	case worlds.RateWakeFail:
		// Late past its largest grace and past its own deadline: it fails as
		// a timed-out call would.
		return withData(event, worlds.EventTypeRateFailed, worlds.DataRateFailed{Reason: "max_wait", Key: recorded.Key, Limit: recorded.Limit, PeriodMs: recorded.PeriodMs, Burst: recorded.Burst, AcquireAt: &acquireAt, ExpiresAt: &recorded.ExpiresAt, LateWakes: recorded.LateWakes})
	}
	createdSlot := uint64(slot)
	return withData(event, worlds.EventTypeRateAcquired, worlds.DataRateAcquired{CreatedSlot: &createdSlot, Key: &recorded.Key, Limit: &recorded.Limit, PeriodMs: &recorded.PeriodMs, Burst: recorded.Burst, AcquireAt: &acquireAt, ExpiresAt: &recorded.ExpiresAt})
}

// getRateTat returns a rate limit key's next free slot, or the zero time for
// a key without one.
func (s *store) getRateTat(key string) (time.Time, error) {
	var tatUs int64
	err := s.q.QueryRowContext(s.ctx, "SELECT tat_us FROM rate_limits WHERE tag = ? AND key = ?", s.tag, key).Scan(&tatUs)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, err
	}
	return time.UnixMicro(tatUs).UTC(), nil
}

func (s *store) setRateTat(key string, tat time.Time) error {
	return s.exec("INSERT INTO rate_limits (tag, key, tat_us) VALUES (?, ?, ?) ON CONFLICT (tag, key) DO UPDATE SET tat_us = excluded.tat_us", s.tag, key, tat.UnixMicro())
}

// maxSlot is the highest slot a write may name.
const maxSlot = 1<<53 - 1

// withData returns event as eventType with value as its Data.
func withData(event worlds.EventsCreateRequest, eventType worlds.EventType, value any) (worlds.EventsCreateRequest, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return worlds.EventsCreateRequest{}, err
	}
	event.EventType, event.Data = eventType, data
	return event, nil
}

// msDuration returns ms milliseconds, or just past limit for more than
// limit, which then fails the call's check rather than overflowing.
func msDuration(ms uint64, limit time.Duration) time.Duration {
	return time.Duration(min(ms, uint64(limit.Milliseconds())+1)) * time.Millisecond
}

// ceilMs returns t rounded up to the millisecond.
func ceilMs(t time.Time) time.Time {
	whole := t.Truncate(time.Millisecond)
	if whole.Before(t) {
		whole = whole.Add(time.Millisecond)
	}
	return whole.UTC()
}

// ceilSeconds returns d rounded up to the second, as a too_early answer
// gives its retry.
func ceilSeconds(d time.Duration) time.Duration {
	return (d + time.Second - 1).Truncate(time.Second)
}

// invalidCall is a rate limit or lock call the World refuses: it matches
// worlds.ErrEventInvalid and the call's own error.
type invalidCall struct{ err error }

func (e invalidCall) Error() string { return e.err.Error() }

func (e invalidCall) Unwrap() error { return e.err }

func (e invalidCall) Is(target error) bool { return target == worlds.ErrEventInvalid }
