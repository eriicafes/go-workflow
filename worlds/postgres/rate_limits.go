package postgresworld

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/jackc/pgx/v5"
)

// A rate limit call's slot is reserved on its key's workflow_rate_limits row,
// under that row's lock, in the transaction of the write that commits what
// the reservation decided. The row is inserted, idle, if missing, then locked
// before it is read, so two writes on a new key serialize on its primary key
// and every reservation reads the tat the last one committed. A write takes
// one key's lock, after its run's, so it cannot deadlock against another
// run's write.

// reserveRate reserves the slot of the rate limit call data asks for and
// returns the event to commit in place of the request: rate_acquired when
// the slot is now, rate_created with AcquireAt when it is later, and
// rate_failed when it comes after the call's deadline, which reserves
// nothing. lateWakes is the World's count of the call's late wakes, for a
// call reserved again, and createdAt the committed event's creation time,
// which a slot acquired at once is never after.
func (a *appender) reserveRate(ctx context.Context, data worlds.DataRateCreated, lateWakes uint32, createdAt time.Time) (worlds.EventType, any, error) {
	call := worlds.RateLimitCall{Key: data.Key, Limit: data.Limit, Period: time.Duration(data.PeriodMs) * time.Millisecond, Burst: data.Burst}
	// The burst as sent, so a 0 is refused rather than read as no burst.
	if err := worlds.ValidateRateLimitCall(call); err != nil {
		return "", nil, fmt.Errorf("%w: %w", worlds.ErrEventInvalid, err)
	}
	if data.ExpiresAt.IsZero() {
		return "", nil, fmt.Errorf("%w: rate_created requires expiresAt", worlds.ErrEventInvalid)
	}
	// A burst is recorded only above 1, so a call reserved again keeps it.
	var burst *uint64
	if call.Burst != nil && *call.Burst > 1 {
		value := *call.Burst
		burst = &value
	}
	call.Burst = burst
	if _, err := a.tx.Exec(ctx, a.w.q(`INSERT INTO workflow.workflow_rate_limits (key, tat_us) VALUES ($1, NULL) ON CONFLICT (key) DO NOTHING`), call.Key); err != nil {
		return "", nil, err
	}
	var tatUs *int64
	if err := a.tx.QueryRow(ctx, a.w.q(`SELECT tat_us FROM workflow.workflow_rate_limits WHERE key = $1 FOR UPDATE`), call.Key).Scan(&tatUs); err != nil {
		return "", nil, err
	}
	// The World's clock, read under the key's lock, decides.
	at := time.Now().UTC()
	expiresAt := wholeMs(data.ExpiresAt)
	if latest := wholeMs(at.Add(worlds.MaxRateWait)); expiresAt.After(latest) {
		expiresAt = latest
	}
	var tat time.Time
	if tatUs != nil {
		tat = time.UnixMicro(*tatUs).UTC()
	}
	tolerance := worlds.RateLimitTolerance(call)
	decision := worlds.DecideRateLimit(worlds.RateLimitRequest{
		Tat:       tat,
		Interval:  worlds.RateLimitInterval(call),
		Tolerance: tolerance,
		Now:       at,
		Deadline:  expiresAt,
	})
	var late *uint32
	if lateWakes > 0 {
		late = &lateWakes
	}
	if decision.Status == worlds.RateLimitDeadlineExceeded {
		wouldAcquireAt := ceilMs(decision.WouldAcquireAt)
		return worlds.EventTypeRateFailed, worlds.DataRateFailed{
			Reason:    "max_wait",
			Key:       call.Key,
			Limit:     call.Limit,
			PeriodMs:  data.PeriodMs,
			Burst:     burst,
			AcquireAt: &wouldAcquireAt,
			ExpiresAt: &expiresAt,
			LateWakes: late,
		}, nil
	}
	if _, err := a.tx.Exec(ctx, a.w.q(`UPDATE workflow.workflow_rate_limits SET tat_us = $2 WHERE key = $1`), call.Key, decision.Tat.UnixMicro()); err != nil {
		return "", nil, err
	}
	if !decision.AcquireAt.After(at) {
		// Rounded down and capped at the event's own creation time, so it is
		// not after the event, but never before the earliest slot the key
		// had free, rounded up as a waiting call's slot is.
		acquireAt := wholeMs(decision.AcquireAt)
		if created := wholeMs(createdAt); acquireAt.After(created) {
			acquireAt = created
		}
		if !tat.IsZero() {
			if earliest := ceilMs(tat.Add(-tolerance)); acquireAt.Before(earliest) {
				acquireAt = earliest
			}
		}
		key, limit, periodMs := call.Key, call.Limit, data.PeriodMs
		return worlds.EventTypeRateAcquired, worlds.DataRateAcquired{
			Key:       &key,
			Limit:     &limit,
			PeriodMs:  &periodMs,
			Burst:     burst,
			AcquireAt: &acquireAt,
			ExpiresAt: &expiresAt,
		}, nil
	}
	// Rounded up, so the run never wakes before its slot.
	acquireAt := ceilMs(decision.AcquireAt)
	return worlds.EventTypeRateCreated, worlds.DataRateCreated{
		Key:              call.Key,
		Limit:            call.Limit,
		PeriodMs:         data.PeriodMs,
		ExpiresAt:        expiresAt,
		AcquireAt:        &acquireAt,
		Burst:            burst,
		CreatorMessageID: data.CreatorMessageID,
		LateWakes:        late,
	}, nil
}

// acquireRate checks a rate_acquired against the rate_created its
// CreatedSlot names and returns the event to commit: the recorded slot
// within the call's grace, and past it what reserving the call again
// decided, see worlds.DecideRateWake. A wake before the slot is refused with
// a *worlds.TooEarlyError.
func (a *appender) acquireRate(ctx context.Context, correlationID string, data []byte, createdAt time.Time) (worlds.EventType, any, error) {
	var request worlds.DataRateAcquired
	if err := json.Unmarshal(data, &request); err != nil || request.CreatedSlot == nil || *request.CreatedSlot < 1 {
		return "", nil, fmt.Errorf("%w: rate_acquired requires createdSlot as a positive integer", worlds.ErrEventInvalid)
	}
	slot := *request.CreatedSlot
	created, found, err := a.eventAt(ctx, slot)
	if err != nil {
		return "", nil, err
	}
	var recorded worlds.DataRateCreated
	if !found || created.EventType != worlds.EventTypeRateCreated || created.CorrelationID != correlationID ||
		json.Unmarshal(created.Data, &recorded) != nil || recorded.AcquireAt == nil {
		return "", nil, fmt.Errorf("%w: slot %d does not hold the rate_created of %s", worlds.ErrEntityConflict, slot, correlationID)
	}
	// Settled: acquired, failed, or reserved again.
	if later, err := a.laterEvent(ctx, correlationID, slot); err != nil {
		return "", nil, err
	} else if later {
		return "", nil, fmt.Errorf("%w: %s was already acquired", worlds.ErrEntityConflict, correlationID)
	}
	acquireAt := *recorded.AcquireAt
	at := time.Now().UTC()
	if wait := acquireAt.Sub(at); wait > 0 {
		return "", nil, &worlds.TooEarlyError{RetryAfter: ceilSeconds(wait)}
	}
	var lateWakes uint32
	if recorded.LateWakes != nil {
		lateWakes = *recorded.LateWakes
	}
	period := time.Duration(recorded.PeriodMs) * time.Millisecond
	switch worlds.DecideRateWake(worlds.RateWake{AcquireAt: acquireAt, ExpiresAt: recorded.ExpiresAt, Period: period, LateWakes: lateWakes}, at) {
	case worlds.RateWakeReserveAgain:
		return a.reserveRate(ctx, recorded, min(lateWakes+1, worlds.RateMaxLateWakes), createdAt)
	case worlds.RateWakeFail:
		// Late past its largest grace and its own deadline, it fails as a
		// call past its max wait does rather than go ahead after it.
		var late *uint32
		if lateWakes > 0 {
			late = &lateWakes
		}
		return worlds.EventTypeRateFailed, worlds.DataRateFailed{
			Reason:    "max_wait",
			Key:       recorded.Key,
			Limit:     recorded.Limit,
			PeriodMs:  recorded.PeriodMs,
			Burst:     recorded.Burst,
			AcquireAt: &acquireAt,
			ExpiresAt: &recorded.ExpiresAt,
			LateWakes: late,
		}, nil
	}
	return worlds.EventTypeRateAcquired, worlds.DataRateAcquired{
		CreatedSlot: &slot,
		Key:         &recorded.Key,
		Limit:       &recorded.Limit,
		PeriodMs:    &recorded.PeriodMs,
		Burst:       recorded.Burst,
		AcquireAt:   &acquireAt,
		ExpiresAt:   &recorded.ExpiresAt,
	}, nil
}

// eventAt returns the run's event at slot, and whether there is one.
func (a *appender) eventAt(ctx context.Context, slot uint64) (worlds.Event, bool, error) {
	event, err := scanEvent(a.tx.QueryRow(ctx, a.w.q(`SELECT `+eventColumns+` FROM workflow.workflow_events WHERE run_id = $1 AND id = $2`), a.run.RunID, worlds.EventIDForSlot(slot)))
	if errors.Is(err, pgx.ErrNoRows) {
		return worlds.Event{}, false, nil
	}
	return event, err == nil, err
}

// laterEvent reports whether the run has an event of correlationID after
// slot.
func (a *appender) laterEvent(ctx context.Context, correlationID string, slot uint64) (bool, error) {
	var later bool
	err := a.tx.QueryRow(ctx, a.w.q(`SELECT EXISTS (SELECT 1 FROM workflow.workflow_events WHERE run_id = $1 AND correlation_id = $2 AND id > $3)`),
		a.run.RunID, correlationID, worlds.EventIDForSlot(slot)).Scan(&later)
	return later, err
}

// wholeMs returns t rounded down to the whole millisecond, in UTC.
func wholeMs(t time.Time) time.Time {
	return time.UnixMilli(t.UnixMilli()).UTC()
}

// ceilMs returns t rounded up to the whole millisecond, in UTC.
func ceilMs(t time.Time) time.Time {
	whole := wholeMs(t)
	if whole.Before(t) {
		return whole.Add(time.Millisecond)
	}
	return whole
}

// ceilSeconds returns d rounded up to a whole number of seconds.
func ceilSeconds(d time.Duration) time.Duration {
	return (d + time.Second - 1) / time.Second * time.Second
}
