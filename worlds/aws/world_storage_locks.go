package awsworld

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	awsv2 "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/eriicafes/go-workflow/worlds"
)

// Rate limit and lock state lives beside the runs, in the same table:
//
//   - RATE#<key> / META holds a rate limit key's tat, in microseconds since
//     the Unix epoch, and a version.
//   - LOCK#<key> / META holds a lock key's worlds.LockKeyState as JSON, and a
//     version.
//   - RUN#<runID> / LOCKCALL#<correlationID> records a lock call of the run:
//     its key, concurrency, lease and whether it arms lock ticks, and, once
//     the call ended, how it ended (worlds.LockClosedCall as JSON).
//   - LOCKTICK#<tickID> / META names the key and deployment of a lock tick.
//
// A write decides on a key's state as it read it, and commits the new state
// in the transaction that appends its event, conditioned on the version it
// read, so two writes never decide on the same state: the loser retries from
// fresh reads.
//
// A call another run's write ended, because its lease ran out, is recorded
// on that run's LOCKCALL item ahead of the transaction, only where the item
// records no end yet. Such a record can outlive a transaction that then
// fails, but only while the key's state still holds the call's entry, and
// the lock rules read a call's recorded end only once its entry is gone. A
// call whose lease ran out always ends the same way, so the record a later
// write makes would be the same.

const (
	// lockStateBudget is the largest a lock key's state may grow to by a new
	// waiter, below DynamoDB's 400 KB item limit. A key at the budget refuses
	// new waiters as waitlist_full.
	lockStateBudget = 300 << 10
	// maxLockConcurrency is the most concurrency a lock call may ask for, so
	// a key's holders fit its item. A call asking for more fails with
	// concurrency_too_high.
	maxLockConcurrency = 500
	// maxReclaimKeys bounds the lock keys a run's end reclaims in the
	// transaction that ends it. The run's remaining calls are reclaimed after
	// that transaction commits.
	maxReclaimKeys = 16
	// lockTickRetention is how long a lock tick's item lives after the last
	// write that named the tick.
	lockTickRetention = 30 * 24 * time.Hour
	// lockTickHeartbeat is the longest a tick waits before it runs again
	// while its deployment has calls waiting on its key.
	lockTickHeartbeat = worlds.LockFarBackstop
)

// rateEntry is a rate limit key as a transaction read and changed it.
type rateEntry struct {
	key string
	// tat is the key's next free slot, zero for a key without one.
	tat time.Time
	// version is the version read, 0 for a key without an item.
	version int64
	dirty   bool
}

// lockKeyEntry is a lock key as a transaction read and changed it.
type lockKeyEntry struct {
	key     string
	state   worlds.LockKeyState
	version int64
	dirty   bool
}

// lockCallEntry is a run's LOCKCALL item as a transaction read and changed
// it.
type lockCallEntry struct {
	runID         worlds.RunID
	correlationID string
	// found reports a recorded call, stored reports one the item held when
	// read, and used one a write relied on.
	found, stored, used bool
	call                worlds.LockCall
	lockTicks           bool
	closed              *worlds.LockClosedCall
	// seenClosed is the recorded end as read, the item's condition.
	seenClosed string
	dirty      bool
}

// lockTickTarget is the key and deployment a lock tick serves.
type lockTickTarget struct {
	key          string
	deploymentID string
}

// callOutcome is what a rate limit or lock write decided beside its event.
type callOutcome struct {
	handoffs []worlds.LockHandoff
	tick     *worlds.LockTickRef
	// refusal refuses the write after its lock state commits, with no event.
	refusal error
}

// decide applies the rate limit and lock rules to an admitted event, which
// is appended at at. It replaces the event's type and data with what the
// World commits in place of the request, and reclaims a run's lock calls
// when the event ends the run. It changes nothing when it refuses the event.
func (tx *appendTx) decide(ctx context.Context, run *runEntry, event *worlds.EventsCreateRequest, inBand bool, at time.Time) (callOutcome, error) {
	switch event.EventType {
	case worlds.EventTypeRunCompleted, worlds.EventTypeRunFailed, worlds.EventTypeRunCancelled:
		handoffs, _, err := tx.reclaim(ctx, run.view.RunID, maxReclaimKeys)
		return callOutcome{handoffs: handoffs}, err
	case worlds.EventTypeRateFailed, worlds.EventTypeLockFailed:
		return callOutcome{}, fmt.Errorf("%w: %s is written only by the World", worlds.ErrEventInvalid, event.EventType)
	case worlds.EventTypeRateCreated, worlds.EventTypeRateAcquired:
		if run.view.SpecVersion < worlds.SpecVersionRateLimits {
			return callOutcome{}, fmt.Errorf("%w: %s can only be written to a run stamped at spec version %d or later", worlds.ErrEventInvalid, event.EventType, worlds.SpecVersionRateLimits)
		}
	case worlds.EventTypeLockCreated, worlds.EventTypeLockAcquired, worlds.EventTypeLockReleased:
		if run.view.SpecVersion < worlds.SpecVersionLocks {
			return callOutcome{}, fmt.Errorf("%w: %s can only be written to a run stamped at spec version %d or later", worlds.ErrEventInvalid, event.EventType, worlds.SpecVersionLocks)
		}
	default:
		return callOutcome{}, nil
	}
	if !inBand {
		return callOutcome{}, fmt.Errorf("%w: %s is written only by the run's orchestrator, in-band", worlds.ErrEventInvalid, event.EventType)
	}
	switch event.EventType {
	case worlds.EventTypeRateCreated:
		return callOutcome{}, tx.createRate(ctx, run, event, at)
	case worlds.EventTypeRateAcquired:
		return tx.acquireRate(ctx, run, event, at)
	case worlds.EventTypeLockCreated:
		return tx.createLock(ctx, run, event)
	case worlds.EventTypeLockAcquired:
		return tx.acquireLock(ctx, run, event)
	default:
		return tx.releaseLock(ctx, run, event)
	}
}

// createRate reserves a rate_created's slot on its key and commits what the
// reservation decided in its place.
func (tx *appendTx) createRate(ctx context.Context, run *runEntry, event *worlds.EventsCreateRequest, at time.Time) error {
	// One call is one rate_created: a second for the same ID would reserve
	// another slot for a call already decided.
	if found, err := tx.correlated(ctx, run, event.CorrelationID, 0); err != nil {
		return err
	} else if found {
		return fmt.Errorf("%w: rate limit call %s already exists", worlds.ErrEntityConflict, event.CorrelationID)
	}
	var data worlds.DataRateCreated
	if err := json.Unmarshal(event.Data, &data); err != nil {
		return fmt.Errorf("%w: rate_created data: %w", worlds.ErrEventInvalid, err)
	}
	// The reserved namespace is checked on the request only: a call
	// reserved again was checked when it was made.
	if err := worlds.CheckRateLimitKeyAllowed(data.Key, data.AllowReservedKey); err != nil {
		return fmt.Errorf("%w: %w", worlds.ErrEventInvalid, err)
	}
	return tx.reserveRate(ctx, event, data, 0, at)
}

// reserveRate reserves a rate limit call's slot and sets event to what the
// reservation decided: rate_acquired when the slot is now, rate_created with
// AcquireAt when it is later, or rate_failed when it is past the call's
// deadline. lateWakes is the World's own count of the call's late wakes.
func (tx *appendTx) reserveRate(ctx context.Context, event *worlds.EventsCreateRequest, data worlds.DataRateCreated, lateWakes uint32, at time.Time) error {
	call := worlds.RateLimitCall{Key: data.Key, Limit: data.Limit, Period: time.Duration(min(data.PeriodMs, 1<<40)) * time.Millisecond, Burst: data.Burst}
	// The burst as sent, so a 0 is refused rather than read as no burst.
	if err := worlds.ValidateRateLimitCall(call); err != nil {
		return fmt.Errorf("%w: %w", worlds.ErrEventInvalid, err)
	}
	if data.ExpiresAt.IsZero() {
		return fmt.Errorf("%w: rate_created requires expiresAt as a date", worlds.ErrEventInvalid)
	}
	var burst *uint64
	if data.Burst != nil && *data.Burst > 1 {
		// Recorded, so a call reserved again keeps its burst.
		value := *data.Burst
		burst = &value
	}
	call.Burst = burst
	// The World's clock, not the orchestrator's OccurredAt, and the deadline
	// capped and recorded capped.
	now := wholeMs(tx.world.now())
	expiresAt := wholeMs(data.ExpiresAt)
	if limit := now.Add(worlds.MaxRateWait); expiresAt.After(limit) {
		expiresAt = limit
	}
	entry, err := tx.rate(ctx, call.Key)
	if err != nil {
		return err
	}
	tolerance := worlds.RateLimitTolerance(call)
	decision := worlds.DecideRateLimit(worlds.RateLimitRequest{Tat: entry.tat, Interval: worlds.RateLimitInterval(call), Tolerance: tolerance, Now: now, Deadline: expiresAt})
	var late *uint32
	if lateWakes > 0 {
		late = &lateWakes
	}
	periodMs := uint64(call.Period.Milliseconds())
	if decision.Status == worlds.RateLimitDeadlineExceeded {
		would := ceilMs(decision.WouldAcquireAt)
		return setData(event, worlds.EventTypeRateFailed, worlds.DataRateFailed{Reason: "max_wait", Key: call.Key, Limit: call.Limit, PeriodMs: periodMs, Burst: burst, ExpiresAt: &expiresAt, AcquireAt: &would, LateWakes: late})
	}
	earliest := int64(math.MinInt64)
	if !entry.tat.IsZero() {
		// The earliest slot the key had free, rounded up as a waiting call's
		// slot is.
		earliest = ceilMs(entry.tat.Add(-tolerance)).UnixMilli()
	}
	entry.tat, entry.dirty = decision.Tat, true
	if !decision.AcquireAt.After(now) {
		// Rounded down and capped at the event's own creation, so it is not
		// after the event, but never before the earliest slot the key had
		// free.
		acquireAt := time.UnixMilli(max(earliest, min(decision.AcquireAt.UnixMilli(), at.UnixMilli()))).UTC()
		return setData(event, worlds.EventTypeRateAcquired, worlds.DataRateAcquired{Key: &call.Key, Limit: &call.Limit, PeriodMs: &periodMs, Burst: burst, ExpiresAt: &expiresAt, AcquireAt: &acquireAt})
	}
	// Rounded up, so the run never wakes before its slot.
	acquireAt := ceilMs(decision.AcquireAt)
	return setData(event, worlds.EventTypeRateCreated, worlds.DataRateCreated{Key: call.Key, Limit: call.Limit, PeriodMs: periodMs, Burst: burst, ExpiresAt: expiresAt, AcquireAt: &acquireAt, CreatorMessageID: data.CreatorMessageID, LateWakes: late})
}

// acquireRate checks a rate_acquired against the rate_created its
// CreatedSlot names, and commits that event's recorded slot. A call woken
// past its grace is reserved again, and one past its deadline fails.
func (tx *appendTx) acquireRate(ctx context.Context, run *runEntry, event *worlds.EventsCreateRequest, at time.Time) (callOutcome, error) {
	var data worlds.DataRateAcquired
	if err := json.Unmarshal(event.Data, &data); err != nil || data.CreatedSlot == nil || *data.CreatedSlot < 1 {
		return callOutcome{}, fmt.Errorf("%w: rate_acquired requires eventData.createdSlot as a positive integer", worlds.ErrEventInvalid)
	}
	slot := *data.CreatedSlot
	createdEvent, found, err := tx.eventAt(ctx, run, slot)
	if err != nil {
		return callOutcome{}, err
	}
	var created worlds.DataRateCreated
	if !found || createdEvent.EventType != worlds.EventTypeRateCreated || createdEvent.CorrelationID != event.CorrelationID || json.Unmarshal(createdEvent.Data, &created) != nil || created.AcquireAt == nil {
		return callOutcome{}, fmt.Errorf("%w: slot %d does not hold the rate_created of %s", worlds.ErrEntityConflict, slot, event.CorrelationID)
	}
	// Settled: acquired, failed, or reserved again past its grace.
	if settled, err := tx.correlated(ctx, run, event.CorrelationID, slot); err != nil {
		return callOutcome{}, err
	} else if settled {
		return callOutcome{}, fmt.Errorf("%w: %s was already acquired", worlds.ErrEntityConflict, event.CorrelationID)
	}
	now := tx.world.now()
	acquireAt := *created.AcquireAt
	if wait := acquireAt.Sub(now); wait > 0 {
		return callOutcome{}, &worlds.TooEarlyError{RetryAfter: wait}
	}
	var lateWakes uint32
	if created.LateWakes != nil {
		lateWakes = *created.LateWakes
	}
	periodMs := created.PeriodMs
	period := time.Duration(min(periodMs, 1<<40)) * time.Millisecond
	var late *uint32
	if lateWakes > 0 {
		late = &lateWakes
	}
	switch worlds.DecideRateWake(worlds.RateWake{AcquireAt: acquireAt, ExpiresAt: created.ExpiresAt, Period: period, LateWakes: lateWakes}, now) {
	case worlds.RateWakeReserveAgain:
		// Woken past its grace: reserved again from what the call recorded,
		// with one more late wake, and what that decided is committed in
		// place of the request.
		created.AcquireAt, created.AllowReservedKey = nil, false
		return callOutcome{}, tx.reserveRate(ctx, event, created, min(lateWakes+1, worlds.RateMaxLateWakes), at)
	case worlds.RateWakeFail:
		// Late past its largest grace and past its own deadline: it fails as
		// a timed-out call would.
		expiresAt := created.ExpiresAt
		return callOutcome{}, setData(event, worlds.EventTypeRateFailed, worlds.DataRateFailed{Reason: "max_wait", Key: created.Key, Limit: created.Limit, PeriodMs: periodMs, Burst: created.Burst, ExpiresAt: &expiresAt, AcquireAt: &acquireAt, LateWakes: late})
	}
	expiresAt := created.ExpiresAt
	return callOutcome{}, setData(event, worlds.EventTypeRateAcquired, worlds.DataRateAcquired{CreatedSlot: &slot, Key: &created.Key, Limit: &created.Limit, PeriodMs: &periodMs, Burst: created.Burst, AcquireAt: &acquireAt, ExpiresAt: &expiresAt})
}

// createLock asks a lock_created's key for a slot and commits what it
// decided in its place: lock_acquired when held now, lock_created with
// RetryAt when the call waits, or lock_failed. The call is recorded under
// its run, so the run's end reclaims it.
func (tx *appendTx) createLock(ctx context.Context, run *runEntry, event *worlds.EventsCreateRequest) (callOutcome, error) {
	// One call is one lock_created: a second for the same ID would ask for
	// another slot for a call already decided.
	if found, err := tx.correlated(ctx, run, event.CorrelationID, 0); err != nil {
		return callOutcome{}, err
	} else if found {
		return callOutcome{}, fmt.Errorf("%w: lock call %s already exists", worlds.ErrEntityConflict, event.CorrelationID)
	}
	var data worlds.DataLockCreated
	if err := json.Unmarshal(event.Data, &data); err != nil {
		return callOutcome{}, fmt.Errorf("%w: lock_created data: %w", worlds.ErrEventInvalid, err)
	}
	call := worlds.LockCall{Key: data.Key, Concurrency: data.Concurrency, LeaseTTL: time.Duration(min(data.LeaseTTLMs, 1<<40)) * time.Millisecond}
	// The reserved-key opt-in is checked on the request only, and never
	// reaches the committed event.
	if err := worlds.ValidateLockCall(call, data.AllowReservedKey); err != nil {
		return callOutcome{}, fmt.Errorf("%w: %w", worlds.ErrEventInvalid, err)
	}
	if call.Concurrency > maxLockConcurrency {
		key, concurrency, lease, most := call.Key, call.Concurrency, data.LeaseTTLMs, uint64(maxLockConcurrency)
		return callOutcome{}, setData(event, worlds.EventTypeLockFailed, worlds.DataLockFailed{Reason: "concurrency_too_high", Key: &key, Concurrency: &concurrency, LeaseTTLMs: &lease, MaxConcurrency: &most})
	}
	recorded, err := tx.lockCall(ctx, run.view.RunID, event.CorrelationID)
	if err != nil {
		return callOutcome{}, err
	}
	if recorded.found {
		// A call already recorded must be the call this one repeats.
		if err := sameLockCall(event.CorrelationID, recorded.call, &call.Key, &call.Concurrency, &data.LeaseTTLMs); err != nil {
			return callOutcome{}, err
		}
	}
	keyEntry, err := tx.lockKey(ctx, call.Key)
	if err != nil {
		return callOutcome{}, err
	}
	id := worlds.LockEntryID(run.view.RunID, event.CorrelationID)
	request := worlds.LockAcquireRequest{RunID: run.view.RunID, CorrelationID: event.CorrelationID, Concurrency: call.Concurrency, LeaseTTL: call.LeaseTTL, Wake: lockWake(run), Closed: recorded.closed}
	if _, open := keyEntry.state.Entries.Get(id); !open && recorded.closed == nil && !lockStateFits(keyEntry.state, request) {
		// A key whose state is at its budget takes no new waiter: the rules
		// refuse a call that would wait once more than MaxWaiters wait,
		// and none may.
		request.MaxWaiters = -1
	}
	decision := worlds.DecideLockAcquire(keyEntry.state, request, tx.now)
	if !recorded.found {
		recorded.found, recorded.call, recorded.dirty = true, call, true
	}
	if data.LockTicks && !recorded.lockTicks {
		recorded.lockTicks, recorded.dirty = true, true
	}
	var outcome callOutcome
	if err := tx.applyLock(ctx, keyEntry, decision.State, decision.Closed, run.view.RunID); err != nil {
		return callOutcome{}, err
	}
	outcome.handoffs = decision.Handoffs
	eventType, committed := worlds.LockStateEventData(call, decision.Result)
	if created, ok := committed.(worlds.DataLockCreated); ok {
		// Kept on a waiting call, so the creating message arms its backstop.
		created.CreatorMessageID = data.CreatorMessageID
		committed = created
	}
	if recorded.lockTicks {
		outcome.tick = tx.nameTick(run, keyEntry)
	}
	return outcome, setData(event, eventType, committed)
}

// acquireLock claims a waiting call's slot after a wake: it is checked
// against the lock_created its CreatedSlot names, then the call's key is
// asked again. It commits lock_acquired once the call holds, or lock_failed
// when its entry ended. While the call still waits, the key's state commits
// and the write is refused with a *TooEarlyError, with no event.
func (tx *appendTx) acquireLock(ctx context.Context, run *runEntry, event *worlds.EventsCreateRequest) (callOutcome, error) {
	var data worlds.DataLockAcquired
	if err := json.Unmarshal(event.Data, &data); err != nil {
		return callOutcome{}, fmt.Errorf("%w: lock_acquired data: %w", worlds.ErrEventInvalid, err)
	}
	recorded, err := tx.lockCall(ctx, run.view.RunID, event.CorrelationID)
	if err != nil {
		return callOutcome{}, err
	}
	if !recorded.found {
		return callOutcome{}, &worlds.LockRefusedError{Code: worlds.LockCallUnknown, Message: fmt.Sprintf("lock call %q has no lock_created in run %q", event.CorrelationID, run.view.RunID)}
	}
	var created worlds.DataLockCreated
	createdOK := false
	if data.CreatedSlot != nil && *data.CreatedSlot >= 1 {
		createdEvent, found, err := tx.eventAt(ctx, run, *data.CreatedSlot)
		if err != nil {
			return callOutcome{}, err
		}
		createdOK = found && createdEvent.EventType == worlds.EventTypeLockCreated && createdEvent.CorrelationID == event.CorrelationID && json.Unmarshal(createdEvent.Data, &created) == nil && created.RetryAt != nil
	}
	if !createdOK {
		slot := "undefined"
		if data.CreatedSlot != nil {
			slot = fmt.Sprint(*data.CreatedSlot)
		}
		return callOutcome{}, &worlds.LockRefusedError{Code: worlds.LockAcquiredWithoutCreated, Message: fmt.Sprintf("slot %s does not hold the lock_created of %s", slot, event.CorrelationID)}
	}
	slot := *data.CreatedSlot
	call := worlds.LockCall{Key: created.Key, Concurrency: created.Concurrency, LeaseTTL: time.Duration(min(created.LeaseTTLMs, 1<<40)) * time.Millisecond}
	if err := sameLockCall(event.CorrelationID, call, data.Key, data.Concurrency, data.LeaseTTLMs); err != nil {
		return callOutcome{}, err
	}
	// Settled: acquired or failed.
	if settled, err := tx.correlated(ctx, run, event.CorrelationID, slot); err != nil {
		return callOutcome{}, err
	} else if settled {
		return callOutcome{}, fmt.Errorf("%w: %s was already acquired", worlds.ErrEntityConflict, event.CorrelationID)
	}
	keyEntry, err := tx.lockKey(ctx, recorded.call.Key)
	if err != nil {
		return callOutcome{}, err
	}
	decision := worlds.DecideLockAcquire(keyEntry.state, worlds.LockAcquireRequest{RunID: run.view.RunID, CorrelationID: event.CorrelationID, Concurrency: call.Concurrency, LeaseTTL: call.LeaseTTL, Wake: lockWake(run), Closed: recorded.closed}, tx.now)
	if data.LockTicks && !recorded.lockTicks {
		// A claim's lockTicks is ORed with its call's.
		recorded.lockTicks, recorded.dirty = true, true
	}
	if err := tx.applyLock(ctx, keyEntry, decision.State, decision.Closed, run.view.RunID); err != nil {
		return callOutcome{}, err
	}
	outcome := callOutcome{handoffs: decision.Handoffs}
	if recorded.lockTicks {
		outcome.tick = tx.nameTick(run, keyEntry)
	}
	if result := decision.Result; result.Status == worlds.LockCallQueued {
		// The key's state commits, since its housekeeping may have handed
		// slots to others, but no event does.
		retryAt := result.RetryAt
		outcome.refusal = &worlds.TooEarlyError{RetryAfter: max(time.Second, ceilDuration(retryAt.Sub(tx.now), time.Second)), RetryAt: &retryAt, LockTick: outcome.tick, LockHandoffs: slices.Clone(outcome.handoffs)}
		return outcome, nil
	}
	eventType, committed := worlds.LockStateEventData(call, decision.Result)
	if acquired, ok := committed.(worlds.DataLockAcquired); ok {
		acquired.CreatedSlot = &slot
		committed = acquired
	}
	return outcome, setData(event, eventType, committed)
}

// releaseLock gives a call's slot back by fencing token, and commits whether
// it was still held and whether its lease had run out. A token the call
// never held is refused, and changes nothing.
func (tx *appendTx) releaseLock(ctx context.Context, run *runEntry, event *worlds.EventsCreateRequest) (callOutcome, error) {
	var data worlds.DataLockReleased
	if err := json.Unmarshal(event.Data, &data); err != nil || data.FencingToken < 1 {
		return callOutcome{}, fmt.Errorf("%w: lock_released requires eventData.fencingToken as a positive integer", worlds.ErrEventInvalid)
	}
	recorded, err := tx.lockCall(ctx, run.view.RunID, event.CorrelationID)
	if err != nil {
		return callOutcome{}, err
	}
	if !recorded.found {
		return callOutcome{}, &worlds.LockRefusedError{Code: worlds.LockCallUnknown, Message: fmt.Sprintf("lock call %q has no lock_created in run %q", event.CorrelationID, run.view.RunID)}
	}
	keyEntry, err := tx.lockKey(ctx, recorded.call.Key)
	if err != nil {
		return callOutcome{}, err
	}
	// Decided before anything is written: a refused release commits nothing.
	decision := worlds.DecideLockRelease(keyEntry.state, worlds.LockCallRef{RunID: run.view.RunID, CorrelationID: event.CorrelationID, Closed: recorded.closed}, data.FencingToken, tx.now)
	if decision.Result.NotHeld {
		return callOutcome{}, &worlds.LockRefusedError{Code: worlds.LockNotHeld, Message: fmt.Sprintf("lock call %q does not hold fencing token %d", event.CorrelationID, data.FencingToken)}
	}
	if err := tx.applyLock(ctx, keyEntry, decision.State, decision.Closed, run.view.RunID); err != nil {
		return callOutcome{}, err
	}
	outcome := callOutcome{handoffs: decision.Handoffs}
	if recorded.lockTicks {
		outcome.tick = tx.nameTick(run, keyEntry)
	}
	released, expired := decision.Result.Released, decision.Result.LeaseExpired
	return outcome, setData(event, worlds.EventTypeLockReleased, worlds.DataLockReleased{FencingToken: data.FencingToken, Released: &released, LeaseExpired: &expired})
}

// reclaim closes the open lock calls of run runID, whose run ended, on at
// most maxKeys keys: held slots are freed, places in queues dropped, and a
// call with no entry gets a closed one, so an acquire that lands after it
// takes no slot. It returns the slots this hands to other runs' calls, and
// whether calls remain open on further keys.
func (tx *appendTx) reclaim(ctx context.Context, runID worlds.RunID, maxKeys int) ([]worlds.LockHandoff, bool, error) {
	calls, err := tx.openLockCalls(ctx, runID)
	if err != nil {
		return nil, false, err
	}
	var keys []string
	for _, call := range calls {
		if !slices.Contains(keys, call.call.Key) {
			keys = append(keys, call.call.Key)
		}
	}
	more := len(keys) > maxKeys
	keys = keys[:min(len(keys), maxKeys)]
	var handoffs []worlds.LockHandoff
	for _, call := range calls {
		if !slices.Contains(keys, call.call.Key) {
			continue
		}
		keyEntry, err := tx.lockKey(ctx, call.call.Key)
		if err != nil {
			return nil, false, err
		}
		decision := worlds.DecideLockClose(keyEntry.state, worlds.LockCallRef{RunID: runID, CorrelationID: call.correlationID, Closed: call.closed}, worlds.LockClosedReclaimed, tx.now)
		if err := tx.applyLock(ctx, keyEntry, decision.State, decision.Closed, runID); err != nil {
			return nil, false, err
		}
		// A slot handed to another call of this run was closed with it.
		for _, handoff := range decision.Handoffs {
			if handoff.RunID != runID {
				handoffs = append(handoffs, handoff)
			}
		}
	}
	return handoffs, more, nil
}

// openLockCalls returns the lock calls of run runID that have not ended, as
// the transaction holds them.
func (tx *appendTx) openLockCalls(ctx context.Context, runID worlds.RunID) ([]*lockCallEntry, error) {
	var open []*lockCallEntry
	err := tx.world.query(ctx, &dynamodb.QueryInput{
		KeyConditionExpression:    awsv2.String("pk = :pk AND begins_with(sk, :prefix)"),
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":pk": avs(runPartitionKey(string(runID))), ":prefix": avs(lockCallPrefix)},
		ConsistentRead:            awsv2.Bool(true),
	}, func(item map[string]ddb.AttributeValue) bool {
		id := itemID(key(read(item, "pk"), read(item, "sk")))
		if _, ok := tx.lockCalls[id]; !ok {
			tx.lockCalls[id] = lockCallFromItem(item)
		}
		return true
	})
	if err != nil {
		return nil, err
	}
	for _, call := range tx.lockCalls {
		if call.runID == runID && call.found && call.closed == nil {
			open = append(open, call)
		}
	}
	slices.SortFunc(open, func(a, b *lockCallEntry) int { return strings.Compare(a.correlationID, b.correlationID) })
	return open, nil
}

// applyLock takes a decision's new state for a key and keeps each call it
// ended with that call: in the transaction for a call of run runID, and
// ahead of it for another run's.
func (tx *appendTx) applyLock(ctx context.Context, entry *lockKeyEntry, state worlds.LockKeyState, closed []worlds.LockClosedCall, runID worlds.RunID) error {
	before, _ := json.Marshal(entry.state)
	after, err := json.Marshal(state)
	if err != nil {
		return err
	}
	entry.state = state
	entry.dirty = entry.dirty || string(before) != string(after)
	for _, call := range closed {
		id := itemID(lockCallKey(call.RunID, call.CorrelationID))
		recorded := tx.lockCalls[id]
		if recorded == nil && call.RunID == runID && runID != "" {
			if recorded, err = tx.lockCall(ctx, call.RunID, call.CorrelationID); err != nil {
				return err
			}
		}
		if recorded == nil || !recorded.found {
			tx.provisional = append(tx.provisional, call)
			continue
		}
		value := call
		recorded.closed, recorded.dirty = &value, true
	}
	return nil
}

// nameTick returns the lock tick that serves key's queue for the run's
// deployment while that deployment has calls waiting on it, and records the
// tick's target.
func (tx *appendTx) nameTick(run *runEntry, entry *lockKeyEntry) *worlds.LockTickRef {
	deploymentID := run.view.DeploymentID
	if !lockWaiters(entry.state, deploymentID) {
		return nil
	}
	id := lockTickID(entry.key, deploymentID)
	tx.ticks[id] = lockTickTarget{key: entry.key, deploymentID: deploymentID}
	return &worlds.LockTickRef{ID: id, At: lockTickAt(entry.state, tx.now)}
}

// correlated reports whether the run's log holds an event of correlationID
// after slot after, or the transaction appended one.
func (tx *appendTx) correlated(ctx context.Context, run *runEntry, correlationID string, after uint64) (bool, error) {
	for _, event := range run.events {
		if slot, _ := worlds.EventSlot(event.EventID); event.CorrelationID == correlationID && slot > after {
			return true, nil
		}
	}
	pagination := worlds.PaginationOptions{Limit: 1}
	if after > 0 {
		pagination.Cursor = string(worlds.EventIDForSlot(after))
	}
	page, err := tx.world.eventsPage(ctx, run.view.RunID, correlationID, pagination, worlds.EventsResolveDataNone)
	if err != nil {
		return false, err
	}
	for _, event := range page.Data {
		if slot, _ := worlds.EventSlot(event.EventID); slot <= uint64(run.seen) {
			return true, nil
		}
	}
	return false, nil
}

// eventAt returns the run's event at slot, from the transaction or the log.
func (tx *appendTx) eventAt(ctx context.Context, run *runEntry, slot uint64) (worlds.Event, bool, error) {
	for _, event := range run.events {
		if event.EventID == worlds.EventIDForSlot(slot) {
			return event, true, nil
		}
	}
	if slot > uint64(run.seen) {
		return worlds.Event{}, false, nil
	}
	item, found, err := tx.world.item(ctx, eventKey(string(run.view.RunID), slot))
	if err != nil || !found {
		return worlds.Event{}, false, err
	}
	return eventFromItem(item), true, nil
}

// rate returns the rate limit key, read once per transaction.
func (tx *appendTx) rate(ctx context.Context, rateKey string) (*rateEntry, error) {
	if entry, ok := tx.rates[rateKey]; ok {
		return entry, nil
	}
	item, found, err := tx.world.item(ctx, rateItemKey(rateKey))
	if err != nil {
		return nil, err
	}
	entry := &rateEntry{key: rateKey}
	if found {
		entry.version = readInt(item, "version")
		entry.tat = time.UnixMicro(readInt(item, "tat")).UTC()
	}
	tx.rates[rateKey] = entry
	return entry, nil
}

// lockKey returns the lock key, read once per transaction.
func (tx *appendTx) lockKey(ctx context.Context, lockKey string) (*lockKeyEntry, error) {
	if entry, ok := tx.lockKeys[lockKey]; ok {
		return entry, nil
	}
	item, found, err := tx.world.item(ctx, lockItemKey(lockKey))
	if err != nil {
		return nil, err
	}
	entry := &lockKeyEntry{key: lockKey}
	if found {
		entry.version = readInt(item, "version")
		if err := json.Unmarshal([]byte(read(item, "state")), &entry.state); err != nil {
			return nil, fmt.Errorf("workflow/aws: decode lock key state: %w", err)
		}
	}
	tx.lockKeys[lockKey] = entry
	return entry, nil
}

// lockCall returns a run's LOCKCALL item, read once per transaction.
func (tx *appendTx) lockCall(ctx context.Context, runID worlds.RunID, correlationID string) (*lockCallEntry, error) {
	callKey := lockCallKey(runID, correlationID)
	if entry, ok := tx.lockCalls[itemID(callKey)]; ok {
		entry.used = true
		return entry, nil
	}
	item, found, err := tx.world.item(ctx, callKey)
	if err != nil {
		return nil, err
	}
	entry := &lockCallEntry{runID: runID, correlationID: correlationID}
	if found {
		entry = lockCallFromItem(item)
	}
	entry.used = true
	tx.lockCalls[itemID(callKey)] = entry
	return entry, nil
}

// lockItems returns the transaction's writes of rate limit and lock state.
func (tx *appendTx) lockItems() ([]ddb.TransactWriteItem, error) {
	table := awsv2.String(tx.world.config.TableName)
	var items []ddb.TransactWriteItem
	for _, name := range sortedKeys(tx.rates) {
		entry := tx.rates[name]
		if !entry.dirty {
			continue
		}
		item := merge(rateItemKey(name), map[string]ddb.AttributeValue{"tat": avn(entry.tat.UnixMicro()), "version": avn(entry.version + 1)})
		condition, values := versionCondition(entry.version)
		items = append(items, ddb.TransactWriteItem{Put: &ddb.Put{TableName: table, Item: item, ConditionExpression: awsv2.String(condition), ExpressionAttributeValues: values}})
	}
	for _, name := range sortedKeys(tx.lockKeys) {
		entry := tx.lockKeys[name]
		if !entry.dirty {
			continue
		}
		state, err := json.Marshal(entry.state)
		if err != nil {
			return nil, err
		}
		item := merge(lockItemKey(name), map[string]ddb.AttributeValue{"state": avs(string(state)), "version": avn(entry.version + 1)})
		condition, values := versionCondition(entry.version)
		items = append(items, ddb.TransactWriteItem{Put: &ddb.Put{TableName: table, Item: item, ConditionExpression: awsv2.String(condition), ExpressionAttributeValues: values}})
	}
	for _, id := range sortedKeys(tx.lockCalls) {
		entry := tx.lockCalls[id]
		// A call's item is written, or checked when a write relied on it,
		// as it was read: a call another write ended since is decided again.
		condition, values := "attribute_not_exists(pk)", map[string]ddb.AttributeValue(nil)
		switch {
		case entry.stored && entry.seenClosed == "":
			condition = "attribute_exists(pk) AND attribute_not_exists(closed)"
		case entry.stored:
			condition, values = "closed = :seen", map[string]ddb.AttributeValue{":seen": avs(entry.seenClosed)}
		}
		switch {
		case entry.dirty:
			item, err := lockCallItem(entry)
			if err != nil {
				return nil, err
			}
			items = append(items, ddb.TransactWriteItem{Put: &ddb.Put{TableName: table, Item: item, ConditionExpression: awsv2.String(condition), ExpressionAttributeValues: values}})
		case entry.used && entry.stored:
			items = append(items, ddb.TransactWriteItem{ConditionCheck: &ddb.ConditionCheck{TableName: table, Key: lockCallKey(entry.runID, entry.correlationID), ConditionExpression: awsv2.String(condition), ExpressionAttributeValues: values}})
		}
	}
	expires := tx.now.Add(lockTickRetention).Unix()
	for _, id := range sortedKeys(tx.ticks) {
		target := tx.ticks[id]
		item := merge(lockTickKey(id), map[string]ddb.AttributeValue{"key": avs(target.key), "deploymentId": avs(target.deploymentID), "ttl": avn(expires)})
		items = append(items, ddb.TransactWriteItem{Put: &ddb.Put{TableName: table, Item: item}})
	}
	return items, nil
}

// recordProvisional records the end of each call of another run that the
// transaction ended, where its LOCKCALL item records none yet.
func (tx *appendTx) recordProvisional(ctx context.Context) error {
	for _, call := range tx.provisional {
		closed, err := json.Marshal(call)
		if err != nil {
			return err
		}
		_, err = tx.world.dynamo.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName:                 awsv2.String(tx.world.config.TableName),
			Key:                       lockCallKey(call.RunID, call.CorrelationID),
			UpdateExpression:          awsv2.String("SET closed = :closed"),
			ConditionExpression:       awsv2.String("attribute_exists(pk) AND attribute_not_exists(closed)"),
			ExpressionAttributeValues: map[string]ddb.AttributeValue{":closed": avs(string(closed))},
		})
		if err != nil && !conditional(err) {
			return err
		}
	}
	return nil
}

// reclaimLocks reclaims the lock calls of run runID, which ended, that the
// transaction ending it left open, one transaction per maxReclaimKeys keys.
// It returns the slots this handed to other runs' calls.
func (w *World) reclaimLocks(ctx context.Context, runID worlds.RunID) ([]worlds.LockHandoff, error) {
	var handoffs []worlds.LockHandoff
	for more := true; more; {
		var batch []worlds.LockHandoff
		err := w.appendRetry(ctx, func(tx *appendTx) error {
			var err error
			batch, more, err = tx.reclaim(ctx, runID, maxReclaimKeys)
			return err
		})
		if err != nil {
			return handoffs, err
		}
		handoffs = append(handoffs, batch...)
	}
	return handoffs, nil
}

// sameLockCall refuses, with a *worlds.LockRefusedError, a write of a lock
// call that names another key, concurrency or lease than the call was
// created with.
func sameLockCall(correlationID string, call worlds.LockCall, key *string, concurrency, leaseTTLMs *uint64) error {
	field := ""
	switch {
	case key != nil && *key != call.Key:
		field = "key"
	case concurrency != nil && *concurrency != call.Concurrency:
		field = "concurrency"
	case leaseTTLMs != nil && *leaseTTLMs != uint64(call.LeaseTTL.Milliseconds()):
		field = "leaseTtlMs"
	default:
		return nil
	}
	return &worlds.LockRefusedError{Code: worlds.LockRequestMismatch, Message: fmt.Sprintf("lock call %q was created with another %s", correlationID, field)}
}

// finishedRunCallRefusal returns the error a rate limit or lock write on a
// finished run is refused with, and handled reports whether event is one.
// A lock_released goes on to its release, which a reclaimed call refuses.
func finishedRunCallRefusal(status worlds.Status, event worlds.EventsCreateRequest) (err error, handled bool) {
	switch event.EventType {
	case worlds.EventTypeRateCreated, worlds.EventTypeLockCreated:
		return fmt.Errorf("%w: cannot record %s: %w", worlds.ErrEntityConflict, event.EventType, &worlds.RunExpiredError{RunStatus: status}), true
	case worlds.EventTypeRateAcquired:
		// A late rate_acquired may reserve the call again, which would only
		// use up the key's capacity.
		return fmt.Errorf("%w: cannot acquire a rate limit slot: %w", worlds.ErrEntityConflict, &worlds.RunExpiredError{RunStatus: status}), true
	case worlds.EventTypeLockAcquired:
		// Its calls were reclaimed when it ended.
		return fmt.Errorf("%w: cannot acquire a lock: %w", worlds.ErrEntityConflict, &worlds.RunExpiredError{RunStatus: status}), true
	case worlds.EventTypeLockReleased:
		return nil, true
	}
	return nil, false
}

// lockStateFits reports whether key state still fits its budget with the
// entry request would add.
func lockStateFits(state worlds.LockKeyState, request worlds.LockAcquireRequest) bool {
	encoded, err := json.Marshal(state)
	if err != nil {
		return false
	}
	// The largest the entry can grow to.
	instant := time.UnixMilli(1 << 50)
	entry, err := json.Marshal(worlds.LockEntries{{RunID: request.RunID, CorrelationID: request.CorrelationID, Status: worlds.LockEntryGranted, Concurrency: request.Concurrency, LeaseTTL: request.LeaseTTL, Wake: request.Wake, Seq: math.MaxUint64, FencingToken: math.MaxUint64, GrantedAt: instant, HeldAt: instant, LeaseExpiresAt: instant, RetryAt: instant}})
	if err != nil {
		return false
	}
	return len(encoded)+len(entry) <= lockStateBudget
}

// lockWaiters reports whether state has calls of deployment deploymentID
// waiting for a slot.
func lockWaiters(state worlds.LockKeyState, deploymentID string) bool {
	return slices.ContainsFunc(state.Entries, func(entry worlds.LockEntry) bool {
		return entry.Status != worlds.LockEntryHeld && entry.Wake.DeploymentID == deploymentID
	})
}

// lockTickAt returns when a tick of a key in state should run next: when
// the first lease runs out or the first unclaimed grant may move on, and
// within lockTickHeartbeat.
func lockTickAt(state worlds.LockKeyState, now time.Time) time.Time {
	at := now.Add(lockTickHeartbeat)
	for _, entry := range state.Entries {
		var due time.Time
		switch entry.Status {
		case worlds.LockEntryHeld:
			due = entry.LeaseExpiresAt
		case worlds.LockEntryGranted:
			due = grantMovesOnAt(entry)
		}
		if !due.IsZero() && due.Before(at) {
			at = due
		}
	}
	if at.Before(now) {
		at = now
	}
	return wholeMs(at)
}

// grantMovesOnAt returns the first instant worlds.LockGraceRanOut holds for
// a granted entry.
func grantMovesOnAt(entry worlds.LockEntry) time.Time {
	comesBy := entry.GrantedAt.Add(worlds.LockNearHeadBackstop)
	if !entry.RetryAt.IsZero() && entry.RetryAt.Before(comesBy) {
		comesBy = entry.RetryAt
	}
	at := comesBy.Add(worlds.LockRetrySlack)
	if graced := entry.GrantedAt.Add(worlds.LockGrantGrace); graced.After(at) {
		return graced
	}
	return at
}

// lockWake returns where to wake a run handed a slot.
func lockWake(run *runEntry) worlds.LockWake {
	return worlds.LockWake{DeploymentID: run.view.DeploymentID, WorkflowName: run.view.WorkflowName}
}

// lockTickID returns the tick serving key's queue for deployment
// deploymentID: a hash, so any key fits the tick ID's characters.
func lockTickID(lockKey, deploymentID string) string {
	sum := sha256.Sum256([]byte(lockKey + "\x00" + deploymentID))
	return "lk:" + base64.RawURLEncoding.EncodeToString(sum[:])
}

// setData sets event's type and its data, encoded as JSON.
func setData(event *worlds.EventsCreateRequest, eventType worlds.EventType, data any) error {
	encoded, err := json.Marshal(data)
	if err != nil {
		return err
	}
	event.EventType, event.Data = eventType, encoded
	return nil
}

// versionCondition is the condition of a write of an item read at version,
// 0 for an item that did not exist.
func versionCondition(version int64) (string, map[string]ddb.AttributeValue) {
	if version == 0 {
		return "attribute_not_exists(pk)", nil
	}
	return "version = :version", map[string]ddb.AttributeValue{":version": avn(version)}
}

const lockCallPrefix = "LOCKCALL#"

func rateItemKey(rateKey string) map[string]ddb.AttributeValue { return key("RATE#"+rateKey, "META") }

func lockItemKey(lockKey string) map[string]ddb.AttributeValue { return key("LOCK#"+lockKey, "META") }

func lockTickKey(id string) map[string]ddb.AttributeValue { return key("LOCKTICK#"+id, "META") }

func lockCallKey(runID worlds.RunID, correlationID string) map[string]ddb.AttributeValue {
	return key(runPartitionKey(string(runID)), lockCallPrefix+correlationID)
}

func lockCallItem(entry *lockCallEntry) (map[string]ddb.AttributeValue, error) {
	item := merge(lockCallKey(entry.runID, entry.correlationID), map[string]ddb.AttributeValue{
		"key":         avs(entry.call.Key),
		"concurrency": avn(int64(entry.call.Concurrency)),
		"leaseTtlMs":  avn(entry.call.LeaseTTL.Milliseconds()),
	})
	if entry.lockTicks {
		item["lockTicks"] = avbool(true)
	}
	if entry.closed != nil {
		closed, err := json.Marshal(entry.closed)
		if err != nil {
			return nil, err
		}
		item["closed"] = avs(string(closed))
	}
	return item, nil
}

func lockCallFromItem(item map[string]ddb.AttributeValue) *lockCallEntry {
	entry := &lockCallEntry{
		runID:         worlds.RunID(strings.TrimPrefix(read(item, "pk"), "RUN#")),
		correlationID: strings.TrimPrefix(read(item, "sk"), lockCallPrefix),
		found:         true,
		stored:        true,
		call:          worlds.LockCall{Key: read(item, "key"), Concurrency: uint64(readInt(item, "concurrency")), LeaseTTL: time.Duration(readInt(item, "leaseTtlMs")) * time.Millisecond},
		lockTicks:     readBool(item, "lockTicks"),
		seenClosed:    read(item, "closed"),
	}
	if entry.seenClosed != "" {
		var closed worlds.LockClosedCall
		if json.Unmarshal([]byte(entry.seenClosed), &closed) == nil {
			entry.closed = &closed
		}
	}
	return entry
}

// ceilMs returns t rounded up to the whole millisecond.
func ceilMs(t time.Time) time.Time {
	whole := wholeMs(t)
	if whole.Before(t) {
		whole = whole.Add(time.Millisecond)
	}
	return whole
}

// wholeMs returns t rounded down to the whole millisecond, in UTC.
func wholeMs(t time.Time) time.Time {
	return time.UnixMilli(t.UnixMilli()).UTC()
}

// ceilDuration returns d rounded up to a multiple of unit.
func ceilDuration(d, unit time.Duration) time.Duration {
	if rounded := d.Truncate(unit); rounded < d {
		return rounded + unit
	}
	return d.Truncate(unit)
}
