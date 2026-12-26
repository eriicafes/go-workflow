package runtime

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// MaxRateLimitWait is the longest a rate limit call waits for its slot.
const MaxRateLimitWait = 30 * 24 * time.Hour

type (
	// DurableRateLimitOptions holds the arguments to DurableRateLimit.
	DurableRateLimitOptions struct {
		Execution *Execution
		Key       string
		Limit     uint64
		Period    time.Duration
		// MaxWait is the longest the call waits, at most and by default
		// MaxRateLimitWait.
		MaxWait time.Duration
		// Burst is how many calls an idle key lets through at once, or
		// zero for none.
		Burst            uint64
		AllowReservedKey bool
	}

	// DurableRateLimitResult is the rate limit call DurableRateLimit
	// declared.
	DurableRateLimitResult struct {
		RateID string
		Err    error
	}

	// DurableLockOptions holds the arguments to DurableLock.
	DurableLockOptions struct {
		Execution        *Execution
		Key              string
		Concurrency      uint64
		Lease            time.Duration
		AllowReservedKey bool
	}

	// DurableLockResult is the lock call DurableLock declared.
	DurableLockResult struct {
		LockID string
		Err    error
	}

	// HeldSlot is a lock slot workflow code holds.
	HeldSlot struct {
		LockID         string
		Key            string
		Concurrency    uint64
		FencingToken   uint64
		LeaseExpiresAt time.Time
	}

	// LockRelease is how a slot's release went.
	LockRelease struct {
		// Released reports that the slot was still held.
		Released bool
		// LeaseExpired reports that its lease had run out, so the slot had
		// gone to the next call.
		LeaseExpired bool
	}
)

// DurableRateLimit declares the next rate limit call. Its RateID settles
// once the World decided it, and RateOutcome then returns how it went.
func DurableRateLimit(options DurableRateLimitOptions) DurableRateLimitResult {
	execution := options.Execution
	if err := execution.LeaseLost(); err != nil {
		return DurableRateLimitResult{Err: err}
	}
	maxWait := options.MaxWait
	if maxWait <= 0 || maxWait > MaxRateLimitWait {
		maxWait = MaxRateLimitWait
	}
	command := &protocol.CommandRateLimit{
		Key:              options.Key,
		Limit:            options.Limit,
		PeriodMs:         uint64(options.Period.Milliseconds()),
		ExpiresAt:        timestampOf(execution.Now().Add(maxWait)),
		AllowReservedKey: options.AllowReservedKey,
	}
	if options.Burst > 0 {
		command.Burst = &options.Burst
	}
	reply := execution.command(protocol.Command{RateLimit: command})
	if reply.Rejected != nil {
		return DurableRateLimitResult{Err: errors.New(reply.Rejected.Message)}
	}
	if reply.RateScheduled == nil {
		panic(execution.exit(deliveryError{cause: fmt.Errorf("%w: native core scheduled no rate limit call", worlds.ErrInternal)}))
	}
	return DurableRateLimitResult{RateID: reply.RateScheduled.RateID}
}

// RateOutcome returns the result of a settled rate limit call on key: nil
// once its slot came, or a *worlds.RateLimitMaxWaitError.
func (e *Execution) RateOutcome(rateID, key string) error {
	acquireAt, failed := e.rateFailures[rateID]
	if !failed {
		return nil
	}
	err := &worlds.RateLimitMaxWaitError{Key: key}
	if acquireAt != nil {
		at := timeOf(*acquireAt)
		err.WouldAcquireAt = &at
	}
	return err
}

// DurableLock declares the next lock call. Its LockID settles once the call
// holds a slot or failed, and LockOutcome then returns how it went.
func DurableLock(options DurableLockOptions) DurableLockResult {
	execution := options.Execution
	if err := execution.LeaseLost(); err != nil {
		return DurableLockResult{Err: err}
	}
	reply := execution.command(protocol.Command{Lock: &protocol.CommandLock{
		Key:              options.Key,
		Concurrency:      options.Concurrency,
		LeaseTtlMs:       uint64(options.Lease.Milliseconds()),
		AllowReservedKey: options.AllowReservedKey,
	}})
	if reply.Rejected != nil {
		return DurableLockResult{Err: errors.New(reply.Rejected.Message)}
	}
	if reply.LockScheduled == nil {
		panic(execution.exit(deliveryError{cause: fmt.Errorf("%w: native core scheduled no lock call", worlds.ErrInternal)}))
	}
	return DurableLockResult{LockID: reply.LockScheduled.LockID}
}

// LockOutcome returns the result of a settled lock call on key with
// concurrency: the slot it holds, which the execution then counts as held,
// or the SDK's error for why it failed.
func (e *Execution) LockOutcome(lockID, key string, concurrency uint64) (HeldSlot, error) {
	jobs := e.locks[lockID]
	switch {
	case jobs != nil && jobs.acquired != nil:
		slot := HeldSlot{
			LockID:         lockID,
			Key:            key,
			Concurrency:    concurrency,
			FencingToken:   jobs.acquired.FencingToken,
			LeaseExpiresAt: timeOf(jobs.acquired.LeaseExpiresAt),
		}
		if !slices.ContainsFunc(e.held, func(held HeldSlot) bool { return held.LockID == lockID }) {
			e.held = append(e.held, slot)
		}
		return slot, nil
	case jobs != nil && jobs.failed != nil:
		return HeldSlot{}, lockFailed(key, concurrency, jobs.failed)
	}
	return HeldSlot{}, fmt.Errorf("%w: lock call %s has not settled", worlds.ErrInternal, lockID)
}

// ReleaseLock gives the slot of lockID back. The release settles under
// ReleaseID, and Released then returns how it went.
func (e *Execution) ReleaseLock(lockID string) {
	e.held = slices.DeleteFunc(e.held, func(held HeldSlot) bool { return held.LockID == lockID })
	e.command(protocol.Command{ReleaseLock: &protocol.CommandReleaseLock{LockID: lockID}})
}

// ReleaseID returns the ID a slot's release settles.
func ReleaseID(lockID string) string { return lockReleaseID(lockID) }

// Released returns how the settled release of lockID went.
func (e *Execution) Released(lockID string) LockRelease {
	jobs := e.locks[lockID]
	if jobs == nil || jobs.released == nil {
		return LockRelease{}
	}
	return LockRelease{Released: jobs.released.Released, LeaseExpired: jobs.released.LeaseExpired}
}

// LeaseLost returns a *worlds.LockLostError for the first slot workflow code
// holds whose lease has passed by the replay clock: nothing more may run
// under it.
func (e *Execution) LeaseLost() error {
	now := e.Now()
	for _, slot := range e.held {
		if !now.Before(slot.LeaseExpiresAt) {
			return &worlds.LockLostError{Key: slot.Key, FencingToken: slot.FencingToken, LeaseExpiresAt: slot.LeaseExpiresAt}
		}
	}
	return nil
}

// lockJobs are the jobs of one lock call.
type lockJobs struct {
	acquired *protocol.JobLockAcquired
	failed   *protocol.JobLockFailed
	released *protocol.JobLockReleased
}

// lockJobs returns the jobs of lockID, adding them.
func (e *Execution) lockJobs(lockID string) *lockJobs {
	jobs, ok := e.locks[lockID]
	if !ok {
		jobs = &lockJobs{}
		e.locks[lockID] = jobs
	}
	return jobs
}

// lockFailed returns the SDK's error for a lock call that failed, by the
// reason the World recorded.
func lockFailed(key string, concurrency uint64, failed *protocol.JobLockFailed) error {
	switch failed.Reason {
	case "waitlist_full":
		return &worlds.LockWaitlistFullError{Key: key}
	case "concurrency_too_high":
		err := &worlds.LockConcurrencyTooHighError{Key: key, Concurrency: int(concurrency)}
		if failed.MaxConcurrency != nil {
			err.MaxConcurrency = int(*failed.MaxConcurrency)
		}
		return err
	}
	return &worlds.LockFailedError{Key: key, Reason: failed.Reason}
}
