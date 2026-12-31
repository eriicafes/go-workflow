package workflow

import (
	"context"
	"errors"
	"time"

	"github.com/eriicafes/go-workflow/internal/runtime"
)

// LockOptions holds the options of a CreateLock call.
type LockOptions struct {
	// Concurrency is how many calls on the key may hold a slot at once:
	// one, a mutex, by default. Use the same value wherever a key is used. A
	// World may refuse a call above its own maximum with a
	// *LockConcurrencyTooHighError.
	Concurrency int
	// Lease is how long the slot is held at most, from a minute to a day:
	// an hour by default. A slot whose lease runs out frees itself for the
	// next call, so a run that dies holding it can't block the key for
	// longer than this. A step already running then may finish, but
	// anything else the run starts while it holds the slot returns a
	// *LockLostError; releasing still works.
	Lease time.Duration
	// AllowReservedKey allows a key that starts with $. Do not set it in
	// application code: the $ namespace is reserved for the Workflow SDK's
	// libraries, which rely on owning those keys.
	AllowReservedKey bool
}

// LockSlot is a slot a CreateLock call holds. It belongs to its run: pass
// its FencingToken to steps, not the slot.
type LockSlot struct {
	// Key is the lock's key.
	Key string
	// Concurrency is how many calls the key lets hold a slot at once, as
	// this call asked.
	Concurrency int
	// FencingToken is unique per key and increases with each slot the key
	// hands out. Pass it to a resource that must never see two holders at
	// once, so it can refuse a stale holder: one whose lease ran out, or
	// whose run was cancelled while a step still ran.
	FencingToken uint64
	// LeaseExpiresAt is when the slot frees itself if it isn't released
	// first. From then on, the run can start nothing more under the slot.
	LeaseExpiresAt time.Time

	ctx      context.Context
	lockID   string
	released bool
}

// LockRelease is how a LockSlot.Release went.
type LockRelease struct {
	// Released reports that the slot was still held.
	Released bool
	// LeaseExpired reports that its lease had run out, so the slot had gone
	// to the next call.
	LeaseExpired bool
}

// CreateLock holds one of at most Concurrency slots on key, shared by every
// run of the project and environment, in workflow code. The result settles
// with the slot once it is held: a call that can't hold one at once waits
// its turn, first come first served, and the run suspends like Sleep. Give
// the slot back with Release, usually deferred. A slot the run never
// releases is freed when the run ends, or when its lease runs out.
//
// The result fails with a *LockWaitlistFullError when the key has too many
// calls waiting already, a *LockConcurrencyTooHighError when the call asks
// for more concurrency than the World accepts, and a *LockFailedError when
// it ended before it held a slot for another reason. Once the lease of a
// slot the run holds has run out, the run's next step, sleep, hook, lock or
// rate limit call returns a *LockLostError, while a step already running
// finishes.
//
// A call keeps its place in the queue even when the workflow stops waiting
// for it, and takes its slot when its turn comes. The run holds that slot like
// any other, read or not: release a slot that comes too late, or the run gets
// a *LockLostError once its lease runs out.
//
// Keys are from 1 character to 512 bytes; keys that start with $ are
// reserved. Keys are stored as they are in the run's events, so they should
// hold no personal data.
//
// Experimental: needs a World that keeps locks, and runs created at spec
// version 11 or later. Outside workflow context, the result fails with
// ErrNoWorkflow.
func CreateLock(ctx context.Context, key string, options ...LockOptions) *Result[*LockSlot] {
	execution, ok := workflowExecutionFromContext(ctx)
	if !ok {
		return &Result[*LockSlot]{err: noWorkflow("CreateLock", inWorkflowCode)}
	}
	var option LockOptions
	if len(options) > 0 {
		option = options[0]
	}
	if option.Concurrency == 0 {
		option.Concurrency = 1
	}
	if option.Lease == 0 {
		option.Lease = time.Hour
	}
	if option.Concurrency < 0 {
		return &Result[*LockSlot]{err: errors.New("workflow: lock concurrency must be at least 1")}
	}
	call := runtime.DurableLock(runtime.DurableLockOptions{
		Execution:        execution,
		Key:              key,
		Concurrency:      uint64(option.Concurrency),
		Lease:            option.Lease,
		AllowReservedKey: option.AllowReservedKey,
	})
	// Every read of the result returns the same slot, so it knows when it was
	// released.
	var slot *LockSlot
	return &Result[*LockSlot]{
		err:     call.Err,
		id:      call.LockID,
		settled: func() bool { return execution.Settled(call.LockID) },
		outcome: func() (*LockSlot, error) {
			if slot != nil {
				return slot, nil
			}
			held, err := execution.LockOutcome(call.LockID, key, uint64(option.Concurrency))
			if err != nil {
				return nil, err
			}
			slot = &LockSlot{
				Key:            held.Key,
				Concurrency:    int(held.Concurrency),
				FencingToken:   held.FencingToken,
				LeaseExpiresAt: held.LeaseExpiresAt,
				ctx:            ctx,
				lockID:         call.LockID,
			}
			return slot, nil
		},
	}
}

// Release gives the slot back, so the next call waiting gets it, and
// returns once the release is recorded. Calling it again returns the same
// result. It returns ctx's error when ctx is done first.
func (s *LockSlot) Release(ctx context.Context) (LockRelease, error) {
	execution, ok := workflowExecutionFromContext(s.ctx)
	if !ok {
		return LockRelease{}, noWorkflow("LockSlot.Release", inWorkflowCode)
	}
	if !s.released {
		s.released = true
		execution.ReleaseLock(s.lockID)
	}
	id := runtime.ReleaseID(s.lockID)
	release := &Result[LockRelease]{
		id:      id,
		settled: func() bool { return execution.Settled(id) },
		outcome: func() (LockRelease, error) {
			released := execution.Released(s.lockID)
			return LockRelease{Released: released.Released, LeaseExpired: released.LeaseExpired}, nil
		},
	}
	return release.Value(ctx)
}

// RateLimitOptions holds the options of a CreateRateLimit call.
type RateLimitOptions struct {
	// Key is what is limited. Every call with the same key shares its rate,
	// across every run of the project and environment. From 1 character to
	// 512 bytes; keys that start with $ are reserved. Keys are stored as
	// they are in the run's events, so they should hold no personal data.
	Key string
	// Limit is how many calls the key lets through per Period. Use the same
	// Limit, Period and Burst wherever a key is used.
	Limit int
	// Period is the period Limit applies to, at most a day.
	Period time.Duration
	// MaxWait is the longest the call waits for its slot, at most and by
	// default 30 days. When the key's next slot is later, the call fails
	// with a *RateLimitMaxWaitError at once and uses up none of the key's
	// capacity.
	MaxWait time.Duration
	// Burst is how many calls may go ahead at once on an idle key: one, no
	// burst, by default. The key then refills one call every Period/Limit,
	// like a token bucket of size Burst.
	Burst int
	// AllowReservedKey allows a key that starts with $. Do not set it in
	// application code: the $ namespace is reserved for the Workflow SDK's
	// libraries, which rely on owning those keys.
	AllowReservedKey bool
}

// CreateRateLimit waits for a slot under a rate limit shared by every run
// of the project and environment, in workflow code. Calls with the same key
// get slots at most Limit per Period. A call whose slot is now settles at
// once; otherwise the run sleeps until its slot, like Sleep. When the slot
// would be later than MaxWait, the result fails with a
// *RateLimitMaxWaitError instead, without using up a slot.
//
// Experimental: needs a World that keeps rate limits, and runs created at
// spec version 10 or later. Outside workflow context, the result fails with
// ErrNoWorkflow.
func CreateRateLimit(ctx context.Context, options RateLimitOptions) *Result[struct{}] {
	execution, ok := workflowExecutionFromContext(ctx)
	if !ok {
		return &Result[struct{}]{err: noWorkflow("CreateRateLimit", inWorkflowCode)}
	}
	call := runtime.DurableRateLimit(runtime.DurableRateLimitOptions{
		Execution:        execution,
		Key:              options.Key,
		Limit:            uint64(max(options.Limit, 0)),
		Period:           options.Period,
		MaxWait:          options.MaxWait,
		Burst:            uint64(max(options.Burst, 0)),
		AllowReservedKey: options.AllowReservedKey,
	})
	return &Result[struct{}]{
		err:     call.Err,
		id:      call.RateID,
		settled: func() bool { return execution.Settled(call.RateID) },
		outcome: func() (struct{}, error) {
			return struct{}{}, execution.RateOutcome(call.RateID, options.Key)
		},
	}
}
