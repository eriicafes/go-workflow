package workflow

import (
	"errors"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

var (
	// ErrNoClient reports that the context has no client.
	ErrNoClient = errors.New("workflow: context has no client")
	// ErrNoWorkflow reports that an operation requires workflow context.
	ErrNoWorkflow = errors.New("workflow: context has no active workflow")
	// ErrNilResult reports a nil result where an operation's result was expected.
	ErrNilResult = errors.New("workflow: nil result")
	// ErrNotInStep reports that an operation cannot be called in workflow context.
	ErrNotInStep = errors.New("workflow: must be called inside a step")
	// ErrRunCancelled is matched by the *RunCancelledError returned when
	// awaiting a run that was cancelled.
	ErrRunCancelled = worlds.ErrRunCancelled
	// ErrInvalidStartOptions is returned by Start for StartOptions it cannot
	// use, such as a ReplayedFromRunID that is not a run ID.
	ErrInvalidStartOptions = errors.New("workflow: invalid start options")
	// ErrStartHookOptions matches the error of a hook that opens its run's
	// start hook with HookOption.Metadata, MinRetention or Force, which only
	// StartOptions.Hook can set.
	ErrStartHookOptions = worlds.ErrStartHookOptions
	// ErrResumeNotQueued reports that a hook payload was recorded but its run was not queued.
	ErrResumeNotQueued = worlds.ErrResumeNotQueued
	// ErrRunNotFinished reports that a run is still waiting or running.
	ErrRunNotFinished = errors.New("workflow: run has not finished")
	// ErrHookNotActive reports that a hook can no longer receive payloads.
	ErrHookNotActive = worlds.ErrHookNotActive
	// ErrHookNotRegistered reports that a hook does not belong to the current
	// workflow execution.
	ErrHookNotRegistered = errors.New("workflow: hook is not registered")
)

type (
	// Error represents a recorded failure. It keeps the type, message, and exported
	// fields of each error in the original chain, so errors.Is matches sentinel
	// errors and errors.As decodes error types after replay.
	Error = worlds.Error
	// StartError is returned by Start with StartOptions.Hook when it could
	// not confirm whether the World admitted the run or queued its first
	// delivery. Starting again with the same hook token is safe.
	StartError = worlds.StartError
	// RunExpiredError is returned when awaiting a run whose data was deleted,
	// such as a run started with RetainNone.
	RunExpiredError = worlds.RunExpiredError
	// HookNotFoundError reports that no active hook owns the requested
	// token.
	HookNotFoundError = worlds.HookNotFoundError
	// HookConflictError is returned when claiming a hook whose token another
	// active hook already has. Hook.GetConflict reports the run that owns it.
	HookConflictError = worlds.HookConflictError
	// HookForceClaimedError reports that another hook took over this hook's
	// token.
	HookForceClaimedError = worlds.HookForceClaimedError
	// StreamExpiredError is returned when reading a stream whose data the
	// World deleted.
	StreamExpiredError = worlds.StreamExpiredError
	// SerializationError is the error of a step whose arguments or return
	// value could not be encoded. It is fatal.
	SerializationError = worlds.SerializationError
	// RunFailedError is returned when awaiting a run that failed, with the
	// run's error as its cause. It is fatal.
	RunFailedError = worlds.RunFailedError
	// RunCancelledError is returned when awaiting a run that was cancelled.
	// It matches ErrRunCancelled, and is fatal.
	RunCancelledError = worlds.RunCancelledError
	// EncryptionKeyLookupError reports that a run's encryption key could
	// not be resolved for good. It is fatal.
	EncryptionKeyLookupError = worlds.EncryptionKeyLookupError
	// RateLimitMaxWaitError is returned by a CreateRateLimit call whose
	// slot would come after its MaxWait.
	RateLimitMaxWaitError = worlds.RateLimitMaxWaitError
	// LockWaitlistFullError is returned by a CreateLock call on a key that
	// has too many calls waiting already.
	LockWaitlistFullError = worlds.LockWaitlistFullError
	// LockConcurrencyTooHighError is returned by a CreateLock call that
	// asks for more concurrency than the World accepts.
	LockConcurrencyTooHighError = worlds.LockConcurrencyTooHighError
	// LockFailedError is returned by a CreateLock call that ended before it
	// held a slot for another reason.
	LockFailedError = worlds.LockFailedError
	// LockLostError is returned by a step, sleep, hook, lock or rate limit
	// call made while the run holds a lock slot whose lease has run out.
	LockLostError = worlds.LockLostError
)

// IsFatal reports whether err fails a step without retrying: whether its
// chain holds an error made by FatalError or another fatal error, such as a
// *RunFailedError.
func IsFatal(err error) bool { return worlds.IsFatal(err) }

// FatalError wraps cause so that a step returning it fails without retrying.
// It returns nil when cause is nil.
func FatalError(cause error) error {
	if cause == nil {
		return nil
	}
	return worlds.FatalError{Cause: cause}
}

// RetryableError wraps cause so that a step returning it is retried no sooner
// than after, while StepOptions.MaxRetries allows another retry. It returns
// nil when cause is nil.
func RetryableError(cause error, after time.Duration) error {
	if cause == nil {
		return nil
	}
	return worlds.RetryableError{Cause: cause, After: after}
}
