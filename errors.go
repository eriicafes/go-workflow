package workflow

import (
	"errors"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

var (
	// ErrNoClient reports that the context has no client.
	ErrNoClient = errors.New("workflow: context has no client")
	// ErrNoWorkflow is matched by the error of a call made outside the run
	// context it needs, such as Sleep outside workflow code. The error
	// names the call.
	ErrNoWorkflow = errors.New("workflow: context has no active workflow")
	// ErrNilResult reports an awaited nil Result.
	ErrNilResult = errors.New("workflow: awaited a nil Result")
	// ErrNotInStep is matched by the error of a call workflow code cannot
	// make, such as ResumeHook, which runs in a step or outside a run. The
	// error names the call.
	ErrNotInStep = errors.New("workflow: called in workflow code")
	// ErrRunCancelled is matched by the *RunCancelledError returned when
	// awaiting a run that was cancelled.
	ErrRunCancelled = worlds.ErrRunCancelled
	// ErrStartOptionsInvalid is returned by Start for StartOptions it cannot
	// use, such as a ReplayedFromRunID that is not a run ID.
	ErrStartOptionsInvalid = errors.New("workflow: invalid start options")
	// ErrStartHookOptions matches the error of a hook that opens its run's
	// start hook with HookOptions.Metadata, MinRetention or Force, which only
	// StartOptions.Hook can set.
	ErrStartHookOptions = worlds.ErrStartHookOptions
	// ErrResumeNotQueued reports that a hook payload was recorded but its run was not queued.
	ErrResumeNotQueued = worlds.ErrResumeNotQueued
	// ErrInternal is matched by the error of a failure of the runtime's own
	// invariants. It is a bug of go-workflow, never of workflow code.
	ErrInternal = worlds.ErrInternal
	// ErrHookNotActive reports that a hook can no longer receive payloads.
	ErrHookNotActive = worlds.ErrHookNotActive
	// ErrHookNotRegistered reports a hook used in a run other than the one
	// that created it.
	ErrHookNotRegistered = errors.New("workflow: hook belongs to another run")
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
	// RunNotFoundError reports that no run has the requested run ID. It
	// matches worlds.ErrRunNotFound.
	RunNotFoundError = worlds.RunNotFoundError
	// StepNotRegisteredError is the error a step fails with when the
	// deployment running it has no step of its name. It is fatal.
	StepNotRegisteredError = worlds.StepNotRegisteredError
	// MaxEventsExceededError is the error a run fails with when its event
	// log reaches the most events a run may hold.
	MaxEventsExceededError = worlds.MaxEventsExceededError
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
	// StreamWriteOutcomeUnknownError is returned by a stream writer that
	// can't tell whether its last write was stored.
	StreamWriteOutcomeUnknownError = worlds.StreamWriteOutcomeUnknownError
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

// Where a call can be made, as its context error names it.
const (
	inWorkflowCode = "can only be called in workflow code"
	inRun          = "can only be called in a run"
	inStep         = "can only be called in a step"
	notInWorkflow  = "can't be called in workflow code"
)

// contextError is the error of a call made where it can't be: it names the
// call and matches err, ErrNoWorkflow or ErrNotInStep.
type contextError struct {
	call  string
	where string
	err   error
}

func (e *contextError) Error() string { return "workflow: " + e.call + " " + e.where }
func (e *contextError) Unwrap() error { return e.err }

// noWorkflow returns the error of call made outside the context named by
// where, matching ErrNoWorkflow.
func noWorkflow(call, where string) error {
	return &contextError{call: call, where: where, err: ErrNoWorkflow}
}

// inWorkflow returns the error of call made in workflow code, matching
// ErrNotInStep.
func inWorkflow(call string) error {
	return &contextError{call: call, where: notInWorkflow, err: ErrNotInStep}
}
