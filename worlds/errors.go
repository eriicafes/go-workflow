package worlds

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/eriicafes/go-workflow/internal/sdkerror"
)

var (
	// ErrWorkflowNotRegistered reports that the run's workflow is not registered
	// with the Runtime.
	ErrWorkflowNotRegistered = errors.New("workflow: workflow is not registered")
	// ErrRunNotFound is returned when no run has the requested run ID. A
	// *RunNotFoundError, which names the run, matches it.
	ErrRunNotFound = errors.New("workflow: run not found")
	// ErrRunAlreadyExists is returned by EventsCreateRun when a run with the
	// requested run ID already exists.
	ErrRunAlreadyExists = errors.New("workflow: run already exists")
	// ErrRunCancelled reports that a run was cancelled.
	ErrRunCancelled = errors.New("workflow: run cancelled")
	// ErrResumeNotQueued reports that a hook payload was recorded but its run was not queued.
	ErrResumeNotQueued = errors.New("workflow: hook payload recorded but run not queued")
	// ErrStepNotFound is returned when a run has no step with the requested
	// step ID.
	ErrStepNotFound = errors.New("workflow: step not found")
	// ErrStepNotStartable reports that a step cannot be started in its current state.
	ErrStepNotStartable = errors.New("workflow: step is not startable")
	// ErrEventNotFound reports that the requested event does not exist.
	ErrEventNotFound = errors.New("workflow: event not found")
	// ErrHookNotActive reports that a hook can no longer receive payloads.
	ErrHookNotActive = errors.New("workflow: hook is not active")
	// ErrStartHookRejected is returned by EventsCreateRun for a start hook
	// candidate the World will never admit: one whose run ID is older than
	// StartHookCandidateMaxAge.
	ErrStartHookRejected = errors.New("workflow: start hook admission rejected")
	// ErrStartHookDisabled is returned for a start hook candidate by a
	// World whose start hook admission is switched off. Nothing is recorded
	// for the candidate, so a later copy can still be admitted.
	ErrStartHookDisabled = errors.New("workflow: start hook admission is switched off")
	// ErrMaxEventsExceeded is matched by the error a run fails with when its
	// event log reaches the most events a run may hold, a
	// *MaxEventsExceededError.
	ErrMaxEventsExceeded = errors.New("workflow: run exceeded the maximum events per run")
	// ErrStreamClosed reports a write to a closed stream.
	ErrStreamClosed = errors.New("workflow: stream is closed")
	// ErrEventInvalid is returned when an event, event ID, or event cursor is
	// malformed or names an unknown event type.
	ErrEventInvalid = errors.New("workflow: event is invalid")
	// ErrInternal is matched by the error of a failure of the runtime's own
	// invariants, such as an answer of the native core the runtime does not
	// expect. It is a bug of go-workflow or of the native core, never of
	// workflow code.
	ErrInternal = errors.New("workflow: internal error")
	// ErrInvalidArgument is returned for a query argument a World cannot
	// use, such as a malformed cursor or a filter its backend does not
	// support.
	ErrInvalidArgument = errors.New("workflow: invalid argument")
	// ErrEntityConflict reports an event that repeats one the run's log
	// already holds, such as a second step_created or wait_completed for
	// the same step or wait. What the event records is already in the log.
	// A transition from, or a creation on, a finished run is refused with it
	// too, and then also matches *RunExpiredError.
	ErrEntityConflict = errors.New("workflow: event conflicts with the run's log")
	// ErrWebhookRequestTooLarge is reported by WebhookHandler, with status 413,
	// when a webhook request body exceeds 128 KiB.
	ErrWebhookRequestTooLarge = errors.New("workflow: webhook request is too large")
	// ErrDeploymentUnavailable is returned by Queue when the deployment a
	// delivery is addressed to no longer exists or cannot receive deliveries.
	ErrDeploymentUnavailable = errors.New("workflow: deployment is unavailable")
	// ErrDeploymentMismatch is the error a run fails with when its deliveries
	// keep arriving at a deployment other than the one it is pinned to, or
	// when that deployment is unavailable.
	ErrDeploymentMismatch = errors.New("workflow: deployment mismatch")
	// ErrCorruptedEventLog is the error a run fails with when its replay keeps
	// diverging from its event log, usually because the workflow's code changed
	// while the run was in flight. The replay ends without returning an
	// error to the workflow, so its deferred compensations don't run, since
	// they would replay against the same log.
	ErrCorruptedEventLog = errors.New("workflow: corrupted event log")
	// ErrStartHookOptions matches the error of a hook that opens its run's
	// start hook with Metadata, MinRetention or Force, which only the start
	// can set. The error carries the Workflow SDK's message.
	ErrStartHookOptions = errors.New("workflow: a hook opening the run's start hook takes no Metadata, MinRetention or Force")
	// ErrAttributeInvalid is returned for run attributes outside the limits
	// CheckAttributes enforces.
	ErrAttributeInvalid = errors.New("workflow: invalid run attribute")
	// ErrDeleteDataInvalid is returned by RunsDeleteDataMany for a request
	// without one to MaxDeleteDataRunIDs unique run IDs.
	ErrDeleteDataInvalid = errors.New("workflow: invalid delete data request")
	// ErrUsageUnavailable is returned for a run's usage by a World that
	// cannot count it.
	ErrUsageUnavailable = errors.New("workflow: run usage is unavailable")
	// ErrUsageReadFailed wraps a failure to count a run's usage that may
	// not happen again.
	ErrUsageReadFailed = errors.New("workflow: run usage could not be read")
	// ErrWaitCompletionOutOfBand is returned for a wait_completed written out
	// of band to a run of spec version SpecVersion or later, whose waits only
	// its orchestrator completes. Waking the run asks the orchestrator to
	// complete the wait instead.
	ErrWaitCompletionOutOfBand = errors.New("workflow: wait_completed is written only by the run's orchestrator")
	// ErrQueueDelayUnsupported is returned for a message due further ahead
	// than the World's queue reaches. The runtime fails the run that queued
	// it, since no retry brings the message closer.
	ErrQueueDelayUnsupported = errors.New("workflow: the World's queue does not reach a message due that far ahead")
	// ErrWorldContract matches the error of an answer a World's backend gave
	// that its client can't read. The runtime fails the run on one, as the
	// Workflow SDK does, since the call was answered.
	ErrWorldContract = errors.New("workflow: the World's answer is not readable")
)

func init() {
	// Failures the Workflow SDK has a class for are recorded under its name.
	sdkerror.RegisterSentinel("CorruptedEventLogError", ErrCorruptedEventLog)
	sdkerror.RegisterSentinel("WorkflowNotRegisteredError", ErrWorkflowNotRegistered)
	sdkerror.RegisterSentinel("WorkflowDeploymentMismatchError", ErrDeploymentMismatch)
	sdkerror.RegisterSentinel("WorkflowRunNotFoundError", ErrRunNotFound)
	sdkerror.RegisterSentinel("WorkflowRunCancelledError", ErrRunCancelled)
	sdkerror.RegisterSentinel("EntityConflictError", ErrEntityConflict)
	sdkerror.RegisterSentinel("MaxEventsExceededError", ErrMaxEventsExceeded)
	sdkerror.Register("FatalError",
		func(FatalError) []sdkerror.Field { return nil },
		func(e *FatalError, recorded *sdkerror.Error) {
			if e.Cause == nil {
				e.Cause = recorded.Unwrap()
			}
		})
	sdkerror.Register("RetryableError",
		func(e RetryableError) []sdkerror.Field {
			// retryAfter is milliseconds since the epoch.
			return []sdkerror.Field{sdkerror.NewField("retryAfter", time.Now().Add(e.After).UnixMilli())}
		},
		func(e *RetryableError, recorded *sdkerror.Error) {
			if e.Cause == nil {
				e.Cause = recorded.Unwrap()
			}
			var ms float64
			if recorded.Decode("retryAfter", &ms) {
				e.After = max(time.Until(time.UnixMilli(int64(ms))), 0)
			}
		})
	sdkerror.RegisterNamed("WorkflowRunNotFoundError",
		func(e *RunNotFoundError) []sdkerror.Field {
			return []sdkerror.Field{sdkerror.NewField("runId", e.RunID)}
		},
		func(e **RunNotFoundError, recorded *sdkerror.Error) {
			notFound := &RunNotFoundError{}
			recorded.Decode("runId", &notFound.RunID)
			*e = notFound
		})
	sdkerror.RegisterNamed("StepNotRegisteredError",
		func(e *StepNotRegisteredError) []sdkerror.Field {
			return []sdkerror.Field{sdkerror.NewField("stepName", e.StepName)}
		},
		func(e **StepNotRegisteredError, recorded *sdkerror.Error) {
			notRegistered := &StepNotRegisteredError{}
			recorded.Decode("stepName", &notRegistered.StepName)
			*e = notRegistered
		})
	sdkerror.RegisterNamed("MaxEventsExceededError",
		func(e *MaxEventsExceededError) []sdkerror.Field {
			return []sdkerror.Field{
				sdkerror.NewField("eventCount", e.EventCount),
				sdkerror.NewField("limit", e.Limit),
				sdkerror.NewField("eventCountIsLowerBound", e.EventCountIsLowerBound),
			}
		},
		func(e **MaxEventsExceededError, recorded *sdkerror.Error) {
			exceeded := &MaxEventsExceededError{}
			recorded.Decode("eventCount", &exceeded.EventCount)
			recorded.Decode("limit", &exceeded.Limit)
			recorded.Decode("eventCountIsLowerBound", &exceeded.EventCountIsLowerBound)
			*e = exceeded
		})
	sdkerror.Register("HookConflictError",
		func(e *HookConflictError) []sdkerror.Field {
			fields := []sdkerror.Field{sdkerror.NewField("token", e.Token)}
			if e.RunID != "" {
				fields = append(fields, sdkerror.NewField("conflictingRunId", e.RunID))
			}
			if e.Start {
				fields = append(fields, sdkerror.NewField("kind", "start"))
			}
			return fields
		},
		func(e **HookConflictError, recorded *sdkerror.Error) {
			conflict := &HookConflictError{}
			recorded.Decode("token", &conflict.Token)
			recorded.Decode("conflictingRunId", &conflict.RunID)
			var kind string
			conflict.Start = recorded.Decode("kind", &kind) && kind == "start"
			*e = conflict
		})
	sdkerror.Register("HookForceClaimedError",
		func(e *HookForceClaimedError) []sdkerror.Field {
			fields := []sdkerror.Field{sdkerror.NewField("token", e.Token), sdkerror.NewField("claimedByRunId", e.RunID)}
			if e.HookID != "" {
				fields = append(fields, sdkerror.NewField("claimedByHookId", e.HookID))
			}
			return fields
		},
		func(e **HookForceClaimedError, recorded *sdkerror.Error) {
			claimed := &HookForceClaimedError{}
			recorded.Decode("token", &claimed.Token)
			recorded.Decode("claimedByRunId", &claimed.RunID)
			recorded.Decode("claimedByHookId", &claimed.HookID)
			*e = claimed
		})
	// Hook conflicts and steps that are not registered are recorded with
	// the Workflow SDK's message, which ends with the link to its docs.
	sdkerror.RegisterMessage(func(e *HookConflictError) string {
		if e.Start {
			return sdkMessage("No run was created: workflow run \""+string(e.RunID)+"\" already owns this hook token", "hook-conflict")
		}
		message := "Hook token \"" + e.Token + "\" is already in use by another workflow"
		if e.RunID != "" {
			message += " (run \"" + string(e.RunID) + "\")"
		}
		return sdkMessage(message, "hook-conflict")
	})
	sdkerror.RegisterMessage(func(e *HookForceClaimedError) string {
		return sdkMessage("Hook token \""+e.Token+"\" was force-claimed by another workflow (run \""+string(e.RunID)+"\")", "hook-force-claimed")
	})
	sdkerror.RegisterMessage(func(e *StepNotRegisteredError) string {
		return sdkMessage(fmt.Sprintf("Step \"%s\" is not registered in the current deployment. This usually indicates a build or bundling issue that caused the step to not be included in the deployment.", e.StepName), "step-not-registered")
	})
	sdkerror.Register("RateLimitMaxWaitError",
		func(e *RateLimitMaxWaitError) []sdkerror.Field {
			fields := []sdkerror.Field{sdkerror.NewField("key", e.Key)}
			if e.WouldAcquireAt != nil {
				fields = append(fields, sdkerror.NewField("wouldAcquireAt", e.WouldAcquireAt))
			}
			return fields
		},
		func(e **RateLimitMaxWaitError, recorded *sdkerror.Error) {
			failed := &RateLimitMaxWaitError{}
			recorded.Decode("key", &failed.Key)
			var at time.Time
			if recorded.Decode("wouldAcquireAt", &at) {
				failed.WouldAcquireAt = &at
			}
			*e = failed
		})
	sdkerror.Register("LockWaitlistFullError",
		func(e *LockWaitlistFullError) []sdkerror.Field {
			return []sdkerror.Field{sdkerror.NewField("key", e.Key)}
		},
		func(e **LockWaitlistFullError, recorded *sdkerror.Error) {
			failed := &LockWaitlistFullError{}
			recorded.Decode("key", &failed.Key)
			*e = failed
		})
	sdkerror.Register("LockConcurrencyTooHighError",
		func(e *LockConcurrencyTooHighError) []sdkerror.Field {
			fields := []sdkerror.Field{sdkerror.NewField("key", e.Key), sdkerror.NewField("concurrency", e.Concurrency)}
			if e.MaxConcurrency > 0 {
				fields = append(fields, sdkerror.NewField("maxConcurrency", e.MaxConcurrency))
			}
			return fields
		},
		func(e **LockConcurrencyTooHighError, recorded *sdkerror.Error) {
			failed := &LockConcurrencyTooHighError{}
			recorded.Decode("key", &failed.Key)
			recorded.Decode("concurrency", &failed.Concurrency)
			recorded.Decode("maxConcurrency", &failed.MaxConcurrency)
			*e = failed
		})
	sdkerror.Register("LockFailedError",
		func(e *LockFailedError) []sdkerror.Field {
			return []sdkerror.Field{sdkerror.NewField("key", e.Key), sdkerror.NewField("reason", e.Reason)}
		},
		func(e **LockFailedError, recorded *sdkerror.Error) {
			failed := &LockFailedError{}
			recorded.Decode("key", &failed.Key)
			recorded.Decode("reason", &failed.Reason)
			*e = failed
		})
	sdkerror.Register("LockLostError",
		func(e *LockLostError) []sdkerror.Field {
			return []sdkerror.Field{sdkerror.NewField("key", e.Key), sdkerror.NewField("fencingToken", e.FencingToken), sdkerror.NewField("leaseExpiresAt", e.LeaseExpiresAt)}
		},
		func(e **LockLostError, recorded *sdkerror.Error) {
			lost := &LockLostError{}
			recorded.Decode("key", &lost.Key)
			recorded.Decode("fencingToken", &lost.FencingToken)
			recorded.Decode("leaseExpiresAt", &lost.LeaseExpiresAt)
			*e = lost
		})
	sdkerror.RegisterNamed("WorkflowStartError",
		func(e *StartError) []sdkerror.Field {
			return []sdkerror.Field{sdkerror.NewField("runId", e.RunID), sdkerror.NewField("stage", e.Stage)}
		},
		func(e **StartError, recorded *sdkerror.Error) {
			failed := &StartError{Cause: recorded.Unwrap()}
			recorded.Decode("runId", &failed.RunID)
			recorded.Decode("stage", &failed.Stage)
			*e = failed
		})
	sdkerror.RegisterNamed("SerializationError",
		func(*SerializationError) []sdkerror.Field { return nil },
		func(e **SerializationError, recorded *sdkerror.Error) {
			failed := &SerializationError{Message: recorded.Message, Cause: recorded.Unwrap()}
			if failed.Cause != nil {
				failed.Message = strings.TrimSuffix(failed.Message, ": "+failed.Cause.Error())
			}
			*e = failed
		})
	sdkerror.RegisterNamed("WorkflowRunFailedError",
		func(e *RunFailedError) []sdkerror.Field {
			fields := []sdkerror.Field{sdkerror.NewField("runId", e.RunID)}
			if e.ErrorCode != "" {
				fields = append(fields, sdkerror.NewField("errorCode", e.ErrorCode))
			}
			return fields
		},
		func(e **RunFailedError, recorded *sdkerror.Error) {
			failed := &RunFailedError{Cause: recorded.Unwrap()}
			recorded.Decode("runId", &failed.RunID)
			recorded.Decode("errorCode", &failed.ErrorCode)
			*e = failed
		})
	sdkerror.RegisterNamed("WorkflowRunCancelledError",
		func(e *RunCancelledError) []sdkerror.Field {
			return []sdkerror.Field{sdkerror.NewField("runId", e.RunID)}
		},
		func(e **RunCancelledError, recorded *sdkerror.Error) {
			cancelled := &RunCancelledError{}
			recorded.Decode("runId", &cancelled.RunID)
			*e = cancelled
		})
	sdkerror.RegisterNamed("EncryptionKeyLookupError",
		func(e *EncryptionKeyLookupError) []sdkerror.Field {
			return []sdkerror.Field{sdkerror.NewField("runId", e.RunID)}
		},
		func(e **EncryptionKeyLookupError, recorded *sdkerror.Error) {
			lookup := &EncryptionKeyLookupError{Cause: recorded.Unwrap()}
			recorded.Decode("runId", &lookup.RunID)
			*e = lookup
		})
	sdkerror.RegisterNamed("HookNotFoundError",
		func(e *HookNotFoundError) []sdkerror.Field {
			return []sdkerror.Field{sdkerror.NewField("token", e.Token)}
		},
		func(e **HookNotFoundError, recorded *sdkerror.Error) {
			notFound := &HookNotFoundError{}
			recorded.Decode("token", &notFound.Token)
			*e = notFound
		})
	// These are recorded as Errors named after their class, with their
	// fields kept for Go to read back. expiredAt is a Date, which
	// a recorded field, as JSON, cannot hold, so it is not kept.
	sdkerror.RegisterNamed("RunExpiredError",
		func(e *RunExpiredError) []sdkerror.Field {
			var fields []sdkerror.Field
			if e.RunID != "" {
				fields = append(fields, sdkerror.NewField("runId", e.RunID))
			}
			if e.RunStatus != "" {
				fields = append(fields, sdkerror.NewField("runStatus", e.RunStatus))
			}
			return fields
		},
		func(e **RunExpiredError, recorded *sdkerror.Error) {
			expired := &RunExpiredError{}
			recorded.Decode("runId", &expired.RunID)
			recorded.Decode("runStatus", &expired.RunStatus)
			*e = expired
		})
	sdkerror.RegisterNamed("StreamWriteOutcomeUnknownError",
		func(*StreamWriteOutcomeUnknownError) []sdkerror.Field { return nil },
		func(e **StreamWriteOutcomeUnknownError, recorded *sdkerror.Error) {
			*e = &StreamWriteOutcomeUnknownError{Cause: recorded.Unwrap()}
		})
	sdkerror.RegisterMessage(func(e *StreamWriteOutcomeUnknownError) string {
		if e.Resends == 0 {
			return fmt.Sprintf("Stream write outcome unknown (%s); the backend has not confirmed it can deduplicate a resend, so the write was not resent", causeMessage(e.Reason))
		}
		return fmt.Sprintf("Stream write outcome unknown (%s); %d resend(s) did not settle it: %s", causeMessage(e.Reason), e.Resends, causeMessage(e.Cause))
	})
	sdkerror.RegisterNamed("StreamExpiredError",
		func(e *StreamExpiredError) []sdkerror.Field {
			return []sdkerror.Field{sdkerror.NewField("runId", e.RunID), sdkerror.NewField("streamId", e.StreamID)}
		},
		func(e **StreamExpiredError, recorded *sdkerror.Error) {
			expired := &StreamExpiredError{}
			recorded.Decode("runId", &expired.RunID)
			recorded.Decode("streamId", &expired.StreamID)
			*e = expired
		})
}

// Error is the error a failed step or run returns after it is recorded and
// read back: the chain of errors the original error wrapped, with the
// original error's message. errors.Is matches an error in the chain by type
// and message, and errors.As decodes an error of the target's type.
type Error = sdkerror.Error

// NewError returns an Error that records err and its chain. An Error in the
// chain contributes the chain it recorded. It returns nil when err is nil.
func NewError(err error) *Error { return sdkerror.New(err) }

// FatalError marks an intentional failure that must not be retried. It is
// recorded as FatalError.
type FatalError struct{ Cause error }

func (e FatalError) Error() string { return causeMessage(e.Cause) }
func (e FatalError) Unwrap() error { return e.Cause }
func (e FatalError) Fatal() bool   { return true }

// IsFatal reports whether err must not be retried: whether its chain holds
// a FatalError, or an error whose Fatal method returns true. Read back from
// a record, as the SDK revives errors, only a FatalError is still fatal.
func IsFatal(err error) bool {
	if err == nil {
		return false
	}
	if fatal, ok := err.(interface{ Fatal() bool }); ok && fatal.Fatal() {
		return true
	}
	switch wrapped := err.(type) {
	case interface{ Unwrap() error }:
		return IsFatal(wrapped.Unwrap())
	case interface{ Unwrap() []error }:
		return slices.ContainsFunc(wrapped.Unwrap(), IsFatal)
	}
	return false
}

// RetryableError requests a delay before the next attempt, while retries
// remain. It is recorded as RetryableError, with when the retry is due as
// retryAfter.
type RetryableError struct {
	Cause error
	After time.Duration
}

func (e RetryableError) Error() string { return causeMessage(e.Cause) }
func (e RetryableError) Unwrap() error { return e.Cause }

// causeMessage returns cause's message, or an empty one without a cause.
func causeMessage(cause error) string {
	if cause == nil {
		return ""
	}
	return cause.Error()
}

// SerializationError reports a value that could not be encoded as a
// payload, such as a step's arguments or return value. Encoding it again
// fails the same way, so it is fatal. It is recorded as an Error named
// SerializationError.
type SerializationError struct {
	// Message names what did not encode, such as "Failed to serialize step
	// arguments".
	Message string
	// Cause is the encoding failure.
	Cause error `json:"-" cbor:"-"`
}

func (e *SerializationError) Error() string {
	if e.Cause == nil {
		return e.Message
	}
	return e.Message + ": " + e.Cause.Error()
}

func (e *SerializationError) Unwrap() error { return e.Cause }
func (e *SerializationError) Fatal() bool   { return true }

// RunFailedError is the error of awaiting a run that failed. A run's
// terminal state never changes, so it is fatal: a step awaiting the run
// fails without retrying. It is recorded as an Error named
// WorkflowRunFailedError.
type RunFailedError struct {
	RunID RunID
	// ErrorCode is the category of the run's error, from its run_failed
	// event, such as USER_ERROR.
	ErrorCode string
	// Cause is the error the run failed with.
	Cause error `json:"-" cbor:"-"`
}

func (e *RunFailedError) Error() string {
	return fmt.Sprintf("workflow: run %s failed: %s", e.RunID, causeMessage(e.Cause))
}

func (e *RunFailedError) Unwrap() error { return e.Cause }
func (e *RunFailedError) Fatal() bool   { return true }

// RunCancelledError is the error of awaiting a run that was cancelled. It
// matches ErrRunCancelled. A run's terminal state never changes, so it is
// fatal: a step awaiting the run fails without retrying. It is recorded as
// an Error named WorkflowRunCancelledError.
type RunCancelledError struct {
	RunID RunID
}

func (e *RunCancelledError) Error() string {
	return fmt.Sprintf("workflow: run %s cancelled", e.RunID)
}

func (e *RunCancelledError) Is(target error) bool { return target == ErrRunCancelled }
func (e *RunCancelledError) Fatal() bool          { return true }

// EncryptionKeyLookupError reports that the encryption key of run RunID
// could not be resolved for good, such as for a run that does not exist. It
// is fatal. It is recorded as an Error named EncryptionKeyLookupError.
type EncryptionKeyLookupError struct {
	RunID RunID
	Cause error `json:"-" cbor:"-"`
}

func (e *EncryptionKeyLookupError) Error() string {
	return fmt.Sprintf("workflow: encryption key lookup of run %s failed: %s", e.RunID, causeMessage(e.Cause))
}

func (e *EncryptionKeyLookupError) Unwrap() error { return e.Cause }
func (e *EncryptionKeyLookupError) Fatal() bool   { return true }

// Stages of a start whose outcome a *StartError could not confirm.
const (
	StartStageQueue     = "queue"
	StartStageAdmission = "admission"
)

// StartError reports a start with a start hook whose outcome could not be
// confirmed: whether the World admitted the candidate run RunID, or whether
// its first delivery was queued. The run may exist and run. Starting again
// with the same hook token is safe while the token is held. It is recorded
// as WorkflowStartError.
type StartError struct {
	RunID RunID
	// Stage is the step whose outcome is not known, StartStageQueue or
	// StartStageAdmission.
	Stage string
	// Cause is the failure that left the outcome unknown.
	Cause error `json:"-" cbor:"-"`
}

func (e *StartError) Error() string {
	outcome := "admitted"
	if e.Stage == StartStageQueue {
		outcome = "queued"
	}
	return fmt.Sprintf("workflow: could not confirm whether run %s was %s: %s. Retrying with the same hook token is safe while the token is held", e.RunID, outcome, causeMessage(e.Cause))
}

func (e *StartError) Unwrap() error { return e.Cause }

// RunNotFoundError reports that no run has the ID RunID. It matches
// ErrRunNotFound, and is recorded as an Error named
// WorkflowRunNotFoundError.
type RunNotFoundError struct {
	RunID RunID
}

func (e *RunNotFoundError) Error() string {
	return fmt.Sprintf("workflow: run %s not found", e.RunID)
}

func (e *RunNotFoundError) Is(target error) bool { return target == ErrRunNotFound }

// StepNotRegisteredError is the error a step fails with when the
// deployment running it has no step named StepName. It is fatal, and is
// recorded as an Error named StepNotRegisteredError with the Workflow SDK's
// message.
type StepNotRegisteredError struct {
	StepName string
}

func (e *StepNotRegisteredError) Error() string {
	return fmt.Sprintf("workflow: step %q is not registered", e.StepName)
}

func (e *StepNotRegisteredError) Fatal() bool { return true }

// MaxEventsExceededError is the error a run fails with when its event log
// reaches Limit, the most events a run may hold. It matches
// ErrMaxEventsExceeded, and is recorded as an Error named
// MaxEventsExceededError.
type MaxEventsExceededError struct {
	// EventCount is the events counted in the run's log.
	EventCount int
	// Limit is the most events the run may hold.
	Limit int
	// EventCountIsLowerBound reports that counting stopped at Limit, so
	// the log holds at least EventCount events.
	EventCountIsLowerBound bool
}

func (e *MaxEventsExceededError) Error() string {
	return fmt.Sprintf("workflow: run exceeded the maximum of %d events", e.Limit)
}

func (e *MaxEventsExceededError) Is(target error) bool { return target == ErrMaxEventsExceeded }

// HookConflictError reports that another active hook holds a hook's token
// and the claim is not forced. It is recorded as HookConflictError.
type HookConflictError struct {
	// Token is the hook token another run holds. Empty when the World did
	// not name it.
	Token string
	// RunID is the run that holds the token.
	RunID RunID
	// Start reports that the hook is a run's start hook, which is recorded
	// as kind "start".
	Start bool
}

func (e *HookConflictError) Error() string {
	token := "hook token"
	if e.Token != "" {
		token = fmt.Sprintf("hook token %q", e.Token)
	}
	switch {
	case e.Start && e.RunID != "":
		return fmt.Sprintf("workflow: run %s already owns %s", e.RunID, token)
	case e.RunID != "":
		return fmt.Sprintf("workflow: %s is already in use by run %s", token, e.RunID)
	}
	return "workflow: " + token + " is already in use"
}

// HookForceClaimedError reports that another hook took over a hook's token.
// It is recorded as HookForceClaimedError.
type HookForceClaimedError struct {
	// Token is the hook token that was taken over.
	Token string
	// RunID is the run that claimed it.
	RunID RunID
	// HookID is the hook that claimed it.
	HookID HookID
}

func (e *HookForceClaimedError) Error() string {
	if e.RunID == "" {
		return fmt.Sprintf("workflow: hook token %q was force-claimed", e.Token)
	}
	return fmt.Sprintf("workflow: hook token %q was force-claimed by run %s", e.Token, e.RunID)
}

// HookNotFoundError reports that no hook has the requested token or hook
// ID. It is recorded as an Error named HookNotFoundError.
type HookNotFoundError struct {
	// Token is the token looked up, or the hook ID, as the World names it.
	// Empty when the World did not name it.
	Token string
}

func (e *HookNotFoundError) Error() string {
	if e.Token == "" {
		return "workflow: hook not found"
	}
	return fmt.Sprintf("workflow: hook %q not found", e.Token)
}

// RunExpiredError reports a run that is no longer available: it finished,
// so it takes no more events, or its data was deleted. It is recorded as an
// Error named RunExpiredError.
type RunExpiredError struct {
	// RunID is the run, when the World named it.
	RunID RunID
	// RunStatus is the run's terminal status, when the World named it.
	RunStatus Status
	// ExpiredAt is when the run's data was deleted, or zero when it was not.
	ExpiredAt time.Time
}

func (e *RunExpiredError) Error() string {
	if e.RunID != "" && e.RunStatus != "" && !e.ExpiredAt.IsZero() {
		// Awaiting the run records this, so it keeps the Workflow SDK's
		// text.
		state := "is " + string(e.RunStatus)
		if e.RunStatus == StatusCompleted {
			state = "completed"
		}
		return fmt.Sprintf("Run \"%s\" %s, but its data expired at %s and is no longer readable.",
			e.RunID, state, e.ExpiredAt.UTC().Format("2006-01-02T15:04:05.000Z"))
	}
	run := "run"
	if e.RunID != "" {
		run += " " + string(e.RunID)
	}
	switch {
	case !e.ExpiredAt.IsZero():
		return fmt.Sprintf("workflow: data of %s expired at %s", run, e.ExpiredAt.UTC().Format(time.RFC3339))
	case e.RunStatus != "":
		return fmt.Sprintf("workflow: %s is already %s", run, e.RunStatus)
	}
	return "workflow: " + run + " expired"
}

// StreamExpiredError reports a read of a stream whose data a World deleted.
// It is recorded as an Error named StreamExpiredError.
type StreamExpiredError struct {
	RunID    RunID
	StreamID string
	// ExpiredAt is when the stream's data was deleted, when the World said.
	ExpiredAt time.Time
}

func (e *StreamExpiredError) Error() string {
	message := "workflow: stream"
	if e.StreamID != "" {
		message += fmt.Sprintf(" %q", e.StreamID)
	}
	if e.RunID != "" {
		message += " of run " + string(e.RunID)
	}
	if e.ExpiredAt.IsZero() {
		return message + " expired"
	}
	return message + " expired at " + e.ExpiredAt.UTC().Format(time.RFC3339)
}

// RunNotSupportedError reports a call on a run of a spec version older than
// SpecVersionMinSupported or newer than SpecVersionMaxSupported.
type RunNotSupportedError struct {
	RunSpecVersion   int
	WorldSpecVersion int
}

func (e *RunNotSupportedError) Error() string {
	return fmt.Sprintf("workflow: run requires spec version %d, but the World supports versions %d to %d", e.RunSpecVersion, SpecVersionMinSupported, e.WorldSpecVersion)
}

// ThrottleError reports that a World refused a request for its rate limit,
// with how long it asked the caller to wait, as a Retry-After header gives
// it. A zero After means it did not say.
type ThrottleError struct {
	Cause error `cbor:"-"`
	After time.Duration
}

func (e *ThrottleError) Error() string {
	if e.Cause == nil {
		return "workflow: rate limited"
	}
	return fmt.Sprintf("workflow: rate limited: %v", e.Cause)
}

func (e *ThrottleError) Unwrap() error { return e.Cause }

// TooEarlyError reports a write refused before it is due: a step_started
// before the step's retry is due, or a lock claim before the call's slot
// is.
type TooEarlyError struct {
	// RetryAfter is how long until the write is due.
	RetryAfter time.Duration
	// RetryAt is when a refused lock claim asks again.
	RetryAt *time.Time
	// LockTick is the tick that wakes a refused lock claim.
	LockTick *LockTickRef
	// LockHandoffs are the slots the refused lock claim handed to waiting
	// calls all the same.
	LockHandoffs []LockHandoff
}

func (e *TooEarlyError) Error() string {
	if e.RetryAt != nil || e.LockTick != nil {
		return "workflow: lock slot is not free yet"
	}
	return fmt.Sprintf("workflow: step retry is not due yet: due in %s", e.RetryAfter.Round(time.Millisecond))
}

// RateLimitMaxWaitError is returned by a rate limit call whose slot would
// come after its MaxWait. The call used up none of the key's capacity. It
// is recorded as RateLimitMaxWaitError.
type RateLimitMaxWaitError struct {
	// Key is the rate limit's key.
	Key string
	// WouldAcquireAt is the slot the call would have had, when the World
	// said.
	WouldAcquireAt *time.Time
}

func (e *RateLimitMaxWaitError) Error() string {
	if e.WouldAcquireAt != nil {
		return fmt.Sprintf("workflow: rate limit %q has no slot within the call's max wait, next slot at %s", e.Key, e.WouldAcquireAt.Format(time.RFC3339Nano))
	}
	return fmt.Sprintf("workflow: rate limit %q has no slot within the call's max wait", e.Key)
}

// LockWaitlistFullError is returned by a lock call on a key that has too
// many calls waiting already. It is recorded as LockWaitlistFullError.
type LockWaitlistFullError struct {
	// Key is the lock's key.
	Key string
}

func (e *LockWaitlistFullError) Error() string {
	return fmt.Sprintf("workflow: lock %q has too many calls waiting for it already", e.Key)
}

// LockConcurrencyTooHighError is returned by a lock call that asks for more
// concurrency than the World accepts. It is recorded as
// LockConcurrencyTooHighError.
type LockConcurrencyTooHighError struct {
	// Key is the lock's key.
	Key string
	// Concurrency is the concurrency the call asked for.
	Concurrency int
	// MaxConcurrency is the most the World accepts, or zero when it did
	// not say.
	MaxConcurrency int
}

func (e *LockConcurrencyTooHighError) Error() string {
	if e.MaxConcurrency > 0 {
		return fmt.Sprintf("workflow: lock %q asked for concurrency %d, but the World accepts at most %d", e.Key, e.Concurrency, e.MaxConcurrency)
	}
	return fmt.Sprintf("workflow: lock %q asked for concurrency %d, which is more than the World accepts", e.Key, e.Concurrency)
}

// LockFailedError is returned by a lock call that ended before it held a
// slot for another reason. It is recorded as LockFailedError.
type LockFailedError struct {
	// Key is the lock's key.
	Key string
	// Reason is why, as the World recorded it.
	Reason string
}

func (e *LockFailedError) Error() string {
	return fmt.Sprintf("workflow: lock %q failed before it was held: %s", e.Key, e.Reason)
}

// LockLostError is returned by a step, sleep, hook, lock or rate limit call
// made while the run holds a lock slot whose lease has run out. A step
// already running may finish, but nothing more can run under the slot. It
// is recorded as LockLostError.
type LockLostError struct {
	// Key is the lock's key.
	Key string
	// FencingToken is the lost slot's fencing token.
	FencingToken uint64
	// LeaseExpiresAt is when the slot's lease ran out, zero when unknown.
	LeaseExpiresAt time.Time
}

func (e *LockLostError) Error() string {
	at := "an unknown time"
	if !e.LeaseExpiresAt.IsZero() {
		at = e.LeaseExpiresAt.Format(time.RFC3339Nano)
	}
	return fmt.Sprintf("workflow: lock %q lease expired at %s while held, so nothing more can run under it", e.Key, at)
}

// The codes of a lock write a World refuses for good, with nothing
// committed. None is a conflict: a client reading one as already created
// would take the write as committed.
const (
	// LockRequestMismatch refuses a call already asked for with another
	// key, concurrency or lease.
	LockRequestMismatch = "lock-request-mismatch"
	// LockAcquiredWithoutCreated refuses a lock_acquired whose slot holds no
	// lock_created of the call.
	LockAcquiredWithoutCreated = "lock-acquired-without-lock-created"
	// LockNotHeld refuses a lock_released under a token the call never held.
	LockNotHeld = "lock-not-held"
	// LockCallUnknown refuses a lock write for a call the run never created.
	LockCallUnknown = "lock-call-unknown"
)

// LockRefusedError is a lock write a World refuses for good, with nothing
// committed. It matches ErrEventInvalid.
type LockRefusedError struct {
	// Code is why: LockRequestMismatch, LockAcquiredWithoutCreated,
	// LockNotHeld or LockCallUnknown.
	Code string `cbor:"code"`
	// Message describes the refusal.
	Message string `cbor:"message"`
}

func (e *LockRefusedError) Error() string {
	return fmt.Sprintf("workflow: lock write refused, %s: %s", e.Code, e.Message)
}

func (e *LockRefusedError) Is(target error) bool { return target == ErrEventInvalid }

// DeliveryRetryDelay returns how long a World waits before retrying a
// delivery that failed with err: backoff, or longer when err is a
// *ThrottleError asking for more, so a retry does not run into the same rate
// limit.
func DeliveryRetryDelay(err error, backoff time.Duration) time.Duration {
	if throttle, ok := errors.AsType[*ThrottleError](err); ok && throttle.After > backoff {
		return throttle.After
	}
	return backoff
}

// InBandSupersededError is returned by an in-band write whose
// ExpectedSeqInBand no longer matches the run's in-band position, because another orchestrator replaying the run
// has written since. It holds the run's counters as the World read them when
// it refused the write.
type InBandSupersededError struct {
	Seq       int
	SeqInBand int
	Cause     error `cbor:"-"`
}

func (e *InBandSupersededError) Error() string {
	message := fmt.Sprintf("workflow: in-band write superseded: the run is at %d positions, %d in-band", e.Seq, e.SeqInBand)
	if e.Cause != nil {
		message += ": " + e.Cause.Error()
	}
	return message
}

func (e *InBandSupersededError) Unwrap() error { return e.Cause }

// is reports whether err's chain has an error of type E.
func is[E error](err error) bool {
	_, ok := errors.AsType[E](err)
	return ok
}

// sdkMessage returns title as the Workflow SDK frames the message of its
// error class whose docs are at slug.
func sdkMessage(title, slug string) string {
	return title + "\n╰▶ docs: https://workflow-sdk.dev/err/" + slug
}

// StreamWriteOutcomeUnknownError reports a stream write that ended without the
// backend's answer, so its chunks may or may not be stored, and that the World
// could not settle by sending it again. The writer can't go on: a later write
// could land ahead of the unknown one. A step that returns it is retried with
// a new writer, whose chunks may repeat those the failed writer stored. It is
// recorded as an Error named StreamWriteOutcomeUnknownError.
type StreamWriteOutcomeUnknownError struct {
	// Reason is why the write's outcome is unknown.
	Reason error
	// Resends is how many times the write was sent again. It is 0 when the
	// backend has not shown that it stores a write sent again once.
	Resends int
	// Cause is the failure of the last resend, or Reason without one.
	Cause error
}

func (e *StreamWriteOutcomeUnknownError) Error() string {
	if e.Resends == 0 {
		return "workflow: stream write outcome is unknown: " + causeMessage(e.Cause)
	}
	return fmt.Sprintf("workflow: stream write outcome is unknown after %d resends: %s", e.Resends, causeMessage(e.Cause))
}

func (e *StreamWriteOutcomeUnknownError) Unwrap() error { return e.Cause }
