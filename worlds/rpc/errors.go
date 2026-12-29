package rpc

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/fxamacker/cbor/v2"
)

type wireError struct {
	// Code classifies the error as not_found, invalid_argument, conflict,
	// cancelled, deadline_exceeded, or internal.
	Code    string `cbor:"code"`
	Message string `cbor:"message"`
	// Sentinel names the error the failure matches, such as run_not_found,
	// so a client can return that error.
	Sentinel string `cbor:"sentinel,omitempty"`
	// SDKCode is the code the Workflow SDK gives the error, such as
	// run-expired, or empty when it gives none.
	SDKCode string `cbor:"sdkCode,omitempty"`
	// Status is the failure's HTTP status, or zero for the status of Code.
	Status int `cbor:"status,omitempty"`
	// Details is the CBOR encoding of the error Sentinel names when it is an
	// error type, such as a *HookNotFoundError, so a Go client returns one
	// with the same fields.
	Details cbor.RawMessage `cbor:"details,omitempty"`
	// ConflictingRunID names the run holding a hook token, for a
	// hook_conflict failure of a *HookConflictError.
	ConflictingRunID worlds.RunID `cbor:"conflictingRunId,omitempty"`
	// RetryAfter is how long a throttled failure of a *ThrottleError, or a
	// too_early failure of a *TooEarlyError, asks the caller to wait, or
	// zero when the World did not say.
	RetryAfter time.Duration `cbor:"retryAfter,omitempty"`
	// Also names the other errors in the failure's chain, after the one
	// Sentinel names, so a Go client matches each of them too.
	Also []rpcFailureKind `cbor:"also,omitempty"`
}

// rpcFailureKind names one error of an RPC failure's chain, with the CBOR
// encoding of its fields when it is an error type.
type rpcFailureKind struct {
	Sentinel string          `cbor:"sentinel"`
	Details  cbor.RawMessage `cbor:"details,omitempty"`
}

var errRPCInvalidInput = errors.New("workflow/rpc: invalid RPC request")

// rpcErrors names the errors an RPC failure carries to clients, with the
// code each is reported under. A failure takes the code and Sentinel of the
// first entry it matches, and lists the others it matches in Also.
var rpcErrors = []rpcErrorKind{
	// A start whose outcome is not known comes first: its cause is the
	// failure of one of the kinds below.
	rpcType[*worlds.StartError]("start_unconfirmed", "internal"),
	rpcSentinel("workflow_not_registered", "not_found", worlds.ErrWorkflowNotRegistered),
	rpcSentinel("run_not_found", "not_found", worlds.ErrRunNotFound),
	rpcSentinel("step_not_found", "not_found", worlds.ErrStepNotFound),
	rpcSentinel("event_not_found", "not_found", worlds.ErrEventNotFound),
	rpcType[*worlds.HookNotFoundError]("hook_not_found", "not_found"),
	rpcLockRefusal(worlds.LockRequestMismatch),
	rpcLockRefusal(worlds.LockAcquiredWithoutCreated),
	rpcLockRefusal(worlds.LockNotHeld),
	rpcLockRefusal(worlds.LockCallUnknown),
	rpcSentinel("event_invalid", "invalid_argument", worlds.ErrEventInvalid),
	rpcSentinel("invalid_argument", "invalid_argument", worlds.ErrInvalidArgument),
	rpcSentinel("wait_completion_out_of_band", "conflict", worlds.ErrWaitCompletionOutOfBand).sdk("wait-completion-in-band-only", 0),
	rpcSentinel("entity_conflict", "conflict", worlds.ErrEntityConflict),
	rpcType[*worlds.RunNotSupportedError]("run_not_supported", "invalid_argument"),
	rpcSentinel("attribute_invalid", "invalid_argument", worlds.ErrAttributeInvalid),
	rpcType[*worlds.TooEarlyError]("too_early", "too_early"),
	rpcSentinel("run_already_exists", "conflict", worlds.ErrRunAlreadyExists),
	rpcType[*worlds.RunExpiredError]("run_expired", "conflict").sdk("run-expired", http.StatusGone),
	rpcSentinel("step_not_startable", "conflict", worlds.ErrStepNotStartable),
	rpcSentinel("stream_closed", "conflict", worlds.ErrStreamClosed),
	rpcType[*worlds.StreamExpiredError]("stream_expired", "not_found").sdk("stream-expired", http.StatusGone),
	rpcType[*worlds.HookConflictError]("hook_conflict", "conflict"),
	rpcSentinel("start_hook_rejected", "invalid_argument", worlds.ErrStartHookRejected).sdk("START_HOOK_ADMISSION_REJECTED", 0),
	rpcSentinel("start_hook_disabled", "invalid_argument", worlds.ErrStartHookDisabled).sdk("START_HOOK_ADMISSION_DISABLED", 0),
	rpcSentinel("hook_not_active", "conflict", worlds.ErrHookNotActive),
	rpcType[*worlds.HookForceClaimedError]("hook_force_claimed", "conflict"),
	rpcType[*worlds.InBandSupersededError]("in_band_superseded", "conflict").sdk("in-band-superseded", http.StatusPreconditionFailed),
	rpcSentinel("run_cancelled", "conflict", worlds.ErrRunCancelled),
	rpcSentinel("resume_not_queued", "internal", worlds.ErrResumeNotQueued),
	rpcSentinel("webhook_request_too_large", "invalid_argument", worlds.ErrWebhookRequestTooLarge),
	rpcSentinel("deployment_unavailable", "internal", worlds.ErrDeploymentUnavailable),
	rpcSentinel("deployment_mismatch", "internal", worlds.ErrDeploymentMismatch),
	rpcSentinel("corrupted_event_log", "internal", worlds.ErrCorruptedEventLog),
	rpcSentinel("delete_data_invalid", "invalid_argument", worlds.ErrDeleteDataInvalid),
	rpcSentinel("usage_unavailable", "unimplemented", worlds.ErrUsageUnavailable).sdk("USAGE_UNAVAILABLE", 0),
	rpcSentinel("usage_read_failed", "internal", worlds.ErrUsageReadFailed).sdk("USAGE_READ_FAILED", 0),
	rpcSentinel("unsupported", "unimplemented", errors.ErrUnsupported),
	rpcType[*worlds.ThrottleError]("throttled", "resource_exhausted"),
	rpcSentinel("cancelled", "cancelled", context.Canceled),
	rpcSentinel("deadline_exceeded", "deadline_exceeded", context.DeadlineExceeded),
}

// rpcErrorKind is an error an RPC failure carries: a sentinel error, or an
// error type whose fields travel as the failure's Details.
type rpcErrorKind struct {
	name, code string
	// sdkCode and status are the failure's SDKCode and Status.
	sdkCode string
	status  int
	// find returns the error of the kind in err's chain, and its Details.
	find func(err error) (cbor.RawMessage, bool)
	// rebuild returns the error of the kind a failure carries.
	rebuild func(details cbor.RawMessage) error
}

// sdk returns the kind with the Workflow SDK's code of its error, and its
// HTTP status when that isn't the code's.
func (k rpcErrorKind) sdk(code string, status int) rpcErrorKind {
	k.sdkCode, k.status = code, status
	return k
}

func rpcSentinel(name, code string, sentinel error) rpcErrorKind {
	return rpcErrorKind{
		name: name, code: code,
		find:    func(err error) (cbor.RawMessage, bool) { return nil, errors.Is(err, sentinel) },
		rebuild: func(cbor.RawMessage) error { return sentinel },
	}
}

// rpcType is an rpcErrorKind of the error type E, a pointer to a struct.
func rpcType[E error](name, code string) rpcErrorKind {
	return rpcErrorKind{
		name: name, code: code,
		find: func(err error) (cbor.RawMessage, bool) {
			found, ok := errors.AsType[E](err)
			if !ok {
				return nil, false
			}
			details, _ := marshalRPC(found)
			return details, true
		},
		rebuild: func(details cbor.RawMessage) error {
			value := reflect.New(reflect.TypeFor[E]().Elem())
			if len(details) > 0 {
				_ = cbor.Unmarshal(details, value.Interface())
			}
			return value.Interface().(E)
		},
	}
}

// rpcLockRefusal is the rpcErrorKind of a *LockRefusedError with code, which
// the failure names by that code, as the Workflow SDK does.
func rpcLockRefusal(code string) rpcErrorKind {
	return rpcErrorKind{
		name: code, code: "invalid_argument", sdkCode: code, status: http.StatusUnprocessableEntity,
		find: func(err error) (cbor.RawMessage, bool) {
			refused, ok := errors.AsType[*worlds.LockRefusedError](err)
			if !ok || refused.Code != code {
				return nil, false
			}
			details, _ := marshalRPC(refused)
			return details, true
		},
		rebuild: func(details cbor.RawMessage) error {
			refused := &worlds.LockRefusedError{}
			if len(details) > 0 {
				_ = cbor.Unmarshal(details, refused)
			}
			refused.Code = code
			return refused
		},
	}
}

// status returns the HTTP status of the failure.
func (e wireError) status() int {
	if e.Status != 0 {
		return e.Status
	}
	switch e.Code {
	case "not_found":
		return http.StatusNotFound
	case "invalid_argument":
		return http.StatusBadRequest
	case "conflict":
		return http.StatusConflict
	case "unimplemented":
		return http.StatusNotImplemented
	case "resource_exhausted":
		return http.StatusTooManyRequests
	case "too_early":
		return http.StatusTooEarly
	case "cancelled":
		return statusClientClosedRequest
	case "deadline_exceeded":
		return http.StatusGatewayTimeout
	}
	return http.StatusInternalServerError
}

const statusClientClosedRequest = 499

func newRPCError(err error) *wireError {
	for index, kind := range rpcErrors {
		details, ok := kind.find(err)
		if !ok {
			continue
		}
		failure := &wireError{Code: kind.code, Message: err.Error(), Sentinel: kind.name, SDKCode: kind.sdkCode, Status: kind.status, Details: details}
		if failure.SDKCode == "" {
			failure.SDKCode = sdkCode(err)
		}
		for _, other := range rpcErrors[index+1:] {
			if details, ok := other.find(err); ok {
				failure.Also = append(failure.Also, rpcFailureKind{Sentinel: other.name, Details: details})
			}
		}
		if conflict, ok := errors.AsType[*worlds.HookConflictError](err); ok {
			failure.ConflictingRunID = conflict.RunID
		}
		if throttle, ok := errors.AsType[*worlds.ThrottleError](err); ok {
			failure.RetryAfter = throttle.After
		}
		if early, ok := errors.AsType[*worlds.TooEarlyError](err); ok {
			failure.RetryAfter = early.RetryAfter
		}
		return failure
	}
	if errors.Is(err, errRPCInvalidInput) {
		return &wireError{Code: "invalid_argument", Message: err.Error()}
	}
	return &wireError{Code: "internal", Message: err.Error(), SDKCode: sdkCode(err)}
}

// sdkCode returns the Workflow SDK's code an error of the World carries, or
// an empty string.
func sdkCode(err error) string {
	coded, ok := errors.AsType[interface {
		error
		ErrorCode() string
	}](err)
	if !ok {
		return ""
	}
	return coded.ErrorCode()
}

// rpcClientError is a server's RPC failure. It wraps the errors the server
// named, so errors.Is and errors.As match them as they would in-process.
type rpcClientError struct {
	wireError
	named []error
}

func newRPCClientError(failure wireError) error {
	err := rpcClientError{wireError: failure}
	kinds := append([]rpcFailureKind{{Sentinel: failure.Sentinel, Details: failure.Details}}, failure.Also...)
	for _, named := range kinds {
		for _, kind := range rpcErrors {
			if kind.name == named.Sentinel {
				err.named = append(err.named, kind.rebuild(named.Details))
				break
			}
		}
	}
	// A start whose outcome is not known wraps the failure that left it
	// unknown, as it does in-process.
	if len(err.named) > 1 {
		if start, ok := err.named[0].(*worlds.StartError); ok {
			start.Cause = errors.Join(err.named[1:]...)
			err.named = err.named[:1]
		}
	}
	return err
}

func (e rpcClientError) Error() string {
	return fmt.Sprintf("workflow/rpc: %s: %s", e.Code, e.Message)
}

func (e rpcClientError) HTTPStatus() int {
	return e.status()
}

// ErrorCode returns the Workflow SDK's code of the error, or an empty string.
func (e rpcClientError) ErrorCode() string { return e.SDKCode }

func (e rpcClientError) Unwrap() []error { return e.named }

// statusError is an answer other than 200 from the server or a proxy.
type statusError struct {
	call   string
	code   int
	status string
}

func (e statusError) Error() string {
	return fmt.Sprintf("workflow/rpc: %s returned %s", e.call, e.status)
}

func (e statusError) HTTPStatus() int { return e.code }

func isError[E error](err error) bool {
	_, ok := errors.AsType[E](err)
	return ok
}
