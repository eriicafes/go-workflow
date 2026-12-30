package worlds_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

var errSentinel = errors.New("sentinel")

type valueError struct{ Code int }

func (e valueError) Error() string { return fmt.Sprintf("value %d", e.Code) }

type pointerError struct {
	Reason string
	hidden string
}

func (e *pointerError) Error() string { return e.Reason + e.hidden }

func roundTripError(t *testing.T, err error) *worlds.Error {
	t.Helper()
	data, encodeErr := worlds.EncodeErrorPayload(err, worlds.PayloadOptions{})
	if encodeErr != nil {
		t.Fatal(encodeErr)
	}
	return worlds.DecodeErrorPayload(data, nil)
}

// SDK: packages/errors/src/stream-write-outcome-unknown-error.test.ts > StreamWriteOutcomeUnknownError > is a StreamError with its own name
// SDK: packages/errors/src/stream-write-outcome-unknown-error.test.ts > StreamWriteOutcomeUnknownError > StreamError.is matches it, and its own is() discriminates
// SDK: packages/errors/src/stream-write-outcome-unknown-error.test.ts > StreamWriteOutcomeUnknownError > matches by name across realms
func TestStreamWriteOutcomeUnknownErrorKeepsItsNameAndCause(t *testing.T) {
	closed := errors.New("stream WebSocket closed before reply")
	for _, test := range []struct {
		err  *worlds.StreamWriteOutcomeUnknownError
		want string
	}{
		{&worlds.StreamWriteOutcomeUnknownError{Reason: closed, Cause: closed}, "Stream write outcome unknown (stream WebSocket closed before reply); the backend has not confirmed it can deduplicate a resend, so the write was not resent"},
		{&worlds.StreamWriteOutcomeUnknownError{Reason: closed, Resends: 4, Cause: errSentinel}, "Stream write outcome unknown (stream WebSocket closed before reply); 4 resend(s) did not settle it: sentinel"},
	} {
		recorded := roundTripError(t, test.err)
		if recorded.Name != "StreamWriteOutcomeUnknownError" || recorded.Message != test.want {
			t.Errorf("recorded %s: %s, want %s", recorded.Name, recorded.Message, test.want)
		}
		if revived, ok := errors.AsType[*worlds.StreamWriteOutcomeUnknownError](recorded); !ok || revived.Cause == nil {
			t.Errorf("recorded error = %#v, want a *StreamWriteOutcomeUnknownError with its cause", recorded)
		}
		if worlds.IsFatal(recorded) {
			t.Errorf("%v is fatal", recorded)
		}
	}
	if _, ok := errors.AsType[*worlds.StreamWriteOutcomeUnknownError](roundTripError(t, closed)); ok {
		t.Error("another error is a *StreamWriteOutcomeUnknownError")
	}
}

func TestStepErrorMatchesChainAfterRoundTrip(t *testing.T) {
	original := fmt.Errorf("outer: %w", errors.Join(valueError{Code: 7}, &pointerError{Reason: "bad", hidden: "!"}, errSentinel))
	decoded := roundTripError(t, original)
	if decoded.Error() != original.Error() {
		t.Fatalf("message = %q, want %q", decoded.Error(), original.Error())
	}
	if !errors.Is(decoded, errSentinel) {
		t.Fatal("errors.Is did not match the sentinel")
	}
	if errors.Is(decoded, errors.New("other")) {
		t.Fatal("errors.Is matched an error with another message")
	}
	var value valueError
	if !errors.As(decoded, &value) || value.Code != 7 {
		t.Fatalf("value error = %#v", value)
	}
	var pointer *pointerError
	if !errors.As(decoded, &pointer) || pointer.Reason != "bad" || pointer.hidden != "" {
		t.Fatalf("pointer error = %#v", pointer)
	}
	var missing *json.SyntaxError
	if errors.As(decoded, &missing) {
		t.Fatal("errors.As matched a type that is not in the chain")
	}
}

func TestStepErrorKeepsRecordedChainWhenWrapped(t *testing.T) {
	inner := roundTripError(t, valueError{Code: 3})
	decoded := roundTripError(t, fmt.Errorf("run: %w", inner))
	var value valueError
	if decoded.Error() != "run: value 3" || !errors.As(decoded, &value) || value.Code != 3 {
		t.Fatalf("decoded = %v, value = %#v", decoded, value)
	}
}

func TestDecodeStepErrorReportsInvalidPayloads(t *testing.T) {
	if err := worlds.DecodeErrorPayload([]byte("boom"), nil); !strings.Contains(err.Error(), "invalid payload") {
		t.Fatalf("message = %q", err.Error())
	}
}

func TestFatalErrorRecordsMarkerAndCauseInErrorChain(t *testing.T) {
	for _, original := range []error{
		worlds.FatalError{Cause: errSentinel},
		&worlds.FatalError{Cause: errSentinel},
	} {
		decoded := roundTripError(t, fmt.Errorf("outer: %w", original))
		var matched bool
		switch original.(type) {
		case worlds.FatalError:
			var fatal worlds.FatalError
			matched = errors.As(decoded, &fatal)
		case *worlds.FatalError:
			var fatal *worlds.FatalError
			matched = errors.As(decoded, &fatal)
		}
		if !matched || !errors.Is(decoded, errSentinel) || decoded.Error() != "outer: sentinel" {
			t.Fatalf("fatal marker=%v decoded=%v", matched, decoded)
		}
	}
}

func TestRetryableErrorRecordsMarkerAndCauseInErrorChain(t *testing.T) {
	for _, original := range []error{
		worlds.RetryableError{Cause: errSentinel, After: time.Minute},
		&worlds.RetryableError{Cause: errSentinel, After: time.Minute},
	} {
		decoded := roundTripError(t, fmt.Errorf("outer: %w", original))
		var matched bool
		switch original.(type) {
		case worlds.RetryableError:
			var retryable worlds.RetryableError
			matched = errors.As(decoded, &retryable)
		case *worlds.RetryableError:
			var retryable *worlds.RetryableError
			matched = errors.As(decoded, &retryable)
		}
		if !matched || !errors.Is(decoded, errSentinel) || decoded.Error() != "outer: sentinel" {
			t.Fatalf("retryable marker=%v decoded=%v", matched, decoded)
		}
	}
}

func TestDeliveryRetryDelayWaitsForAThrottle(t *testing.T) {
	throttle := &worlds.ThrottleError{After: time.Minute}
	for _, test := range []struct {
		err  error
		want time.Duration
	}{
		{errors.New("failed"), 5 * time.Second},
		{throttle, time.Minute},
		{&worlds.ThrottleError{After: time.Second}, 5 * time.Second},
		{&worlds.ThrottleError{}, 5 * time.Second},
		{fmt.Errorf("deliver: %w", throttle), time.Minute},
	} {
		if got := worlds.DeliveryRetryDelay(test.err, 5*time.Second); got != test.want {
			t.Errorf("DeliveryRetryDelay(%v) = %v, want %v", test.err, got, test.want)
		}
	}
}

func TestSDKErrorsAreRecordedAsTheSDKsTypes(t *testing.T) {
	for _, test := range []struct {
		err  error
		want string
	}{
		{worlds.FatalError{Cause: errSentinel}, `["FatalError",`},
		{worlds.RetryableError{Cause: errSentinel, After: time.Minute}, `"retryAfter"`},
		// A pointer keeps its Go type, so errors.As finds it as a pointer.
		{&worlds.FatalError{Cause: errSentinel}, `"*github.com/eriicafes/go-workflow/worlds.FatalError"`},
	} {
		data, err := worlds.EncodeErrorPayload(test.err, worlds.PayloadOptions{NoCompression: true})
		if err != nil {
			t.Fatal(err)
		}
		if text := string(data); !strings.Contains(text, test.want) {
			t.Fatalf("%T recorded as %s, want %s", test.err, text, test.want)
		}
		// A decoded chain records the same type again.
		decoded := worlds.DecodeErrorPayload(data, nil)
		again, err := worlds.EncodeErrorPayload(decoded, worlds.PayloadOptions{NoCompression: true})
		if err != nil || !strings.Contains(string(again), test.want) {
			t.Fatalf("%T recorded again as %s err=%v", test.err, again, err)
		}
	}
	var retryable worlds.RetryableError
	decoded := roundTripError(t, worlds.RetryableError{Cause: errSentinel, After: time.Hour})
	if !errors.As(decoded, &retryable) || retryable.After < 59*time.Minute || retryable.After > time.Hour {
		t.Fatalf("retryable after = %s", retryable.After)
	}
}

func TestHookErrorsAreRecordedAsTheSDKsTypes(t *testing.T) {
	conflict := roundTripError(t, &worlds.HookConflictError{Token: "tok", RunID: "wrun_1", Start: true})
	var gotConflict *worlds.HookConflictError
	if conflict.Type != "HookConflictError" || !errors.As(conflict, &gotConflict) || *gotConflict != (worlds.HookConflictError{Token: "tok", RunID: "wrun_1", Start: true}) {
		t.Fatalf("conflict = %+v %+v", conflict, gotConflict)
	}
	if _, ok := conflict.Field("kind"); !ok {
		t.Fatal("a start hook conflict has no kind")
	}
	claimed := roundTripError(t, fmt.Errorf("wait: %w", &worlds.HookForceClaimedError{Token: "tok", RunID: "wrun_2", HookID: "hook_2"}))
	var gotClaimed *worlds.HookForceClaimedError
	if !errors.As(claimed, &gotClaimed) || *gotClaimed != (worlds.HookForceClaimedError{Token: "tok", RunID: "wrun_2", HookID: "hook_2"}) {
		t.Fatalf("claimed = %+v %+v", claimed, gotClaimed)
	}
}

func TestExpiryAndLookupErrorsAreRecordedAsNamedErrors(t *testing.T) {
	for _, test := range []struct {
		err   error
		name  string
		check func(error) bool
	}{
		{&worlds.HookNotFoundError{Token: "tok"}, "HookNotFoundError", func(err error) bool {
			got, ok := errors.AsType[*worlds.HookNotFoundError](err)
			return ok && *got == worlds.HookNotFoundError{Token: "tok"}
		}},
		{&worlds.RunExpiredError{RunID: "wrun_1", RunStatus: worlds.StatusCompleted}, "RunExpiredError", func(err error) bool {
			got, ok := errors.AsType[*worlds.RunExpiredError](err)
			return ok && *got == worlds.RunExpiredError{RunID: "wrun_1", RunStatus: worlds.StatusCompleted}
		}},
		{&worlds.StreamExpiredError{RunID: "wrun_1", StreamID: "strm_1"}, "StreamExpiredError", func(err error) bool {
			got, ok := errors.AsType[*worlds.StreamExpiredError](err)
			return ok && *got == worlds.StreamExpiredError{RunID: "wrun_1", StreamID: "strm_1"}
		}},
	} {
		recorded := roundTripError(t, fmt.Errorf("step: %w", test.err))
		if recorded.Cause == nil || recorded.Cause.Name != test.name || !test.check(recorded) {
			t.Errorf("%T recorded as %+v", test.err, recorded.Cause)
		}
	}
}

func TestStartErrorIsRecordedWithItsRunAndStage(t *testing.T) {
	disabled := fmt.Errorf("%w: off", worlds.ErrStartHookDisabled)
	failed := &worlds.StartError{RunID: "wrun_1", Stage: worlds.StartStageAdmission, Cause: disabled}
	if !errors.Is(failed, worlds.ErrStartHookDisabled) || !strings.Contains(failed.Error(), "run wrun_1 was admitted") {
		t.Fatalf("StartError = %v, want it to name the run and stage and wrap its cause", failed)
	}
	if queue := (&worlds.StartError{RunID: "wrun_1", Stage: worlds.StartStageQueue}); !strings.Contains(queue.Error(), "was queued") {
		t.Fatalf("StartError for the queue = %v", queue)
	}
	var read *worlds.StartError
	if recorded := worlds.NewError(failed); recorded.Name != "WorkflowStartError" || !errors.As(recorded, &read) || read.RunID != "wrun_1" || read.Stage != worlds.StartStageAdmission {
		t.Fatalf("recorded StartError = %+v, read back %+v", recorded, read)
	}
}

func TestRunExpiredErrorMessageMatchesTheSDK(t *testing.T) {
	expiredAt := time.Date(2026, 3, 4, 5, 6, 7, 890_000_000, time.UTC)
	for _, tc := range []struct {
		status worlds.Status
		want   string
	}{
		{worlds.StatusCompleted, `Run "wrun_1" completed, but its data expired at 2026-03-04T05:06:07.890Z and is no longer readable.`},
		{worlds.StatusFailed, `Run "wrun_1" is failed, but its data expired at 2026-03-04T05:06:07.890Z and is no longer readable.`},
	} {
		err := &worlds.RunExpiredError{RunID: "wrun_1", RunStatus: tc.status, ExpiredAt: expiredAt}
		if got := err.Error(); got != tc.want {
			t.Errorf("Error() = %q, want %q", got, tc.want)
		}
	}
}

// SDK: packages/errors/src/corrupted-event-log-error.test.ts > CorruptedEventLogError > sets the name and extends WorkflowRuntimeError

func TestSDKCorruptedEventLogIsRecordedUnderItsClassName(t *testing.T) {
	for _, err := range []error{worlds.ErrCorruptedEventLog, fmt.Errorf("%w: event mismatch", worlds.ErrCorruptedEventLog)} {
		if recorded := roundTripError(t, err); recorded.Name != "CorruptedEventLogError" {
			t.Errorf("%v recorded as %+v", err, recorded)
		}
	}
}

// SDK: packages/errors/src/corrupted-event-log-error.test.ts > CorruptedEventLogError > preserves cause for debugging

func TestSDKCorruptedEventLogKeepsItsCause(t *testing.T) {
	cause := errors.New("underlying mismatch")
	recorded := roundTripError(t, fmt.Errorf("%w: event mismatch: %w", worlds.ErrCorruptedEventLog, cause))
	if !errors.Is(recorded, cause) || !errors.Is(recorded, worlds.ErrCorruptedEventLog) {
		t.Fatalf("recorded = %+v, want it to match its cause and the corrupted event log", recorded)
	}
}

// SDK: packages/errors/src/corrupted-event-log-error.test.ts > CorruptedEventLogError > CorruptedEventLogError.is discriminates by name

func TestSDKCorruptedEventLogMatchesOnlyItsOwnErrors(t *testing.T) {
	if recorded := roundTripError(t, fmt.Errorf("%w: event mismatch", worlds.ErrCorruptedEventLog)); !errors.Is(recorded, worlds.ErrCorruptedEventLog) {
		t.Fatalf("recorded = %+v, want it to match ErrCorruptedEventLog", recorded)
	}
	if other := roundTripError(t, errors.New("event mismatch")); errors.Is(other, worlds.ErrCorruptedEventLog) {
		t.Fatalf("a plain error matched ErrCorruptedEventLog: %+v", other)
	}
	if errors.Is(nil, worlds.ErrCorruptedEventLog) {
		t.Fatal("nil matched ErrCorruptedEventLog")
	}
}

// SDK: packages/errors/src/serialization-error.test.ts > SerializationError > sets the name and extends WorkflowError

func TestSDKSerializationErrorIsRecordedUnderItsClassName(t *testing.T) {
	recorded := roundTripError(t, &worlds.SerializationError{Message: "boom"})
	var serialization *worlds.SerializationError
	if recorded.Name != "SerializationError" || !errors.As(recorded, &serialization) || serialization.Message != "boom" {
		t.Fatalf("recorded = %+v, want an Error named SerializationError", recorded)
	}
}

// SDK: packages/errors/src/serialization-error.test.ts > SerializationError > renders just the title when no hint is provided

func TestSDKSerializationErrorWithoutACauseIsItsMessage(t *testing.T) {
	if err := (&worlds.SerializationError{Message: "boom"}); err.Error() != "boom" {
		t.Fatalf("message = %q, want boom", err.Error())
	}
}

// SDK: packages/errors/src/serialization-error.test.ts > SerializationError > preserves cause for debugging

func TestSDKSerializationErrorKeepsItsCause(t *testing.T) {
	cause := errors.New("underlying")
	err := &worlds.SerializationError{Message: "boom", Cause: cause}
	if !errors.Is(err, cause) || err.Error() != "boom: underlying" {
		t.Fatalf("err = %v, want it to wrap its cause", err)
	}
	recorded := roundTripError(t, err)
	var serialization *worlds.SerializationError
	if !errors.As(recorded, &serialization) || serialization.Message != "boom" || serialization.Cause == nil || serialization.Cause.Error() != "underlying" {
		t.Fatalf("recorded = %+v, read back as %+v", recorded, serialization)
	}
}

// SDK: packages/errors/src/serialization-error.test.ts > SerializationError > SerializationError.is discriminates by name

func TestSDKSerializationErrorMatchesOnlyItsOwnErrors(t *testing.T) {
	var serialization *worlds.SerializationError
	if recorded := roundTripError(t, &worlds.SerializationError{Message: "boom"}); !errors.As(recorded, &serialization) {
		t.Fatalf("recorded = %+v, want a SerializationError", recorded)
	}
	if other := roundTripError(t, errors.New("boom")); errors.As(other, &serialization) {
		t.Fatalf("a plain error read back as a SerializationError: %+v", other)
	}
	if errors.As(nil, &serialization) {
		t.Fatal("nil read back as a SerializationError")
	}
}

// SDK: packages/errors/src/serialization-error.test.ts > SerializationError > is fatal — FatalError.is() short-circuits retry loop

func TestSDKSerializationErrorIsFatal(t *testing.T) {
	if !worlds.IsFatal(&worlds.SerializationError{Message: "boom"}) {
		t.Fatal("a SerializationError is not fatal")
	}
}

// SDK: packages/errors/src/encryption-key-lookup-error.test.ts > EncryptionKeyLookupError > sets the name and extends WorkflowRuntimeError

func TestSDKEncryptionKeyLookupErrorIsRecordedUnderItsClassName(t *testing.T) {
	recorded := roundTripError(t, &worlds.EncryptionKeyLookupError{RunID: "wrun_1", Cause: errors.New("404 Not Found")})
	var lookup *worlds.EncryptionKeyLookupError
	if recorded.Name != "EncryptionKeyLookupError" || !errors.As(recorded, &lookup) || lookup.RunID != "wrun_1" {
		t.Fatalf("recorded = %+v, want an Error named EncryptionKeyLookupError", recorded)
	}
}

// SDK: packages/errors/src/encryption-key-lookup-error.test.ts > EncryptionKeyLookupError > is fatal

func TestSDKEncryptionKeyLookupErrorIsFatal(t *testing.T) {
	if !worlds.IsFatal(&worlds.EncryptionKeyLookupError{RunID: "wrun_1"}) {
		t.Fatal("an EncryptionKeyLookupError is not fatal")
	}
}

// SDK: packages/errors/src/encryption-key-lookup-error.test.ts > EncryptionKeyLookupError > preserves cause for debugging

func TestSDKEncryptionKeyLookupErrorKeepsItsCause(t *testing.T) {
	cause := errors.New("404 Not Found")
	err := &worlds.EncryptionKeyLookupError{RunID: "wrun_1", Cause: cause}
	if !errors.Is(err, cause) || !errors.Is(roundTripError(t, err), cause) {
		t.Fatalf("err = %v, want it to wrap its cause", err)
	}
}

// SDK: packages/errors/src/terminal-run-error.test.ts > terminal run errors are non-retryable > marks WorkflowRunFailedError fatal

func TestSDKRunFailedErrorIsFatal(t *testing.T) {
	err := &worlds.RunFailedError{RunID: "wrun_1", ErrorCode: "USER_ERROR", Cause: errors.New("boom")}
	if !worlds.IsFatal(err) {
		t.Fatal("a RunFailedError is not fatal")
	}
	recorded := roundTripError(t, err)
	var failed *worlds.RunFailedError
	if recorded.Name != "WorkflowRunFailedError" || !errors.As(recorded, &failed) {
		t.Fatalf("recorded = %+v, want an Error named WorkflowRunFailedError", recorded)
	}
	if failed.RunID != "wrun_1" || failed.ErrorCode != "USER_ERROR" || failed.Cause == nil || failed.Cause.Error() != "boom" {
		t.Fatalf("read back as %+v", failed)
	}
}

// SDK: packages/errors/src/terminal-run-error.test.ts > terminal run errors are non-retryable > marks WorkflowRunCancelledError fatal

func TestSDKRunCancelledErrorIsFatal(t *testing.T) {
	err := &worlds.RunCancelledError{RunID: "wrun_1"}
	if !worlds.IsFatal(err) || !errors.Is(err, worlds.ErrRunCancelled) {
		t.Fatalf("err = %v, want a fatal error matching ErrRunCancelled", err)
	}
	recorded := roundTripError(t, err)
	var cancelled *worlds.RunCancelledError
	if recorded.Name != "WorkflowRunCancelledError" || !errors.As(recorded, &cancelled) || cancelled.RunID != "wrun_1" || !errors.Is(recorded, worlds.ErrRunCancelled) {
		t.Fatalf("recorded = %+v, read back as %+v", recorded, cancelled)
	}
}

// SDK: packages/errors/src/fatal-error.test.ts > FatalError.is > returns true for any error with fatal: true

func TestSDKAnErrorWithAFatalMethodIsFatal(t *testing.T) {
	if !worlds.IsFatal(fmt.Errorf("step: %w", contextViolation{fatal: true})) {
		t.Fatal("an error whose Fatal method returns true is not fatal")
	}
}

// SDK: packages/errors/src/fatal-error.test.ts > FatalError.is > returns false when fatal is not strictly true

func TestSDKAnErrorWhoseFatalMethodReturnsFalseIsNotFatal(t *testing.T) {
	if worlds.IsFatal(contextViolation{}) {
		t.Fatal("an error whose Fatal method returns false is fatal")
	}
}

// SDK: packages/errors/src/fatal-error.test.ts > FatalError.is > returns false for plain errors

func TestSDKARecordedNamedFatalErrorIsNotFatal(t *testing.T) {
	// The SDK revives an error recorded with a class name as a plain Error.
	if recorded := roundTripError(t, &worlds.SerializationError{Message: "boom"}); worlds.IsFatal(recorded) {
		t.Fatalf("recorded = %+v is fatal", recorded)
	}
	if recorded := roundTripError(t, worlds.FatalError{Cause: errors.New("boom")}); !worlds.IsFatal(recorded) {
		t.Fatalf("recorded = %+v is not fatal", recorded)
	}
}

type contextViolation struct{ fatal bool }

func (e contextViolation) Error() string { return "context violation" }

func (e contextViolation) Fatal() bool { return e.fatal }

// SDK: packages/errors/src/lock-errors.test.ts > LockConcurrencyTooHighError > carries the key, the concurrency asked for and the World's maximum

func TestSDKLockConcurrencyTooHighCarriesItsKeyConcurrencyAndMaximum(t *testing.T) {
	want := worlds.LockConcurrencyTooHighError{Key: "stripe", Concurrency: 300, MaxConcurrency: 256}
	recorded := roundTripError(t, &want)
	got, ok := errors.AsType[*worlds.LockConcurrencyTooHighError](recorded)
	if !ok || *got != want {
		t.Fatalf("recorded = %+v, read back as %+v", recorded, got)
	}
}

// SDK: packages/errors/src/lock-errors.test.ts > LockConcurrencyTooHighError > says what was asked for and what the World accepts

func TestSDKLockConcurrencyTooHighSaysWhatWasAskedForAndWhatTheWorldAccepts(t *testing.T) {
	err := &worlds.LockConcurrencyTooHighError{Key: "stripe", Concurrency: 300, MaxConcurrency: 256}
	if want := `workflow: lock "stripe" asked for concurrency 300, but the World accepts at most 256`; err.Error() != want {
		t.Fatalf("message = %q, want %q", err.Error(), want)
	}
}

// SDK: packages/errors/src/lock-errors.test.ts > LockConcurrencyTooHighError > leaves maxConcurrency unset when the World did not send it

func TestSDKLockConcurrencyTooHighWithoutTheWorldsMaximum(t *testing.T) {
	err := &worlds.LockConcurrencyTooHighError{Key: "stripe", Concurrency: 300}
	if want := `workflow: lock "stripe" asked for concurrency 300, which is more than the World accepts`; err.Error() != want {
		t.Fatalf("message = %q, want %q", err.Error(), want)
	}
	got, ok := errors.AsType[*worlds.LockConcurrencyTooHighError](roundTripError(t, err))
	if !ok || got.MaxConcurrency != 0 {
		t.Fatalf("read back as %+v, want no maximum", got)
	}
}

// SDK: packages/errors/src/lock-errors.test.ts > LockConcurrencyTooHighError > is() recognizes it by name, across realms

// SDK: packages/errors/src/lock-errors.test.ts > LockConcurrencyTooHighError > is registered on globalThis for revivers

func TestSDKLockConcurrencyTooHighIsRecognizedByName(t *testing.T) {
	if _, ok := errors.AsType[*worlds.LockConcurrencyTooHighError](roundTripError(t, &worlds.LockConcurrencyTooHighError{Key: "k", Concurrency: 2})); !ok {
		t.Fatal("a recorded LockConcurrencyTooHighError is not read back as one")
	}
	for _, other := range []error{&worlds.LockWaitlistFullError{Key: "k"}, errors.New("nope")} {
		if _, ok := errors.AsType[*worlds.LockConcurrencyTooHighError](roundTripError(t, other)); ok {
			t.Errorf("%v is read back as a LockConcurrencyTooHighError", other)
		}
	}
}

// SDK: packages/errors/src/lock-errors.test.ts > LockLostError > carries the key, the fencing token and when the lease ran out

func TestSDKLockLostCarriesItsKeyTokenAndLeaseExpiry(t *testing.T) {
	want := worlds.LockLostError{Key: "stripe", FencingToken: 7, LeaseExpiresAt: time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)}
	recorded := roundTripError(t, &want)
	got, ok := errors.AsType[*worlds.LockLostError](recorded)
	if !ok || got.Key != want.Key || got.FencingToken != want.FencingToken || !got.LeaseExpiresAt.Equal(want.LeaseExpiresAt) {
		t.Fatalf("recorded = %+v, read back as %+v", recorded, got)
	}
}

// SDK: packages/errors/src/lock-errors.test.ts > LockLostError > says when the lease ran out, and that nothing more runs under it

func TestSDKLockLostSaysWhenTheLeaseRanOut(t *testing.T) {
	err := &worlds.LockLostError{Key: "stripe", FencingToken: 7, LeaseExpiresAt: time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)}
	if want := `workflow: lock "stripe" lease expired at 2026-12-11T10:00:00Z while held, so nothing more can run under it`; err.Error() != want {
		t.Fatalf("message = %q, want %q", err.Error(), want)
	}
}

// SDK: packages/errors/src/lock-errors.test.ts > LockLostError > names no time it cannot read

func TestSDKLockLostNamesNoTimeItDoesNotKnow(t *testing.T) {
	err := &worlds.LockLostError{Key: "stripe", FencingToken: 7}
	if want := `workflow: lock "stripe" lease expired at an unknown time while held`; !strings.HasPrefix(err.Error(), want) {
		t.Fatalf("message = %q, want it to start with %q", err.Error(), want)
	}
}

// SDK: packages/errors/src/lock-errors.test.ts > LockLostError > is() recognizes it by name, and not the other lock errors

func TestSDKLockLostIsRecognizedByName(t *testing.T) {
	if _, ok := errors.AsType[*worlds.LockLostError](roundTripError(t, &worlds.LockLostError{Key: "k", FencingToken: 1, LeaseExpiresAt: time.UnixMilli(0)})); !ok {
		t.Fatal("a recorded LockLostError is not read back as one")
	}
	if _, ok := errors.AsType[*worlds.LockLostError](roundTripError(t, &worlds.LockFailedError{Key: "k", Reason: "expired"})); ok {
		t.Fatal("a LockFailedError is read back as a LockLostError")
	}
}

// SDK: packages/errors/src/lock-errors.test.ts > LockFailedError > carries the key and the World's reason

func TestSDKLockFailedCarriesItsKeyAndReason(t *testing.T) {
	want := worlds.LockFailedError{Key: "stripe", Reason: "some_future_reason"}
	if message := want.Error(); !strings.HasPrefix(message, `workflow: lock "stripe" failed before it was held: some_future_reason`) {
		t.Fatalf("message = %q", message)
	}
	recorded := roundTripError(t, &want)
	got, ok := errors.AsType[*worlds.LockFailedError](recorded)
	if !ok || *got != want {
		t.Fatalf("recorded = %+v, read back as %+v", recorded, got)
	}
	if _, ok := errors.AsType[*worlds.LockLostError](recorded); ok {
		t.Fatal("a LockFailedError is read back as a LockLostError")
	}
}

// SDK: packages/errors/src/lock-errors.test.ts > LockFailedError > is() recognizes it by name, and not the other lock errors

func TestSDKLockFailedIsRecognizedByName(t *testing.T) {
	if _, ok := errors.AsType[*worlds.LockFailedError](roundTripError(t, &worlds.LockFailedError{Key: "k", Reason: "r"})); !ok {
		t.Fatal("a recorded LockFailedError is not read back as one")
	}
	if _, ok := errors.AsType[*worlds.LockFailedError](roundTripError(t, &worlds.LockLostError{Key: "k", FencingToken: 1, LeaseExpiresAt: time.UnixMilli(0)})); ok {
		t.Fatal("a LockLostError is read back as a LockFailedError")
	}
}

// SDK: packages/errors/src/lock-errors.test.ts > a lock key in an error message > is escaped, so a key with line breaks forges no log line

func TestSDKALockKeyIsEscapedInErrorMessages(t *testing.T) {
	key := "k\n[workflow-sdk] forged\r\x1b[2K"
	for _, err := range []error{
		&worlds.LockWaitlistFullError{Key: key},
		&worlds.LockLostError{Key: key, FencingToken: 3, LeaseExpiresAt: time.UnixMilli(0)},
		&worlds.LockConcurrencyTooHighError{Key: key, Concurrency: 300},
		&worlds.LockConcurrencyTooHighError{Key: key, Concurrency: 300, MaxConcurrency: 256},
		&worlds.LockFailedError{Key: key, Reason: "some_reason"},
	} {
		message := err.Error()
		if !strings.Contains(message, strconv.Quote(key)) || strings.ContainsAny(message, "\n\r\x1b") {
			t.Errorf("message = %q, want the key quoted on one line", message)
		}
	}
}

// SDK: packages/errors/src/lock-errors.test.ts > TooEarlyError lockTick > carries the lock tick of a waiting call, and none without one

func TestNamedErrorsAreRecordedWithTheirFields(t *testing.T) {
	notFound := &worlds.RunNotFoundError{RunID: "wrun_1"}
	var readRun *worlds.RunNotFoundError
	if recorded := worlds.NewError(notFound); recorded.Name != "WorkflowRunNotFoundError" || !errors.Is(recorded, worlds.ErrRunNotFound) || !errors.As(recorded, &readRun) || readRun.RunID != "wrun_1" {
		t.Fatalf("recorded RunNotFoundError = %+v, read back %+v", recorded, readRun)
	}
	notRegistered := &worlds.StepNotRegisteredError{StepName: "step//add"}
	var readStep *worlds.StepNotRegisteredError
	if recorded := worlds.NewError(notRegistered); recorded.Name != "StepNotRegisteredError" || !errors.As(recorded, &readStep) || readStep.StepName != "step//add" || !worlds.IsFatal(notRegistered) {
		t.Fatalf("recorded StepNotRegisteredError = %+v, read back %+v", recorded, readStep)
	}
	exceeded := &worlds.MaxEventsExceededError{EventCount: 8, Limit: 8}
	var readEvents *worlds.MaxEventsExceededError
	if recorded := worlds.NewError(exceeded); recorded.Name != "MaxEventsExceededError" || !errors.Is(recorded, worlds.ErrMaxEventsExceeded) || !errors.As(recorded, &readEvents) || readEvents.Limit != 8 {
		t.Fatalf("recorded MaxEventsExceededError = %+v, read back %+v", recorded, readEvents)
	}
}

func TestHookAndStepErrorsAreRecordedWithTheSDKsMessage(t *testing.T) {
	for _, tc := range []struct {
		err      error
		goText   string
		recorded string
	}{
		{&worlds.HookConflictError{Token: "t", RunID: "wrun_1"}, `workflow: hook token "t" is already in use by run wrun_1`, "Hook token \"t\" is already in use by another workflow (run \"wrun_1\")\n╰▶ docs: https://workflow-sdk.dev/err/hook-conflict"},
		{&worlds.HookConflictError{Token: "t", RunID: "wrun_1", Start: true}, `workflow: run wrun_1 already owns hook token "t"`, "No run was created: workflow run \"wrun_1\" already owns this hook token\n╰▶ docs: https://workflow-sdk.dev/err/hook-conflict"},
		{&worlds.HookForceClaimedError{Token: "t", RunID: "wrun_2"}, `workflow: hook token "t" was force-claimed by run wrun_2`, "Hook token \"t\" was force-claimed by another workflow (run \"wrun_2\")\n╰▶ docs: https://workflow-sdk.dev/err/hook-force-claimed"},
		{&worlds.StepNotRegisteredError{StepName: "step//add"}, `workflow: step "step//add" is not registered`, "Step \"step//add\" is not registered in the current deployment. This usually indicates a build or bundling issue that caused the step to not be included in the deployment.\n╰▶ docs: https://workflow-sdk.dev/err/step-not-registered"},
	} {
		if got := tc.err.Error(); got != tc.goText {
			t.Errorf("Error() = %q, want %q", got, tc.goText)
		}
		if got := worlds.NewError(tc.err).Message; got != tc.recorded {
			t.Errorf("recorded message = %q, want %q", got, tc.recorded)
		}
	}
	var conflict *worlds.HookConflictError
	if recorded := worlds.NewError(&worlds.HookConflictError{Token: "t", RunID: "wrun_1", Start: true}); !errors.As(recorded, &conflict) || conflict.Token != "t" || !conflict.Start {
		t.Fatalf("read back %+v", conflict)
	}
}
