package worlds_test

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/internal/localtest"
	"github.com/eriicafes/go-workflow/worlds"
)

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
func (e contextViolation) Fatal() bool   { return e.fatal }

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
func TestSDKTooEarlyCarriesTheLockTickOfAWaitingCall(t *testing.T) {
	at := time.UnixMilli(1_900_000_000_000).UTC()
	for _, early := range []*worlds.TooEarlyError{
		{RetryAfter: 900 * time.Second, RetryAt: &at, LockTick: &worlds.LockTickRef{ID: "lt:1", At: at}},
		{RetryAfter: time.Second},
	} {
		world := earlyWorld{World: localtest.New(t, nil), err: early}
		server := httptest.NewServer(worlds.HTTPHandler(world, httpPrefix))
		_, err := worlds.NewHTTPClient(server.URL+httpPrefix).EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: "wrun_a"})
		server.Close()
		world.Close()
		got, ok := errors.AsType[*worlds.TooEarlyError](err)
		if !ok || !reflect.DeepEqual(got.LockTick, early.LockTick) {
			t.Errorf("EventsCreate = %#v, want the lock tick %+v", err, early.LockTick)
		}
	}
}
