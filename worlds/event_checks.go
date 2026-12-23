package worlds

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode/utf16"
)

// Run attribute limits.
const (
	// MaxAttributeKeyLength is the longest attribute key, in UTF-16 code
	// units as JavaScript counts a string's length.
	MaxAttributeKeyLength = 256
	// MaxAttributeValueBytes is the longest attribute value in UTF-8 bytes.
	MaxAttributeValueBytes = 256
	// MaxAttributesPerRun is the most attributes one run holds.
	MaxAttributesPerRun = 64
	// ReservedAttributePrefix starts the keys reserved for framework and
	// library code, such as RetentionAttribute.
	ReservedAttributePrefix = "$"
)

// CheckAttributes returns an error matching ErrAttributeInvalid unless
// attributes are within the limits: at most MaxAttributesPerRun, with
// non-empty keys of at most MaxAttributeKeyLength and values of at most
// MaxAttributeValueBytes. Keys starting with ReservedAttributePrefix are
// refused unless allowReserved. Errors carry the SDK's messages, checked in
// key order.
func CheckAttributes(attributes map[string]string, allowReserved bool) error {
	keys := slices.Sorted(maps.Keys(attributes))
	changes := make([]AttributeChange, len(keys))
	for index, key := range keys {
		value := attributes[key]
		changes[index] = AttributeChange{Key: key, Value: &value}
	}
	return CheckAttributeChanges(nil, changes, allowReserved)
}

// FinishedRunRefusal returns the error a World refuses event with on a
// finished run, the run's status, before checking its step or hook, or nil
// when the event is checked further.
//
//   - A run_cancelled of a cancelled run is recorded: nil.
//   - A run_started is refused with a *RunExpiredError.
//   - A terminal transition, a step, wait, or hook creation, an inline
//     step's creating step_started, and an attr_set are refused with
//     ErrEntityConflict. The error also matches *RunExpiredError, which
//     says why.
//   - A wait_completed is refused with ErrEventNotFound, since a run's waits
//     end with it.
//   - Another step event is checked as CheckStepEvent says, and a
//     hook_received and a hook_disposed against their hook first: nil.
func FinishedRunRefusal(status Status, event EventsCreateRequest) error {
	switch event.EventType {
	case EventTypeRunCancelled:
		if status == StatusCancelled {
			return nil
		}
		return fmt.Errorf("%w: cannot transition a run: %w", ErrEntityConflict, &RunExpiredError{RunStatus: status})
	case EventTypeRunCompleted, EventTypeRunFailed:
		return fmt.Errorf("%w: cannot transition a run: %w", ErrEntityConflict, &RunExpiredError{RunStatus: status})
	case EventTypeStepCreated, EventTypeWaitCreated, EventTypeHookCreated, EventTypeAttrSet:
		return fmt.Errorf("%w: cannot record %s: %w", ErrEntityConflict, event.EventType, &RunExpiredError{RunStatus: status})
	case EventTypeStepStarted:
		if StartCreatesStep(event.Data) {
			return fmt.Errorf("%w: cannot create a step: %w", ErrEntityConflict, &RunExpiredError{RunStatus: status})
		}
		return nil
	case EventTypeStepCompleted, EventTypeStepFailed, EventTypeStepRetrying, EventTypeHookReceived, EventTypeHookDisposed:
		return nil
	case EventTypeWaitCompleted:
		return fmt.Errorf("%w: wait %s ended with its run", ErrEventNotFound, event.CorrelationID)
	}
	return &RunExpiredError{RunStatus: status}
}

// FinishedRunHookRefusal returns a *RunExpiredError for a hook_received on
// a run in status that has finished, once its hook was found, or nil.
func FinishedRunHookRefusal(status Status, event EventsCreateRequest) error {
	if event.EventType == EventTypeHookReceived && status.Terminal() {
		return &RunExpiredError{RunStatus: status}
	}
	return nil
}

// CheckResumeDigest returns ErrEventInvalid unless a hook_received's
// ResumePayloadDigest is the digest of its payload, as the SDK's Postgres
// World checks it. An empty digest is not checked.
func CheckResumeDigest(event EventsCreateRequest, digest string) error {
	if digest == "" || event.EventType != EventTypeHookReceived {
		return nil
	}
	if ResumeDigest(DecodeHookReceived(event.Data)) != digest {
		return fmt.Errorf("%w: resume digest does not match its payload", ErrEventInvalid)
	}
	return nil
}

// CheckResumeReplay returns the error a World refuses a hook_received
// repeating the resume ID of an earlier one with, or nil when the World
// answers with the earlier event. hookID and digest are the earlier resume's
// hook and payload digest. A resume ID names one resume of one hook, and its
// payload, when both resumes carry a digest: another is refused with
// ErrEntityConflict.
func CheckResumeReplay(event EventsCreateRequest, resumeDigest string, hookID HookID, digest string) error {
	if string(hookID) != event.CorrelationID {
		return fmt.Errorf("%w: resume ID already recorded for hook %s", ErrEntityConflict, hookID)
	}
	if resumeDigest != "" && digest != "" && resumeDigest != digest {
		return fmt.Errorf("%w: resume ID already recorded with another payload", ErrEntityConflict)
	}
	return nil
}

// Run ID time limits of a run's creation, which CheckRunCreation checks.
const (
	// RunIDMaxAge is how far in the past a new run's ID may have been minted.
	RunIDMaxAge = 24 * time.Hour
	// RunIDMaxLead is how far in the future a new run's ID may be minted.
	RunIDMaxLead = 5 * time.Minute
)

// CheckRunCreation returns the error a World refuses the creation input
// describes with, or nil. The run ID must be wrun_ and a ULID minted within
// RunIDMaxAge before now and RunIDMaxLead after it, unless the run is
// created FromRunStarted: otherwise ErrEventInvalid, or ErrStartHookRejected
// for a run with a start hook. Its attributes must be within the limits of
// CheckAttributes, or it returns ErrAttributeInvalid.
func CheckRunCreation(input EventRunCreatedRequest, now time.Time) error {
	if !input.FromRunStarted {
		refused := ErrEventInvalid
		if input.StartHook != nil {
			refused = ErrStartHookRejected
		}
		minted, ok := runIDTime(input.RunID)
		switch {
		case !ok:
			return fmt.Errorf("%w: run ID %q is not wrun_ and a ULID", refused, input.RunID)
		case now.Sub(minted) > RunIDMaxAge:
			return fmt.Errorf("%w: run ID %s was minted %s ago, over %s", refused, input.RunID, now.Sub(minted).Round(time.Second), RunIDMaxAge)
		case minted.Sub(now) > RunIDMaxLead:
			return fmt.Errorf("%w: run ID %s is minted %s ahead, over %s", refused, input.RunID, minted.Sub(now).Round(time.Second), RunIDMaxLead)
		}
	}
	return CheckAttributes(input.Attributes, input.AllowReservedAttributes)
}

// CheckAttributeChanges returns an error matching ErrAttributeInvalid
// unless an attr_set's changes may apply to a run's attributes: each key and
// value within the limits of CheckAttributes, each key changed once, and at
// most MaxAttributesPerRun attributes after the changes.
func CheckAttributeChanges(attributes map[string]string, changes []AttributeChange, allowReserved bool) error {
	for _, change := range changes {
		if err := checkAttributeKey(change.Key, allowReserved); err != nil {
			return err
		}
		if change.Value != nil && len(*change.Value) > MaxAttributeValueBytes {
			return attributeError(fmt.Sprintf("Attribute value byte length %d exceeds limit %d", len(*change.Value), MaxAttributeValueBytes))
		}
	}
	seen := make(map[string]bool, len(changes))
	count := len(attributes)
	for _, change := range changes {
		if seen[change.Key] {
			return attributeError(fmt.Sprintf("Attribute key %s appears more than once in the same batch", jsonString(change.Key)))
		}
		seen[change.Key] = true
		_, exists := attributes[change.Key]
		switch {
		case change.Value == nil && exists:
			count--
		case change.Value != nil && !exists:
			count++
		}
	}
	if count > MaxAttributesPerRun {
		return attributeError(fmt.Sprintf("Run attribute count would exceed limit %d (post-merge %d)", MaxAttributesPerRun, count))
	}
	return nil
}

// MaxAttrSetDataBytes is the most JSON bytes an attr_set's Data may take.
const MaxAttrSetDataBytes = 8192

// AttrSetDataSize returns the size MaxAttrSetDataBytes limits: the bytes of
// an attr_set's Data as JSON that writes <, > and & as themselves, however
// data escapes them.
func AttrSetDataSize(data []byte) int {
	var value any
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if decoder.Decode(&value) != nil {
		return len(data)
	}
	var plain bytes.Buffer
	encoder := json.NewEncoder(&plain)
	encoder.SetEscapeHTML(false)
	if encoder.Encode(value) != nil {
		return len(data)
	}
	return plain.Len() - 1 // Encode ends with a newline.
}

// CheckAttrSet returns ErrAttributeInvalid unless the attr_set Data is within
// MaxAttrSetDataBytes and may apply to a run's attributes.
func CheckAttrSet(attributes map[string]string, data []byte) error {
	if size := AttrSetDataSize(data); size > MaxAttrSetDataBytes {
		return attributeError(fmt.Sprintf("Attribute eventData exceeds limit %d UTF-8 JSON bytes (received %d bytes). Split the changes into smaller setAttributes() calls.", MaxAttrSetDataBytes, size))
	}
	var set DataAttrSet
	if err := json.Unmarshal(data, &set); err != nil {
		return fmt.Errorf("%w: attr_set data: %v", ErrEventInvalid, err)
	}
	return CheckAttributeChanges(attributes, set.Changes, set.AllowReservedAttributes)
}

// checkStepStart returns a *TooEarlyError for a step_started of a step whose
// retry is due at retryAfter, while now is before it, or nil.
func checkStepStart(retryAfter *time.Time, now time.Time) error {
	if retryAfter == nil || !now.Before(*retryAfter) {
		return nil
	}
	return &TooEarlyError{RetryAfter: retryAfter.Sub(now)}
}

// CheckStepEvent returns the error a World refuses a step event with, or
// nil. exists, status, and retryAfter describe the event's step, and
// runStatus its run.
//
//   - A step_created of a step that exists, and an inline step's creating
//     step_started of one, are refused with ErrEntityConflict.
//   - Any other step event is refused with ErrStepNotFound without its step,
//     and with ErrEntityConflict when the step has finished.
//   - On a finished run, a step_started, and a step_failed of a step that is
//     not running, are refused with a *RunExpiredError. A step_completed
//     and a step_retrying are not checked against the run.
//   - A step_started before the step's retry is due is refused with a
//     *TooEarlyError.
func CheckStepEvent(event EventsCreateRequest, exists bool, status Status, retryAfter *time.Time, runStatus Status, now time.Time) error {
	switch event.EventType {
	case EventTypeStepCreated:
		if exists {
			return fmt.Errorf("%w: step %s already created", ErrEntityConflict, event.CorrelationID)
		}
		return nil
	case EventTypeStepStarted, EventTypeStepCompleted, EventTypeStepFailed, EventTypeStepRetrying:
	default:
		return nil
	}
	creates := event.EventType == EventTypeStepStarted && StartCreatesStep(event.Data)
	switch {
	case creates && exists:
		return fmt.Errorf("%w: step %s already created", ErrEntityConflict, event.CorrelationID)
	case creates:
		return nil
	case !exists:
		return fmt.Errorf("%w: step %s", ErrStepNotFound, event.CorrelationID)
	case status.Terminal():
		return fmt.Errorf("%w: step %s is %s", ErrEntityConflict, event.CorrelationID, status)
	case runStatus.Terminal() && (event.EventType == EventTypeStepStarted || event.EventType == EventTypeStepFailed && status != StatusRunning):
		return &RunExpiredError{RunStatus: runStatus}
	case event.EventType == EventTypeStepStarted:
		return checkStepStart(retryAfter, now)
	}
	return nil
}

// CheckWaitCompletion returns ErrWaitCompletionOutOfBand for a
// wait_completed written out of band to a run of spec version SpecVersion or
// later.
func CheckWaitCompletion(event EventsCreateRequest, inBand bool, runSpecVersion int) error {
	if event.EventType == EventTypeWaitCompleted && !inBand && runSpecVersion >= SpecVersion {
		return ErrWaitCompletionOutOfBand
	}
	return nil
}

// CheckRunSpecVersion returns a *RunNotSupportedError for an event on a
// run whose spec version, version, is newer than SpecVersionLocks, or nil.
func CheckRunSpecVersion(runID RunID, version int) error {
	if version > SpecVersionLocks {
		return &RunNotSupportedError{RunSpecVersion: version, WorldSpecVersion: SpecVersionLocks}
	}
	return nil
}

// attributeError is a run attribute outside the limits, with the SDK's
// message. It matches ErrAttributeInvalid.
type attributeError string

func (e attributeError) Error() string { return string(e) }

func (e attributeError) Is(target error) bool { return target == ErrAttributeInvalid }

// checkAttributeKey returns an attributeError unless key is a valid
// attribute key.
func checkAttributeKey(key string, allowReserved bool) error {
	units := utf16.Encode([]rune(key))
	switch {
	case key == "":
		return attributeError("Attribute key must not be empty")
	case len(units) > MaxAttributeKeyLength:
		prefix := string(utf16.Decode(units[:32]))
		return attributeError(fmt.Sprintf("Attribute key length %d exceeds limit %d: %s\u2026", len(units), MaxAttributeKeyLength, jsonString(prefix)))
	case !allowReserved && strings.HasPrefix(key, ReservedAttributePrefix):
		return attributeError(fmt.Sprintf("Attribute key %s starts with reserved prefix %q \u2014 that namespace is reserved for framework/library code. Set { allowReservedAttributes: true } only if your caller is framework-level.", jsonString(key), ReservedAttributePrefix))
	}
	return nil
}

// jsonString returns s as a JSON string that writes <, > and & as
// themselves, as JavaScript's JSON.stringify does.
func jsonString(s string) string {
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	_ = encoder.Encode(s)
	return strings.TrimSuffix(buffer.String(), "\n")
}
