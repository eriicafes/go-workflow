package worlds

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// An event's Data is CBOR as the native core writes it: a map of the event
// type's data, its payloads byte strings and its times Unix milliseconds,
// which a World stores as it is and returns as it stored it. The Data* types
// are its JSON view, the form the Workflow SDK's JavaScript Worlds store,
// with payloads in base64 and times in RFC 3339; EventDataJSON and
// EventDataFromJSON convert between the two, and MarshalEventData and
// UnmarshalEventData read and write the view.

// eventPayloadFields names the payload field of each event type's Data.
// Other fields are metadata.
var eventPayloadFields = map[EventType]string{
	EventTypeRunCreated:    "input",
	EventTypeRunStarted:    "input",
	EventTypeRunCompleted:  "output",
	EventTypeRunFailed:     "error",
	EventTypeStepCreated:   "input",
	EventTypeStepStarted:   "input",
	EventTypeStepCompleted: "result",
	EventTypeStepFailed:    "error",
	EventTypeStepRetrying:  "error",
	EventTypeHookCreated:   "metadata",
	EventTypeHookReceived:  "payload",
}

// ResolveEventData returns the Data an event of eventType carries under
// resolve. EventsResolveDataNone removes the type's payload field and keeps
// its metadata, such as a step's name; a run_created or step_created keeps
// its input empty, as the core reads it. Data that is not a map, or has no
// field left, is removed. Other resolve values return data unchanged.
func ResolveEventData(eventType EventType, data []byte, resolve EventsResolveData) []byte {
	return stripEventData(eventType, data, resolve, false)
}

func stripEventData(eventType EventType, data []byte, resolve EventsResolveData, startHookMetadata bool) []byte {
	field, ok := eventPayloadFields[eventType]
	if resolve != EventsResolveDataNone || len(data) == 0 || !ok {
		return data
	}
	var object map[string]any
	if protocol.Unmarshal(data, &object) != nil {
		return nil
	}
	if _, set := object[field]; !set && !(startHookMetadata && object["startHook"] != nil) {
		return data
	}
	if emptyInput(eventType) {
		object[field] = []byte{}
	} else {
		delete(object, field)
	}
	if hook, ok := object["startHook"].(map[string]any); ok && startHookMetadata && eventType == EventTypeRunCreated {
		// A start hook's metadata is user data, but its token and retention
		// are not.
		delete(hook, "metadata")
	}
	if len(object) == 0 {
		return nil
	}
	stripped, err := protocol.Marshal(object)
	if err != nil {
		return nil
	}
	return stripped
}

// EventPayload returns the payload a run, step, or hook view exposes from the
// event that recorded it, or nil for other events. A run's Input comes from
// run_created, its Output from run_completed and its Error from run_failed. A
// step's Input comes from step_created or an inline step's first
// step_started, its Output from step_completed and its Error from step_failed
// or step_retrying. A hook's Metadata comes from hook_created.
func EventPayload(event Event) []byte {
	var payload protocol.Payload
	switch event.EventType {
	case EventTypeRunCreated:
		var data protocol.RunCreatedData
		_ = protocol.Unmarshal(event.Data, &data)
		payload = data.Input
	case EventTypeRunCompleted:
		return DecodeRunCompleted(event.Data)
	case EventTypeRunFailed:
		return DecodeRunFailed(event.Data)
	case EventTypeStepCreated:
		var data protocol.StepCreatedData
		_ = protocol.Unmarshal(event.Data, &data)
		payload = data.Input
	case EventTypeStepStarted:
		var data protocol.StepStartedData
		_ = protocol.Unmarshal(event.Data, &data)
		payload = data.Input
	case EventTypeStepCompleted:
		var data protocol.StepResultData
		_ = protocol.Unmarshal(event.Data, &data)
		payload = data.Result
	case EventTypeStepFailed, EventTypeStepRetrying:
		var data protocol.StepResultData
		_ = protocol.Unmarshal(event.Data, &data)
		payload = data.Error
	case EventTypeHookCreated:
		var data protocol.HookCreatedData
		_ = protocol.Unmarshal(event.Data, &data)
		payload = data.Metadata
	}
	if len(payload) == 0 {
		return nil
	}
	return payload
}

// EventPayloadFields returns, by event type, the Data field holding user
// data.
func EventPayloadFields() map[EventType]string {
	return maps.Clone(eventPayloadFields)
}

// ScrubEventData returns event Data without its user data, as deleting a
// run's data leaves it: the payload field of eventType is removed, or left
// empty on a run_created or step_created, and its metadata, such as a step's
// name or a hook's token, is kept. A run_created also loses its start hook's
// metadata.
func ScrubEventData(eventType EventType, data []byte) []byte {
	return stripEventData(eventType, data, EventsResolveDataNone, true)
}

// ResolveEvents applies ResolveEventData to each event's Data in place and
// returns events.
func ResolveEvents(events []Event, resolve EventsResolveData) []Event {
	for index := range events {
		events[index].Data = ResolveEventData(events[index].EventType, events[index].Data, resolve)
	}
	return events
}

// DataRunCreated is the Data of a run_created event.
type DataRunCreated struct {
	WorkflowName string `json:"workflowName" cbor:"workflowName"`
	// Input is the run's argument list, [input], as a payload.
	Input []byte `json:"input" cbor:"input"`
	// Attributes is left out when the run has none, and DeploymentID is
	// always recorded.
	Attributes   map[string]string `json:"attributes,omitempty" cbor:"attributes,omitempty"`
	DeploymentID string            `json:"deploymentId" cbor:"deploymentId"`
	// EncryptionPublicKey is the run's X25519 public key in base64, which
	// writers outside the run seal payloads to. It is set when the run's
	// payloads are encrypted.
	EncryptionPublicKey string `json:"encryptionPublicKey,omitempty" cbor:"encryptionPublicKey,omitempty"`
	// ExecutionContext is the run's executionContext.
	ExecutionContext map[string]any `json:"executionContext,omitempty" cbor:"executionContext,omitempty"`
	// StartHook is the hook created with the run.
	StartHook *StartHook `json:"startHook,omitempty" cbor:"startHook,omitempty"`
	// AllowReservedAttributes permits Attributes keys that start with
	// ReservedAttributePrefix.
	AllowReservedAttributes bool `json:"allowReservedAttributes,omitempty" cbor:"allowReservedAttributes,omitempty"`
}

// ExecutionContextReplayedFromRunID is the executionContext key naming the
// run a run was replayed from, so tools link the replay to its source.
const ExecutionContextReplayedFromRunID = "replayedFromRunId"

// ExecutionContextWorkflowCoreVersion and ExecutionContextFeatures are the
// executionContext keys every started run records: the version of the
// go-workflow release that started it, and its features,
// {"encryption": bool}, which say whether its payloads are encrypted.
const (
	// ExecutionContextTraceCarrier is the executionContext key holding the
	// trace context a run was started in, as a propagation carrier.
	ExecutionContextTraceCarrier        = "traceCarrier"
	ExecutionContextWorkflowCoreVersion = "workflowCoreVersion"
	ExecutionContextFeatures            = "features"
	// ExecutionContextNodeVersion is the executionContext key a Workflow
	// SDK run records the Node.js version of its creating deployment under.
	ExecutionContextNodeVersion = "nodeVersion"
)

// RunCreatedData returns the Data of the run_created event of input.
func RunCreatedData(input EventRunCreatedRequest) ([]byte, error) {
	data := protocol.RunCreatedData{
		WorkflowName:            input.WorkflowName,
		Input:                   input.Input,
		Attributes:              input.Attributes,
		DeploymentID:            input.DeploymentID,
		EncryptionPublicKey:     input.EncryptionPublicKey,
		ExecutionContext:        input.ExecutionContext,
		AllowReservedAttributes: input.AllowReservedAttributes,
	}
	if data.Input == nil {
		data.Input = protocol.Payload{}
	}
	if hook := startHookOf(input); hook != nil {
		data.StartHook = &protocol.StartHook{Token: hook.Token, Metadata: hook.Metadata, TokenRetentionUntil: optionalMillis(hook.TokenRetentionUntil)}
		if hook.HookID != "" {
			data.StartHook.HookID = new(protocol.HookID(hook.HookID))
		}
	}
	return protocol.Marshal(data)
}

// NewEventRunCreatedRequest returns the run creation of run runID that
// event, a run_created, carries in its Data. It returns an error wrapping
// ErrEventInvalid when the Data is not a run_created's.
func NewEventRunCreatedRequest(runID RunID, event EventsCreateRequest) (EventRunCreatedRequest, error) {
	var data protocol.RunCreatedData
	if len(event.Data) > 0 {
		if err := protocol.Unmarshal(event.Data, &data); err != nil {
			return EventRunCreatedRequest{}, fmt.Errorf("%w: run_created: %w", ErrEventInvalid, err)
		}
	}
	request := EventRunCreatedRequest{
		RunID: runID, WorkflowName: data.WorkflowName, Input: data.Input, Attributes: data.Attributes,
		DeploymentID: data.DeploymentID, EncryptionPublicKey: data.EncryptionPublicKey, ExecutionContext: data.ExecutionContext,
		AllowReservedAttributes: data.AllowReservedAttributes, SpecVersion: event.SpecVersion,
	}
	if hook := data.StartHook; hook != nil {
		request.StartHook = &StartHook{Token: hook.Token, Metadata: hook.Metadata, TokenRetentionUntil: optionalTime(hook.TokenRetentionUntil)}
		if hook.HookID != nil {
			request.StartHook.HookID = HookID(*hook.HookID)
		}
	}
	return request, nil
}

// DataRunCompleted is the Data of a run_completed event.
type DataRunCompleted struct {
	// Output is the run's output as a payload.
	Output []byte `json:"output,omitempty" cbor:"output,omitempty"`
}

// DecodeRunCompleted returns the Output of run_completed event Data, or nil
// when data is not a run_completed's.
func DecodeRunCompleted(data []byte) []byte {
	var completed protocol.RunCompletedData
	if protocol.Unmarshal(data, &completed) != nil || len(completed.Output) == 0 {
		return nil
	}
	return completed.Output
}

// DataRunFailed is the Data of a run_failed event.
type DataRunFailed struct {
	// Error is the run's error as a payload.
	Error []byte `json:"error,omitempty" cbor:"error,omitempty"`
	// ErrorCode is the category of the error, such as USER_ERROR or
	// MAX_DELIVERIES_EXCEEDED, kept in plain text so tools can sort failures
	// without opening the payload.
	ErrorCode string `json:"errorCode,omitempty" cbor:"errorCode,omitempty"`
}

// DecodeRunFailed returns the Error of run_failed event Data, or nil when data
// is not a run_failed's.
func DecodeRunFailed(data []byte) []byte {
	var failed protocol.RunFailedData
	if protocol.Unmarshal(data, &failed) != nil || len(failed.Error) == 0 {
		return nil
	}
	return failed.Error
}

// EncodeRunFailed returns the Data of a run_failed event for err, its
// payload written with options.
func EncodeRunFailed(err error, options PayloadOptions) ([]byte, error) {
	payload, encodeErr := EncodeErrorPayload(err, options)
	if encodeErr != nil {
		return nil, encodeErr
	}
	return protocol.Marshal(protocol.RunFailedData{Error: payload, ErrorCode: runErrorCode(err)})
}

// RunFailedErrorCode returns the ErrorCode of a run_failed event's Data,
// "" when it has none.
func RunFailedErrorCode(data []byte) string {
	var failed protocol.RunFailedData
	if protocol.Unmarshal(data, &failed) != nil {
		return ""
	}
	return failed.ErrorCode
}

// RunErrorCoder is implemented by an error that names the ErrorCode of the
// run_failed event a run that failed with it records.
type RunErrorCoder interface{ RunErrorCode() string }

// runErrorCode returns the ErrorCode of the error a run failed with.
func runErrorCode(err error) string {
	var coder RunErrorCoder
	coded := errors.As(err, &coder)
	switch {
	case coded && coder.RunErrorCode() == "REPLAY_DIVERGENCE":
		return "REPLAY_DIVERGENCE"
	case errors.Is(err, ErrCorruptedEventLog):
		return "CORRUPTED_EVENT_LOG"
	case errors.Is(err, ErrMaxEventsExceeded):
		return "MAX_EVENTS_EXCEEDED"
	case errors.Is(err, ErrDeploymentMismatch):
		return "DEPLOYMENT_MISMATCH"
	case errors.Is(err, ErrWorkflowNotRegistered):
		return "WORKFLOW_NOT_REGISTERED"
	case coded:
		return coder.RunErrorCode()
	}
	return "USER_ERROR"
}

// DataStepCreated is the Data of a step_created event. The step's options
// and cancellation contexts come from the replay that declares it.
type DataStepCreated struct {
	StepName     string `json:"stepName" cbor:"stepName"`
	WorkflowName string `json:"workflowName,omitempty" cbor:"workflowName,omitempty"`
	// Input is the step's arguments, {args: [input]}, as a payload.
	Input []byte `json:"input" cbor:"input"`
	// Inline reports that the flow runs the step itself. A step_created
	// records a step queued as a step delivery, or one that failed before
	// it started, and an inline step is created by its first step_started.
	// It is always written, false included.
	Inline bool `json:"inline" cbor:"inline"`
	// CreatorMessageID is the queued message of the flow that created the
	// step. A step the workflow declared and never waited for, recorded as
	// its run ends, has none: no message runs it.
	CreatorMessageID string `json:"creatorMessageId,omitempty" cbor:"creatorMessageId,omitempty"`
}

// DataStepStarted is the Data of a step_started event.
type DataStepStarted struct {
	StepName string `json:"stepName,omitempty" cbor:"stepName,omitempty"`
	// Attempt is the attempt the event starts, counting from 1.
	Attempt int `json:"attempt,omitempty" cbor:"attempt,omitempty"`
	// WorkflowName, Input, and Inline are set on the step_started that
	// creates an inline step, which no step_created precedes. Input is the
	// step's arguments, {args: [input]}, as a payload.
	WorkflowName string `json:"workflowName,omitempty" cbor:"workflowName,omitempty"`
	Input        []byte `json:"input,omitempty" cbor:"input,omitempty"`
	Inline       bool   `json:"inline,omitempty" cbor:"inline,omitempty"`
}

// StartCreatesStep reports whether a step_started event's data creates the
// step it starts: an inline step's first step_started, which carries the
// step's name and input with Inline set, and which no step_created precedes.
func StartCreatesStep(data []byte) bool {
	var started protocol.StepStartedData
	return len(data) != 0 && protocol.Unmarshal(data, &started) == nil && started.Inline && started.StepName != ""
}

// DataStepResult is the Data of a step_completed, step_retrying, or
// step_failed event.
type DataStepResult struct {
	StepName string `json:"stepName,omitempty" cbor:"stepName,omitempty"`
	// WorkflowName is set on step_completed.
	WorkflowName string `json:"workflowName,omitempty" cbor:"workflowName,omitempty"`
	// Attempt is the attempt that failed, on step_failed and step_retrying.
	Attempt    int        `json:"attempt,omitempty" cbor:"attempt,omitempty"`
	Result     []byte     `json:"result,omitempty" cbor:"result,omitempty"`
	Error      []byte     `json:"error,omitempty" cbor:"error,omitempty"`
	RetryAfter *time.Time `json:"retryAfter,omitempty" cbor:"retryAfter,omitempty"`
	// CreatorMessageID is set on the step_retrying of an inline step whose
	// next attempt runs as a step delivery: the queued message of the flow
	// that hands it over.
	CreatorMessageID string `json:"creatorMessageId,omitempty" cbor:"creatorMessageId,omitempty"`
	// The fields below are latency telemetry, in milliseconds, which the
	// flow records on the step_completed or step_failed of the first
	// attempt of the first step of a batch it runs inline.
	//
	// TTFS is the time from the run's creation to the start of the first
	// step's function, when nothing but the runtime stood between them.
	TTFS *float64 `json:"ttfs,omitempty" cbor:"ttfs,omitempty"`
	// STSO is the time from the previous step's result to the start of
	// this step's function, when the two ran back to back. StepCount is
	// the number of finished steps and EventCount the number of events in
	// the log when the step was scheduled, and are set with STSO.
	STSO       *float64 `json:"stso,omitempty" cbor:"stso,omitempty"`
	StepCount  int      `json:"stepCount,omitempty" cbor:"stepCount,omitempty"`
	EventCount int      `json:"eventCount,omitempty" cbor:"eventCount,omitempty"`
	// RSFS is the time from the delivery's run_started to the write of
	// the first step's start, set with TTFS.
	RSFS *float64 `json:"rsfs,omitempty" cbor:"rsfs,omitempty"`
	// FinalSchedulingReplay is how long the workflow ran before it
	// scheduled the step.
	FinalSchedulingReplay *float64 `json:"finalSchedulingReplay,omitempty" cbor:"finalSchedulingReplay,omitempty"`
	// Optimizations names the ways the runtime shortened the step's
	// start, such as "turbo".
	Optimizations []string `json:"optimizations,omitempty" cbor:"optimizations,omitempty"`
}

// DataRunCancelled is the Data of a run_cancelled event. A cancellation
// without a reason has no Data.
type DataRunCancelled struct {
	// CancelReason is why the run was cancelled, in plain text of at most
	// MaxCancelReasonLength characters, so tools can show it without
	// opening a payload.
	CancelReason string `json:"cancelReason,omitempty" cbor:"cancelReason,omitempty"`
}

// MaxCancelReasonLength is the most characters a run_cancelled's
// CancelReason may hold.
const MaxCancelReasonLength = 512

// EncodeRunCancelled returns the Data of a run_cancelled event with reason:
// nil without one. It returns ErrEventInvalid for a reason longer than
// MaxCancelReasonLength.
func EncodeRunCancelled(reason string) ([]byte, error) {
	if reason == "" {
		return nil, nil
	}
	if units := len(utf16.Encode([]rune(reason))); units > MaxCancelReasonLength {
		return nil, fmt.Errorf("%w: cancel reason is %d characters, over the limit of %d", ErrEventInvalid, units, MaxCancelReasonLength)
	}
	return protocol.Marshal(protocol.RunCancelledData{CancelReason: reason})
}

// RunCancelReason returns the CancelReason of a run_cancelled event's Data,
// "" when it has none.
func RunCancelReason(data []byte) string {
	var cancelled protocol.RunCancelledData
	if len(data) == 0 || protocol.Unmarshal(data, &cancelled) != nil {
		return ""
	}
	return cancelled.CancelReason
}

// DataWaitCreated is the Data of a wait_created event. The wait's
// cancellation contexts come from the replay.
type DataWaitCreated struct {
	ResumeAt time.Time `json:"resumeAt" cbor:"resumeAt"`
	// CreatorMessageID is the queued message of the flow that created the
	// wait, whose chain of timer messages arms it.
	CreatorMessageID string `json:"creatorMessageId,omitempty" cbor:"creatorMessageId,omitempty"`
}

// DataWaitCompleted is the Data of a wait_completed event.
type DataWaitCompleted struct {
	// ResumeAt is when the wait was due, as its wait_created records it.
	ResumeAt *time.Time `json:"resumeAt,omitempty" cbor:"resumeAt,omitempty"`
}

// DataHookCreated is the Data of a hook_created or hook_conflict event.
// IsWebhook is always recorded on a hook_created, and Data without it reads
// as a webhook. A hook_conflict, which has a ConflictingRunID, records only
// that and the token.
type DataHookCreated struct {
	Token     string `json:"token" cbor:"token"`
	Metadata  []byte `json:"metadata,omitempty" cbor:"metadata,omitempty"`
	IsWebhook bool   `json:"isWebhook" cbor:"isWebhook"`
	IsSystem  bool   `json:"isSystem,omitempty" cbor:"isSystem,omitempty"`
	// TokenRetentionUntil reserves the token until this time, including
	// after the run ends.
	TokenRetentionUntil *time.Time       `json:"tokenRetentionUntil,omitempty" cbor:"tokenRetentionUntil,omitempty"`
	Force               bool             `json:"force,omitempty" cbor:"force,omitempty"`
	ForceClaimedFrom    *HookClaimedFrom `json:"forceClaimedFrom,omitempty" cbor:"forceClaimedFrom,omitempty"`
	ConflictingRunID    RunID            `json:"conflictingRunId,omitempty" cbor:"conflictingRunId,omitempty"`
}

// MarshalJSON records a conflict as its token and the run holding it.
func (d DataHookCreated) MarshalJSON() ([]byte, error) {
	if d.ConflictingRunID != "" {
		return json.Marshal(struct {
			Token            string `json:"token"`
			ConflictingRunID RunID  `json:"conflictingRunId"`
		}{d.Token, d.ConflictingRunID})
	}
	type plain DataHookCreated
	return json.Marshal(plain(d))
}

// UnmarshalJSON reads Data without isWebhook as a webhook's.
func (d *DataHookCreated) UnmarshalJSON(data []byte) error {
	type plain DataHookCreated
	value := plain{IsWebhook: true}
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	*d = DataHookCreated(value)
	return nil
}

// DataHookReceived is the Data of a hook_received event.
type DataHookReceived struct {
	// Payload is the value sent to the hook as a payload. A webhook
	// receives a WebhookRequest.
	Payload []byte `json:"payload,omitempty" cbor:"payload,omitempty"`
	// WorkflowName is the workflow of the hook's run.
	WorkflowName string `json:"workflowName,omitempty" cbor:"workflowName,omitempty"`
	// Token is the token the payload was sent to, which a resume records.
	Token string `json:"token,omitempty" cbor:"token,omitempty"`
}

// EncodeHookReceived returns the Data of a hook_received event carrying
// payload to a hook of a run of workflowName.
func EncodeHookReceived(payload []byte, workflowName string) ([]byte, error) {
	return protocol.Marshal(protocol.HookReceivedData{Payload: payload, WorkflowName: workflowName})
}

// DecodeHookReceived returns the Payload of hook_received event Data, or nil
// when data is not a hook_received's.
func DecodeHookReceived(data []byte) []byte {
	var received protocol.HookReceivedData
	if protocol.Unmarshal(data, &received) != nil || len(received.Payload) == 0 {
		return nil
	}
	return received.Payload
}

// DataHookDisposed is the Data of a hook_disposed event. Token is the
// token the hook released. ForceClaimedBy is set when another hook took the
// token with a forced claim.
type DataHookDisposed struct {
	Token          string           `json:"token,omitempty" cbor:"token,omitempty"`
	ForceClaimedBy *HookClaimedFrom `json:"forceClaimedBy,omitempty" cbor:"forceClaimedBy,omitempty"`
}

// DataAttrSet is the Data of an attr_set event. AllowReservedAttributes
// records that the writer permitted keys with the reserved prefix.
type DataAttrSet struct {
	Changes                 []AttributeChange `json:"changes" cbor:"changes"`
	Writer                  AttributeWriter   `json:"writer" cbor:"writer"`
	AllowReservedAttributes bool              `json:"allowReservedAttributes,omitempty" cbor:"allowReservedAttributes,omitempty"`
}

// EncodeAttrSet returns the Data of the attr_set event that applies input.
func EncodeAttrSet(input RunsSetAttributesParams) ([]byte, error) {
	data := protocol.AttrSetData{
		Changes:                 make([]protocol.AttributeChange, len(input.Changes)),
		Writer:                  protocol.AttributeWriter{Type: AttributeWriterWorkflow},
		AllowReservedAttributes: input.AllowReservedAttributes,
	}
	for i, change := range input.Changes {
		data.Changes[i] = protocol.AttributeChange{Key: change.Key, Value: change.Value}
	}
	if writer := input.Writer; writer != nil {
		data.Writer.Type = writer.Type
		if writer.StepID != "" {
			data.Writer.StepID = new(protocol.StepID(writer.StepID))
		}
		if writer.Attempt != 0 {
			data.Writer.Attempt = new(uint32(writer.Attempt))
		}
	}
	return protocol.Marshal(data)
}

// AttributeWriter names what set run attributes: the workflow, or one
// attempt of a step.
type AttributeWriter struct {
	// Type is AttributeWriterWorkflow or AttributeWriterStep.
	Type    string `json:"type" cbor:"type"`
	StepID  StepID `json:"stepId,omitempty" cbor:"stepId,omitempty"`
	Attempt int    `json:"attempt,omitempty" cbor:"attempt,omitempty"`
}

// AttributeWriter types.
const (
	AttributeWriterWorkflow = "workflow"
	AttributeWriterStep     = "step"
)

// EventDataJSON returns an event's Data in JSON, as the Workflow SDK's
// JavaScript Worlds store it: payloads in base64, times in RFC 3339 with
// milliseconds, and the empty input a run_created or step_created keeps
// when its data is removed left out. Empty Data returns nil.
func EventDataJSON(eventType EventType, data []byte) ([]byte, error) {
	if len(data) == 0 {
		return nil, nil
	}
	var value any
	if err := protocol.Unmarshal(data, &value); err != nil {
		return nil, fmt.Errorf("%w: %s data: %w", ErrEventInvalid, eventType, err)
	}
	if object, ok := value.(map[string]any); ok && emptyInput(eventType) {
		if input, ok := object["input"].([]byte); ok && len(input) == 0 {
			delete(object, "input")
		}
	}
	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(toJSON(value, dataKind(eventType))); err != nil {
		return nil, fmt.Errorf("%w: %s data: %w", ErrEventInvalid, eventType, err)
	}
	return bytes.TrimSuffix(out.Bytes(), []byte("\n")), nil
}

// EventDataFromJSON returns an event's JSON Data, as EventDataJSON writes
// it, in the CBOR a World stores: payloads become byte strings, times tag 1
// times, null members are left out, and a run_created or
// step_created without input has it empty. Empty Data returns nil.
func EventDataFromJSON(eventType EventType, data []byte) ([]byte, error) {
	if len(data) == 0 {
		return nil, nil
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, fmt.Errorf("%w: %s data is not JSON: %v", ErrEventInvalid, eventType, err)
	}
	if decoder.More() {
		return nil, fmt.Errorf("%w: %s data is not one JSON value", ErrEventInvalid, eventType)
	}
	converted, err := fromJSON(value, dataKind(eventType))
	if err != nil {
		return nil, fmt.Errorf("%w: %s data: %w", ErrEventInvalid, eventType, err)
	}
	if object, ok := converted.(map[string]any); ok {
		for name, member := range object {
			if member == nil {
				delete(object, name)
			}
		}
		if _, set := object["input"]; !set && emptyInput(eventType) {
			object["input"] = []byte{}
		}
	}
	return protocol.Marshal(converted)
}

// MarshalEventData returns the Data of an event of eventType whose JSON view
// value is, such as a DataStepResult.
func MarshalEventData(eventType EventType, value any) ([]byte, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	return EventDataFromJSON(eventType, data)
}

// UnmarshalEventData decodes the JSON view of an event's Data into value,
// such as a *DataStepResult.
func UnmarshalEventData(eventType EventType, data []byte, value any) error {
	text, err := EventDataJSON(eventType, data)
	if err != nil {
		return err
	}
	if text == nil {
		text = []byte("null")
	}
	return json.Unmarshal(text, value)
}

// emptyInput reports whether event Data of eventType keeps its input empty
// when it has none, as the core reads a run_created and a step_created.
func emptyInput(eventType EventType) bool {
	return eventType == EventTypeRunCreated || eventType == EventTypeStepCreated
}

// dataKind returns the kind of the data of an event of eventType, which the
// protocol's schema names.
func dataKind(eventType EventType) string {
	if name := protocol.ContentTypes["Event"][string(eventType)]; name != "" {
		return "object:" + name
	}
	return ""
}

// memberKind returns the kind of a member of a value of kind.
func memberKind(kind, name string) string {
	if object, ok := strings.CutPrefix(kind, "object:"); ok {
		return protocol.FieldKinds[object][name]
	}
	if value, ok := strings.CutPrefix(kind, "map:"); ok {
		return value
	}
	return ""
}

// itemKind returns the kind of the items of a list of kind.
func itemKind(kind string) string {
	item, ok := strings.CutPrefix(kind, "array:")
	if !ok {
		return ""
	}
	return item
}

// fromJSON returns a JSON value of kind in the protocol's form.
func fromJSON(value any, kind string) (any, error) {
	switch value := value.(type) {
	case json.Number:
		if integer, err := strconv.ParseInt(string(value), 10, 64); err == nil {
			return integer, nil
		}
		if integer, err := strconv.ParseUint(string(value), 10, 64); err == nil {
			return integer, nil
		}
		return value.Float64()
	case string:
		switch kind {
		case "bytes":
			return base64.StdEncoding.DecodeString(value)
		case "time":
			parsed, err := time.Parse(time.RFC3339Nano, value)
			if err != nil {
				return nil, err
			}
			return protocol.Timestamp(parsed.UnixMilli()), nil
		}
		return value, nil
	case []any:
		for index, element := range value {
			converted, err := fromJSON(element, itemKind(kind))
			if err != nil {
				return nil, err
			}
			value[index] = converted
		}
		return value, nil
	case map[string]any:
		for name, element := range value {
			converted, err := fromJSON(element, memberKind(kind, name))
			if err != nil {
				return nil, fmt.Errorf("%s: %w", name, err)
			}
			value[name] = converted
		}
		return value, nil
	}
	return value, nil
}

// toJSON returns a protocol value of kind in its JSON form.
func toJSON(value any, kind string) any {
	switch value := value.(type) {
	case protocol.Timestamp:
		return isoTime(int64(value))
	case uint64:
		if kind == "time" {
			return isoTime(int64(min(value, math.MaxInt64)))
		}
	case int64:
		if kind == "time" {
			return isoTime(value)
		}
	case []byte:
		return base64.StdEncoding.EncodeToString(value)
	case []any:
		for index, element := range value {
			value[index] = toJSON(element, itemKind(kind))
		}
	case map[string]any:
		for name, element := range value {
			value[name] = toJSON(element, memberKind(kind, name))
		}
	}
	return value
}

// isoTime formats Unix milliseconds as JavaScript's Date.toISOString does:
// UTC, always with milliseconds. A time past the year 9999 is held at its
// end, the latest time RFC 3339 writes.
func isoTime(ms int64) string {
	return time.UnixMilli(min(ms, maxISOTime)).UTC().Format("2006-01-02T15:04:05.000Z")
}

// maxISOTime is the end of the year 9999 in Unix milliseconds.
const maxISOTime = 253402300799999

func optionalMillis(t *time.Time) *protocol.Timestamp {
	if t == nil {
		return nil
	}
	return new(protocol.Timestamp(t.UnixMilli()))
}

func optionalTime(ms *protocol.Timestamp) *time.Time {
	if ms == nil {
		return nil
	}
	return new(time.UnixMilli(int64(*ms)).UTC())
}
