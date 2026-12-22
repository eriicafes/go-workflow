package worlds

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"strconv"
	"time"
	"unicode/utf16"

	"github.com/fxamacker/cbor/v2"
)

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
// its metadata, such as a step's name. Data that is not a JSON object, or
// has no field left, is removed. Other resolve values return data unchanged.
func ResolveEventData(eventType EventType, data []byte, resolve EventsResolveData) []byte {
	return stripEventData(eventType, data, resolve, false)
}

func stripEventData(eventType EventType, data []byte, resolve EventsResolveData, startHookMetadata bool) []byte {
	field, ok := eventPayloadFields[eventType]
	if resolve != EventsResolveDataNone || len(data) == 0 || !ok {
		return data
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(data, &object); err != nil {
		return nil
	}
	delete(object, field)
	if raw, ok := object["startHook"]; ok && startHookMetadata && eventType == EventTypeRunCreated {
		// A start hook's metadata is user data, but its token and retention
		// are not.
		var hook map[string]json.RawMessage
		if json.Unmarshal(raw, &hook) == nil {
			delete(hook, "metadata")
			object["startHook"], _ = json.Marshal(hook)
		}
	}
	if len(object) == 0 {
		return nil
	}
	stripped, err := json.Marshal(object)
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
	switch event.EventType {
	case EventTypeRunCreated:
		var data DataRunCreated
		_ = json.Unmarshal(event.Data, &data)
		return data.Input
	case EventTypeRunCompleted:
		return DecodeRunCompleted(event.Data)
	case EventTypeRunFailed:
		return DecodeRunFailed(event.Data)
	case EventTypeStepCreated:
		var data DataStepCreated
		_ = json.Unmarshal(event.Data, &data)
		return data.Input
	case EventTypeStepStarted:
		var data DataStepStarted
		_ = json.Unmarshal(event.Data, &data)
		return data.Input
	case EventTypeStepCompleted:
		var data DataStepResult
		_ = json.Unmarshal(event.Data, &data)
		return data.Result
	case EventTypeStepFailed, EventTypeStepRetrying:
		var data DataStepResult
		_ = json.Unmarshal(event.Data, &data)
		return data.Error
	case EventTypeHookCreated:
		var data DataHookCreated
		_ = json.Unmarshal(event.Data, &data)
		return data.Metadata
	}
	return nil
}

// EventPayloadFields returns, by event type, the Data field holding user
// data.
func EventPayloadFields() map[EventType]string {
	return maps.Clone(eventPayloadFields)
}

// ScrubEventData returns event Data without its user data, as deleting a
// run's data leaves it: the payload field of eventType is removed and its
// metadata, such as a step's name or a hook's token, is kept. A run_created
// also loses its start hook's metadata.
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
	return json.Marshal(DataRunCreated{
		WorkflowName:            input.WorkflowName,
		Input:                   input.Input,
		Attributes:              input.Attributes,
		DeploymentID:            input.DeploymentID,
		EncryptionPublicKey:     input.EncryptionPublicKey,
		ExecutionContext:        input.ExecutionContext,
		StartHook:               startHookOf(input),
		AllowReservedAttributes: input.AllowReservedAttributes,
	})
}

// NewEventRunCreatedRequest returns the run creation of run runID that
// event, a run_created, carries in its Data. It returns an error wrapping
// ErrEventInvalid when the Data is not a DataRunCreated.
func NewEventRunCreatedRequest(runID RunID, event EventsCreateRequest) (EventRunCreatedRequest, error) {
	var data DataRunCreated
	if len(event.Data) > 0 {
		if err := json.Unmarshal(event.Data, &data); err != nil {
			return EventRunCreatedRequest{}, fmt.Errorf("%w: run_created: %w", ErrEventInvalid, err)
		}
	}
	return EventRunCreatedRequest{
		RunID: runID, WorkflowName: data.WorkflowName, Input: data.Input, Attributes: data.Attributes,
		DeploymentID: data.DeploymentID, EncryptionPublicKey: data.EncryptionPublicKey, ExecutionContext: data.ExecutionContext,
		StartHook: data.StartHook, AllowReservedAttributes: data.AllowReservedAttributes, SpecVersion: event.SpecVersion,
	}, nil
}

// DataRunCompleted is the Data of a run_completed event.
type DataRunCompleted struct {
	// Output is the run's output as a payload.
	Output []byte `json:"output,omitempty" cbor:"output,omitempty"`
}

// DecodeRunCompleted returns the Output of run_completed event Data, or nil
// when data is not a DataRunCompleted.
func DecodeRunCompleted(data []byte) []byte {
	var completed DataRunCompleted
	if json.Unmarshal(data, &completed) != nil {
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
// is not a DataRunFailed.
func DecodeRunFailed(data []byte) []byte {
	var failed DataRunFailed
	if json.Unmarshal(data, &failed) != nil {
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
	return json.Marshal(DataRunFailed{Error: payload, ErrorCode: runErrorCode(err)})
}

// RunFailedErrorCode returns the ErrorCode of a run_failed event's Data,
// "" when it has none.
func RunFailedErrorCode(data []byte) string {
	var failed DataRunFailed
	if json.Unmarshal(data, &failed) != nil {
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
	var started DataStepStarted
	return len(data) != 0 && json.Unmarshal(data, &started) == nil && started.Inline && started.StepName != ""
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
	return json.Marshal(DataRunCancelled{CancelReason: reason})
}

// RunCancelReason returns the CancelReason of a run_cancelled event's Data,
// "" when it has none.
func RunCancelReason(data []byte) string {
	var cancelled DataRunCancelled
	if len(data) == 0 || json.Unmarshal(data, &cancelled) != nil {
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
	return json.Marshal(DataHookReceived{Payload: payload, WorkflowName: workflowName})
}

// DecodeHookReceived returns the Payload of hook_received event Data, or nil
// when data is not a DataHookReceived.
func DecodeHookReceived(data []byte) []byte {
	var received DataHookReceived
	if json.Unmarshal(data, &received) != nil {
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

// WorkflowAttrSet reports whether an attr_set's Data was written by the
// workflow, whose attribute writes are recorded once per correlation ID.
func WorkflowAttrSet(data []byte) bool {
	var set DataAttrSet
	return json.Unmarshal(data, &set) == nil && set.Writer.Type == AttributeWriterWorkflow
}

// EncodeAttrSet returns the Data of the attr_set event that applies input.
func EncodeAttrSet(input RunsSetAttributesParams) ([]byte, error) {
	data := DataAttrSet{Changes: input.Changes, Writer: AttributeWriter{Type: AttributeWriterWorkflow}, AllowReservedAttributes: input.AllowReservedAttributes}
	if input.Writer != nil {
		data.Writer = *input.Writer
	}
	return json.Marshal(data)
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

// The local and Postgres Worlds store an event's Data as CBOR rather than
// JSON: payload fields become raw byte strings instead of base64, and
// serialized payload bytes are kept as they are. The encoding is this
// package's own, and no JavaScript World reads it.
//
// Data that decodes strictly into its event type's Data struct is stored as
// that struct, a CBOR map keyed by the struct's field names. Other Data, such
// as an event type without a struct or Data with fields its struct lacks, is
// stored as its JSON value under genericEventDataTag, so nothing is lost.

// genericEventDataTag wraps Data stored as a plain JSON value.
const genericEventDataTag = 27482

var (
	eventDataEncoding = func() cbor.EncMode {
		mode, err := cbor.EncOptions{Time: cbor.TimeRFC3339Nano, Sort: cbor.SortNone}.EncMode()
		if err != nil {
			panic(err)
		}
		return mode
	}()
	eventDataStrict = func() cbor.DecMode {
		mode, err := cbor.DecOptions{DefaultMapType: reflect.TypeFor[map[string]any](), ExtraReturnErrors: cbor.ExtraDecErrorUnknownField}.DecMode()
		if err != nil {
			panic(err)
		}
		return mode
	}()
	eventDataGeneric = func() cbor.DecMode {
		mode, err := cbor.DecOptions{DefaultMapType: reflect.TypeFor[map[string]any]()}.DecMode()
		if err != nil {
			panic(err)
		}
		return mode
	}()
)

// eventDataType returns a new value of the Data struct of eventType, or nil
// for a type without one.
func eventDataType(eventType EventType) any {
	switch eventType {
	case EventTypeRunCreated, EventTypeRunStarted:
		return &DataRunCreated{}
	case EventTypeRunCompleted:
		return &DataRunCompleted{}
	case EventTypeRunFailed:
		return &DataRunFailed{}
	case EventTypeRunCancelled:
		return &DataRunCancelled{}
	case EventTypeStepCreated:
		return &DataStepCreated{}
	case EventTypeStepStarted:
		return &DataStepStarted{}
	case EventTypeStepCompleted, EventTypeStepFailed, EventTypeStepRetrying:
		return &DataStepResult{}
	case EventTypeWaitCreated:
		return &DataWaitCreated{}
	case EventTypeWaitCompleted:
		return &DataWaitCompleted{}
	case EventTypeHookCreated, EventTypeHookConflict:
		return &DataHookCreated{}
	case EventTypeHookReceived:
		return &DataHookReceived{}
	case EventTypeHookDisposed:
		return &DataHookDisposed{}
	case EventTypeAttrSet:
		return &DataAttrSet{}
	case EventTypeRateCreated:
		return &DataRateCreated{}
	case EventTypeRateAcquired:
		return &DataRateAcquired{}
	case EventTypeRateFailed:
		return &DataRateFailed{}
	case EventTypeLockCreated:
		return &DataLockCreated{}
	case EventTypeLockAcquired:
		return &DataLockAcquired{}
	case EventTypeLockReleased:
		return &DataLockReleased{}
	case EventTypeLockFailed:
		return &DataLockFailed{}
	}
	return nil
}

// EncodeEventData returns an event's JSON Data as the CBOR a World stores.
// Empty Data encodes as nil.
func EncodeEventData(eventType EventType, data []byte) ([]byte, error) {
	if len(data) == 0 {
		return nil, nil
	}
	if typed := eventDataType(eventType); typed != nil {
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.DisallowUnknownFields()
		if decoder.Decode(typed) == nil && !decoder.More() {
			return eventDataEncoding.Marshal(typed)
		}
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, fmt.Errorf("%w: event data is not JSON: %v", ErrEventInvalid, err)
	}
	return eventDataEncoding.Marshal(cbor.Tag{Number: genericEventDataTag, Content: jsonNumbers(value)})
}

// DecodeEventData returns the JSON Data of an event stored by
// EncodeEventData. Nil decodes as nil.
func DecodeEventData(eventType EventType, encoded []byte) ([]byte, error) {
	if len(encoded) == 0 {
		return nil, nil
	}
	if encoded[0]>>5 == 6 {
		var tag cbor.Tag
		if err := eventDataGeneric.Unmarshal(encoded, &tag); err != nil {
			return nil, fmt.Errorf("decode event data: %w", err)
		}
		if tag.Number != genericEventDataTag {
			return nil, fmt.Errorf("decode event data: unknown tag %d", tag.Number)
		}
		return json.Marshal(tag.Content)
	}
	typed := eventDataType(eventType)
	if typed == nil {
		return nil, fmt.Errorf("decode event data: %s has no Data struct", eventType)
	}
	if err := eventDataStrict.Unmarshal(encoded, typed); err != nil {
		return nil, fmt.Errorf("decode event data: %w", err)
	}
	return json.Marshal(typed)
}

// jsonNumbers replaces the json.Numbers in value with integers where they
// are whole, and floats otherwise.
func jsonNumbers(value any) any {
	switch value := value.(type) {
	case json.Number:
		if integer, err := strconv.ParseInt(string(value), 10, 64); err == nil {
			return integer
		}
		float, _ := value.Float64()
		return float
	case map[string]any:
		for key, item := range value {
			value[key] = jsonNumbers(item)
		}
	case []any:
		for index, item := range value {
			value[index] = jsonNumbers(item)
		}
	}
	return value
}
