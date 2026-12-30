package worlds

import (
	"fmt"
	"maps"
	"time"
	"unicode/utf16"

	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// An event's Data is CBOR as the native core writes it: the protocol type of
// its event type, such as a protocol.StepResultData for a step_completed, its
// payloads byte strings and its times tag 1 times. A World stores it as it is
// and returns it as it stored it.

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
// its metadata, such as a step's name. Data that is not a map, or has no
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
	delete(object, field)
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

// EventPayload returns the payload a run, step, or hook view exposes from
// the event that recorded it, or nil for other events.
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
// run's data leaves it: the payload field of eventType is removed, and its
// metadata, such as a step's name or a hook's token, is kept. A run_created also loses its start hook's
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

// ExecutionContextAllowSpeculativeDecisions is the executionContext key of a
// run's own setting for speculative decisions, and ExecutionContextWorkflowVM
// the key of the engine it records, which a run that allows them must, as
// the Workflow SDK's start stamps them. DefaultWorkflowVM is the engine such
// a run records when nothing names one.
const (
	ExecutionContextAllowSpeculativeDecisions = "allowSpeculativeDecisions"
	ExecutionContextWorkflowVM                = "workflowVm"
	DefaultWorkflowVM                         = "node"
)

// ExecutionContextReplayedFromRunID is the executionContext key naming the
// run a run was replayed from, so tools link the replay to its source.
const ExecutionContextReplayedFromRunID = "replayedFromRunId"

// ExecutionContextQueueNamespace is the executionContext key naming the
// queue namespace a run's messages travel on.
const ExecutionContextQueueNamespace = "queueNamespace"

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
func RunCreatedData(input EventsCreateRunInput) ([]byte, error) {
	data := protocol.RunCreatedData{
		WorkflowName:            input.WorkflowName,
		Input:                   input.Input,
		Attributes:              input.Attributes,
		DeploymentID:            input.DeploymentID,
		EncryptionPublicKey:     input.EncryptionPublicKey,
		ExecutionContext:        input.ExecutionContext,
		AllowReservedAttributes: input.AllowReservedAttributes,
	}
	if hook := startHookOf(input); hook != nil {
		data.StartHook = &protocol.StartHook{Token: hook.Token, Metadata: hook.Metadata, TokenRetentionUntil: optionalMillis(hook.TokenRetentionUntil)}
		if hook.HookID != "" {
			data.StartHook.HookID = new(protocol.HookID(hook.HookID))
		}
	}
	return protocol.Marshal(data)
}

// NewEventsCreateRunInput returns the run creation of run runID that
// event, a run_created, carries in its Data. It returns an error wrapping
// ErrEventInvalid when the Data is not a run_created's.
func NewEventsCreateRunInput(runID RunID, event EventsCreateRequest) (EventsCreateRunInput, error) {
	var data protocol.RunCreatedData
	if len(event.Data) > 0 {
		if err := protocol.Unmarshal(event.Data, &data); err != nil {
			return EventsCreateRunInput{}, fmt.Errorf("%w: run_created: %w", ErrEventInvalid, err)
		}
	}
	request := EventsCreateRunInput{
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

// DecodeRunCompleted returns the Output of run_completed event Data, or nil
// when data is not a run_completed's.
func DecodeRunCompleted(data []byte) []byte {
	var completed protocol.RunCompletedData
	if protocol.Unmarshal(data, &completed) != nil || len(completed.Output) == 0 {
		return nil
	}
	return completed.Output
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

// StartCreatesStep reports whether a step_started event's data creates the
// step it starts: an inline step's first step_started, which carries the
// step's name and input with Inline set, and which no step_created precedes.
func StartCreatesStep(data []byte) bool {
	var started protocol.StepStartedData
	return len(data) != 0 && protocol.Unmarshal(data, &started) == nil && started.Inline && started.StepName != ""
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
		return nil, fmt.Errorf("%w: cancel reason is over %d characters", ErrEventInvalid, MaxCancelReasonLength)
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

// EncodeAttrSet returns the Data of the attr_set event that applies input.
func EncodeAttrSet(input RunsSetAttributesInput) ([]byte, error) {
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
