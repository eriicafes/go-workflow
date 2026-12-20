package worlds

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"time"
)

// SDKMessage returns the Workflow SDK message of a delivery, as the JSON
// a flow route receives: the run, step, wait and creation fields the
// runtime reads, with byte values as {"__type":"Uint8Array","data":...}.
// The queue keeps the delivery's other fields, such as NotBefore and
// DeploymentID, outside the message.
func SDKMessage(input QueueInput) ([]byte, error) {
	message := sdkQueueMessage{
		RunID:                        string(input.RunID),
		StepName:                     input.StepName,
		StepResent:                   input.StepResent,
		DeploymentMismatchRetryCount: input.DeploymentMismatchRetryCount,
		RunSpecVersion:               input.RunSpecVersion,
		CompleteWaits:                input.CompleteWaits,
		Recovery:                     input.Recovery,
		TraceCarrier:                 input.TraceCarrier,
	}
	if input.StepID != nil {
		message.StepID = string(*input.StepID)
	}
	if input.StepAttempt > 0 {
		message.StepAttempt = input.StepAttempt
	}
	if !input.StepCreatedAt.IsZero() {
		message.StepCreatedAt = sdkMillis(input.StepCreatedAt.UnixMilli())
	}
	if input.ReplayDivergenceCount > 0 {
		message.ReplayDivergence = &sdkReplayDivergence{Count: input.ReplayDivergenceCount}
	}
	if wait := input.WaitContinuation; wait != nil {
		message.WaitContinuation = &sdkWaitContinuation{CorrelationID: wait.CorrelationID, Attempt: wait.Attempt, ResumeAtMs: unixMilli(wait.ResumeAt), HopAtMs: unixMilli(wait.HopAt)}
	}
	if run := input.RunInput; run != nil {
		message.RunInput = &sdkRunInput{
			Input:                   sdkBytes(run.Input),
			DeploymentID:            run.DeploymentID,
			WorkflowName:            run.WorkflowName,
			SpecVersion:             EventSpecVersion(input.RunSpecVersion),
			ExecutionContext:        run.ExecutionContext,
			Attributes:              run.Attributes,
			AllowReservedAttributes: run.AllowReservedAttributes,
			EncryptionPublicKey:     run.EncryptionPublicKey,
			Environment:             input.RunEnvironment,
		}
		if hook := run.StartHook; hook != nil {
			message.RunInput.StartHook = &sdkStartHook{Token: hook.Token, HookID: string(hook.HookID), TokenRetentionUntil: (*sdkDate)(hook.TokenRetentionUntil), Metadata: optionalBytes(hook.Metadata)}
		}
	}
	return json.Marshal(message)
}

// ReadSDKMessage reads the Workflow SDK message of a delivery of the
// workflow's queue, as SDKMessage writes it. It ignores fields it does not
// read, and a message without a runId, such as a health check, reads as a
// QueueInput without a RunID.
func ReadSDKMessage(workflowName string, data []byte) (QueueInput, error) {
	var message sdkQueueMessage
	if err := json.Unmarshal(data, &message); err != nil {
		return QueueInput{}, fmt.Errorf("workflow: decode the SDK message: %w", err)
	}
	input := QueueInput{
		RunID:                        RunID(message.RunID),
		WorkflowName:                 workflowName,
		StepName:                     message.StepName,
		StepAttempt:                  message.StepAttempt,
		StepResent:                   message.StepResent,
		DeploymentMismatchRetryCount: message.DeploymentMismatchRetryCount,
		RunSpecVersion:               message.RunSpecVersion,
		CompleteWaits:                message.CompleteWaits,
		Recovery:                     message.Recovery,
		TraceCarrier:                 message.TraceCarrier,
	}
	if message.StepID != "" {
		stepID := StepID(message.StepID)
		input.StepID = &stepID
	}
	if message.StepCreatedAt != 0 {
		input.StepCreatedAt = time.UnixMilli(int64(message.StepCreatedAt)).UTC()
	}
	if message.ReplayDivergence != nil {
		input.ReplayDivergenceCount = message.ReplayDivergence.Count
	}
	if wait := message.WaitContinuation; wait != nil {
		input.WaitContinuation = &WaitContinuation{CorrelationID: wait.CorrelationID, Attempt: wait.Attempt, ResumeAt: fromUnixMilli(wait.ResumeAtMs), HopAt: fromUnixMilli(wait.HopAtMs)}
	}
	if run := message.RunInput; run != nil {
		input.RunInput = &EventsCreateRunInput{
			RunID:                   input.RunID,
			WorkflowName:            run.WorkflowName,
			Input:                   run.Input.data(),
			Attributes:              run.Attributes,
			DeploymentID:            run.DeploymentID,
			EncryptionPublicKey:     run.EncryptionPublicKey,
			ExecutionContext:        run.ExecutionContext,
			AllowReservedAttributes: run.AllowReservedAttributes,
		}
		if input.RunInput.WorkflowName == "" {
			input.RunInput.WorkflowName = workflowName
		}
		input.RunEnvironment = run.Environment
		if hook := run.StartHook; hook != nil {
			input.RunInput.StartHook = &StartHook{Token: hook.Token, HookID: HookID(hook.HookID), TokenRetentionUntil: (*time.Time)(hook.TokenRetentionUntil), Metadata: hook.Metadata.data()}
		}
	}
	return input, nil
}

// sdkQueueMessage is the Workflow SDK message of a run's delivery.
type sdkQueueMessage struct {
	RunID                        string               `json:"runId"`
	StepID                       string               `json:"stepId,omitempty"`
	StepName                     string               `json:"stepName,omitempty"`
	StepAttempt                  int                  `json:"stepAttempt,omitempty"`
	StepResent                   bool                 `json:"stepResent,omitempty"`
	StepCreatedAt                sdkMillis            `json:"stepCreatedAt,omitempty"`
	DeploymentMismatchRetryCount int                  `json:"deploymentMismatchRetryCount,omitempty"`
	ReplayDivergence             *sdkReplayDivergence `json:"replayDivergence,omitempty"`
	RunSpecVersion               int                  `json:"runSpecVersion,omitempty"`
	CompleteWaits                []string             `json:"completeWaits,omitempty"`
	Recovery                     bool                 `json:"recovery,omitempty"`
	WaitContinuation             *sdkWaitContinuation `json:"waitContinuation,omitempty"`
	RunInput                     *sdkRunInput         `json:"runInput,omitempty"`
	TraceCarrier                 map[string]string    `json:"traceCarrier,omitempty"`
}

type sdkReplayDivergence struct {
	EventID string `json:"eventId"`
	Count   int    `json:"count"`
}

type sdkWaitContinuation struct {
	CorrelationID string     `json:"correlationId"`
	Attempt       int        `json:"attempt"`
	ResumeAtMs    *sdkMillis `json:"resumeAtMs,omitempty"`
	HopAtMs       *sdkMillis `json:"hopAtMs,omitempty"`
}

type sdkRunInput struct {
	Input                   *sdkBytesValue    `json:"input"`
	DeploymentID            string            `json:"deploymentId"`
	WorkflowName            string            `json:"workflowName"`
	SpecVersion             int               `json:"specVersion"`
	ExecutionContext        map[string]any    `json:"executionContext,omitempty"`
	Attributes              map[string]string `json:"attributes,omitempty"`
	AllowReservedAttributes bool              `json:"allowReservedAttributes,omitempty"`
	EncryptionPublicKey     string            `json:"encryptionPublicKey,omitempty"`
	Environment             string            `json:"environment,omitempty"`
	StartHook               *sdkStartHook     `json:"startHook,omitempty"`
}

type sdkStartHook struct {
	Token               string         `json:"token"`
	HookID              string         `json:"hookId,omitempty"`
	TokenRetentionUntil *sdkDate       `json:"tokenRetentionUntil,omitempty"`
	Metadata            *sdkBytesValue `json:"metadata,omitempty"`
}

// sdkBytesValue is a byte value as the SDK's message JSON writes a
// Uint8Array.
type sdkBytesValue struct {
	Type string `json:"__type"`
	Data string `json:"data"`
}

func sdkBytes(data []byte) *sdkBytesValue {
	return &sdkBytesValue{Type: "Uint8Array", Data: base64.StdEncoding.EncodeToString(data)}
}

func optionalBytes(data []byte) *sdkBytesValue {
	if data == nil {
		return nil
	}
	return sdkBytes(data)
}

func (v *sdkBytesValue) data() []byte {
	if v == nil {
		return nil
	}
	data, err := base64.StdEncoding.DecodeString(v.Data)
	if err != nil {
		return nil
	}
	return data
}

// sdkMillis is a time in Unix milliseconds. It reads a float as
// JavaScript may write one.
type sdkMillis int64

func (m *sdkMillis) UnmarshalJSON(data []byte) error {
	var millis float64
	if err := json.Unmarshal(data, &millis); err != nil {
		return err
	}
	*m = sdkMillis(math.Round(millis))
	return nil
}

// sdkDate is a time as JSON.stringify writes a Date.
type sdkDate time.Time

func (d sdkDate) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Time(d).UTC().Format("2006-01-02T15:04:05.000Z"))
}

func (d *sdkDate) UnmarshalJSON(data []byte) error {
	return (*time.Time)(d).UnmarshalJSON(data)
}

func unixMilli(at *time.Time) *sdkMillis {
	if at == nil {
		return nil
	}
	millis := sdkMillis(at.UnixMilli())
	return &millis
}

func fromUnixMilli(millis *sdkMillis) *time.Time {
	if millis == nil {
		return nil
	}
	at := time.UnixMilli(int64(*millis)).UTC()
	return &at
}
