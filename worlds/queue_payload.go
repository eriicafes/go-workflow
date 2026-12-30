package worlds

import (
	"cmp"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"time"

	"github.com/fxamacker/cbor/v2"
)

type (
	// QueuePayload is a queued message: a run's, a health check or a lock
	// tick. Exactly one of its fields is set.
	//
	// It encodes as the Workflow SDK writes the message: in JSON as a flow
	// route receives it, with byte values as
	// {"__type":"Uint8Array","data":"<base64>"} and times as Unix
	// milliseconds, and in CBOR as World Remote's RPC carries it.
	QueuePayload struct {
		WorkflowInvoke *WorkflowInvokePayload
		HealthCheck    *HealthCheckPayload
		LockTick       *LockTickPayload
	}
	// WorkflowInvokePayload is a run's message: an orchestrator's, or a
	// step's when StepID is set.
	WorkflowInvokePayload struct {
		RunID RunID
		// RunSpecVersion is the spec version of the message's run.
		RunSpecVersion int
		// Recovery marks an orchestrator a World queued after it lost the
		// messages it held. The flow sends again the message of every step
		// that runs from one, started or not, and arms the timer of every
		// open wait.
		Recovery bool
		// TraceCarrier is the trace context the message was sent in. The
		// delivery's span is a child of it, so each delivery continues the
		// trace of the one that sent it.
		TraceCarrier map[string]string
		// ReplayDivergence counts the recovery deliveries queued after this
		// message's replay diverged.
		ReplayDivergence *ReplayDivergence
		// DeploymentMismatchRetryCount counts the re-routes of this message
		// to its run's deployment after it arrived at another one.
		DeploymentMismatchRetryCount int
		// WaitContinuation marks a timer of a wait.
		WaitContinuation *WaitContinuation
		// CompleteWaits holds the waits an orchestrator that wakes the run
		// completes first, whether or not they are due.
		CompleteWaits []string
		// StepID is the step a step message executes. Empty makes the
		// message an orchestrator's.
		StepID StepID
		// StepName is the step's registered name, on a step message.
		StepName string
		// StepAttempt is the attempt a step message is queued for, when it
		// is above 1.
		StepAttempt int
		// StepResent marks a step message sent again by an orchestrator that
		// could not tell whether the first was sent. Its delivery reads the
		// log before it runs the step.
		StepResent bool
		// StepCreatedEventID is the step_created event of a step message's
		// step, which its delivery reads the input from when the message
		// does not carry it.
		StepCreatedEventID EventID
		// StepCreatedAt is when the step was created, on its first
		// attempt's message, and zero when the time is not known.
		StepCreatedAt time.Time
		// RunInput is the run's creation data, on its first orchestrator
		// message only. When the run's run_created never landed, the
		// orchestrator creates the run from it with its run_started.
		RunInput *RunInput
		// HookInput is a resume of a hook carried on an orchestrator
		// message, whose hook_received the orchestrator appends when the
		// log lacks it.
		HookInput *HookResumeInput
		// StepInput is the step's input, on a step message whose run carries
		// it.
		StepInput *StepDispatchInput
		// RunContext is the run's identity, on a step message, so its
		// delivery starts the step without reading the run.
		RunContext *RunDispatchContext
	}
	// ReplayDivergence counts the recovery deliveries queued after a
	// replay diverged at EventID.
	ReplayDivergence struct {
		EventID EventID
		Count   int
	}
	// WaitContinuation marks a timer of the wait CorrelationID. A wait
	// further away than the World's MaxQueueDelayMs is reached in hops,
	// anchored on its deadline: the last hop is due at the wait's time, and
	// each earlier one MaxQueueDelayMs before the next. An intermediate hop
	// has ResumeAt, and HopAt, set, and its delivery only queues the next
	// hop: it is never held back for another flow of the run. The last hop,
	// without them, is an ordinary flow, which completes the wait. Attempt
	// counts the timers that came before the wait was due.
	WaitContinuation struct {
		CorrelationID string
		Attempt       int
		ResumeAt      *time.Time
		HopAt         *time.Time
	}
	// RunInput is a run's creation data, carried on its first orchestrator
	// message.
	RunInput struct {
		// Input is the run's argument list, [input], as a payload.
		Input        []byte
		WorkflowName string
		SpecVersion  int
		DeploymentID string
		// Environment is the environment the creating client's writes are
		// attributed to, when its World has environments. A delivery in
		// another environment is acknowledged without running, since its
		// run_started would create a second copy of the run there.
		Environment             string
		ExecutionContext        map[string]any
		Attributes              map[string]string
		AllowReservedAttributes bool
		EncryptionPublicKey     string
		StartHook               *StartHook
	}
	// HookResumeInput is a resume of a hook carried on an orchestrator
	// message.
	HookResumeInput struct {
		// ResumeID names the resume, so its hook_received is written once.
		ResumeID string
		HookID   HookID
		Token    string
		// Payload is the resume's payload, as the resume wrote it.
		Payload []byte
		// PayloadDigest is the hex SHA-256 of Payload.
		PayloadDigest string
		// DeploymentID is the deployment of the hook's run, when the resume
		// knew it.
		DeploymentID string
	}
	// StepDispatchInput is a step's input carried on its message.
	StepDispatchInput struct {
		Input []byte
	}
	// RunDispatchContext is the identity of a step message's run.
	RunDispatchContext struct {
		DeploymentID string
		SpecVersion  int
		// RootRunID is the first run of the run's lineage.
		RootRunID RunID
		// StartedAt is when an orchestrator first started the run, and zero
		// when the sender did not know it.
		StartedAt time.Time
	}
	// HealthCheckPayload is a health check probe, which the native core
	// answers on the stream __health_check__<CorrelationID> of the run
	// wrun_hc_<CorrelationID>.
	HealthCheckPayload struct {
		CorrelationID string
		// ProbeRunID is the run the prober is about to create, whose public
		// key the answer carries.
		ProbeRunID RunID
	}
	// LockTickPayload is a message that runs one of the World's lock ticks,
	// sent on the lock tick queue. It belongs to no run.
	LockTickPayload struct {
		// ID is the tick, as the World named it.
		ID string
		// DeploymentID is the deployment the tick runs on.
		DeploymentID string
	}
)

// RunID returns the run of a run's message, and "" for any other message.
func (p QueuePayload) RunID() RunID {
	if p.WorkflowInvoke == nil {
		return ""
	}
	return p.WorkflowInvoke.RunID
}

// Intermediate reports whether p is an intermediate hop of a wait's timer,
// which a World delivers without waiting for another flow of the run.
func (p QueuePayload) Intermediate() bool {
	invoke := p.WorkflowInvoke
	return invoke != nil && invoke.WaitContinuation != nil && invoke.WaitContinuation.ResumeAt != nil
}

// SerializedFlow reports whether a World with one flow of a run at a time
// holds p back while another flow of its run executes: every orchestrator
// message, but not a step's, an intermediate hop of a wait's timer, or a
// message of no run.
func (p QueuePayload) SerializedFlow() bool {
	return p.WorkflowInvoke != nil && p.WorkflowInvoke.StepID == "" && !p.Intermediate()
}

// MarshalJSON writes the message as a flow route receives it.
func (p QueuePayload) MarshalJSON() ([]byte, error) {
	wire, err := p.wire()
	if err != nil {
		return nil, err
	}
	return json.Marshal(wire)
}

// UnmarshalJSON reads a message as a flow route receives it.
func (p *QueuePayload) UnmarshalJSON(data []byte) error {
	var wire wirePayload
	if err := json.Unmarshal(data, &wire); err != nil {
		return fmt.Errorf("workflow: decode the queue message: %w", err)
	}
	return p.read(wire)
}

// MarshalCBOR writes the message as World Remote's RPC carries it.
func (p QueuePayload) MarshalCBOR() ([]byte, error) {
	wire, err := p.wire()
	if err != nil {
		return nil, err
	}
	return cborEncoding.Marshal(wire)
}

// UnmarshalCBOR reads a message as World Remote's RPC carries it.
func (p *QueuePayload) UnmarshalCBOR(data []byte) error {
	var wire wirePayload
	if err := payloadDecoding.Unmarshal(data, &wire); err != nil {
		return fmt.Errorf("workflow: decode the queue message: %w", err)
	}
	return p.read(wire)
}

// The message's two forms share one set of wire types, whose byte, time
// and date fields encode as each form writes them.

type wirePayload struct {
	HealthCheck bool `json:"__healthCheck,omitempty" cbor:"__healthCheck,omitempty"`
	LockTick    bool `json:"__lockTick,omitempty" cbor:"__lockTick,omitempty"`
	// CorrelationID belongs to a health check.
	CorrelationID string `json:"correlationId,omitempty" cbor:"correlationId,omitempty"`
	// ProbeRunID belongs to a health check.
	ProbeRunID string `json:"probeRunId,omitempty" cbor:"probeRunId,omitempty"`
	// ID belongs to a lock tick.
	ID string `json:"id,omitempty" cbor:"id,omitempty"`
	// DeploymentID belongs to a lock tick.
	DeploymentID string `json:"deploymentId,omitempty" cbor:"deploymentId,omitempty"`

	RunID                        string            `json:"runId,omitempty" cbor:"runId,omitempty"`
	RunSpecVersion               int               `json:"runSpecVersion,omitempty" cbor:"runSpecVersion,omitempty"`
	Recovery                     bool              `json:"recovery,omitempty" cbor:"recovery,omitempty"`
	TraceCarrier                 map[string]string `json:"traceCarrier,omitempty" cbor:"traceCarrier,omitempty"`
	ReplayDivergence             *wireDivergence   `json:"replayDivergence,omitempty" cbor:"replayDivergence,omitempty"`
	DeploymentMismatchRetryCount int               `json:"deploymentMismatchRetryCount,omitempty" cbor:"deploymentMismatchRetryCount,omitempty"`
	WaitContinuation             *wireWait         `json:"waitContinuation,omitempty" cbor:"waitContinuation,omitempty"`
	CompleteWaits                []string          `json:"completeWaits,omitempty" cbor:"completeWaits,omitempty"`
	StepID                       string            `json:"stepId,omitempty" cbor:"stepId,omitempty"`
	StepName                     string            `json:"stepName,omitempty" cbor:"stepName,omitempty"`
	StepAttempt                  int               `json:"stepAttempt,omitempty" cbor:"stepAttempt,omitempty"`
	StepResent                   bool              `json:"stepResent,omitempty" cbor:"stepResent,omitempty"`
	StepCreatedEventID           string            `json:"stepCreatedEventId,omitempty" cbor:"stepCreatedEventId,omitempty"`
	StepCreatedAt                *wireTime         `json:"stepCreatedAt,omitempty" cbor:"stepCreatedAt,omitempty"`
	RunInput                     *wireRunInput     `json:"runInput,omitempty" cbor:"runInput,omitempty"`
	HookInput                    *wireHookInput    `json:"hookInput,omitempty" cbor:"hookInput,omitempty"`
	StepInput                    *wireStepInput    `json:"stepInput,omitempty" cbor:"stepInput,omitempty"`
	RunContext                   *wireRunContext   `json:"runContext,omitempty" cbor:"runContext,omitempty"`
}

type wireDivergence struct {
	EventID string `json:"eventId" cbor:"eventId"`
	Count   int    `json:"count" cbor:"count"`
}

type wireWait struct {
	CorrelationID string `json:"correlationId" cbor:"correlationId"`
	Attempt       int    `json:"attempt" cbor:"attempt"`
	ResumeAtMs    *int64 `json:"resumeAtMs,omitempty" cbor:"resumeAtMs,omitempty"`
	HopAtMs       *int64 `json:"hopAtMs,omitempty" cbor:"hopAtMs,omitempty"`
}

type wireRunInput struct {
	Input                   *wireBytes        `json:"input" cbor:"input"`
	DeploymentID            string            `json:"deploymentId" cbor:"deploymentId"`
	WorkflowName            string            `json:"workflowName" cbor:"workflowName"`
	SpecVersion             int               `json:"specVersion" cbor:"specVersion"`
	ExecutionContext        map[string]any    `json:"executionContext,omitempty" cbor:"executionContext,omitempty"`
	Attributes              map[string]string `json:"attributes,omitempty" cbor:"attributes,omitempty"`
	AllowReservedAttributes bool              `json:"allowReservedAttributes,omitempty" cbor:"allowReservedAttributes,omitempty"`
	EncryptionPublicKey     string            `json:"encryptionPublicKey,omitempty" cbor:"encryptionPublicKey,omitempty"`
	StartHook               *wireStartHook    `json:"startHook,omitempty" cbor:"startHook,omitempty"`
	Environment             string            `json:"environment,omitempty" cbor:"environment,omitempty"`
}

type wireStartHook struct {
	Token               string     `json:"token" cbor:"token"`
	HookID              string     `json:"hookId,omitempty" cbor:"hookId,omitempty"`
	TokenRetentionUntil *wireDate  `json:"tokenRetentionUntil,omitempty" cbor:"tokenRetentionUntil,omitempty"`
	Metadata            *wireBytes `json:"metadata,omitempty" cbor:"metadata,omitempty"`
}

type wireHookInput struct {
	ResumeID      string     `json:"resumeId" cbor:"resumeId"`
	HookID        string     `json:"hookId" cbor:"hookId"`
	Token         string     `json:"token" cbor:"token"`
	Payload       *wireBytes `json:"payload" cbor:"payload"`
	PayloadDigest string     `json:"payloadDigest" cbor:"payloadDigest"`
	DeploymentID  string     `json:"deploymentId,omitempty" cbor:"deploymentId,omitempty"`
}

type wireStepInput struct {
	Input *wireBytes `json:"input" cbor:"input"`
}

type wireRunContext struct {
	DeploymentID string    `json:"deploymentId" cbor:"deploymentId"`
	SpecVersion  int       `json:"specVersion" cbor:"specVersion"`
	StartedAt    *wireTime `json:"startedAt,omitempty" cbor:"startedAt,omitempty"`
	RootRunID    string    `json:"rootRunId,omitempty" cbor:"rootRunId,omitempty"`
}

// wire returns p in the wire types.
func (p QueuePayload) wire() (wirePayload, error) {
	switch {
	case p.HealthCheck != nil:
		return wirePayload{HealthCheck: true, CorrelationID: p.HealthCheck.CorrelationID, ProbeRunID: string(p.HealthCheck.ProbeRunID)}, nil
	case p.LockTick != nil:
		return wirePayload{LockTick: true, ID: p.LockTick.ID, DeploymentID: p.LockTick.DeploymentID}, nil
	case p.WorkflowInvoke == nil:
		return wirePayload{}, errors.New("workflow: the queue message has no variant set")
	}
	invoke := p.WorkflowInvoke
	wire := wirePayload{
		RunID:                        string(invoke.RunID),
		RunSpecVersion:               invoke.RunSpecVersion,
		Recovery:                     invoke.Recovery,
		TraceCarrier:                 invoke.TraceCarrier,
		DeploymentMismatchRetryCount: invoke.DeploymentMismatchRetryCount,
		CompleteWaits:                invoke.CompleteWaits,
		StepID:                       string(invoke.StepID),
		StepName:                     invoke.StepName,
		StepAttempt:                  invoke.StepAttempt,
		StepResent:                   invoke.StepResent,
		StepCreatedEventID:           string(invoke.StepCreatedEventID),
		StepCreatedAt:                newWireTime(invoke.StepCreatedAt),
	}
	if divergence := invoke.ReplayDivergence; divergence != nil {
		wire.ReplayDivergence = &wireDivergence{EventID: string(divergence.EventID), Count: divergence.Count}
	}
	if wait := invoke.WaitContinuation; wait != nil {
		wire.WaitContinuation = &wireWait{CorrelationID: wait.CorrelationID, Attempt: wait.Attempt, ResumeAtMs: unixMilli(wait.ResumeAt), HopAtMs: unixMilli(wait.HopAt)}
	}
	if run := invoke.RunInput; run != nil {
		wire.RunInput = &wireRunInput{
			Input:                   newWireBytes(run.Input),
			DeploymentID:            run.DeploymentID,
			WorkflowName:            run.WorkflowName,
			SpecVersion:             run.SpecVersion,
			ExecutionContext:        run.ExecutionContext,
			Attributes:              run.Attributes,
			AllowReservedAttributes: run.AllowReservedAttributes,
			EncryptionPublicKey:     run.EncryptionPublicKey,
			Environment:             run.Environment,
		}
		if hook := run.StartHook; hook != nil {
			wire.RunInput.StartHook = &wireStartHook{Token: hook.Token, HookID: string(hook.HookID)}
			if hook.TokenRetentionUntil != nil {
				wire.RunInput.StartHook.TokenRetentionUntil = &wireDate{at: *hook.TokenRetentionUntil}
			}
			if hook.Metadata != nil {
				wire.RunInput.StartHook.Metadata = newWireBytes(hook.Metadata)
			}
		}
	}
	if hook := invoke.HookInput; hook != nil {
		wire.HookInput = &wireHookInput{ResumeID: hook.ResumeID, HookID: string(hook.HookID), Token: hook.Token, Payload: newWireBytes(hook.Payload), PayloadDigest: hook.PayloadDigest, DeploymentID: hook.DeploymentID}
	}
	if step := invoke.StepInput; step != nil {
		wire.StepInput = &wireStepInput{Input: newWireBytes(step.Input)}
	}
	if run := invoke.RunContext; run != nil {
		wire.RunContext = &wireRunContext{DeploymentID: run.DeploymentID, SpecVersion: run.SpecVersion, StartedAt: newWireTime(run.StartedAt), RootRunID: string(run.RootRunID)}
	}
	return wire, nil
}

// read sets p from its wire types, telling the variants apart as the
// Workflow SDK's QueuePayloadSchema does.
func (p *QueuePayload) read(wire wirePayload) error {
	*p = QueuePayload{}
	switch {
	case wire.HealthCheck:
		// runId is the Workflow SDK's earlier name of probeRunId.
		p.HealthCheck = &HealthCheckPayload{CorrelationID: wire.CorrelationID, ProbeRunID: RunID(cmp.Or(wire.ProbeRunID, wire.RunID))}
		return nil
	case wire.LockTick:
		if !IsLockTickID(wire.ID) {
			return fmt.Errorf("workflow: the lock tick message has an invalid tick ID %q", wire.ID)
		}
		p.LockTick = &LockTickPayload{ID: wire.ID, DeploymentID: wire.DeploymentID}
		return nil
	case wire.RunID == "":
		return errors.New("workflow: the queue message is no run's, health check or lock tick")
	}
	invoke := &WorkflowInvokePayload{
		RunID:                        RunID(wire.RunID),
		RunSpecVersion:               wire.RunSpecVersion,
		Recovery:                     wire.Recovery,
		TraceCarrier:                 wire.TraceCarrier,
		DeploymentMismatchRetryCount: wire.DeploymentMismatchRetryCount,
		CompleteWaits:                wire.CompleteWaits,
		StepID:                       StepID(wire.StepID),
		StepName:                     wire.StepName,
		StepAttempt:                  wire.StepAttempt,
		StepResent:                   wire.StepResent,
		StepCreatedEventID:           EventID(wire.StepCreatedEventID),
		StepCreatedAt:                wire.StepCreatedAt.time(),
	}
	if divergence := wire.ReplayDivergence; divergence != nil {
		invoke.ReplayDivergence = &ReplayDivergence{EventID: EventID(divergence.EventID), Count: divergence.Count}
	}
	if wait := wire.WaitContinuation; wait != nil {
		invoke.WaitContinuation = &WaitContinuation{CorrelationID: wait.CorrelationID, Attempt: wait.Attempt, ResumeAt: fromUnixMilli(wait.ResumeAtMs), HopAt: fromUnixMilli(wait.HopAtMs)}
	}
	if run := wire.RunInput; run != nil {
		invoke.RunInput = &RunInput{
			Input:                   run.Input.bytes(),
			WorkflowName:            run.WorkflowName,
			SpecVersion:             run.SpecVersion,
			DeploymentID:            run.DeploymentID,
			Environment:             run.Environment,
			ExecutionContext:        run.ExecutionContext,
			Attributes:              run.Attributes,
			AllowReservedAttributes: run.AllowReservedAttributes,
			EncryptionPublicKey:     run.EncryptionPublicKey,
		}
		if hook := run.StartHook; hook != nil {
			invoke.RunInput.StartHook = &StartHook{Token: hook.Token, HookID: HookID(hook.HookID), Metadata: hook.Metadata.bytes()}
			if hook.TokenRetentionUntil != nil {
				until := hook.TokenRetentionUntil.at
				invoke.RunInput.StartHook.TokenRetentionUntil = &until
			}
		}
	}
	if hook := wire.HookInput; hook != nil {
		invoke.HookInput = &HookResumeInput{ResumeID: hook.ResumeID, HookID: HookID(hook.HookID), Token: hook.Token, Payload: hook.Payload.bytes(), PayloadDigest: hook.PayloadDigest, DeploymentID: hook.DeploymentID}
	}
	if step := wire.StepInput; step != nil {
		invoke.StepInput = &StepDispatchInput{Input: step.Input.bytes()}
	}
	if run := wire.RunContext; run != nil {
		invoke.RunContext = &RunDispatchContext{DeploymentID: run.DeploymentID, SpecVersion: run.SpecVersion, StartedAt: run.StartedAt.time(), RootRunID: RunID(run.RootRunID)}
	}
	p.WorkflowInvoke = invoke
	return nil
}

// wireBytes is a byte value: in JSON as the SDK writes a Uint8Array, and in
// CBOR a byte string.
type wireBytes struct{ data []byte }

func newWireBytes(data []byte) *wireBytes { return &wireBytes{data: data} }

func (b *wireBytes) bytes() []byte {
	if b == nil {
		return nil
	}
	return b.data
}

func (b wireBytes) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]string{"__type": "Uint8Array", "data": base64.StdEncoding.EncodeToString(b.data)})
}

func (b *wireBytes) UnmarshalJSON(data []byte) error {
	var value struct {
		Type string `json:"__type"`
		Data string `json:"data"`
	}
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	if value.Type != "Uint8Array" {
		return fmt.Errorf("workflow: byte value has type %q", value.Type)
	}
	decoded, err := base64.StdEncoding.DecodeString(value.Data)
	b.data = decoded
	return err
}

func (b wireBytes) MarshalCBOR() ([]byte, error) {
	return cborEncoding.Marshal(b.data)
}

func (b *wireBytes) UnmarshalCBOR(data []byte) error {
	return payloadDecoding.Unmarshal(data, &b.data)
}

// wireTime is a time: in JSON Unix milliseconds, as the SDK's messages hold
// it, and in CBOR an RPC time. It reads Unix milliseconds in either form.
type wireTime struct{ at time.Time }

func newWireTime(at time.Time) *wireTime {
	if at.IsZero() {
		return nil
	}
	return &wireTime{at: at}
}

func (t *wireTime) time() time.Time {
	if t == nil {
		return time.Time{}
	}
	return t.at
}

func (t wireTime) MarshalJSON() ([]byte, error) {
	return json.Marshal(t.at.UnixMilli())
}

func (t *wireTime) UnmarshalJSON(data []byte) error {
	var millis float64
	if err := json.Unmarshal(data, &millis); err != nil {
		return err
	}
	t.at = time.UnixMilli(int64(math.Round(millis))).UTC()
	return nil
}

func (t wireTime) MarshalCBOR() ([]byte, error) {
	return cborEncoding.Marshal(t.at)
}

func (t *wireTime) UnmarshalCBOR(data []byte) error {
	at, err := readRPCTime(data)
	t.at = at
	return err
}

// wireDate is a time the SDK's messages hold as a Date: in JSON as
// JSON.stringify writes one, and in CBOR an RPC time.
type wireDate struct{ at time.Time }

func (d wireDate) MarshalJSON() ([]byte, error) {
	return json.Marshal(d.at.UTC().Format("2006-01-02T15:04:05.000Z"))
}

func (d *wireDate) UnmarshalJSON(data []byte) error {
	return d.at.UnmarshalJSON(data)
}

func (d wireDate) MarshalCBOR() ([]byte, error) {
	return cborEncoding.Marshal(d.at)
}

func (d *wireDate) UnmarshalCBOR(data []byte) error {
	at, err := readRPCTime(data)
	d.at = at
	return err
}

// readRPCTime reads a time of the RPC: RFC 3339 text, tagged or not, epoch
// seconds under tag 1, or Unix milliseconds, as the SDK's client writes
// a number.
func readRPCTime(data []byte) (time.Time, error) {
	var value any
	if err := payloadDecoding.Unmarshal(data, &value); err != nil {
		return time.Time{}, err
	}
	switch value := value.(type) {
	case time.Time:
		return value.UTC(), nil
	case string:
		return time.Parse(time.RFC3339Nano, value)
	case uint64:
		return time.UnixMilli(int64(value)).UTC(), nil
	case int64:
		return time.UnixMilli(value).UTC(), nil
	case float64:
		return time.UnixMilli(int64(math.Round(value))).UTC(), nil
	}
	return time.Time{}, fmt.Errorf("workflow: time value has type %T", value)
}

func unixMilli(at *time.Time) *int64 {
	if at == nil {
		return nil
	}
	millis := at.UnixMilli()
	return &millis
}

func fromUnixMilli(millis *int64) *time.Time {
	if millis == nil {
		return nil
	}
	at := time.UnixMilli(*millis).UTC()
	return &at
}

// payloadDecoding reads messages, with maps of data as map[string]any and
// tagged times as time.Time.
var payloadDecoding = func() cbor.DecMode {
	mode, err := cbor.DecOptions{DefaultMapType: reflect.TypeFor[map[string]any](), TimeTag: cbor.DecTagOptional}.DecMode()
	if err != nil {
		panic(err)
	}
	return mode
}()

// MarshalJSON writes the options as the Workflow SDK's queue takes them,
// with Delay and Retention in seconds.
func (o QueueOptions) MarshalJSON() ([]byte, error) {
	return json.Marshal(o.wire())
}

// UnmarshalJSON reads options as the Workflow SDK's queue takes them.
func (o *QueueOptions) UnmarshalJSON(data []byte) error {
	var wire wireOptions
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	*o = wire.options()
	return nil
}

// MarshalCBOR writes the options as World Remote's RPC carries them.
func (o QueueOptions) MarshalCBOR() ([]byte, error) {
	return cborEncoding.Marshal(o.wire())
}

// UnmarshalCBOR reads options as World Remote's RPC carries them.
func (o *QueueOptions) UnmarshalCBOR(data []byte) error {
	var wire wireOptions
	if err := payloadDecoding.Unmarshal(data, &wire); err != nil {
		return err
	}
	*o = wire.options()
	return nil
}

type wireOptions struct {
	DeploymentID     string  `json:"deploymentId,omitempty" cbor:"deploymentId,omitempty"`
	IdempotencyKey   string  `json:"idempotencyKey,omitempty" cbor:"idempotencyKey,omitempty"`
	DelaySeconds     float64 `json:"delaySeconds,omitempty" cbor:"delaySeconds,omitempty"`
	RetentionSeconds float64 `json:"retentionSeconds,omitempty" cbor:"retentionSeconds,omitempty"`
	SpecVersion      int     `json:"specVersion,omitempty" cbor:"specVersion,omitempty"`
}

func (o QueueOptions) wire() wireOptions {
	return wireOptions{DeploymentID: o.DeploymentID, IdempotencyKey: o.IdempotencyKey, DelaySeconds: o.Delay.Seconds(), RetentionSeconds: o.Retention.Seconds(), SpecVersion: o.SpecVersion}
}

func (o wireOptions) options() QueueOptions {
	return QueueOptions{DeploymentID: o.DeploymentID, IdempotencyKey: o.IdempotencyKey, Delay: seconds(o.DelaySeconds), Retention: seconds(o.RetentionSeconds), SpecVersion: o.SpecVersion}
}

// seconds returns a duration of s seconds, rounded to the millisecond.
func seconds(s float64) time.Duration {
	return time.Duration(math.Round(s*1000)) * time.Millisecond
}

// cborEncoding writes times as tagged RFC 3339 strings with nanoseconds, so
// the SDK's readers decode them as Dates and Go readers keep full precision.
var cborEncoding = func() cbor.EncMode {
	mode, err := cbor.EncOptions{Time: cbor.TimeRFC3339Nano, TimeTag: cbor.EncTagRequired}.EncMode()
	if err != nil {
		panic(err)
	}
	return mode
}()
