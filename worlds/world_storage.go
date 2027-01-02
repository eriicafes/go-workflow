package worlds

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"strconv"
	"strings"
	"time"
)

// Storage records each run as an append-only event log and serves the runs,
// steps, and hooks derived from it.
type Storage interface {
	StorageRuns
	StorageSteps
	StorageEvents
	StorageHooks
}

// StorageRuns reads runs and changes their attributes.
type StorageRuns interface {
	// RunsGet returns the run identified by RunID. It returns ErrRunNotFound when
	// the run does not exist. It applies ResolveData to the returned run.
	RunsGet(context.Context, RunsGetInput) (Run, error)
	// RunsList returns runs that match the input filters. It applies Pagination
	// and ResolveData to the result.
	RunsList(context.Context, RunsListInput) (PaginatedResponse[Run], error)
	// RunsWaitForTerminalStatus blocks until the run reaches a terminal status,
	// Timeout elapses, or ctx is done. It returns the current run when Timeout
	// elapses first, and ctx.Err() when ctx is done first.
	RunsWaitForTerminalStatus(context.Context, RunsWaitForTerminalStatusInput) (Run, error)
	// RunsSetAttributes applies Changes to the run, finished or not, in one
	// write, and returns the run's attributes after them. It appends no
	// event: an attr_set is appended through EventsCreate. A World whose Features don't
	// report SetAttributes ignores the changes.
	RunsSetAttributes(context.Context, RunsSetAttributesInput) (RunsSetAttributesResult, error)
	// RunsDeleteDataMany deletes the data of finished runs: their payloads,
	// the payloads in their events, their hooks' metadata, and their streams'
	// chunks, leaving each stream empty and closed. The run, step, event, and
	// hook records stay, and the run's ExpiredAt is set. It returns one
	// result per RunID, in order. A World whose Features don't report
	// DeleteData returns an error wrapping errors.ErrUnsupported.
	RunsDeleteDataMany(context.Context, RunsDeleteDataManyInput) (RunsDeleteDataManyResult, error)
}

// StorageSteps reads the steps of a run.
type StorageSteps interface {
	// StepsGet returns the step identified by RunID and StepID. It returns
	// ErrStepNotFound when the step does not exist. It applies ResolveData to the
	// returned step.
	StepsGet(context.Context, StepsGetInput) (Step, error)
	// StepsList returns the steps in a run. It applies Pagination and ResolveData
	// to the result.
	StepsList(context.Context, StepsListInput) (PaginatedResponse[Step], error)
}

// StorageEvents appends to and reads a run's event log. Appending an event
// updates the run, step, and hook views derived from it in the same operation.
type StorageEvents interface {
	// EventsCreateRun creates the identified run and its initial run_created
	// event, recording SpecVersion on the run. It does not deduplicate calls.
	// It returns ErrRunAlreadyExists when the run already exists.
	// run_created takes the first position and counts as in-band, without
	// being fenced, so its result's Allocated is zero.
	EventsCreateRun(context.Context, EventsCreateRunInput) (EventResult, error)
	// EventsCreate appends a lifecycle event to a run. Events in the result are
	// selected by EventsCreateInput. For a step_created event, Step holds the
	// step and StepCreated reports whether this call created it.
	//
	// It returns ErrEventInvalid for a malformed event, a *RunExpiredError when
	// the run is terminal and the event needs a running run, ErrHookNotActive
	// when the target hook does not allow the event, and a *HookConflictError when
	// a hook_created token is taken.
	//
	// A finished run refuses a transition, and a new step, wait, hook, or
	// attribute, with ErrEntityConflict, also matching a *RunExpiredError.
	// It still records a running step's step_completed, step_failed, and
	// step_retrying. A wait_completed without its wait_created is refused
	// with ErrEventNotFound.
	//
	// A step event needs its unfinished step: ErrStepNotFound without it,
	// ErrEntityConflict once it finished, and a *TooEarlyError for a
	// step_started before its retry is due. An inline step's first
	// step_started, whose protocol.StepStartedData has Inline, StepName, and Input,
	// creates the step. An attr_set's changes are checked as CheckAttrSet
	// says.
	//
	// An event that repeats a creation the run's log holds, a second
	// step_created, wait_created, wait_completed, hook_created, an inline
	// step's creating step_started, or an attr_set of the workflow with the
	// same correlation ID, is refused with ErrEntityConflict. A run_started
	// of a running run appends nothing and returns a result without an
	// EventID, or is refused with ErrEntityConflict. A run_cancelled of a
	// cancelled run is appended and leaves the run as it was. A step_started
	// for a step already started is not a repeat. It appends a new attempt.
	EventsCreate(context.Context, EventsCreateInput) (EventResult, error)
	// EventsCreateBatch appends Events to a run in order, as one in-band
	// write when InBand is set, fenced as one block. It appends none of
	// them, and returns an error, when any event is invalid, the run does not
	// exist, or the fence refuses the block. Otherwise each event has a
	// result in EventBatchResult.Results, refused or appended as EventsCreate
	// would refuse or append it alone, and a repeated run_started is refused
	// with ErrEntityConflict. A batch is not all-or-nothing, but it is ordered
	// per correlation ID: once an event is refused, every later event of the
	// batch with the same correlation ID is refused too, so a step's outcome
	// never lands behind its refused creation.
	EventsCreateBatch(context.Context, EventsCreateBatchInput) (EventBatchResult, error)
	// EventsGet returns the event identified by RunID and EventID. It returns
	// ErrEventNotFound when the event does not exist. It applies ResolveData to
	// the returned event.
	EventsGet(context.Context, EventsGetInput) (Event, error)
	// EventsList returns the events in a run. It applies Pagination and
	// ResolveData to the result. Every page carries the run's Snapshot, read
	// before the page, so a listing from the first page to the last covers
	// every position the first page's Snapshot counts.
	EventsList(context.Context, EventsListInput) (EventsListResponse, error)
	// EventsListByCorrelationID returns events in a run that match CorrelationID.
	// It applies Pagination and ResolveData to the result.
	EventsListByCorrelationID(context.Context, EventsListByCorrelationIDInput) (PaginatedResponse[Event], error)
}

// StorageHooks reads hooks and claims hook tokens.
type StorageHooks interface {
	// HooksGet returns the hook identified by HookID. It returns a *HookNotFoundError
	// when the hook does not exist, including once it is disposed or its
	// run ended without retaining its token. It applies ResolveData to the
	// returned hook.
	HooksGet(context.Context, HooksGetInput) (Hook, error)
	// HooksGetByToken returns the hook that owns Token. It returns
	// a *HookNotFoundError when no hook owns the token, including after its
	// retention has ended. It applies ResolveData to the returned hook.
	HooksGetByToken(context.Context, HooksGetByTokenInput) (Hook, error)
	// HooksList returns hooks that match the input filters, which never
	// include a disposed hook. It applies Pagination and ResolveData to the
	// result.
	HooksList(context.Context, HooksListInput) (PaginatedResponse[Hook], error)
}

type (
	// RunsGetInput holds the arguments to RunsGet.
	RunsGetInput struct {
		RunID       RunID
		ResolveData ResolveData
	}
	// RunsListInput holds the arguments to RunsList.
	RunsListInput struct {
		// WorkflowName selects runs of one workflow. Empty selects every
		// workflow.
		WorkflowName string
		// Status selects runs in any of the listed statuses. Nil selects
		// every status, and an empty, non-nil Status selects none.
		Status      []Status
		Pagination  PaginationOptions
		ResolveData ResolveData
	}
	// RunsWaitForTerminalStatusInput holds the arguments to
	// RunsWaitForTerminalStatus.
	RunsWaitForTerminalStatusInput struct {
		RunID RunID
		// Timeout is the longest the call waits. Zero returns the current run
		// without waiting.
		Timeout     time.Duration
		ResolveData ResolveData
	}
	// AttributeChange sets or deletes one run attribute.
	AttributeChange struct {
		Key string `json:"key" cbor:"key"`
		// Value is the new value. Nil deletes the attribute.
		Value *string `json:"value" cbor:"value"`
	}
	// RunsDeleteDataManyInput holds the arguments to RunsDeleteDataMany:
	// one to MaxDeleteDataRunIDs unique run IDs.
	RunsDeleteDataManyInput struct {
		RunIDs []RunID `cbor:"runIds"`
	}
	// RunsDeleteDataManyResult is the result of RunsDeleteDataMany: one
	// result per requested run, in order, and a count of each outcome.
	RunsDeleteDataManyResult struct {
		Summary DeleteDataSummary
		Results []RunsDeleteDataResult
	}
	// DeleteDataSummary counts the outcomes of RunsDeleteDataMany.
	DeleteDataSummary struct {
		Requested      int
		Deleted        int
		AlreadyDeleted int
		Skipped        int
		NotCreated     int
		NotFound       int
		Failed         int
	}
	// RunsDeleteDataResult is the outcome of deleting one run's data.
	RunsDeleteDataResult struct {
		RunID   RunID
		Outcome DeleteDataOutcome
		// Reason is set for DeleteDataSkipped.
		Reason string `cbor:",omitempty"`
		// Status is set for DeleteDataSkipped.
		Status Status `cbor:",omitempty"`
		// Code is set for DeleteDataFailed.
		Code string `cbor:",omitempty"`
		// Retryable is set for DeleteDataFailed.
		Retryable bool `cbor:",omitempty"`
	}
	// RunsSetAttributesInput holds the arguments to RunsSetAttributes.
	RunsSetAttributesInput struct {
		RunID   RunID
		Changes []AttributeChange
		// Writer names what set the attributes in the event EncodeAttrSet
		// returns; nil names a workflow writer. RunsSetAttributes records no
		// writer.
		Writer *AttributeWriter
		// AllowReservedAttributes records that the writer permitted keys
		// with the reserved prefix.
		AllowReservedAttributes bool
	}
	// RunsSetAttributesResult is the result of RunsSetAttributes.
	RunsSetAttributesResult struct {
		// Attributes holds the run's attributes after the changes.
		Attributes map[string]string
	}
)

// Attributes the runtime sets on a child run.
const (
	// ParentRunIDAttribute holds the ID of the run that started a child run.
	ParentRunIDAttribute = "$parentRunId"
	// RootRunIDAttribute holds the ID of the run at the root of a child run's
	// lineage.
	RootRunIDAttribute = "$rootRunId"
	// RetentionAttribute holds a run's data retention.
	RetentionAttribute = "$retention"
)

// Run is the view of one run derived from its event log.
type Run struct {
	RunID        RunID
	WorkflowName string
	Status       Status
	// Input is the run's argument list, [input], as a payload.
	Input []byte
	// Output is the output payload of a completed run.
	Output []byte
	// Error is the error payload of a failed run. DecodeErrorPayload
	// decodes it.
	Error []byte
	// ErrorCode is the category of a failed run's error, such as USER_ERROR,
	// from its run_failed. It is metadata, kept when the run's data is
	// deleted.
	ErrorCode  string
	Attributes map[string]string
	// DeploymentID is the deployment the run is pinned to, recorded when the
	// run is created. Empty means the run is not pinned.
	DeploymentID string
	// EncryptionPublicKey is the run's public key in base64, which writers
	// outside the run seal payloads to. It is empty when the run's payloads
	// are not encrypted.
	EncryptionPublicKey string
	// SpecVersion is the spec version the run was created under,
	// SpecVersion.
	SpecVersion int
	CreatedAt   time.Time
	UpdatedAt   time.Time
	StartedAt   *time.Time
	CompletedAt *time.Time
	// ExecutionContext is plain-text metadata about how the run was started.
	ExecutionContext map[string]any
	// ExpiredAt is when the run's data was deleted, or is deleted for a
	// World's retention. Once it has passed, the run's payloads are gone and
	// Run.Value returns a *RunExpiredError.
	ExpiredAt *time.Time
	// StartHook is the run's start hook, with its HookID and without its
	// metadata, when the run was created with one.
	StartHook *StartHook
}

type (
	// StepsGetInput holds the arguments to StepsGet.
	StepsGetInput struct {
		RunID       RunID
		StepID      StepID
		ResolveData ResolveData
	}

	// StepsListInput holds the arguments to StepsList.
	StepsListInput struct {
		RunID       RunID
		Pagination  PaginationOptions
		ResolveData ResolveData
	}
)

// Step is the view of one step derived from its run's event log.
type Step struct {
	RunID    RunID
	StepID   StepID
	StepName string
	// Status is pending before the first attempt starts and again while a
	// retry is scheduled.
	Status Status
	// Input is the step's arguments, {args: [input]}, as a payload.
	Input []byte
	// Output is the output payload of a completed step.
	Output []byte
	// Error is the JSON-encoded Error of the last failed attempt.
	// DecodeErrorPayload decodes it.
	Error []byte
	// Attempt is the number of attempts started so far.
	Attempt int
	// SpecVersion is the spec version of the event that created the step.
	SpecVersion int
	CreatedAt   time.Time
	UpdatedAt   time.Time
	StartedAt   *time.Time
	CompletedAt *time.Time
	// RetryAfter is the earliest time of the next attempt while a retry is
	// scheduled.
	RetryAfter *time.Time
}

type (
	// HooksGetInput holds the arguments to HooksGet.
	HooksGetInput struct {
		HookID      HookID
		ResolveData ResolveData
	}
	// HooksGetByTokenInput holds the arguments to HooksGetByToken.
	HooksGetByTokenInput struct {
		Token       string
		ResolveData ResolveData
	}
	// HooksListInput holds the arguments to HooksList.
	HooksListInput struct {
		Pagination PaginationOptions
		// RunID selects the hooks of one run. Empty selects every run.
		RunID       RunID
		ResolveData ResolveData
	}
	// HookResumeCapabilities is what a World attests about resuming a hook:
	// HookResumeDedupVersion is the version of resume deduplication it
	// applies, or zero for none.
	HookResumeCapabilities struct {
		HookResumeDedupVersion int `json:"hookResumeDedupVersion" cbor:"hookResumeDedupVersion"`
	}
	// HookClaimedFrom names the hook that took a token with a forced claim.
	HookClaimedFrom struct {
		RunID  RunID  `json:"runId" cbor:"runId"`
		HookID HookID `json:"hookId" cbor:"hookId"`
		// WorkflowName is the workflow of the run a forced claim took its
		// token from, so the claimant wakes the run without reading it. A
		// World sets it on a hook's ClaimedFrom when it has the run.
		WorkflowName string `json:"workflowName,omitempty" cbor:"workflowName,omitempty"`
		// DeploymentID is that run's deployment, set with WorkflowName.
		DeploymentID string `json:"deploymentId,omitempty" cbor:"deploymentId,omitempty"`
		// RunSpecVersion is that run's spec version, set with WorkflowName.
		RunSpecVersion int `json:"runSpecVersion,omitempty" cbor:"runSpecVersion,omitempty"`
	}
)

// HookResumeContext is the part of a hook's run that addresses the
// deliveries its payloads queue: the run's deployment and workflow.
type HookResumeContext struct {
	DeploymentID string
	WorkflowName string
	// EncryptionPublicKey is the run's public key in base64, which a
	// payload sent to the hook is sealed to. It is empty when the run's
	// payloads are not encrypted.
	EncryptionPublicKey string
	// RunSpecVersion is the spec version of the hook's run.
	RunSpecVersion int
	// WorkflowCoreVersion is the workflowCoreVersion of the run's
	// ExecutionContext, which tells a Workflow SDK resume the payload formats
	// the run reads. Empty when the run did not record it.
	WorkflowCoreVersion string
	// NodeVersion is the nodeVersion of the run's ExecutionContext, which
	// tells a resume as WorkflowCoreVersion does. Empty when the run did not
	// record it.
	NodeVersion string
	// TraceCarrier is the trace context the run was started in, from the
	// traceCarrier of its ExecutionContext, which a resume's span links to.
	// It is nil when the run was not started in a trace.
	TraceCarrier map[string]string
}

// HookResumeContext returns the resume context a hook of the run copies
// from it.
func (run Run) HookResumeContext() HookResumeContext {
	return HookResumeContext{
		DeploymentID:        run.DeploymentID,
		WorkflowName:        run.WorkflowName,
		EncryptionPublicKey: run.EncryptionPublicKey,
		RunSpecVersion:      run.SpecVersion,
		WorkflowCoreVersion: executionString(run.ExecutionContext, ExecutionContextWorkflowCoreVersion),
		NodeVersion:         executionString(run.ExecutionContext, ExecutionContextNodeVersion),
		TraceCarrier:        ExecutionTraceCarrier(run.ExecutionContext),
	}
}

// HookResumeContext returns the resume context of the start hook created
// with the run.
func (input EventsCreateRunInput) HookResumeContext() HookResumeContext {
	return HookResumeContext{
		DeploymentID:        input.DeploymentID,
		WorkflowName:        input.WorkflowName,
		EncryptionPublicKey: input.EncryptionPublicKey,
		RunSpecVersion:      SpecVersion,
		WorkflowCoreVersion: executionString(input.ExecutionContext, ExecutionContextWorkflowCoreVersion),
		NodeVersion:         executionString(input.ExecutionContext, ExecutionContextNodeVersion),
		TraceCarrier:        ExecutionTraceCarrier(input.ExecutionContext),
	}
}

// executionString returns the string value of key in executionContext, or
// "" when it has none.
func executionString(executionContext map[string]any, key string) string {
	value, _ := executionContext[key].(string)
	return value
}

// ExecutionTraceCarrier returns the trace carrier recorded in an
// ExecutionContext, or nil when it records none or an empty one.
func ExecutionTraceCarrier(executionContext map[string]any) map[string]string {
	var carrier map[string]string
	switch recorded := executionContext[ExecutionContextTraceCarrier].(type) {
	case map[string]string:
		carrier = make(map[string]string, len(recorded))
		maps.Copy(carrier, recorded)
	case map[string]any:
		carrier = make(map[string]string, len(recorded))
		for key, value := range recorded {
			if text, ok := value.(string); ok {
				carrier[key] = text
			}
		}
	}
	if len(carrier) == 0 {
		return nil
	}
	return carrier
}

// Hook is the view of one hook derived from its run's event log. A hook
// exists from its hook_created until its hook_disposed, a forced claim of its
// token, or the end of its run once its token retention ends.
type Hook struct {
	RunID RunID
	// ResumeContext is copied from the hook's run when the hook is created, so
	// a delivery queued for its payloads is addressed without reading the run.
	ResumeContext HookResumeContext
	HookID        HookID
	Token         string
	// Metadata is the hook's metadata payload, recorded when it was created.
	// A webhook's holds how it responds, as WebhookMetadata.
	Metadata []byte
	// IsWebhook reports that the hook is a webhook, which HTTP requests to
	// its URL resume.
	IsWebhook bool
	// IsSystem reports that the framework created the hook for its own use,
	// not the workflow's code.
	IsSystem bool
	// TokenRetentionUntil is the earliest time terminal-run cleanup may release
	// the token, or nil when there is no retention reservation. Active runs
	// keep their tokens beyond it, and explicit disposal always releases them
	// immediately.
	TokenRetentionUntil *time.Time
	ClaimedFrom         *HookClaimedFrom
	// SpecVersion is the spec version of the event that created the hook.
	SpecVersion int
	// ResumeCapabilities is, on a read by token, what the World attests
	// about resuming the hook now, or nil when it attests nothing. A backend
	// may attest it per read rather than as a capability.
	ResumeCapabilities *HookResumeCapabilities
	CreatedAt          time.Time
}

// WaitStatus is the status of a wait.
type WaitStatus string

const (
	WaitStatusWaiting   WaitStatus = "waiting"
	WaitStatusCompleted WaitStatus = "completed"
)

// Wait is the view of one wait derived from its run's event log, which a
// wait_created or wait_completed write returns. Its WaitID is the run's ID and
// the wait's correlation ID joined by a hyphen.
type Wait struct {
	WaitID      string
	RunID       RunID
	Status      WaitStatus
	ResumeAt    *time.Time
	CompletedAt *time.Time
	CreatedAt   time.Time
	UpdatedAt   time.Time
	SpecVersion int
}

// EventType names the kind of an event and determines the shape of its Data.
type EventType string

const (
	// EventTypeRunCreated records a new run with its workflow name, input,
	// and attributes. It is always the first event of a run.
	EventTypeRunCreated EventType = "run_created"
	// EventTypeRunStarted records that a flow started replaying the run's
	// workflow.
	EventTypeRunStarted EventType = "run_started"
	// EventTypeRunCompleted records the run's output.
	EventTypeRunCompleted EventType = "run_completed"
	// EventTypeRunFailed records the run's error.
	EventTypeRunFailed EventType = "run_failed"
	// EventTypeRunCancelled records that the run was cancelled.
	EventTypeRunCancelled EventType = "run_cancelled"
	// EventTypeAttrSet records changes to the run's attributes.
	EventTypeAttrSet EventType = "attr_set"
	// EventTypeStepCreated records a step with its name and input.
	EventTypeStepCreated EventType = "step_created"
	// EventTypeStepStarted records that a delivery started an attempt of the
	// step. A pending or running step can be started, and each start is a new
	// attempt.
	EventTypeStepStarted EventType = "step_started"
	// EventTypeStepCompleted records the step's output.
	EventTypeStepCompleted EventType = "step_completed"
	// EventTypeStepFailed records the step's final error.
	EventTypeStepFailed EventType = "step_failed"
	// EventTypeStepRetrying records a failed attempt and when the step is
	// retried.
	EventTypeStepRetrying EventType = "step_retrying"
	// EventTypeHookCreated records a hook and the token it claims.
	EventTypeHookCreated EventType = "hook_created"
	// EventTypeHookReceived records a hook's payload, or a webhook's request
	// or response.
	EventTypeHookReceived EventType = "hook_received"
	// EventTypeHookDisposed records that a hook released its token, or lost
	// it to a forced claim when its protocol.HookDisposedData has ForceClaimedBy.
	EventTypeHookDisposed EventType = "hook_disposed"
	// EventTypeHookConflict records that a hook could not be created because
	// another run owns its token.
	EventTypeHookConflict EventType = "hook_conflict"
	// EventTypeWaitCreated records a timer.
	EventTypeWaitCreated EventType = "wait_created"
	// EventTypeWaitCompleted records that a wait completed.
	EventTypeWaitCompleted EventType = "wait_completed"
	// EventTypeRateCreated records a rate limit call and, once committed,
	// the slot it waits for.
	EventTypeRateCreated EventType = "rate_created"
	// EventTypeRateAcquired records that a rate limit call took its slot.
	EventTypeRateAcquired EventType = "rate_acquired"
	// EventTypeRateFailed records that a rate limit call gave up.
	EventTypeRateFailed EventType = "rate_failed"
	// EventTypeLockCreated records a lock call and, once committed, when it
	// asks again for its slot.
	EventTypeLockCreated EventType = "lock_created"
	// EventTypeLockAcquired records that a lock call took a slot.
	EventTypeLockAcquired EventType = "lock_acquired"
	// EventTypeLockReleased records that a lock call gave its slot back.
	EventTypeLockReleased EventType = "lock_released"
	// EventTypeLockFailed records that a lock call ended without a slot.
	EventTypeLockFailed EventType = "lock_failed"
	// EventTypeNoop fills a position whose writer allocated it and stopped.
	// Only a World writes it, and it means nothing to a replay.
	EventTypeNoop EventType = "noop"
)

// Valid reports whether t is one of the defined event types.
func (t EventType) Valid() bool {
	switch t {
	case EventTypeRunCreated, EventTypeRunStarted, EventTypeRunCompleted, EventTypeRunFailed,
		EventTypeRunCancelled, EventTypeAttrSet, EventTypeStepCreated, EventTypeStepStarted,
		EventTypeStepCompleted, EventTypeStepFailed, EventTypeStepRetrying,
		EventTypeHookCreated, EventTypeHookReceived, EventTypeHookDisposed, EventTypeHookConflict,
		EventTypeWaitCreated, EventTypeWaitCompleted,
		EventTypeRateCreated, EventTypeRateAcquired, EventTypeRateFailed,
		EventTypeLockCreated, EventTypeLockAcquired, EventTypeLockReleased, EventTypeLockFailed:
		return true
	default:
		return false
	}
}

// Creatable reports whether a caller may append an event of type t with
// EventsCreate or EventsCreateBatch: any defined type but run_created, which
// EventsCreateRun writes, and hook_conflict, which only a World records.
func (t EventType) Creatable() bool {
	return t.Valid() && t != EventTypeRunCreated && t != EventTypeHookConflict
}

type (
	// EventsCreateRunInput holds the arguments to EventsCreateRun.
	EventsCreateRunInput struct {
		RunID        RunID
		WorkflowName string
		// Input is the run's argument list, [input], as a payload.
		Input      []byte
		Attributes map[string]string
		// DeploymentID pins the run to a deployment. Empty leaves the run
		// unpinned. The World records it in run_created and on the Run.
		DeploymentID string
		// EncryptionPublicKey is the run's public key in base64, set when its
		// payloads are encrypted. The World records it in run_created, on the
		// Run, and in the ResumeContext of the run's hooks.
		EncryptionPublicKey string
		// ExecutionContext is plain-text metadata about how the run was
		// started, such as ExecutionContextReplayedFromRunID. The World
		// records it in run_created and on the Run.
		ExecutionContext map[string]any
		// StartHook, on a World whose Capabilities report AtomicStartHook, creates
		// the run's start hook in the same write as the run, claiming its
		// token.
		// When another run holds the token, no run is created and the World
		// returns a *HookConflictError naming that run.
		StartHook *StartHook
		// AllowReservedAttributes permits Attributes keys that start with
		// ReservedAttributePrefix, which framework code sets, such as a
		// child run's lineage and a run's retention. run_created records it.
		AllowReservedAttributes bool
		// SpecVersion is the spec version of the run's creator, which the
		// World records on the run and its run_created. Zero records
		// MintedSpecVersion.
		SpecVersion int
	}
	// EventsCreateInput holds the arguments to EventsCreate. Its options
	// select the events returned in EventResult.Events, letting a caller
	// catch up on events appended since it last read the log, and fence an
	// in-band write. A run_started that starts its run, or finds it
	// started, also returns the run's log in Events (its preload), unless
	// SkipPreload is set: the run's first events, as EventsList returns
	// them, with EventResult.HasMore set when more follow. A World may
	// leave the preload out.
	EventsCreateInput struct {
		RunID RunID
		Event EventsCreateRequest
		// EventCount is the number of events the caller already holds, the
		// position it decided the write from. When set, Events holds every
		// event after that count that was in the log before this call, plus
		// an induced same-run disposal on force claim. The primary returned
		// event is not included. A caller that holds no event, with a count
		// under one, is sent none, as the Workflow SDK's Worlds send. It
		// takes precedence over SinceCursor.
		//
		// For an in-band write, Events is the skipped-slot report: every
		// event between EventCount and the write's own position, in order.
		// When the World cannot return all of them, it returns what it can
		// and sets EventResult.HasMore.
		EventCount *int
		// SinceCursor is the ID of the last event the caller holds. When set
		// and EventCount is nil, Events holds the earlier events after it, on
		// the same terms. When both are unset, Events is empty, but for a
		// run_started's preload.
		SinceCursor string
		// SkipPreload asks a run_started for no preload, for a writer that
		// reads no log from the answer, such as a run's first delivery.
		SkipPreload bool
		ResolveData EventsResolveData
		// InBand makes the append an in-band write: one made by the run's
		// orchestrator, which fences it with ExpectedSeqInBand. The World
		// appends only when the run's in-band position still equals it, and
		// advances the position by the positions it allocates. Otherwise it
		// returns an *InBandSupersededError and appends nothing, because
		// another orchestrator has written since. An out-of-band write is
		// never refused and leaves the position unchanged.
		InBand bool
		// ExpectedSeqInBand is the run's in-band position as the orchestrator
		// last saw it. It is set with InBand.
		ExpectedSeqInBand *int
		// ResumeID names one logical resume, which deduplicates a
		// hook_received on a World whose Capabilities report HookResumeDedup.
		// A repeat with the same ResumePayloadDigest returns the event it
		// committed and appends nothing. One with another digest returns
		// ErrEventInvalid.
		ResumeID string
		// ResumePayloadDigest is the hex SHA-256 of the resume's payload. It
		// is set with ResumeID.
		ResumePayloadDigest string
		// AfterStepBody marks a step_failed that records the failure of a
		// step function that ran. Losing such a write to a redelivery runs
		// the function again, so a World may keep one it cannot place yet
		// waiting longer than another write. It is advisory: a World may
		// ignore it.
		AfterStepBody bool
		// StepCreatedAt is when the step a step_started starts was created,
		// set only on the first attempt's step_started of a step created
		// by a step_created and started by its own delivery, so a World
		// can report the step's creation-to-start latency without reading
		// the log. It is telemetry: a World may ignore it, and does not
		// store it in the event.
		StepCreatedAt time.Time
		// ReplayDivergenceCount is how many replays of the writer's delivery
		// diverged before the replay that made this write got past them. It
		// is telemetry: a World may log it, and never stores it.
		ReplayDivergenceCount int
		// ReplayDivergenceEventIDs are the events those replays diverged at,
		// oldest first. They are telemetry too.
		ReplayDivergenceEventIDs []EventID
	}
	// EventsCreateBatchInput holds the arguments to EventsCreateBatch.
	EventsCreateBatchInput struct {
		RunID RunID
		// InBand fences the whole batch as one in-band write, as in
		// EventsCreateInput.
		InBand bool `cbor:",omitempty"`
		// ExpectedSeqInBand is the in-band position InBand fences with, as in
		// EventsCreateInput.
		ExpectedSeqInBand *int `cbor:",omitempty"`
		// EventCount is the position the batch was decided from. For an
		// in-band batch, EventBatchResult.Events is the skipped-slot report
		// of the block, as for EventsCreateInput.EventCount.
		EventCount *int
		Events     []EventsCreateRequest
	}
	// EventsGetInput holds the arguments to EventsGet.
	EventsGetInput struct {
		RunID       RunID
		EventID     EventID
		ResolveData EventsResolveData
	}
	// EventsCreateRequest is an event to append.
	EventsCreateRequest struct {
		EventType EventType
		// CorrelationID is the ID of the step, hook, or wait the event belongs
		// to. It is empty for events about the run itself.
		CorrelationID string
		// Data is the event payload, whose shape depends on EventType.
		Data []byte
		// OccurredAt is when the writer decided the event. A World stores an
		// in-band write's OccurredAt as the event's CreatedAt, so a replay
		// reads the time the writer used. A zero OccurredAt, or an
		// out-of-band write, takes the World's clock.
		OccurredAt time.Time
		// SpecVersion is the spec version of the writer, which the World
		// records on the event. Zero records SpecVersion.
		SpecVersion int
		// ConsumedThrough is set on an in-band write the workflow consumed
		// before it was committed: the highest slot of the log the writer
		// held when the workflow consumed it. A World whose Capabilities
		// report ConsumedThrough stores it on the event.
		ConsumedThrough *uint64
	}
	// EventsListInput holds the arguments to EventsList.
	EventsListInput struct {
		RunID       RunID
		Pagination  PaginationOptions
		ResolveData EventsResolveData
	}
	// EventsListByCorrelationIDInput holds the arguments to
	// EventsListByCorrelationID.
	EventsListByCorrelationIDInput struct {
		RunID         RunID
		CorrelationID string
		Pagination    PaginationOptions
		ResolveData   EventsResolveData
	}
	// EventResult is the result of appending one event.
	EventResult struct {
		// EventID identifies the appended or previously admitted event.
		EventID EventID
		// EventType is that event's type.
		EventType EventType
		// CreatedAt is when that event was appended.
		CreatedAt time.Time
		// Events holds the events selected by EventsCreateInput.
		Events []Event
		// HasMore reports that Events is incomplete: more of the log follows
		// a run_started's preload, or an in-band write's skipped-slot report
		// stops short. The write was appended, and the writer reads the log
		// before it uses anything the write resolves.
		HasMore bool
		// Event is the appended event, set by a World whose write answers
		// with it. A World that sets it answers with everything it has: an
		// entity its answer does not hold is nil. Without it, a caller reads
		// the event and the entity it changed.
		Event *Event
		// Run is the run the answer holds.
		Run *Run
		// Step is the step created by a step_created event.
		Step *Step
		Hook *Hook
		// Wait is the wait a wait_created or wait_completed event created
		// or completed.
		Wait *Wait
		Data []byte
		// StepCreated reports whether this call appended the step_created event.
		StepCreated bool
		// Allocated is, for an in-band write, the number of positions it
		// allocated: one when it appended its event, zero when the log held
		// it already. It is zero for an out-of-band write.
		Allocated int
		// MaxEvents is, on a write of the run's lifecycle such as
		// run_created or run_started, the most events the World lets the run
		// record, or nil when it sets no ceiling.
		MaxEvents *int
		// LockHandoffs holds the waiting lock calls a lock write handed a
		// slot to. The writer wakes each one's run so it claims the slot.
		LockHandoffs []LockHandoff
		// LockTick is, on a lock write's answer from a World that runs lock
		// ticks, the tick that serves the key's queue, which the writer
		// arms.
		LockTick *LockTickRef
	}
	// EventBatchResult is the result of EventsCreateBatch.
	EventBatchResult struct {
		// Results holds one result per event, in order.
		Results []EventBatchItemResult
		// Events is the skipped-slot report of an in-band batch with
		// EventCount, as in EventResult.
		Events []Event
		// HasMore reports that Events is incomplete.
		HasMore bool
		// Allocated is, for an in-band batch, the number of events it
		// appended, and zero for an out-of-band one.
		Allocated int
	}
	// EventBatchItemResult is one event's outcome in an EventBatchResult: Err is
	// its refusal, or nil when it was appended.
	EventBatchItemResult struct {
		EventResult
		Err error
	}
	// EventsListResponse is one page of a run's events.
	EventsListResponse struct {
		PaginatedResponse[Event]
		// Snapshot is the run's position counters, read before the page.
		Snapshot EventLogSnapshot
		// MaxEvents is the most events the World lets the run record, or nil
		// when it sets no ceiling.
		MaxEvents *int
	}
	// EventLogSnapshot is a run's position counters: Seq, the number of
	// positions in its log, and SeqInBand, the positions in-band writes
	// allocated, run_created's included.
	EventLogSnapshot struct {
		Seq       int
		SeqInBand int
	}
)

// HookResumeDedupVersion is the version of resume deduplication a hook's
// ResumeCapabilities attest, as the Workflow SDK numbers it: a World that
// attests it writes a hook_received once for its
// EventsCreateInput.ResumeID.
const HookResumeDedupVersion = 1

// The spec versions of the runs a World creates, as the Workflow SDK names
// them. A World records the version MintedSpecVersion picks on each run it
// creates, unless its creator names one.
const (
	// SpecVersion is the single-orchestrator model, which every run follows.
	SpecVersion = 9
	// SpecVersionRateLimits adds rate limits.
	SpecVersionRateLimits = 10
	// SpecVersionLocks adds locks. It is the newest version the runtime
	// runs.
	SpecVersionLocks = 11
	// SpecVersionMinSupported is the oldest spec version of the runs the
	// runtime runs.
	SpecVersionMinSupported = SpecVersion
	// SpecVersionMaxSupported is the newest.
	SpecVersionMaxSupported = SpecVersionLocks
)

// specVersionEnv is the environment variable that names the spec version of
// new runs.
const specVersionEnv = "WORKFLOW_SPEC_VERSION"

// MintedSpecVersion returns the spec version of the runs a World with
// capabilities creates: the newest one they allow, or WORKFLOW_SPEC_VERSION's
// when it is older.
func MintedSpecVersion(capabilities Capabilities) int {
	newest := newestSpecVersion(capabilities)
	if version, err := configuredSpecVersion(); err == nil && version != 0 {
		return min(version, newest)
	}
	return newest
}

// CheckSpecVersion returns an error when WORKFLOW_SPEC_VERSION is not a spec
// version from SpecVersionMinSupported to SpecVersionMaxSupported. A World
// with capabilities calls it when it opens.
func CheckSpecVersion(capabilities Capabilities) error {
	version, err := configuredSpecVersion()
	if newest := newestSpecVersion(capabilities); err == nil && version > newest {
		slog.Warn("workflow: ignoring WORKFLOW_SPEC_VERSION: the World's capabilities allow only older runs", "specVersion", version, "newest", newest)
	}
	return err
}

// configuredSpecVersion returns WORKFLOW_SPEC_VERSION, or zero when it is
// unset.
func configuredSpecVersion() (int, error) {
	value := strings.TrimSpace(os.Getenv(specVersionEnv))
	if value == "" {
		return 0, nil
	}
	version, err := strconv.Atoi(value)
	if err != nil || !supportedSpecVersion(version) {
		return 0, fmt.Errorf("workflow: %s must be an integer from %d to %d, got %q", specVersionEnv, SpecVersionMinSupported, SpecVersionMaxSupported, value)
	}
	return version, nil
}

func supportedSpecVersion(version int) bool {
	return version >= SpecVersionMinSupported && version <= SpecVersionMaxSupported
}

// checkRunSpecVersion returns a *RunNotSupportedError for a run of a spec
// version the runtime does not run.
func checkRunSpecVersion(version int) error {
	if supportedSpecVersion(version) {
		return nil
	}
	return &RunNotSupportedError{RunSpecVersion: version, WorldSpecVersion: SpecVersionMaxSupported}
}

// newestSpecVersion returns the newest spec version of the runs a World with
// capabilities can run.
func newestSpecVersion(capabilities Capabilities) int {
	switch {
	case capabilities.RateLimits && capabilities.Locks:
		return SpecVersionLocks
	case capabilities.RateLimits:
		return SpecVersionRateLimits
	}
	return SpecVersion
}

// DeclaredSpecVersion returns the spec version world declares, the version
// of the runs it creates, as the Workflow SDK reads a World's specVersion.
func DeclaredSpecVersion(world World) int {
	if declared, ok := world.(interface{ SpecVersion() int }); ok {
		return declared.SpecVersion()
	}
	return MintedSpecVersion(world.Capabilities())
}

// Event is one entry in a run's event log.
type Event struct {
	RunID         RunID
	EventID       EventID
	EventType     EventType
	CorrelationID string
	Data          []byte
	CreatedAt     time.Time
	// OccurredAt is when the writer decided the event, where the World
	// stores it apart from CreatedAt.
	OccurredAt *time.Time
	// ResumeID is the resume a hook_received was deduplicated under, if any.
	ResumeID string
	// SpecVersion is the spec version the event was written at.
	SpecVersion int
	// ConsumedThrough is the highest slot the writer's log held when the
	// workflow consumed the event, for a write it made running ahead. It
	// orders the events another writer committed below it after it on
	// replay.
	ConsumedThrough *uint64 `cbor:"consumedThrough,omitempty"`
}

// EventSpecVersion returns the spec version a World records for an event
// written with version: SpecVersion when it is zero.
func EventSpecVersion(version int) int {
	if version == 0 {
		return SpecVersion
	}
	return version
}

// EventIDForSlot returns the ID of the event at the given 1-based position in
// its run's event log. Event IDs sort in log order.
func EventIDForSlot(slot uint64) EventID {
	return EventID(fmt.Sprintf("evnt_%026d", slot))
}

// EventSlot returns the 1-based log position encoded in id. It returns an
// error wrapping ErrEventInvalid when id was not made by EventIDForSlot.
func EventSlot(id EventID) (uint64, error) {
	body, ok := strings.CutPrefix(string(id), "evnt_")
	if !ok || !isSlotBody(body) {
		return 0, fmt.Errorf("%w: %q", ErrEventInvalid, id)
	}
	slot, err := strconv.ParseUint(body, 10, 64)
	if err != nil || slot == 0 {
		return 0, fmt.Errorf("%w: %q", ErrEventInvalid, id)
	}
	return slot, nil
}

// slotLeadingZeros is how many leading zeros the body of an event ID made by
// EventIDForSlot has: the characters that hold a ULID's time, which is never
// zero, so a slot's body is never mistaken for a ULID.
const slotLeadingZeros = 10

// isSlotBody reports whether body, an event ID without its prefix, is a
// slot's: 26 decimal digits, the first slotLeadingZeros of them zeros.
func isSlotBody(body string) bool {
	if len(body) != 26 {
		return false
	}
	for index := range len(body) {
		if body[index] < '0' || body[index] > '9' || index < slotLeadingZeros && body[index] != '0' {
			return false
		}
	}
	return true
}

// MaxDeleteDataRunIDs is the most run IDs one RunsDeleteDataMany call takes.
const MaxDeleteDataRunIDs = 100

// DeleteDataOutcome is the outcome of deleting one run's data.
type DeleteDataOutcome string

const (
	// DeleteDataDeleted reports that the call deleted the run's data.
	DeleteDataDeleted DeleteDataOutcome = "deleted"
	// DeleteDataAlreadyDeleted reports that the run's data was already
	// gone, and whatever an earlier deletion left was deleted.
	DeleteDataAlreadyDeleted DeleteDataOutcome = "already_deleted"
	// DeleteDataSkipped reports that the run has not finished, so nothing
	// was deleted. Its Reason is DeleteDataRunNotTerminal.
	DeleteDataSkipped DeleteDataOutcome = "skipped"
	// DeleteDataNotCreated reports a run cancelled before it was created.
	// go-workflow creates a run before queueing it, so its Worlds never
	// report it.
	DeleteDataNotCreated DeleteDataOutcome = "not_created"
	// DeleteDataNotFound reports that no run has the ID.
	DeleteDataNotFound DeleteDataOutcome = "not_found"
	// DeleteDataFailed reports that the deletion did not complete. Deleting
	// is idempotent, so retrying finishes it.
	DeleteDataFailed DeleteDataOutcome = "failed"
)

// DeleteDataRunNotTerminal is the Reason of a DeleteDataSkipped result.
const DeleteDataRunNotTerminal = "run_not_terminal"

// CheckDeleteDataInput returns ErrDeleteDataInvalid unless input names one
// to MaxDeleteDataRunIDs unique run IDs.
func CheckDeleteDataInput(input RunsDeleteDataManyInput) error {
	if len(input.RunIDs) == 0 || len(input.RunIDs) > MaxDeleteDataRunIDs {
		return fmt.Errorf("%w: %d run IDs, want 1 to %d", ErrDeleteDataInvalid, len(input.RunIDs), MaxDeleteDataRunIDs)
	}
	seen := make(map[RunID]bool, len(input.RunIDs))
	for _, id := range input.RunIDs {
		if seen[id] {
			return fmt.Errorf("%w: run ID %s repeated", ErrDeleteDataInvalid, id)
		}
		seen[id] = true
	}
	return nil
}

// NewDeleteDataResult returns the result of RunsDeleteDataMany for results,
// counting their outcomes.
func NewDeleteDataResult(results []RunsDeleteDataResult) RunsDeleteDataManyResult {
	summary := DeleteDataSummary{Requested: len(results)}
	for _, result := range results {
		switch result.Outcome {
		case DeleteDataDeleted:
			summary.Deleted++
		case DeleteDataAlreadyDeleted:
			summary.AlreadyDeleted++
		case DeleteDataSkipped:
			summary.Skipped++
		case DeleteDataNotCreated:
			summary.NotCreated++
		case DeleteDataNotFound:
			summary.NotFound++
		case DeleteDataFailed:
			summary.Failed++
		}
	}
	return RunsDeleteDataManyResult{Summary: summary, Results: results}
}
