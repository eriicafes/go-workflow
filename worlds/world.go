// Package worlds defines the World contract that go-workflow records runs in,
// the logic the Worlds share, and the Client. Package rpc serves a World over
// HTTP and calls one, and package worldkit is what World packages are built
// with: the Runtime that executes deliveries against a World, and the handlers
// of an app's webhook and flow routes.
//
// Each run is an append-only event log, and the runs, steps, and hooks returned
// by Storage are views derived from those events.
package worlds

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	"github.com/oklog/ulid/v2"
)

// World is the backend a run is recorded in. It provides event storage, a
// delivery queue, and streams.
type World interface {
	Storage
	Queue
	Streamer
	// Analytics returns the Analytics interface when analytics are enabled,
	// otherwise nil.
	Analytics() Analytics
	// Capabilities reports the World behavior the runtime adapts to.
	Capabilities() Capabilities
	// Features reports the optional members this World implements.
	Features() Features
	// DeploymentID returns the deployment whose code this World's deliveries
	// execute. Runs created through
	// the World's Client record it, and the Runtime enforces it only when
	// Capabilities reports DeploymentAffinity.
	DeploymentID() string
}

// Capabilities is the World behavior the runtime adapts to, as the Workflow
// SDK's WorldCapabilities names it. Each is unsupported when unset, so a
// World that declares nothing gets the conservative behavior. The native
// core reads them as the World declares them.
type Capabilities = protocol.Capabilities

// Active is a capability that can be declared and turned off.
type Active = protocol.Active

// WaitContinuationMaxDelay is the longest hop of a wait's timer unless
// WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS sets another, as the Workflow
// SDK's WAIT_CONTINUATION_MAX_DELAY_SECONDS: 23 hours, an hour under Vercel
// Queues' message retention.
const WaitContinuationMaxDelay = 23 * time.Hour

// Features names the optional World members that are not capabilities. Each
// is off when unset.
type Features struct {
	// Analytics reports that Analytics returns the World's analytics rather
	// than nil.
	Analytics bool `cbor:"analytics,omitempty"`
	// SetAttributes reports that the World stores attribute writes. Without
	// it, they are successful no-ops.
	SetAttributes bool `cbor:"setAttributes,omitempty"`
	// DeleteData reports that the World implements RunsDeleteDataMany.
	DeleteData bool `cbor:"deleteData,omitempty"`
	// RegionalRunIDs reports that the World implements RegionalRunIDs, so a
	// new run's ID is tagged by it.
	RegionalRunIDs bool `cbor:"regionalRunIds,omitempty"`
	// CreateBatch reports that the World implements EventsCreateBatch.
	// Without it, events are written one at a time with EventsCreate.
	CreateBatch bool `cbor:"createBatch,omitempty"`
	// MaxQueueDelayMs is the furthest ahead the World's queue accepts a
	// message, in milliseconds, which caps the hops of a wait's timer
	// (WaitContinuationMaxDelay, or what
	// WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS sets). Zero means no
	// limit.
	MaxQueueDelayMs uint64 `cbor:"maxQueueDelayMs,omitempty"`
	// GetMany reports that the World implements RunReadBatches: it reads
	// several runs in one operation. Without it GetRuns reads them one at a
	// time.
	GetMany bool `cbor:"getMany,omitempty"`
	// CancelMany reports that the World implements RunCancelBatches: it
	// cancels several runs in one operation. Without it CancelRuns cancels
	// them one at a time.
	CancelMany bool `cbor:"cancelMany,omitempty"`
	// EventsFeed reports that the World implements EventsSubscriber: it
	// pushes a run's events as they commit.
	EventsFeed bool `cbor:"eventsFeed,omitempty"`
}

// LatestDeployments is implemented by a World with deployment affinity that
// tracks its newest deployment. Runs started with LatestDeployment are pinned
// to ResolveLatestDeploymentID instead of the deployment that starts them, so a chain
// of runs that each start the next moves to new code as it is deployed.
type LatestDeployments interface {
	// ResolveLatestDeploymentID returns the newest deployment this World's
	// deployment knows of, or "" when it tracks none.
	ResolveLatestDeploymentID(context.Context) (string, error)
}

// Region is the region a run's data lives in and its deliveries are routed
// to. Its values belong to the World that uses it, and the empty Region
// leaves it to the World. Only a World that implements RegionalRunIDs uses
// it.
type Region string

// RegionalRunIDs is implemented by a World whose run IDs carry the region the
// run's data lives in. A World that implements it reports
// Features.RegionalRunIDs.
type RegionalRunIDs interface {
	// CreateRunID returns id tagged with region, or with the World's own
	// region for the empty Region. It is deterministic, so a child run's ID
	// derived from its start step stays the same across attempts.
	CreateRunID(ctx context.Context, id RunID, region Region) (RunID, error)
}

// RunRegions is implemented by a World with RegionalRunIDs that reads the
// region back from a run ID.
type RunRegions interface {
	// RegionForRunID returns the region a run's data lives in, from its ID
	// alone, and false when id is not a run ID.
	RegionForRunID(id RunID) (Region, bool)
}

// EncryptionKeys is an optional World interface that resolves run keys. A
// run's payloads are encrypted with the 32-byte key it returns. A nil key, or
// a World that does not implement it, leaves them unencrypted. deploymentID
// is the run's deployment, and the same run must always resolve to the same
// key.
type EncryptionKeys interface {
	EncryptionKeyForRun(ctx context.Context, runID RunID, deploymentID string) ([]byte, error)
}

// Environments is an optional World interface of a World whose writes are
// attributed to one of several environments, such as Vercel's production and
// preview, so a run exists only in the environment its creator wrote it in.
// A run's first delivery carries its creator's environment, and the runtime
// acknowledges without running a delivery the World places in another one.
type Environments interface {
	// Environment returns the environment the World's writes are
	// attributed to, or "" when it does not know.
	Environment() string
}

// StepExecutions is an optional World interface the runtime tells that a
// step's function is about to run, so the World can link the step to the
// platform invocation running it.
type StepExecutions interface {
	// RecordStepExecution is called right before the function of step
	// stepID is called, for every attempt, with a ctx derived from the one
	// Runtime.Execute was given for the delivery. It does not block or
	// fail.
	RecordStepExecution(ctx context.Context, stepID StepID)
}

// CreateRunID returns id tagged with region when world implements
// RegionalRunIDs and its Features report it, and id unchanged otherwise.
func CreateRunID(ctx context.Context, world World, id RunID, region Region) (RunID, error) {
	if regional, ok := world.(RegionalRunIDs); ok && world.Features().RegionalRunIDs {
		return regional.CreateRunID(ctx, id, region)
	}
	return id, nil
}

// NormalizeBaseURL validates an app's base URL and removes its trailing
// slash.
func NormalizeBaseURL(value string) (string, error) {
	parsed, err := url.ParseRequestURI(value)
	if err != nil || parsed.Host == "" || parsed.User != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.ForceQuery || parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", fmt.Errorf("workflow: invalid base URL %q", value)
	}
	return strings.TrimRight(value, "/"), nil
}

// Status is the lifecycle state of a run or step.
type Status string

const (
	// StatusPending means the run or step has been created but not started.
	StatusPending Status = "pending"
	// StatusRunning means a delivery has started the run or step.
	StatusRunning Status = "running"
	// StatusCompleted means the run or step finished with an output.
	StatusCompleted Status = "completed"
	// StatusFailed means the run or step finished with an error.
	StatusFailed Status = "failed"
	// StatusCancelled means the run or step was cancelled.
	StatusCancelled Status = "cancelled"
)

// Terminal reports whether s is completed, failed, or cancelled. A run or
// step in a terminal status accepts no further lifecycle events.
func (s Status) Terminal() bool {
	return s == StatusCompleted || s == StatusFailed || s == StatusCancelled
}

// ResolveData selects whether Storage returns the payloads of runs, steps,
// and hooks, which are run and step Input and Output, and hook Metadata. The
// zero value behaves like ResolveDataAll.
type ResolveData string

const (
	// ResolveDataAll returns payloads.
	ResolveDataAll ResolveData = "all"
	// ResolveDataNone omits payloads.
	ResolveDataNone ResolveData = "none"
)

// EventsResolveData selects which event payloads Storage returns. The zero
// value behaves like EventsResolveDataAll.
type EventsResolveData string

const (
	// EventsResolveDataAll returns every event's Data.
	EventsResolveDataAll EventsResolveData = "all"
	// EventsResolveDataNone omits payloads from event Data and keeps its
	// metadata, as ResolveEventData describes.
	EventsResolveDataNone EventsResolveData = "none"
	// EventsResolveDataSkipStepInputs requests event Data without the step
	// input recorded in step_created events. A World may treat it like
	// EventsResolveDataAll.
	EventsResolveDataSkipStepInputs EventsResolveData = "skip-step-inputs"
)

// SortOrder is the order in which a list returns its items. The zero value
// is the list's default order.
type SortOrder string

const (
	// SortOrderAscending returns the oldest items first.
	SortOrderAscending SortOrder = "asc"
	// SortOrderDescending returns the newest items first.
	SortOrderDescending SortOrder = "desc"
)

// RunID identifies a run. Generated run IDs have the prefix "wrun_".
type RunID string

// StepID identifies a step within its run. Generated step IDs have the
// prefix "step_".
type StepID string

// HookID identifies a hook. Generated hook IDs have the prefix "hook_".
type HookID string

// WaitID identifies a wait, the record of a timer. Generated wait IDs have
// the prefix "wait_".
type WaitID string

// EventID identifies an event within its run's event log. It encodes the
// event's position in the log.
type EventID string

// NewRunID returns a new run ID: wrun_ and a ULID.
func NewRunID() RunID { return RunID("wrun_" + ulid.Make().String()) }

// NewChildRunID returns the run ID of the run started by step stepID: wrun_
// and the step ID's ULID, so every attempt of the step derives the same ID.
func NewChildRunID(stepID StepID) RunID {
	return RunID("wrun_" + strings.TrimPrefix(string(stepID), "step_"))
}

// NewStreamName returns a new stream name: strm_ and a ULID.
func NewStreamName() string { return "strm_" + ulid.Make().String() }

// NewWriterID returns a new stream writer ID: wrtr_ and a ULID.
func NewWriterID() string { return "wrtr_" + ulid.Make().String() }

// HookTokenAlphabet is Nano ID's URL alphabet, whose 64 characters each take
// six bits of a random byte.
const HookTokenAlphabet = "useandom-26T198340PX75pxJACKVERYMINDBUSHWOLF_GQZbfghjklqvwyzrict"

// NewHookToken returns a new hook token: 21 random characters of Nano ID's
// URL alphabet.
func NewHookToken() string {
	var random [21]byte
	if _, err := rand.Read(random[:]); err != nil {
		panic(err)
	}
	token := make([]byte, len(random))
	for index, value := range random {
		token[index] = HookTokenAlphabet[value&63]
	}
	return string(token)
}

type (
	// PaginationOptions selects one page of a list.
	PaginationOptions struct {
		// Cursor is the Cursor of the previous page. Empty starts at the
		// first item.
		Cursor string
		// Limit is the maximum number of items to return. Zero uses the
		// list's default page size, and a negative Limit requests every
		// remaining item, though a World may still return fewer and set
		// HasMore.
		Limit int
		// SortOrder is the order of the list. Empty uses the list's
		// default: newest first for runs and steps, oldest first for hooks
		// and events.
		SortOrder SortOrder
	}
	// PaginatedResponse is one page of a list.
	PaginatedResponse[T any] struct {
		Data []T
		// Cursor continues the list after this page when passed back in
		// Pagination. The last page has one too, so a reader that reached
		// the end can later read what was added after it. An empty page may
		// have none.
		Cursor string
		// HasMore reports whether items remain after this page.
		HasMore bool
	}
)

// WakeRun queues a flow of a run that completes the selected pending waits
// before it replays the run. correlationIDs holds wait IDs, and an empty list
// selects every pending wait. It returns the number of waits the flow
// completes. It queues the flow even when that number is zero while the run
// is not terminal, so retrying a call whose queueing failed still wakes the
// run. PendingWakeUpWaits lists the selected waits from before the flow is
// queued.
func WakeRun(ctx context.Context, world World, runID RunID, correlationIDs []string) (int, error) {
	pending, err := PendingWaits(ctx, world, runID)
	if err != nil {
		return 0, err
	}
	var selected []string
	for _, waitID := range pending {
		if len(correlationIDs) == 0 || slices.Contains(correlationIDs, waitID) {
			selected = append(selected, waitID)
		}
	}
	queue, err := RunDelivery(ctx, world, runID)
	if err != nil {
		return 0, err
	}
	if err := checkRunSpecVersion(queue.Message.WorkflowInvoke.RunSpecVersion); err != nil {
		return 0, err
	}
	if len(selected) == 0 {
		run, err := world.RunsGet(ctx, RunsGetInput{RunID: runID, ResolveData: ResolveDataNone})
		if err != nil || run.Status.Terminal() {
			return 0, err
		}
	}
	queue.Message.WorkflowInvoke.CompleteWaits = selected
	forget := rememberWakeUp(runID, selected)
	_, err = QueueMessage(ctx, world, queue)
	if err != nil {
		forget()
		return 0, err
	}
	return len(selected), nil
}

// StartQueueInput returns the QueueInput of the run input creates' first
// delivery in world: pinned to its deployment, keyed by the run so a retried
// start queues it once, and carrying the run's creation and the environment
// world writes it in. The run's creation carries the spec version its
// run_created does, input's or the one world mints, so whichever reaches
// world first creates the same run.
func StartQueueInput(world World, input EventsCreateRunInput) QueueInput {
	specVersion := cmp.Or(input.SpecVersion, MintedSpecVersion(world.Capabilities()))
	run := &RunInput{
		Input:                   input.Input,
		WorkflowName:            input.WorkflowName,
		SpecVersion:             specVersion,
		DeploymentID:            input.DeploymentID,
		ExecutionContext:        input.ExecutionContext,
		Attributes:              input.Attributes,
		AllowReservedAttributes: input.AllowReservedAttributes,
		EncryptionPublicKey:     input.EncryptionPublicKey,
		StartHook:               input.StartHook,
	}
	if environments, ok := world.(Environments); ok {
		run.Environment = environments.Environment()
	}
	return QueueInput{
		QueueName: WorkflowQueuePrefix(RunQueueNamespace(input.ExecutionContext)) + input.WorkflowName,
		Message:   QueuePayload{WorkflowInvoke: &WorkflowInvokePayload{RunID: input.RunID, RunSpecVersion: specVersion, RunInput: run}},
		Opts:      QueueOptions{IdempotencyKey: string(input.RunID), DeploymentID: input.DeploymentID, SpecVersion: specVersion},
	}
}

// StartRun creates the run input describes and queues its first delivery at
// the same time. A failure to queue fails the start. A creation that fails
// retryably does not: the queued flow's run_started creates the run. Nor does
// a run that exists already, which the queued flow's run_started may have
// created first.
//
// A run with a StartHook is a candidate the World admits or refuses, and
// its start returns that decision. A creation that fails retryably, or with
// ErrStartHookDisabled, is sent again after each of startHookConfirmDelays,
// and so is the queueing of an admitted candidate that failed retryably. A
// start that still has no answer returns a *StartError.
func StartRun(ctx context.Context, world World, input EventsCreateRunInput) error {
	if input.StartHook != nil {
		return startCandidate(ctx, world, input)
	}
	created := make(chan error, 1)
	go func() {
		_, err := world.EventsCreateRun(ctx, input)
		created <- err
	}()
	_, queueErr := QueueMessage(ctx, world, StartQueueInput(world, input))
	createErr := <-created
	if queueErr != nil {
		return queueErr
	}
	if createErr != nil && (IsRetryableWorldError(createErr) || errors.Is(createErr, ErrRunAlreadyExists)) {
		return nil
	}
	return createErr
}

// CancelRun cancels a run, recording reason, when set, as its cancelReason,
// and resumes the completion hook of the run's parent. It returns a
// *RunExpiredError when the run has already finished, and a
// *RunNotSupportedError for a run of a spec version the runtime does not run.
func CancelRun(ctx context.Context, world World, runID RunID, reason string) error {
	run, err := world.RunsGet(ctx, RunsGetInput{RunID: runID, ResolveData: ResolveDataNone})
	switch {
	case err == nil:
		if err := checkRunSpecVersion(run.SpecVersion); err != nil {
			return err
		}
	case !errors.Is(err, ErrRunNotFound) || !world.Capabilities().AtomicStartHook.On():
		return err
	}
	data, err := EncodeRunCancelled(reason)
	if err != nil {
		return err
	}
	if _, err := world.EventsCreate(ctx, EventsCreateInput{RunID: runID, Event: EventsCreateRequest{EventType: EventTypeRunCancelled, Data: data}}); err != nil {
		return err
	}
	NotifyRunEnd(ctx, world, runID, nil, StatusCancelled)
	return nil
}

// IsRetryableWorldError reports whether a World's err is a transient one, a
// throttle, a deadline, a network failure, a response cut off partway, or a
// server error, that the same call could succeed after.
func IsRetryableWorldError(err error) bool {
	if is[*ThrottleError](err) || is[net.Error](err) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	status, ok := errors.AsType[interface {
		error
		HTTPStatus() int
	}](err)
	return ok && status.HTTPStatus() >= 500
}

// PendingWaits returns the IDs of run runID's waits that have not completed,
// in the order they were created.
func PendingWaits(ctx context.Context, world World, runID RunID) ([]string, error) {
	var created []string
	completed := make(map[string]struct{})
	var cursor PaginationOptions
	for {
		page, err := world.EventsList(ctx, EventsListInput{
			RunID:      runID,
			Pagination: cursor,
		})
		if err != nil {
			return nil, err
		}
		for _, event := range page.Data {
			switch event.EventType {
			case EventTypeWaitCreated:
				created = append(created, event.CorrelationID)
			case EventTypeWaitCompleted:
				completed[event.CorrelationID] = struct{}{}
			}
		}
		if !page.HasMore {
			break
		}
		cursor = PaginationOptions{Cursor: page.Cursor}
	}
	pending := created[:0]
	for _, waitID := range created {
		if _, ok := completed[waitID]; !ok {
			pending = append(pending, waitID)
		}
	}
	return pending, nil
}

// resumeQueueAttempts is how often ResumeHook tries to queue a recorded payload's run.
const resumeQueueAttempts = 3

// NewResumeID returns the ID of a new logical resume of a hook.
func NewResumeID() string {
	return ulid.MustNew(ulid.Now(), rand.Reader).String()
}

// ResumeDigest returns the hex SHA-256 of a resume's payload, which a World
// that deduplicates resumes compares a repeat of the resume with.
func ResumeDigest(payload []byte) string {
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

// ResumeHook appends payload to hook as a hook_received event and queues a
// delivery so the hook's run resumes, addressed to the run's deployment. When
// the World refuses the payload because the hook is gone or its run ended, a
// *HookNotFoundError, a *RunExpiredError or ErrHookNotActive, it queues
// nothing and returns a *HookNotFoundError for the hook's token, as the
// Workflow SDK's resumeHook fails with HookNotFoundError.
//
// resumeID names the logical resume, NewResumeID when empty. On a World that
// deduplicates resumes it is sent with the payload's digest, so a retry of
// the same resume, by this call or its caller, records the payload once, and
// a write that fails retryably is sent again.
//
// When queueing fails after the payload is recorded, it returns an error
// wrapping ErrResumeNotQueued. A hook of a run of a spec version the runtime
// does not run is a *RunNotSupportedError.
func ResumeHook(ctx context.Context, world World, hook Hook, payload []byte, resumeID string) (EventResult, error) {
	if version := hook.ResumeContext.RunSpecVersion; version != 0 {
		if err := checkRunSpecVersion(version); err != nil {
			return EventResult{}, err
		}
	}
	data, err := protocol.Marshal(protocol.HookReceivedData{Payload: payload, WorkflowName: hook.ResumeContext.WorkflowName, Token: hook.Token})
	if err != nil {
		return EventResult{}, err
	}
	input := EventsCreateInput{
		RunID: hook.RunID,
		Event: EventsCreateRequest{EventType: EventTypeHookReceived, CorrelationID: string(hook.HookID), Data: data},
	}
	dedup := world.Capabilities().HookResumeDedup || hook.ResumeCapabilities != nil && hook.ResumeCapabilities.HookResumeDedupVersion >= HookResumeDedupVersion
	if dedup {
		if resumeID == "" {
			resumeID = NewResumeID()
		}
		input.ResumeID, input.ResumePayloadDigest = resumeID, ResumeDigest(payload)
	}
	result, err := world.EventsCreate(ctx, input)
	for attempt := 1; dedup && err != nil && IsRetryableWorldError(err) && attempt < resumeQueueAttempts; attempt++ {
		// The same resume converges on one event, so an uncertain write
		// is sent again.
		timer := time.NewTimer(time.Duration(attempt) * 100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return result, errors.Join(err, ctx.Err())
		case <-timer.C:
		}
		result, err = world.EventsCreate(ctx, input)
	}
	if err != nil {
		if is[*HookNotFoundError](err) || is[*RunExpiredError](err) || errors.Is(err, ErrHookNotActive) {
			return result, &HookNotFoundError{Token: hook.Token}
		}
		return result, err
	}
	// The hook carries the context of its run, so resuming it reads no run.
	// The wake names the run's spec version, which picks its transport: the
	// spec 1 one, which every deployment reads, when it is unknown.
	// A wake carries no key, so it is never absorbed by a flow that is
	// already ending.
	// The wake continues the run's trace rather than the resumer's, as the
	// Workflow SDK sends the run's trace with a resume.
	queue := QueueInput{
		QueueName: WorkflowQueueName(hook.ResumeContext.WorkflowName),
		Message:   QueuePayload{WorkflowInvoke: &WorkflowInvokePayload{RunID: hook.RunID, RunSpecVersion: hook.ResumeContext.RunSpecVersion, TraceCarrier: continuousTraceCarrier(hook.ResumeContext.TraceCarrier)}},
		Opts:      QueueOptions{SpecVersion: max(hook.ResumeContext.RunSpecVersion, 1)},
	}
	if world.Capabilities().DeploymentAffinity {
		queue.Opts.DeploymentID = hook.ResumeContext.DeploymentID
	}
	_, queueErr := QueueMessage(ctx, world, queue)
retry:
	for attempt := 1; queueErr != nil && attempt < resumeQueueAttempts; attempt++ {
		timer := time.NewTimer(time.Duration(attempt) * 100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			queueErr = errors.Join(queueErr, ctx.Err())
			break retry
		case <-timer.C:
		}
		_, queueErr = QueueMessage(ctx, world, queue)
	}
	if queueErr != nil {
		return result, fmt.Errorf("%w: %w", ErrResumeNotQueued, queueErr)
	}
	return result, nil
}

// Deployment is the deployment a new run starts on. Its zero value is the
// deployment that starts the run.
type Deployment struct {
	id     string
	latest bool
}

// LatestDeployment starts a run on the World's latest deployment.
var LatestDeployment = Deployment{latest: true}

// DeploymentWithID starts a run on the deployment id. An empty id is the
// zero Deployment.
func DeploymentWithID(id string) Deployment { return Deployment{id: id} }

// ID returns the deployment DeploymentWithID named, or "" for the current or
// latest deployment.
func (d Deployment) ID() string { return d.id }

// Latest reports whether d is LatestDeployment.
func (d Deployment) Latest() bool { return d.latest }

// StartDeploymentID returns the deployment a new run is pinned to. On a World
// with DeploymentAffinity, that is the deployment DeploymentWithID named, or
// for LatestDeployment the World's latest one when it implements
// LatestDeployments and knows one. Otherwise it is World.DeploymentID, so on
// Worlds without deployments the option changes nothing.
func StartDeploymentID(ctx context.Context, world World, deployment Deployment) (string, error) {
	if world.Capabilities().DeploymentAffinity {
		if deployment.id != "" {
			return deployment.id, nil
		}
		if tracker, ok := world.(LatestDeployments); ok && deployment.latest {
			id, err := tracker.ResolveLatestDeploymentID(ctx)
			if err != nil || id != "" {
				return id, err
			}
		}
	}
	return world.DeploymentID(), nil
}

// RunDelivery returns a delivery for runID addressed as the Runtime addresses
// its own: on the run's queue, under the namespace it records, and to the run's deployment when the
// World reports DeploymentAffinity. In continuous trace mode it carries the
// trace the run was started in, so the run's deliveries stay in its trace
// when the sender is outside it. It reads the run.
func RunDelivery(ctx context.Context, world World, runID RunID) (QueueInput, error) {
	run, err := world.RunsGet(ctx, RunsGetInput{RunID: runID, ResolveData: ResolveDataNone})
	if err != nil {
		return QueueInput{}, err
	}
	input := QueueInput{
		QueueName: WorkflowQueuePrefix(RunQueueNamespace(run.ExecutionContext)) + run.WorkflowName,
		Message:   QueuePayload{WorkflowInvoke: &WorkflowInvokePayload{RunID: runID, RunSpecVersion: run.SpecVersion, TraceCarrier: continuousTraceCarrier(ExecutionTraceCarrier(run.ExecutionContext))}},
		Opts:      QueueOptions{SpecVersion: run.SpecVersion},
	}
	if world.Capabilities().DeploymentAffinity {
		input.Opts.DeploymentID = run.DeploymentID
	}
	return input, nil
}

// HookPayloadOptions returns how a payload sent to hook from outside its run
// is written: sealed to the run's public key, or, for a run that published
// none, encrypted with the run's key from world, or unencrypted when the run
// has no key; and in the formats the run's recorded runtime reads, which
// leaves it unencrypted for a runtime that reads no run-key encryption.
func HookPayloadOptions(ctx context.Context, world World, hook Hook) (PayloadOptions, error) {
	reader := &hook.ResumeContext
	if publicKey := DecodePublicKey(hook.ResumeContext.EncryptionPublicKey); publicKey != nil {
		return PayloadOptions{SealTo: publicKey, Reader: reader}, nil
	}
	keys, err := RunKeysFor(ctx, world, hook.RunID, hook.ResumeContext.DeploymentID)
	if err != nil {
		return PayloadOptions{}, err
	}
	return PayloadOptions{Keys: keys, Reader: reader}, nil
}

// DefaultMaxEventsPerRun is the most events a run may record in a World
// that keeps the Workflow SDK's default ceiling, and the default page size of
// a run's event list.
const DefaultMaxEventsPerRun = 25_000

// MaxEventsPerRun returns the event ceiling a World reports for its runs, as
// the Workflow SDK's local World reads it: WORKFLOW_MAX_EVENTS when it is a
// positive integer, and DefaultMaxEventsPerRun otherwise.
func MaxEventsPerRun() int {
	n, err := strconv.Atoi(os.Getenv("WORKFLOW_MAX_EVENTS"))
	if err != nil || n <= 0 {
		return DefaultMaxEventsPerRun
	}
	return n
}

// WithDefaults returns pagination with a list's defaults where it leaves
// them unset: order for an empty SortOrder, and limit for a zero Limit.
func (pagination PaginationOptions) WithDefaults(order SortOrder, limit int) PaginationOptions {
	if pagination.SortOrder == "" {
		pagination.SortOrder = order
	}
	if pagination.Limit == 0 {
		pagination.Limit = limit
	}
	return pagination
}
