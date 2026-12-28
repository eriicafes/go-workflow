// Package workflow runs durable workflows whose workflow functions are ordinary Go
// functions.
//
// # Workflows and workflow functions
//
// A workflow is a struct type that embeds Struct[Out], or has its own
// Workflow(Out) method, to declare the workflow's output. Its package path and
// type name are the workflow name, and a value of it is the input of a run, so
// code can Start a workflow from the type alone.
//
// A workflow function executes the workflow. It is a function func(context.Context, In)
// (Out, error) registered with Register, and it calls steps through Step,
// Background, Map, and All. Steps do the real work and side effects.
//
// # Runs
//
// Start begins a run of a workflow and returns a Run handle. Every run is
// recorded in a World, the backend that stores its history, queues its
// deliveries, and holds its streams.
//
// A run executes in one of two contexts. In workflow context, the workflow's own
// code executes as a flow, which replays the workflow from the beginning, records
// the steps, timers, hooks, webhooks, and child runs it starts, queues the
// steps it needs, and records the run's result once the workflow returns. In
// step context, a step function executes as a step, which replays the
// workflow up to that step and calls the step function.
//
// # Replay
//
// Operations return promises. Once an operation is recorded, replay returns its
// recorded result instead of running it again, and awaiting a promise that has
// not settled suspends the run until it does.
//
// A workflow must therefore be deterministic. It does side effects only through
// steps and reads time only through Now. Steps may retry and are executed at
// least once, so step functions should be idempotent. Package check reports
// workflow functions that break these rules.
//
// # Clients
//
// Code outside a run uses a Client, carried in a context by NewContext or
// Middleware, to start, read, cancel, and resume runs.
package workflow

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/worlds/rpc"

	"github.com/eriicafes/go-workflow/internal/devalue"
	"github.com/eriicafes/go-workflow/internal/stream"
	"github.com/oklog/ulid/v2"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

type (
	// World is the backend a run is recorded in. It provides storage, a
	// delivery queue, and streams.
	World = worlds.World
	// Client is the API for starting, reading, cancelling, and resuming runs,
	// and for reading and writing their streams, from outside a run.
	Client = worlds.Client
)

// NewClient returns a Client that calls world directly, in the same process.
func NewClient(world World) Client { return worlds.NewClient(world) }

// NewHTTPClient returns a Client that calls a World served by
// rpc.Handler. endpoint is the absolute URL of the server followed by
// the handler's prefix, such as http://worker:8081/v1/workflow. It panics when
// endpoint is not an absolute HTTP URL. Requests use the last of clients, or
// http.DefaultClient when none is given.
func NewHTTPClient(endpoint string, clients ...*http.Client) Client {
	return rpc.NewClient(endpoint, clients...)
}

// Struct declares a workflow's output type when embedded in the workflow
// struct, in place of writing its Workflow(Out) method:
//
//	type GenerateReport struct {
//		workflow.Struct[GenerateReportResult]
//		Topic string
//	}
//
// It has no fields, so it adds nothing to the workflow's JSON input. The
// whole struct is the workflow's one argument.
type Struct[Out any] struct{}

// Workflow declares Out as the output of the workflow that embeds Struct.
func (Struct[Out]) Workflow(Out) {}

// Status is the state of a run or step.
type Status = worlds.Status

const (
	// StatusPending means the run or step is recorded but has not started.
	StatusPending = worlds.StatusPending
	// StatusRunning means the run or step has started and has not finished.
	StatusRunning = worlds.StatusRunning
	// StatusCompleted means the run or step finished with an output.
	StatusCompleted = worlds.StatusCompleted
	// StatusFailed means the run or step finished with an error.
	StatusFailed = worlds.StatusFailed
	// StatusCancelled means the run or step was cancelled before it finished.
	StatusCancelled = worlds.StatusCancelled
)

// clientWait bounds each blocking client call that Run.Value and stream
// readers make. It is long so that waiting is one blocking call rather than a
// series of short polls.
const clientWait = time.Hour

// Run is a handle to a run of a workflow whose output type is Out. Start and
// Get return one. A Run has an independent lifetime. Use Cancel to cancel it.
//
// A Run started in workflow context is a child run. In workflow context, every
// Run method reads or changes the run in an inline step and replay returns the
// recorded result. These inline steps do not inherit managed context
// cancellation.
type Run[Out any] struct {
	id     worlds.RunID
	client Client
	// parent is the run that started this one in workflow context, which
	// waits for it through its child-run completion hook.
	parent worlds.RunID
	// returned is the promise ReturnValue returned for a child run in the
	// execution returnedIn.
	returned   *Result[Out]
	returnedIn *runtime.Execution
}

// ID returns the run ID.
func (r *Run[Out]) ID() string { return string(r.id) }

// Status returns the current status of the run. It returns
// worlds.ErrRunNotFound when the run does not exist.
func (r *Run[Out]) Status(ctx context.Context) (Status, error) {
	var status Status
	var err error
	if execution, ok := workflowExecutionFromContext(ctx); ok {
		status, err = inlineStep(execution.Context(), runStatus, r.id)
	} else {
		status, err = runStatus(NewContext(ctx, r.client), r.id)
	}
	if err == nil && status == "" {
		return "", &worlds.RunNotFoundError{RunID: r.id}
	}
	return status, err
}

func runStatus(ctx context.Context, runID worlds.RunID) (Status, error) {
	client, err := clientFromContext(ctx)
	if err != nil {
		return "", err
	}
	run, err := client.RunsGet(ctx, worlds.RunsGetParams{RunID: runID, ResolveData: worlds.ResolveDataNone})
	if errors.Is(err, worlds.ErrRunNotFound) {
		return "", nil
	}
	return run.Status, err
}

// Exists reports whether the run is recorded in its World.
func (r *Run[Out]) Exists(ctx context.Context) (bool, error) {
	if execution, ok := workflowExecutionFromContext(ctx); ok {
		return inlineStep(execution.Context(), runExists, r.id)
	}
	return runExists(NewContext(ctx, r.client), r.id)
}

func runExists(ctx context.Context, runID worlds.RunID) (bool, error) {
	client, err := clientFromContext(ctx)
	if err != nil {
		return false, err
	}
	_, err = client.RunsGet(ctx, worlds.RunsGetParams{RunID: runID, ResolveData: worlds.ResolveDataNone})
	if errors.Is(err, worlds.ErrRunNotFound) {
		return false, nil
	}
	return err == nil, err
}

// WorkflowName returns the name of the workflow the run executes. It returns
// worlds.ErrRunNotFound when the run does not exist.
func (r *Run[Out]) WorkflowName(ctx context.Context) (string, error) {
	var name string
	var err error
	if execution, ok := workflowExecutionFromContext(ctx); ok {
		name, err = inlineStep(execution.Context(), runWorkflowName, r.id)
	} else {
		name, err = runWorkflowName(NewContext(ctx, r.client), r.id)
	}
	if err == nil && name == "" {
		return "", &worlds.RunNotFoundError{RunID: r.id}
	}
	return name, err
}

// CreatedAt returns when the run was created. It returns
// worlds.ErrRunNotFound when the run does not exist.
func (r *Run[Out]) CreatedAt(ctx context.Context) (time.Time, error) {
	times, err := r.times(ctx)
	return times.CreatedAt, err
}

// StartedAt returns when the run started, or nil before it starts. It
// returns worlds.ErrRunNotFound when the run does not exist.
func (r *Run[Out]) StartedAt(ctx context.Context) (*time.Time, error) {
	times, err := r.times(ctx)
	return times.StartedAt, err
}

// CompletedAt returns when the run finished, or nil before it finishes. It
// returns worlds.ErrRunNotFound when the run does not exist.
func (r *Run[Out]) CompletedAt(ctx context.Context) (*time.Time, error) {
	times, err := r.times(ctx)
	return times.CompletedAt, err
}

// Delete deletes the run's data as DeleteRuns does, and returns the run's
// outcome.
func (r *Run[Out]) Delete(ctx context.Context) (DeleteRunDataResult, error) {
	result, err := DeleteRuns(NewContext(ctx, r.client), string(r.id))
	if len(result.Results) == 0 {
		return DeleteRunDataResult{}, err
	}
	return result.Results[0], err
}

// times reads the run's timestamps, in an inline step in workflow context.
func (r *Run[Out]) times(ctx context.Context) (runTimesOutput, error) {
	var times runTimesOutput
	var err error
	if execution, ok := workflowExecutionFromContext(ctx); ok {
		times, err = inlineStep(execution.Context(), runTimes, r.id)
	} else {
		times, err = runTimes(NewContext(ctx, r.client), r.id)
	}
	if err == nil && times.CreatedAt.IsZero() {
		return runTimesOutput{}, &worlds.RunNotFoundError{RunID: r.id}
	}
	return times, err
}

// runTimesOutput holds a run's timestamps. A zero CreatedAt means the run
// does not exist.
type runTimesOutput struct {
	CreatedAt   time.Time  `json:"createdAt"`
	StartedAt   *time.Time `json:"startedAt,omitempty"`
	CompletedAt *time.Time `json:"completedAt,omitempty"`
}

func runTimes(ctx context.Context, runID worlds.RunID) (runTimesOutput, error) {
	client, err := clientFromContext(ctx)
	if err != nil {
		return runTimesOutput{}, err
	}
	run, err := client.RunsGet(ctx, worlds.RunsGetParams{RunID: runID, ResolveData: worlds.ResolveDataNone})
	if errors.Is(err, worlds.ErrRunNotFound) {
		return runTimesOutput{}, nil
	}
	return runTimesOutput{CreatedAt: run.CreatedAt, StartedAt: run.StartedAt, CompletedAt: run.CompletedAt}, err
}

func runWorkflowName(ctx context.Context, runID worlds.RunID) (string, error) {
	client, err := clientFromContext(ctx)
	if err != nil {
		return "", err
	}
	run, err := client.RunsGet(ctx, worlds.RunsGetParams{RunID: runID, ResolveData: worlds.ResolveDataNone})
	if errors.Is(err, worlds.ErrRunNotFound) {
		return "", nil
	}
	return run.WorkflowName, err
}

// StopSleepOptions holds the options to WakeUp.
type StopSleepOptions struct {
	// CorrelationIDs limits WakeUp to the waits with these IDs. When empty,
	// WakeUp settles every pending wait in the run.
	CorrelationIDs []string
}

// StopSleepResult is the result of WakeUp: StoppedCount is the number of
// timers it completed.
type StopSleepResult struct {
	StoppedCount int
}

// WakeUp settles the run's pending timers early. It queues a delivery of the
// run that completes them before it resumes the run, and reports the number
// of timers that delivery completes. Waking a deadline timer triggers its
// cancellation continuation.
func (r *Run[Out]) WakeUp(ctx context.Context, options ...StopSleepOptions) (StopSleepResult, error) {
	option := StopSleepOptions{}
	if len(options) != 0 {
		option = options[len(options)-1]
	}
	if execution, ok := workflowExecutionFromContext(ctx); ok {
		// Record which waits to wake before waking them, so a retried wake
		// does not reach waits the run created since.
		waitIDs, err := inlineStep(execution.Context(), runPendingWaits, worlds.ClientRunsWakeParams{RunID: r.id, CorrelationIDs: option.CorrelationIDs})
		if err != nil || len(waitIDs) == 0 {
			return StopSleepResult{}, err
		}
		stopped, err := inlineStep(execution.Context(), runWakeUp, worlds.ClientRunsWakeParams{RunID: r.id, CorrelationIDs: waitIDs})
		return StopSleepResult{StoppedCount: stopped}, err
	}
	stopped, err := runWakeUp(NewContext(ctx, r.client), worlds.ClientRunsWakeParams{RunID: r.id, CorrelationIDs: option.CorrelationIDs})
	return StopSleepResult{StoppedCount: stopped}, err
}

// runPendingWaits returns the pending waits of input.RunID that WakeUp would
// wake, in workflow context, where the run is in the execution's World.
func runPendingWaits(ctx context.Context, input worlds.ClientRunsWakeParams) ([]string, error) {
	execution, ok := runtime.ExecutionFromContext(ctx)
	if !ok {
		return nil, ErrNoWorkflow
	}
	pending, err := worlds.PendingWaits(ctx, execution.World(), input.RunID)
	if err != nil || len(input.CorrelationIDs) == 0 {
		return pending, err
	}
	selected := []string{}
	for _, waitID := range pending {
		if slices.Contains(input.CorrelationIDs, waitID) {
			selected = append(selected, waitID)
		}
	}
	return selected, nil
}

func runWakeUp(ctx context.Context, input worlds.ClientRunsWakeParams) (int, error) {
	client, err := clientFromContext(ctx)
	if err != nil {
		return 0, err
	}
	return client.RunsWake(ctx, input)
}

// Value returns the output of the run once it has finished. It returns a
// *RunFailedError, wrapping the run's error as an *Error, when the run
// failed, a *RunCancelledError, which matches ErrRunCancelled, when it was
// cancelled, and a *RunExpiredError when its data was deleted. A failed or
// cancelled run's error is fatal, so a step that awaits the run fails
// without retrying.
//
// In workflow context, Value is ReturnValue followed by Result.Value. In step
// context and outside a run, it blocks until the run finishes or ctx is done.
func (r *Run[Out]) Value(ctx context.Context) (Out, error) {
	if _, ok := workflowExecutionFromContext(ctx); ok {
		return r.ReturnValue(ctx).Value(ctx)
	}
	run, err := waitForRun(NewContext(ctx, r.client), r.id)
	return r.output(ctx, run, err)
}

// ReturnValue returns a promise of the run's output, which settles once the
// run has finished, with what Value returns. The wait starts when the promise
// is first awaited. Outside workflow context, the promise fails with
// ErrNoWorkflow.
//
// For a child run this run started, the run suspends on its child-run
// completion hook, which every child resumes when it finishes, so waiting
// holds no worker and ends as soon as the child finishes. Children awaited
// together, such as with JoinOk, are read together. Repeated calls for a
// child return the same promise.
//
// For any other run, an inline step waits for the run to finish.
func (r *Run[Out]) ReturnValue(ctx context.Context) *Result[Out] {
	execution, ok := workflowExecutionFromContext(ctx)
	if !ok {
		return &Result[Out]{err: noWorkflow("Run.ReturnValue", inWorkflowCode)}
	}
	child := r.parent != "" && r.parent == execution.Run().RunID
	if child && r.returned != nil && r.returnedIn == execution {
		return r.returned
	}
	// The await starts when the promise is first awaited.
	var awaitID string
	var awaitErr error
	awaited := false
	result := &Result[Out]{}
	result.settled = func() bool {
		if !awaited {
			awaited = true
			awaitID, awaitErr = runtime.AwaitChildRun(execution, r.id, child)
			result.id = awaitID
		}
		return awaitErr != nil || execution.Settled(awaitID)
	}
	result.outcome = func() (Out, error) {
		var value Out
		if awaitErr != nil {
			return value, awaitErr
		}
		text, err := runtime.ChildRunOutcome(execution, awaitID)
		if err != nil {
			return value, runError(err)
		}
		// Readers and writers in the output read and write the run's
		// streams.
		if err := devalue.UnmarshalContext(withStreamRun(ctx, r.client, r.id), text, &value); err != nil {
			return value, fmt.Errorf("workflow: decode run output: %w", err)
		}
		return value, nil
	}
	if child {
		r.returned, r.returnedIn = result, execution
	}
	return result
}

// runError returns the error a read of a run's value recorded, an *Error,
// as the error Value documents: the run's *RunFailedError,
// *RunCancelledError or *RunExpiredError, which the log records as plain
// Errors named after the Workflow SDK's classes.
func runError(err error) error {
	var failed *RunFailedError
	var cancelled *RunCancelledError
	var expired *RunExpiredError
	switch {
	case errors.As(err, &failed):
		return failed
	case errors.As(err, &cancelled):
		return cancelled
	case errors.As(err, &expired):
		return expired
	}
	return err
}

// output returns the output of run, as waitForRun returned it with err.
func (r *Run[Out]) output(ctx context.Context, run worlds.Run, err error) (Out, error) {
	var zero Out
	if err != nil {
		return zero, err
	}
	text, err := runText(ctx, r.client, run)
	if err != nil {
		return zero, err
	}
	// Readers and writers in the output read and write the run's streams.
	if err := devalue.UnmarshalContext(withStreamRun(ctx, r.client, run.RunID), text, &zero); err != nil {
		return zero, fmt.Errorf("workflow: decode run output: %w", err)
	}
	return zero, nil
}

// runText returns the output of run, a run waitForRun returned, as devalue
// text, or its *RunFailedError, *RunCancelledError or *RunExpiredError, or
// worlds.ErrRunNotFound for the zero Run.
func runText(ctx context.Context, client Client, run worlds.Run) ([]byte, error) {
	switch {
	case run.RunID == "":
		return nil, worlds.ErrRunNotFound
	case run.Status != worlds.StatusCancelled && worlds.RunDataExpired(run, time.Now()):
		return nil, &RunExpiredError{RunID: run.RunID, RunStatus: run.Status, ExpiredAt: *run.ExpiredAt}
	}
	keys, err := client.RunKeys(ctx, worlds.RunKeysParams{RunID: run.RunID, DeploymentID: run.DeploymentID})
	if err != nil {
		return nil, err
	}
	switch {
	case run.Status == worlds.StatusCompleted:
	case len(run.Error) != 0:
		return nil, &RunFailedError{RunID: run.RunID, ErrorCode: run.ErrorCode, Cause: worlds.DecodeErrorPayload(run.Error, keys)}
	default:
		return nil, &RunCancelledError{RunID: run.RunID}
	}
	if len(run.Output) == 0 {
		return []byte("[-1]"), nil
	}
	return worlds.OpenPayload(run.Output, keys)
}

// waitForRun waits for runID to finish and returns it without its input, or
// the zero Run when it does not exist. The returned run keeps ExpiredAt only
// once it has passed, so a replay of the step reaches the same answer later.
func waitForRun(ctx context.Context, runID worlds.RunID) (worlds.Run, error) {
	client, err := clientFromContext(ctx)
	if err != nil {
		return worlds.Run{}, err
	}
	for {
		run, err := client.RunsWaitForTerminalStatus(ctx, worlds.RunsWaitForTerminalStatusParams{RunID: runID, Timeout: clientWait})
		switch {
		case errors.Is(err, worlds.ErrRunNotFound):
			return worlds.Run{}, nil
		case err != nil:
			return worlds.Run{}, err
		case run.Status.Terminal():
			run.Input = nil
			if !worlds.RunDataExpired(run, time.Now()) {
				run.ExpiredAt = nil
			}
			return run, nil
		}
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return worlds.Run{}, ctx.Err()
		case <-timer.C:
		}
	}
}

// readReturnValue is the built-in step the native core reads an awaited
// run's value with, as the Workflow SDK's returnValue step does: it waits
// for the run as waitForRun does and returns its output, or fails for good
// with the run's *RunFailedError, *RunCancelledError or *RunExpiredError,
// or with worlds.ErrRunNotFound. The readers its output holds of the run's
// streams name copies of them in the step's run, as the SDK's step returns
// the run's ReadableStreams.
var readReturnValue = worlds.NewStepFunction(protocol.ReadReturnValueStep, 3, func(ctx context.Context, input []byte) ([]byte, error) {
	runID, err := readReturnValueRun(input)
	if err != nil {
		return nil, worlds.FatalError{Cause: fmt.Errorf("workflow: decode step input: %w", err)}
	}
	run, err := waitForRun(ctx, runID)
	if err != nil {
		return nil, err
	}
	client, err := clientFromContext(ctx)
	if err != nil {
		return nil, err
	}
	text, err := runText(ctx, client, run)
	if errors.Is(err, worlds.ErrRunNotFound) {
		return nil, worlds.FatalError{Cause: err}
	}
	if err != nil || run.Status != worlds.StatusCompleted {
		return nil, err
	}
	execution, ok := stepExecutionFromContext(ctx)
	if !ok {
		return nil, ErrNoWorkflow
	}
	streams := &payloadStreams{runID: execution.Run().RunID}
	copied, err := copyStreams(ctx, text, runStream{client: client, runID: run.RunID, deploymentID: run.DeploymentID}, streams)
	if err != nil {
		return nil, err
	}
	return copied, spawnStepStreams(ctx, execution, streams)
})

// readReturnValueRun returns the run a readReturnValue input names: the
// runId of the Run instance that is its thisVal, as the Workflow SDK's
// step method reads it.
func readReturnValueRun(input []byte) (worlds.RunID, error) {
	var instance struct {
		ClassID string `json:"classId"`
		Data    struct {
			RunID worlds.RunID `json:"runId"`
		} `json:"data"`
	}
	args := struct {
		ThisVal devalue.Reduced `json:"thisVal"`
	}{ThisVal: devalue.Reduced{Value: &instance}}
	if err := devalue.Unmarshal(input, &args); err != nil {
		return "", err
	}
	if args.ThisVal.Type != "Instance" || instance.ClassID != protocol.RunClassID || instance.Data.RunID == "" {
		return "", fmt.Errorf("%w: the input names no %s", devalue.ErrInvalid, protocol.RunClassID)
	}
	return instance.Data.RunID, nil
}

// readFinishedRuns is the built-in step the native core reads which of
// runIDs have finished with, in their order. A run that cannot be found is
// reported as finished, so reading its output reports it.
func readFinishedRuns(ctx context.Context, runIDs []worlds.RunID) ([]worlds.RunID, error) {
	client, err := clientFromContext(ctx)
	if err != nil {
		return nil, err
	}
	finished := make([]bool, len(runIDs))
	errs := make([]error, len(runIDs))
	limit := make(chan struct{}, readFinishedConcurrency)
	var wg sync.WaitGroup
	for i, runID := range runIDs {
		wg.Go(func() {
			limit <- struct{}{}
			defer func() { <-limit }()
			run, err := client.RunsGet(ctx, worlds.RunsGetParams{RunID: runID, ResolveData: worlds.ResolveDataNone})
			switch {
			case errors.Is(err, worlds.ErrRunNotFound):
				finished[i] = true
			case err != nil:
				errs[i] = err
			default:
				finished[i] = run.Status.Terminal()
			}
		})
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	result := []worlds.RunID{}
	for i, runID := range runIDs {
		if finished[i] {
			result = append(result, runID)
		}
	}
	return result, nil
}

// readFinishedConcurrency is how many runs readFinishedRuns reads at once.
const readFinishedConcurrency = 20

// CancelRunOptions configures Run.Cancel.
type CancelRunOptions struct {
	// CancelReason is recorded on the run's run_cancelled event as its
	// cancelReason, in plain text, so tools can show why the run was
	// cancelled. It holds at most worlds.MaxCancelReasonLength characters.
	CancelReason string
}

// Cancel cancels the run. Cancelling a run that has already finished is a
// no-op. If multiple options are passed, the last one applies.
func (r *Run[Out]) Cancel(ctx context.Context, options ...CancelRunOptions) error {
	var reason string
	if len(options) != 0 {
		reason = options[len(options)-1].CancelReason
	}
	input := runCancelInput{RunID: r.id, Reason: reason}
	if execution, ok := workflowExecutionFromContext(ctx); ok {
		_, err := inlineStep(execution.Context(), runCancel, input)
		return err
	}
	_, err := runCancel(NewContext(ctx, r.client), input)
	return err
}

// runCancelInput is the input of the step that cancels a run: the run and
// the reason to record, if any.
type runCancelInput struct {
	RunID  worlds.RunID
	Reason string
}

// runCancel cancels the run input names. A run that has already finished is
// left as it is.
func runCancel(ctx context.Context, input runCancelInput) (struct{}, error) {
	client, err := clientFromContext(ctx)
	if err != nil {
		return struct{}{}, err
	}
	err = client.RunsCancel(ctx, worlds.ClientRunsCancelParams{RunID: input.RunID, Reason: input.Reason})
	if _, ok := errors.AsType[*worlds.RunExpiredError](err); ok {
		return struct{}{}, nil
	}
	return struct{}{}, err
}

// CancelRunsResult is the result of CancelRuns: each run's outcome, in the
// order asked, and a count of each outcome.
type CancelRunsResult = worlds.RunsCancelManyResult

// CancelRuns cancels one to 500 runs, using the Client in ctx, with
// CancelRunOptions.CancelReason recorded on each run_cancelled, and returns
// each run's outcome. A run that has already finished is reported as
// already cancelled or not cancellable. If multiple options are passed, the
// last one applies. It uses an inline step in workflow context.
func CancelRuns(ctx context.Context, runIDs []string, options ...CancelRunOptions) (CancelRunsResult, error) {
	input := worlds.RunsCancelManyRequest{RunIDs: make([]worlds.RunID, len(runIDs))}
	for index, id := range runIDs {
		input.RunIDs[index] = worlds.RunID(id)
	}
	if len(options) != 0 {
		input.CancelReason = options[len(options)-1].CancelReason
	}
	if err := worlds.CheckCancelInput(input); err != nil {
		return CancelRunsResult{}, err
	}
	if execution, ok := workflowExecutionFromContext(ctx); ok {
		return inlineStep(execution.Context(), runsCancel, input)
	}
	return runsCancel(ctx, input)
}

// runsCancel cancels the runs input names.
func runsCancel(ctx context.Context, input worlds.RunsCancelManyRequest) (CancelRunsResult, error) {
	client, err := clientFromContext(ctx)
	if err != nil {
		return CancelRunsResult{}, err
	}
	return worlds.CancelRuns(ctx, client, input)
}

// Reader returns a reader for the run's stream from ReaderOptions.StartIndex,
// for step context and for use outside a run, such as a route handler. Reads
// block until data is written and return io.EOF once the stream is closed. It
// returns ErrNotInStep in workflow context.
func (r *Run[Out]) Reader(ctx context.Context, options ...ReaderOptions) (StreamReader, error) {
	if _, ok := workflowExecutionFromContext(ctx); ok {
		return nil, inWorkflow("Run.Reader")
	}
	return newStreamReader(ctx, r.client, r.id, readerOption(options))
}

// Writer returns a writer for the run's stream, for step context and for use
// outside a run. Writers of a stream do not wait for each other. Close
// stores what is buffered and gives up the writer, leaving the stream open,
// while CloseStream closes the stream for every writer. Writer returns
// ErrNotInStep in workflow context, and an *EncryptionKeyLookupError, which
// is fatal, when the run's encryption key cannot be resolved for good, such
// as for a run that does not exist. Passed to another run, the writer is
// written by that run's steps, sealed to this run.
func (r *Run[Out]) Writer(ctx context.Context, options ...WriterOptions) (StreamWriter, error) {
	if _, ok := workflowExecutionFromContext(ctx); ok {
		return nil, inWorkflow("Run.Writer")
	}
	frame, err := outsideStreamFrame(ctx, r.client, r.id)
	if err != nil {
		return nil, err
	}
	name, err := worlds.UserStreamName(r.id, writerOption(options).Name)
	if err != nil {
		return nil, err
	}
	return newStreamWriter(ctx, r.client, r.id, name, frame)
}

// workflowFunction returns the WorkflowFunction that executes workflow In
// with fn.
func workflowFunction[In worlds.Workflow[Out], Out any](fn func(context.Context, In) (Out, error)) worlds.WorkflowFunction {
	name := worlds.WorkflowName[In]()
	return worlds.NewWorkflowFunction(name, func(ctx context.Context, raw []byte) ([]byte, error) {
		execution, ok := runtime.ExecutionFromContext(ctx)
		if !ok {
			return nil, ErrNoWorkflow
		}
		// The input is the workflow's argument list, of one argument.
		var arguments [1]In
		if err := execution.DecodePayload(raw, &arguments); err != nil {
			return nil, fmt.Errorf("workflow: decode %s input: %w", name, err)
		}
		output, err := fn(ctx, arguments[0])
		if err != nil {
			return nil, err
		}
		encoded, err := execution.EncodePayload(output)
		if err != nil {
			return nil, &worlds.SerializationError{Message: "Failed to serialize workflow return value", Cause: err}
		}
		return encoded, nil
	})
}

// GetRun returns a handle to the run with runID, using the Client in ctx. It does
// not check that the run exists. It returns ErrNoClient when
// ctx carries no Client and does not belong to a run.
func GetRun[Out any](ctx context.Context, runID string) (*Run[Out], error) {
	client, err := clientFromContext(ctx)
	if err != nil {
		return nil, err
	}
	return &Run[Out]{id: worlds.RunID(runID), client: client}, nil
}

// Retention is how long a finished run's data is kept, as the run's
// $retention attribute records it. Its zero value is RetainDefault.
type Retention = worlds.Retention

var (
	// RetainDefault leaves a run's data to the World's retention.
	RetainDefault = worlds.RetainDefault
	// RetainNone deletes a run's data as soon as the run finishes. Its
	// metadata, such as its ID, status, and attributes, is kept, and
	// Run.Value returns a *RunExpiredError.
	RetainNone = worlds.RetainNone
)

// Deployment is the deployment a new run starts on. Its zero value is the
// deployment that starts the run.
type Deployment = worlds.Deployment

// LatestDeployment starts a run on the World's latest deployment.
var LatestDeployment = worlds.LatestDeployment

// DeploymentWithID starts a run on the deployment id.
func DeploymentWithID(id string) Deployment { return worlds.DeploymentWithID(id) }

// Region is the region a run's data lives in. Its values belong to the World,
// and the empty Region leaves it to the World.
type Region = worlds.Region

// StartOptions holds the options to Start. The zero value starts a run as
// Start without options does.
type StartOptions struct {
	// Deployment is the deployment the run starts on and stays pinned to.
	// With LatestDeployment, a workflow that starts its next run before it
	// finishes, such as a daily chain, moves to new code at that boundary.
	// Use it only for runs nothing waits on the output of, since a newer
	// deployment may return a different output. On Worlds without deployment
	// affinity it changes nothing.
	Deployment Deployment
	// Retention is how long the run's data is kept after it finishes. It is
	// recorded as the $retention attribute and wins over one in Attributes.
	Retention Retention
	// Attributes are plain-text attributes set on the run as it is created,
	// within the limits worlds.CheckAttributes enforces.
	Attributes map[string]string
	// AllowReservedAttributes permits keys in Attributes that start with "$",
	// which are reserved for framework and library code.
	AllowReservedAttributes bool
	// NoArgumentCompression stores the run's input uncompressed, for input
	// that does not compress, such as media or encrypted bytes.
	NoArgumentCompression bool
	// Region is the region the run's data lives in and its deliveries are
	// routed to, one of the World's regions. Only a World that implements
	// worlds.RegionalRunIDs uses it, and others ignore it.
	Region Region
	// Hook creates a hook with the run, claiming its token. When another run
	// holds the token, Start creates no run and returns a
	// *worlds.HookConflictError naming it. The workflow opens the hook with
	// CreateHook and the same token. It needs a World with
	// Capabilities().AtomicStartHook.On().
	Hook *StartHook
	// ReplayedFromRunID is the ID of the run this run replays, wrun_ and a
	// ULID. It is recorded in the run's ExecutionContext, so tools such as
	// the Workflow web UI link the replay to its source.
	ReplayedFromRunID string
	// SpecVersion is the spec version the run is stamped with, from 1 to
	// worlds.SpecVersionLocks. Zero uses the World's. Hook needs 3 or later,
	// Attributes and Retention need 4 or later, and below 5 the input is
	// stored uncompressed.
	SpecVersion int
	// AllowSpeculativeDecisions is the run's own setting for speculative
	// decisions: its orchestrators keep deciding ahead of their writes while
	// another writer could add an event that changes the workflow's path, on
	// a World that stores consumedThrough. Nil uses
	// WORKFLOW_ALLOW_SPECULATIVE_DECISIONS ("1" or "true", "0" or "false")
	// where the run starts, and a run with neither follows the variable
	// where each delivery runs. A run that allows them records its engine,
	// as the Workflow SDK records "node", so it keeps one.
	AllowSpeculativeDecisions *bool
}

var errNoStartHooks = fmt.Errorf("workflow: StartOptions.Hook: the World does not create start hooks: %w", errors.ErrUnsupported)

// StartHook is a hook Start creates with its run. See StartOptions.Hook.
type StartHook struct {
	// Token is the hook's token. It must not be empty.
	Token string
	// MinRetention keeps the token unavailable for at least this long from
	// Start, even after the run ends. Disposing the hook releases it at
	// once.
	MinRetention time.Duration
	// Metadata is stored with the hook, as a payload of the run.
	Metadata any
}

func startOptions(values []StartOptions) StartOptions {
	if len(values) == 0 {
		return StartOptions{}
	}
	return values[len(values)-1]
}

// startSettings are StartOptions as a child run's start step records them.
type startSettings struct {
	DeploymentID  string        `json:"deploymentId,omitempty"`
	Latest        bool          `json:"latest,omitempty"`
	Retention     string        `json:"retention,omitempty"`
	ReplayedFrom  string        `json:"replayedFrom,omitempty"`
	Region        Region        `json:"region,omitempty"`
	HookToken     string        `json:"hookToken,omitempty"`
	HookRetention time.Duration `json:"hookRetention,omitempty"`
	// HookMetadata is the hook's metadata as devalue text, encrypted with
	// the run's keys once they are known.
	HookMetadata  []byte            `json:"hookMetadata,omitempty"`
	Attributes    map[string]string `json:"attributes,omitempty"`
	NoCompression bool              `json:"noCompression,omitempty"`
	// AllowReservedAttributes is StartOptions.AllowReservedAttributes.
	AllowReservedAttributes bool `json:"allowReservedAttributes,omitempty"`
	// SpecVersion is StartOptions.SpecVersion.
	SpecVersion int `json:"specVersion,omitempty"`
	// SpeculativeDecisions is StartOptions.AllowSpeculativeDecisions.
	SpeculativeDecisions *bool `json:"allowSpeculativeDecisions,omitempty"`
}

// settings checks options and returns them as a start step records them.
func (options StartOptions) settings() (startSettings, error) {
	if err := worlds.CheckAttributes(options.Attributes, options.AllowReservedAttributes); err != nil {
		return startSettings{}, err
	}
	if id := options.ReplayedFromRunID; id != "" {
		// It names a run, so it must be shaped as a run ID.
		rest, ok := strings.CutPrefix(id, "wrun_")
		if _, err := ulid.ParseStrict(rest); !ok || err != nil {
			return startSettings{}, fmt.Errorf("%w: ReplayedFromRunID %.64q is not wrun_ and a ULID", ErrStartOptionsInvalid, id)
		}
	}
	if v := options.SpecVersion; v < 0 || v > worlds.SpecVersionLocks {
		return startSettings{}, fmt.Errorf("%w: SpecVersion %d is outside 1 to %d", ErrStartOptionsInvalid, v, worlds.SpecVersionLocks)
	}
	var hookToken string
	var hookRetention time.Duration
	var hookMetadata []byte
	if hook := options.Hook; hook != nil {
		if hook.Token == "" {
			return startSettings{}, fmt.Errorf("%w: Hook needs a token", ErrStartOptionsInvalid)
		}
		hookToken, hookRetention = hook.Token, hook.MinRetention
		if hook.Metadata != nil {
			var err error
			if hookMetadata, err = devalue.Marshal(hook.Metadata); err != nil {
				return startSettings{}, fmt.Errorf("workflow: encode hook metadata: %w", err)
			}
		}
	}
	return startSettings{
		DeploymentID:            options.Deployment.ID(),
		Latest:                  options.Deployment.Latest(),
		Retention:               options.Retention.String(),
		ReplayedFrom:            options.ReplayedFromRunID,
		Region:                  options.Region,
		HookToken:               hookToken,
		HookRetention:           hookRetention,
		HookMetadata:            hookMetadata,
		Attributes:              options.Attributes,
		NoCompression:           options.NoArgumentCompression,
		AllowReservedAttributes: options.AllowReservedAttributes,
		SpecVersion:             options.SpecVersion,
		SpeculativeDecisions:    options.AllowSpeculativeDecisions,
	}, nil
}

// Spec versions start options need, as the Workflow SDK's start gates them.
const (
	specVersionStartHooks  = 3
	specVersionAttributes  = 4
	specVersionCompression = 5
)

// forSpecVersion returns settings for a run stamped specVersion, its
// explicit SpecVersion or else world's: it refuses the options the version
// cannot carry, and stores the input uncompressed below the compression
// version.
func (settings startSettings) forSpecVersion(world int) (startSettings, error) {
	specVersion := cmp.Or(settings.SpecVersion, world)
	if settings.HookToken != "" && specVersion < specVersionStartHooks {
		return settings, fmt.Errorf("%w: Hook needs spec version %d or later, but the run would be stamped %d", ErrStartOptionsInvalid, specVersionStartHooks, specVersion)
	}
	if (len(settings.Attributes) > 0 || settings.Retention != "") && specVersion < specVersionAttributes {
		return settings, fmt.Errorf("%w: Attributes and Retention need spec version %d or later, but the run would be stamped %d", ErrStartOptionsInvalid, specVersionAttributes, specVersion)
	}
	if specVersion < specVersionCompression {
		settings.NoCompression = true
	}
	return settings, nil
}

// startHook returns the run's start hook, its metadata encrypted with keys,
// or nil when it has none.
func (settings startSettings) startHook(keys *worlds.RunKeys) (*worlds.StartHook, error) {
	if settings.HookToken == "" {
		return nil, nil
	}
	hook := &worlds.StartHook{Token: settings.HookToken}
	if settings.HookRetention > 0 {
		until := time.Now().UTC().Add(settings.HookRetention)
		hook.TokenRetentionUntil = &until
	}
	if settings.HookMetadata != nil {
		metadata, err := worlds.EncodeDevaluePayload(settings.HookMetadata, worlds.PayloadOptions{Keys: keys})
		if err != nil {
			return nil, err
		}
		hook.Metadata = metadata
	}
	return hook, nil
}

// runExecutionContext returns the ExecutionContext of a run started from ctx:
// the release that started it, whether it is encrypted, the trace it was
// started in, the run it replays, the run ctx belongs to, if any, and its
// setting for speculative decisions, if any.
func (settings startSettings) runExecutionContext(ctx context.Context, encrypted bool) map[string]any {
	// The carrier is the trace context of ctx as the configured propagator
	// writes it, and empty outside a trace.
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	trace := make(map[string]any, len(carrier))
	for key, value := range carrier {
		trace[key] = value
	}
	executionContext := map[string]any{
		worlds.ExecutionContextTraceCarrier:        trace,
		worlds.ExecutionContextWorkflowCoreVersion: protocol.WorkflowCoreVersion,
		worlds.ExecutionContextFeatures:            map[string]any{"encryption": encrypted},
	}
	if settings.ReplayedFrom != "" {
		executionContext[worlds.ExecutionContextReplayedFromRunID] = settings.ReplayedFrom
	}
	if execution, ok := runtime.ExecutionFromContext(ctx); ok {
		executionContext[worlds.ExecutionContextCompletionParentRunID] = string(execution.Run().RunID)
	}
	// The run keeps its setting for speculative decisions, and its engine
	// with it when it allows them, as the Workflow SDK's start stamps them.
	speculative := settings.SpeculativeDecisions
	if speculative == nil {
		speculative = runtime.SpeculativeDecisionsEnv()
	}
	if speculative != nil {
		executionContext[worlds.ExecutionContextAllowSpeculativeDecisions] = *speculative
		if *speculative {
			executionContext[worlds.ExecutionContextWorkflowVM] = worlds.DefaultWorkflowVM
		}
	}
	return executionContext
}

// deployment returns the Deployment settings record.
func (settings startSettings) deployment() Deployment {
	if settings.DeploymentID != "" {
		return DeploymentWithID(settings.DeploymentID)
	}
	if settings.Latest {
		return LatestDeployment
	}
	return Deployment{}
}

// attributes returns the run's attributes: lineage, then the caller's, which
// may replace it with AllowReservedAttributes, then the retention.
func (settings startSettings) attributes(lineage map[string]string) map[string]string {
	if len(lineage) == 0 && len(settings.Attributes) == 0 && settings.Retention == "" {
		return nil
	}
	attributes := make(map[string]string, len(lineage)+len(settings.Attributes)+1)
	maps.Copy(attributes, lineage)
	maps.Copy(attributes, settings.Attributes)
	if settings.Retention != "" {
		attributes[worlds.RetentionAttribute] = settings.Retention
	}
	return attributes
}

// Start starts a run of workflow In with input and returns a handle to the run
// without waiting for it. It needs only the workflow type, not its workflow function.
// options set its retention, attributes, and how its input is stored.
// Attributes outside the limits of worlds.CheckAttributes return
// worlds.ErrAttributeInvalid.
//
// Called in workflow context, Start starts a child run in a step, so replay
// returns the same run. The child run carries
// worlds.ParentRunIDAttribute and worlds.RootRunIDAttribute. Cancellation of ctx
// does not cancel the child. Use Run.Cancel to cancel it. Called elsewhere,
// it uses the Client in ctx and returns ErrNoClient when ctx carries none.
func Start[In worlds.Workflow[Out], Out any](ctx context.Context, input In, options ...StartOptions) (_ *Run[Out], err error) {
	name := worlds.WorkflowName[In]()
	client, err := clientFromContext(ctx)
	if err != nil {
		return nil, err
	}
	settings, err := startOptions(options).settings()
	if err != nil {
		return nil, err
	}
	if execution, ok := workflowExecutionFromContext(ctx); ok {
		if settings.HookToken != "" && !execution.World().Capabilities().AtomicStartHook.On() {
			return nil, errNoStartHooks
		}
		text, err := devalue.Marshal([1]In{input})
		if err != nil {
			return nil, &worlds.SerializationError{Message: "Failed to serialize workflow arguments", Cause: err}
		}
		// The readers of this run's streams name copies the step that
		// creates the child pipes, named from the run's seed so a replay
		// and a retried step name the same.
		var streams []childStream
		text, err = renameStreams(ctx, text, execution.Run().RunID, func(ref stream.Ref) string {
			child := childStream{Name: ref.Name, Bytes: ref.Type == stream.TypeBytes, Copy: "strm_" + execution.ULID()}
			if ref.StartIndex != nil {
				child.StartIndex = *ref.StartIndex
			}
			streams = append(streams, child)
			return child.Copy
		})
		if err != nil {
			return nil, fmt.Errorf("workflow: encode %s input: %w", name, err)
		}
		id, err := inlineStep(execution.Context(), startChild, childStartInput{WorkflowName: name, Input: text, Streams: streams, Settings: settings})
		if err != nil {
			return nil, err
		}
		return &Run[Out]{id: id, client: client, parent: execution.Run().RunID}, nil
	}
	ctx, span := runtime.StartRunSpan(ctx, name)
	defer func() { worlds.EndSpan(span, err) }()
	// Encoding the arguments claims the sources of the readers made with
	// ReaderFrom and ReaderFromBytes, which are piped once the run is
	// created, and never read when the start fails or is refused.
	streams := &payloadStreams{}
	defer func() {
		if err != nil {
			streams.notPiped()
		}
	}()
	text, err := devalue.MarshalContext(withPayloadStreams(ctx, streams), [1]In{input})
	if err != nil {
		return nil, &worlds.SerializationError{Message: "Failed to serialize workflow arguments", Cause: err}
	}
	// The client caches the World's capabilities, so this costs a request
	// once per client.
	spec, err := client.Spec(ctx)
	if err != nil {
		return nil, err
	}
	if settings.HookToken != "" && !spec.Capabilities.AtomicStartHook.On() {
		return nil, errNoStartHooks
	}
	if settings, err = settings.forSpecVersion(spec.SpecVersion); err != nil {
		return nil, err
	}
	// The input is encrypted with the run's key, so the run's ID and
	// deployment are settled first. A World with regional run IDs mints the
	// ID, tagged with the run's region.
	runID := worlds.NewRunID()
	if spec.Features.RegionalRunIDs {
		if runID, err = client.RunsNewID(ctx, worlds.ClientRunsNewIDParams{Region: settings.Region}); err != nil {
			return nil, err
		}
	}
	deploymentID, err := client.RunsStartDeployment(ctx, worlds.NewClientRunsStartDeploymentParams(settings.deployment()))
	if err != nil {
		return nil, err
	}
	keys, err := client.RunKeys(ctx, worlds.RunKeysParams{RunID: runID, DeploymentID: deploymentID})
	if err != nil {
		return nil, err
	}
	create, err := runCreateInputText(runID, deploymentID, name, text, keys, settings)
	if err != nil {
		return nil, err
	}
	create.Attributes = settings.attributes(nil)
	// The retention is a reserved attribute the framework sets.
	create.AllowReservedAttributes = settings.AllowReservedAttributes || settings.Retention != ""
	create.ExecutionContext = settings.runExecutionContext(ctx, keys != nil)
	create.SpecVersion = settings.SpecVersion
	if create.StartHook, err = settings.startHook(keys); err != nil {
		return nil, err
	}
	id, err := client.RunsCreate(ctx, worlds.ClientRunsCreateParams{EventRunCreatedRequest: create})
	if err != nil {
		return nil, err
	}
	span.SetAttributes(attribute.String("workflow.run.id", string(id)))
	// Stream chunks written from outside the run are sealed to its public
	// key, as Run.Writer seals them.
	var publicKey []byte
	if keys != nil {
		publicKey = keys.PublicKey
	}
	streams.spawn(ctx, client, id, publicKey)
	return &Run[Out]{id: id, client: client}, nil
}

// runCreateInputText returns the run_created input of a run whose argument
// list is text, devalue text, encrypted with keys when they are set.
func runCreateInputText(runID worlds.RunID, deploymentID, name string, text []byte, keys *worlds.RunKeys, settings startSettings) (worlds.EventRunCreatedRequest, error) {
	encoded, err := worlds.EncodeDevaluePayload(text, worlds.PayloadOptions{Keys: keys, NoCompression: settings.NoCompression})
	if err != nil {
		return worlds.EventRunCreatedRequest{}, fmt.Errorf("workflow: encode %s input: %w", name, err)
	}
	create := worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: name, Input: encoded, DeploymentID: deploymentID}
	if keys != nil {
		create.EncryptionPublicKey = worlds.EncodePublicKey(keys.PublicKey)
	}
	return create, nil
}

type childStartInput struct {
	WorkflowName string `json:"workflowName"`
	// Input is the child's arguments as devalue text.
	Input []byte `json:"input"`
	// Streams are the streams of the parent the input's readers name copies
	// of.
	Streams []childStream `json:"streams,omitempty"`
	// Settings are the child's StartOptions.
	Settings startSettings `json:"settings,omitzero"`
}

// childStream is a stream of the parent run that startChild copies into the
// child run, from StartIndex, as the stream Copy.
type childStream struct {
	Name       string `json:"name"`
	StartIndex int    `json:"startIndex,omitempty"`
	// Bytes reports a byte stream.
	Bytes bool   `json:"bytes,omitempty"`
	Copy  string `json:"copy"`
}

// startChild is the inline step Start uses in workflow context. It creates the
// child run, pinned to the deployment executing the parent or to the one
// StartOptions.Deployment names, and queues its first delivery. The child's ID
// comes from worlds.NewChildRunID, so a retried attempt finds the run an
// earlier attempt created and queues its first delivery again while it has not
// started. Once the run is created, it copies the parent's streams the input
// names into the child in the background, as Start copies a reader's stream;
// a retried attempt continues the copies.
func startChild(ctx context.Context, input childStartInput) (_ worlds.RunID, err error) {
	execution, ok := runtime.ExecutionFromContext(ctx)
	if !ok {
		return "", ErrNoWorkflow
	}
	ctx, span := runtime.StartRunSpan(ctx, input.WorkflowName)
	defer func() { worlds.EndSpan(span, err) }()
	parent := execution.Run()
	root := parent.Attributes[worlds.RootRunIDAttribute]
	if root == "" {
		root = string(parent.RunID)
	}
	settings, err := input.Settings.forSpecVersion(worlds.DeclaredSpecVersion(execution.World()))
	if err != nil {
		return "", err
	}
	input.Settings = settings
	// Tagging is deterministic, so a retried attempt keeps the same ID.
	id := worlds.CreateRunID(execution.World(), worlds.NewChildRunID(worlds.StepID(StepID(ctx))), input.Settings.Region)
	deploymentID, err := worlds.StartDeploymentID(ctx, execution.World(), input.Settings.deployment())
	if err != nil {
		return "", err
	}
	keys, err := worlds.RunKeysFor(ctx, execution.World(), id, deploymentID)
	if err != nil {
		return "", err
	}
	create, err := runCreateInputText(id, deploymentID, input.WorkflowName, input.Input, keys, input.Settings)
	if err != nil {
		return "", err
	}
	create.Attributes = input.Settings.attributes(map[string]string{
		worlds.ParentRunIDAttribute: string(parent.RunID),
		worlds.RootRunIDAttribute:   root,
	})
	// The lineage is reserved attributes the framework sets.
	create.AllowReservedAttributes = true
	create.ExecutionContext = input.Settings.runExecutionContext(ctx, keys != nil)
	create.SpecVersion = input.Settings.SpecVersion
	if create.StartHook, err = input.Settings.startHook(keys); err != nil {
		return "", err
	}
	if err := worlds.StartRun(ctx, execution.World(), create); err != nil {
		// A start hook's refusal is decided and a retry cannot change it, so
		// it fails the step at once, and the workflow reads the refusal.
		if _, conflict := errors.AsType[*worlds.HookConflictError](err); create.StartHook != nil && (conflict || errors.Is(err, worlds.ErrStartHookRejected)) {
			return "", FatalError(err)
		}
		return "", err
	}
	span.SetAttributes(attribute.String("workflow.run.id", string(id)))
	if len(input.Streams) > 0 {
		client := NewClient(execution.World())
		streams := &payloadStreams{}
		for _, stream := range input.Streams {
			source := runStream{client: client, runID: parent.RunID, deploymentID: parent.DeploymentID, name: stream.Name, startIndex: stream.StartIndex, bytes: stream.Bytes, resume: true}
			streams.claimed = append(streams.claimed, claimedStream{name: stream.Copy, pipe: newStreamPipe(streamSource{}), source: streamSource{stream: &source}})
		}
		var publicKey []byte
		if keys != nil {
			publicKey = keys.PublicKey
		}
		streams.spawn(ctx, client, id, publicKey)
	}
	return id, nil
}

// DeleteRunsResult is the result of DeleteRuns: one result per run, in the
// order of the run IDs, and a count of each outcome.
type DeleteRunsResult = worlds.RunsDeleteDataManyResult

// DeleteRunDataResult is one run's outcome in a DeleteRunsResult, and the
// result of Run.Delete.
type DeleteRunDataResult = worlds.RunsDeleteDataResult

// Delays DeleteRuns waits in a step before sending retryable failures again,
// and before the step retries them.
const (
	deleteRunsResendDelay = time.Second
	deleteRunsRetryDelay  = 10 * time.Second
)

// DeleteRuns deletes the data of one to 100 finished runs, using the Client
// in ctx: their inputs, outputs, and errors, the payloads of their steps,
// events, and hooks, and their streams' chunks. It cannot be undone. The
// runs, steps, events, and hooks stay, with their IDs, names, statuses,
// timestamps, and attributes, and a run's Run.Value then returns
// a *RunExpiredError.
//
// A run that has not finished is skipped and left running. Each run's
// outcome is in the result. Called in a step, DeleteRuns sends retryable
// failures again once, and returns a RetryableError for those that still
// fail, so the step retries them. Elsewhere they are returned for the caller
// to retry. It returns an error wrapping errors.ErrUnsupported when the
// World does not delete run data, and ErrNotInStep in workflow code.
func DeleteRuns(ctx context.Context, runIDs ...string) (DeleteRunsResult, error) {
	if _, ok := workflowExecutionFromContext(ctx); ok {
		return DeleteRunsResult{}, inWorkflow("DeleteRuns")
	}
	_, inStep := stepExecutionFromContext(ctx)
	// Inside a step, a request that cannot succeed fails the step rather
	// than being retried.
	fatal := func(err error) error {
		if inStep {
			return FatalError(err)
		}
		return err
	}
	client, err := clientFromContext(ctx)
	if err != nil {
		return DeleteRunsResult{}, err
	}
	ids := make([]worlds.RunID, len(runIDs))
	for index, id := range runIDs {
		ids[index] = worlds.RunID(id)
	}
	if err := worlds.CheckDeleteDataInput(worlds.RunsDeleteDataManyRequest{RunIDs: ids}); err != nil {
		return DeleteRunsResult{}, fatal(err)
	}
	spec, err := client.Spec(ctx)
	if err != nil {
		return DeleteRunsResult{}, err
	}
	if !spec.Features.DeleteData {
		return DeleteRunsResult{}, fatal(fmt.Errorf("workflow: the World does not delete run data: %w", errors.ErrUnsupported))
	}
	results, err := deleteRunData(ctx, client, ids)
	failed := 0
	if err == nil && inStep {
		retryable := func(result worlds.RunsDeleteDataResult) bool {
			return result.Outcome == worlds.DeleteDataFailed && result.Retryable
		}
		var retry []int
		for index, result := range results {
			if retryable(result) {
				retry = append(retry, index)
			}
		}
		if len(retry) > 0 {
			// Send only the failed runs again, once, since a step retry
			// sends the whole batch.
			timer := time.NewTimer(deleteRunsResendDelay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return DeleteRunsResult{}, ctx.Err()
			case <-timer.C:
			}
			again := make([]worlds.RunID, len(retry))
			for position, index := range retry {
				again[position] = results[index].RunID
			}
			var resent []worlds.RunsDeleteDataResult
			if resent, err = deleteRunData(ctx, client, again); err == nil {
				for position, index := range retry {
					// deleteRunData answers in the order it was asked.
					if results[index] = resent[position]; retryable(results[index]) {
						failed++
					}
				}
			}
		}
	}
	if err != nil {
		// In a step, a World's rate limit retries the step after the wait
		// the World asked for, or deleteRunsRetryDelay when it did not say.
		var throttle *worlds.ThrottleError
		if inStep && errors.As(err, &throttle) {
			err = RetryableError(err, cmp.Or(throttle.After, deleteRunsRetryDelay))
		}
		return DeleteRunsResult{}, err
	}
	if failed > 0 {
		return worlds.NewDeleteDataResult(results), RetryableError(fmt.Errorf("workflow: deleting the data of %d runs failed and will be retried", failed), deleteRunsRetryDelay)
	}
	return worlds.NewDeleteDataResult(results), nil
}

// deleteRunData deletes the data of ids and checks the World answered each
// one, in order.
func deleteRunData(ctx context.Context, client Client, ids []worlds.RunID) ([]worlds.RunsDeleteDataResult, error) {
	result, err := client.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyRequest{RunIDs: ids})
	if err != nil {
		return nil, err
	}
	if len(result.Results) != len(ids) {
		return nil, fmt.Errorf("workflow: delete run data returned %d results for %d runs", len(result.Results), len(ids))
	}
	for index, id := range ids {
		if result.Results[index].RunID != id {
			return nil, fmt.Errorf("workflow: delete run data returned run %s where %s was expected", result.Results[index].RunID, id)
		}
	}
	return result.Results, nil
}
