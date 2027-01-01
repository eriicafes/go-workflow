package runtime

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/eriicafes/go-workflow/internal/devalue"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

type executionContextKey struct{}
type stepContextKey struct{}

// StepMetadata describes the step attempt step context belongs to.
type StepMetadata struct {
	ID          worlds.StepID
	Name        string
	StartedAt   time.Time
	Attempt     int
	MaxAttempts int
}

// StepMetadataFromContext returns the metadata of the step attempt ctx
// belongs to, and reports false outside step context.
func StepMetadataFromContext(ctx context.Context) (StepMetadata, bool) {
	metadata, ok := ctx.Value(stepContextKey{}).(StepMetadata)
	return metadata, ok
}

// ExecutionFromContext returns the Execution of the workflow replay or step
// attempt ctx belongs to.
func ExecutionFromContext(ctx context.Context) (*Execution, bool) {
	execution, ok := ctx.Value(executionContextKey{}).(*Execution)
	return execution, ok
}

// ResumesHookOf records that the step attempt ctx belongs to, if any,
// resumes a hook of runID: when that is its own run, the native core writes
// the attempt's outcome before the workflow takes it.
func ResumesHookOf(ctx context.Context, runID worlds.RunID) {
	if execution, ok := ExecutionFromContext(ctx); ok && execution.step != "" && worlds.RunID(execution.run.RunID) == runID {
		execution.wroteToRun.Store(true)
	}
}

// Execution is the workflow a delivery holds, or one attempt of a step,
// within a delivery. For a workflow it sends the durable operations to the
// native core as commands, and hands the workflow its replays' jobs one
// at a time as it waits, so concurrent awaits settle in log order. The
// workflow replays from its start on the jobs of the replay that starts it,
// then takes the jobs of each later replay where it waits.
type Execution struct {
	ctx     context.Context
	world   worlds.World
	run     protocol.RunInfo
	session *session
	// step is the running step whose code this execution serves, if any:
	// its commands go to the core as that step's.
	step protocol.StepID
	// wroteToRun is set once the step attempt cancels a cancellation context
	// or resumes a hook of the run.
	wroteToRun atomic.Bool
	// live is the workflow the execution runs for, which parks it between
	// replays; nil for a step attempt.
	live *liveWorkflow
	// jobs are the jobs of the latest replay.
	jobs []protocol.Job
	// base is the number of jobs of the earlier replays.
	base int
	// horizon counts the jobs applied.
	horizon int
	// clock is the replay clock: the at of the last job applied.
	clock time.Time
	// settled maps the ID each applied job settles to its position.
	settled map[string]int
	// results holds the results of steps.
	results map[string]stepResult
	// received holds each hook's payloads in order.
	received map[string][][]byte
	// conflicts holds the run that holds a conflicting hook's token.
	conflicts map[string]worlds.RunID
	// forceUnsupported holds the message of a conflict a World that cannot
	// force answered.
	forceUnsupported map[string]string
	// claims holds the hook that took a hook's token.
	claims map[string]protocol.HookForceClaim
	// aborts holds the reason of each abort controller's recorded abort,
	// by hook, nil for an abort without one.
	aborts map[string]protocol.EncodedValue
	// rateFailures holds the rate limit calls that failed, with the slot that
	// was too late when the World said.
	rateFailures map[string]*protocol.Timestamp
	// locks holds each lock call's jobs.
	locks map[string]*lockJobs
	// held holds the lock calls whose slots the workflow holds: from the
	// call's settlement, read or not, to its release.
	held []string
	// continuations react as jobs are applied.
	continuations []func()
	// exitCause is the cause of the first runtime exit, which stands even
	// when the workflow recovers its panic.
	exitCause error
	suspended bool
	// unrecorded is set once the workflow declared a step the log doesn't
	// hold. The steps after it are taken for new too, and are sent with their
	// input at once.
	unrecorded bool
	// identities holds the identities of the values the core handed the
	// workflow from its state, which its step arguments keep.
	identities *devalue.Identities
	// keys are the run's payload keys, loaded once for step code.
	keysOnce sync.Once
	keys     *worlds.RunKeys
	keysErr  error
}

// newExecution returns the Execution of a workflow that replays from jobs,
// which start with StartWorkflow, or of a step attempt when jobs is empty.
func newExecution(ctx context.Context, world worlds.World, run protocol.RunInfo, session *session, jobs []protocol.Job) *Execution {
	e := &Execution{
		world:            world,
		run:              run,
		session:          session,
		jobs:             jobs,
		settled:          make(map[string]int),
		results:          make(map[string]stepResult),
		received:         make(map[string][][]byte),
		conflicts:        make(map[string]worlds.RunID),
		forceUnsupported: make(map[string]string),
		claims:           make(map[string]protocol.HookForceClaim),
		aborts:           make(map[string]protocol.EncodedValue),

		rateFailures: make(map[string]*protocol.Timestamp),
		locks:        make(map[string]*lockJobs),
		identities:   devalue.NewIdentities(),
	}
	if len(jobs) > 0 && jobs[0].StartWorkflow != nil {
		e.clock = timeOf(jobs[0].StartWorkflow.At)
		e.horizon = 1
	}
	e.ctx = context.WithValue(ctx, executionContextKey{}, e)
	return e
}

// World returns the World the run is recorded in.
func (e *Execution) World() worlds.World { return e.world }

// URL returns the app's URL, the base URL the Runtime was given without its
// query, fragment and trailing slashes, or "".
func (e *Execution) URL() string { return e.run.URL }

// Context returns the execution's context.
func (e *Execution) Context() context.Context { return e.ctx }

// Run returns what the execution knows of its run.
func (e *Execution) Run() worlds.Run {
	startedAt := timeOf(e.run.StartedAt)
	return worlds.Run{
		RunID:        worlds.RunID(e.run.RunID),
		WorkflowName: e.run.WorkflowName,
		DeploymentID: e.run.DeploymentID,
		Status:       worlds.StatusRunning,
		CreatedAt:    startedAt,
		StartedAt:    &startedAt,
	}
}

// RootRunID returns the first run of the run's lineage.
func (e *Execution) RootRunID() worlds.RunID { return worlds.RunID(e.run.RootRunID) }

// Encrypted reports whether the run's payloads are encrypted: it has a key.
// The native core opens and seals them, so workflow code never sees the
// difference.
func (e *Execution) Encrypted() bool { return e.run.Encryption }

// UserStreamName returns the name of the run's user stream with name, its
// namespace, or of its default stream when name is empty.
func (e *Execution) UserStreamName(name string) (string, error) {
	return worlds.UserStreamName(worlds.RunID(e.run.RunID), name)
}

// Now returns the replay clock.
func (e *Execution) Now() time.Time { return e.clock }

// RandReader returns a reader of the run's random bytes, drawn from its seed
// in order with its IDs, as the Workflow SDK's crypto.getRandomValues does.
func (e *Execution) RandReader() io.Reader { return randReader{e} }

// ULID draws the next ULID from the run's seed, as the SDK's generateUlid
// does.
func (e *Execution) ULID() string {
	reply := e.command(protocol.Command{ULID: &protocol.CommandULID{}})
	if reply.ULID == nil {
		panic(e.exit(deliveryError{cause: fmt.Errorf("%w: native core drew no ULID", worlds.ErrInternal)}))
	}
	return reply.ULID.ULID
}

// UUID draws a version 4 UUID from the run's seed.
func (e *Execution) UUID() string {
	reply := e.command(protocol.Command{UUID: &protocol.CommandUUID{}})
	if reply.UUID == nil {
		panic(e.exit(deliveryError{cause: fmt.Errorf("%w: native core drew no UUID", worlds.ErrInternal)}))
	}
	return reply.UUID.UUID
}

// Settled reports whether the job that settles id has been applied.
func (e *Execution) Settled(id string) bool {
	_, ok := e.settled[id]
	return ok
}

// SettledOrder returns the position of the job that settled id, or of the
// job DeliveredID named, so concurrent settlements compare in log order.
func (e *Execution) SettledOrder(id string) (int, bool) {
	order, ok := e.settled[id]
	return order, ok
}

// DeliveredID returns an ID that SettledOrder places at the last job applied.
func (e *Execution) DeliveredID() string {
	id := "job:" + strconv.Itoa(e.horizon-1)
	e.settled[id] = e.horizon - 1
	return id
}

// OnAdvance registers workflow work that becomes runnable as jobs are
// applied, and runs it once now.
func (e *Execution) OnAdvance(fn func()) {
	e.continuations = append(e.continuations, fn)
	fn()
}

// Wait applies the next job and runs the work it unblocks. With every job
// applied, the workflow waits on jobs it has not received: it suspends,
// parked, and takes the next replay's jobs, or ends once the delivery
// discards it.
func (e *Execution) Wait() {
	if e.exitCause != nil {
		panic(e.exitCause)
	}
	for e.horizon >= e.base+len(e.jobs) {
		if e.live == nil {
			e.Suspend()
		}
		jobs, ok := e.live.park()
		if !ok {
			e.Suspend()
		}
		e.base += len(e.jobs)
		e.jobs = jobs
	}
	e.apply(e.jobs[e.horizon-e.base])
	e.horizon++
	e.advanced()
}

// advanced runs the work that may have become runnable.
func (e *Execution) advanced() {
	for _, fn := range e.continuations {
		fn()
	}
}

// apply records what job settles and moves the replay clock to its at.
func (e *Execution) apply(job protocol.Job) {
	position := e.horizon
	switch {
	case job.StepCompleted != nil:
		e.clock = timeOf(job.StepCompleted.At)
		id := string(job.StepCompleted.CorrelationID)
		e.results[id] = stepResult{output: job.StepCompleted.Output}
		e.settled[id] = position
	case job.StepFailed != nil:
		e.clock = timeOf(job.StepFailed.At)
		id := string(job.StepFailed.CorrelationID)
		e.results[id] = stepResult{err: job.StepFailed.Error, failed: true}
		e.settled[id] = position
	case job.WaitCompleted != nil:
		e.clock = timeOf(job.WaitCompleted.At)
		e.settled[string(job.WaitCompleted.CorrelationID)] = position
	case job.HookCreated != nil:
		e.clock = timeOf(job.HookCreated.At)
		e.settled[hookCreationID(string(job.HookCreated.HookID))] = position
	case job.HookConflict != nil:
		e.clock = timeOf(job.HookConflict.At)
		e.settled[hookCreationID(string(job.HookConflict.HookID))] = position
		e.conflicts[string(job.HookConflict.HookID)] = worlds.RunID(job.HookConflict.ConflictingRunID)
		if job.HookConflict.ForceUnsupported != nil {
			e.forceUnsupported[string(job.HookConflict.HookID)] = *job.HookConflict.ForceUnsupported
		}
	case job.HookReceived != nil:
		e.clock = timeOf(job.HookReceived.At)
		id := string(job.HookReceived.HookID)
		e.received[id] = append(e.received[id], job.HookReceived.Payload)
		e.settled[hookPayloadID(id, len(e.received[id]))] = position
	case job.HookClaimed != nil:
		e.clock = timeOf(job.HookClaimed.At)
		e.claims[string(job.HookClaimed.HookID)] = job.HookClaimed.ClaimedBy
		e.settled[hookClaimedID(string(job.HookClaimed.HookID))] = position
	case job.ChildRunCompleted != nil:
		e.clock = timeOf(job.ChildRunCompleted.At)
		id := job.ChildRunCompleted.AwaitID
		e.results[id] = stepResult{output: job.ChildRunCompleted.Output}
		e.settled[id] = position
	case job.ChildRunFailed != nil:
		e.clock = timeOf(job.ChildRunFailed.At)
		id := job.ChildRunFailed.AwaitID
		e.results[id] = stepResult{err: job.ChildRunFailed.Error, failed: true}
		e.settled[id] = position
	case job.Aborted != nil:
		e.clock = timeOf(job.Aborted.At)
		id := string(job.Aborted.HookID)
		e.aborts[id] = job.Aborted.Reason
		e.settled[abortID(id)] = position
	case job.AttributesSet != nil:
		e.settled[job.AttributesSet.AttributesID] = position
	case job.RateAcquired != nil:
		e.clock = timeOf(job.RateAcquired.At)
		e.settled[job.RateAcquired.RateID] = position
	case job.RateFailed != nil:
		e.clock = timeOf(job.RateFailed.At)
		e.rateFailures[job.RateFailed.RateID] = job.RateFailed.AcquireAt
		e.settled[job.RateFailed.RateID] = position
	case job.LockAcquired != nil:
		e.clock = timeOf(job.LockAcquired.At)
		e.lockJobs(job.LockAcquired.LockID).acquired = job.LockAcquired
		e.held = append(e.held, job.LockAcquired.LockID)
		e.settled[job.LockAcquired.LockID] = position
	case job.LockFailed != nil:
		e.clock = timeOf(job.LockFailed.At)
		e.lockJobs(job.LockFailed.LockID).failed = job.LockFailed
		e.settled[job.LockFailed.LockID] = position
	case job.LockReleased != nil:
		e.clock = timeOf(job.LockReleased.At)
		e.lockJobs(job.LockReleased.LockID).released = job.LockReleased
		e.settled[lockReleaseID(job.LockReleased.LockID)] = position
	}
}

// Suspend ends the workflow, which waits on jobs it will not receive: the
// delivery discarded it.
func (e *Execution) Suspend() {
	e.suspended = true
	panic(e.exit(errReplaySuspended))
}

// IsSuspended reports whether the workflow ended waiting, discarded by its
// delivery.
func (e *Execution) IsSuspended() bool { return e.suspended }

// EncodePayload encodes value as a value of the native core: devalue text
// behind its prefix, which the core wraps in the run's payload envelope.
func (e *Execution) EncodePayload(value any) ([]byte, error) {
	text, err := devalue.Marshal(value)
	if err != nil {
		return nil, err
	}
	return protocol.DevalueValue(text), nil
}

// EncodeStepArgs encodes a step's arguments for the native core, its
// frozen values marked, and the values the core handed over from its state
// marked with their identities.
func (e *Execution) EncodeStepArgs(value any) ([]byte, error) {
	ctx := devalue.WithIdentities(devalue.WithFrozenMarks(context.Background()), e.identities)
	text, err := devalue.MarshalContext(ctx, value)
	if err != nil {
		return nil, err
	}
	return protocol.DevalueValue(text), nil
}

// DecodePayload decodes a value of the native core into value, a pointer.
// An empty value leaves value as it is.
func (e *Execution) DecodePayload(data []byte, value any) error {
	if len(data) == 0 {
		return nil
	}
	text, ok := protocol.EncodedValue(data).Devalue()
	if !ok {
		return fmt.Errorf("%w: malformed native core value", worlds.ErrInternal)
	}
	return devalue.UnmarshalContext(devalue.WithIdentities(context.Background(), e.identities), text, value)
}

// command sends a command to the native core and returns its reply. A reply
// that the log diverged stops the replay.
func (e *Execution) command(command protocol.Command) protocol.CommandReply {
	if e.exitCause != nil {
		// The replay is ending, and deferred workflow code that declares
		// more, such as a deferred cancel, ends again with it.
		panic(e.exitCause)
	}
	if e.session == nil {
		panic(e.exit(deliveryError{cause: fmt.Errorf("%w: execution has no delivery", worlds.ErrInternal)}))
	}
	reply, err := e.session.command(e.ctx, e.step, command)
	if err != nil {
		panic(e.exit(deliveryError{cause: err}))
	}
	if reply.Diverged != nil {
		panic(e.exit(errReplayStopped))
	}
	return reply
}

// exit records the cause of a runtime exit and returns it for a panic.
func (e *Execution) exit(cause error) error {
	if e.exitCause == nil {
		e.exitCause = cause
	}
	return cause
}

// stepResult is a settled step's result: its output, or the error it
// failed with.
type stepResult struct {
	output, err protocol.EncodedValue
	failed      bool
}

// randReader reads random bytes from an Execution's seed.
type randReader struct{ e *Execution }

func (r randReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	reply := r.e.command(protocol.Command{RandomBytes: &protocol.CommandRandomBytes{Count: uint32(len(p))}})
	if reply.Bytes == nil {
		panic(r.e.exit(deliveryError{cause: fmt.Errorf("%w: native core drew no random bytes", worlds.ErrInternal)}))
	}
	return copy(p, reply.Bytes.Bytes), nil
}

var (
	// errReplaySuspended ends a workflow that waits on jobs it will not
	// receive.
	errReplaySuspended = errors.New("workflow: replay suspended")
	// errReplayStopped ends a replay the native core found diverged.
	errReplayStopped = errors.New("workflow: replay diverged")
)

// deliveryError ends a delivery with an error of its own, not one of the
// workflow's.
type deliveryError struct{ cause error }

func (e deliveryError) Error() string { return e.cause.Error() }
func (e deliveryError) Unwrap() error { return e.cause }

func hookCreationID(hookID string) string        { return hookID + ":created" }
func hookClaimedID(hookID string) string         { return hookID + ":claimed" }
func abortID(hookID string) string               { return hookID + ":aborted" }
func hookPayloadID(hookID string, n int) string  { return fmt.Sprintf("%s:payload:%d", hookID, n) }
func lockReleaseID(lockID string) string         { return lockID + ":released" }
func timeOf(ms protocol.Timestamp) time.Time     { return time.UnixMilli(int64(ms)).UTC() }
func timestampOf(t time.Time) protocol.Timestamp { return protocol.Timestamp(t.UnixMilli()) }

// devalueError encodes err as devalue text.
func devalueError(err error) ([]byte, error) { return devalue.MarshalError(err) }
