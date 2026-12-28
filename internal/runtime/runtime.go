// Package runtime executes deliveries against a World through the Workflow SDK's
// native core. Runtime makes the World calls the native core asks for, runs the
// registered steps, and replays the registered workflows on an Execution.
package runtime

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/eriicafes/go-workflow/internal/nativecore"
	"github.com/eriicafes/go-workflow/worlds"
	native "github.com/eriicafes/workflow-sdk-native/go/core"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	"go.opentelemetry.io/otel/trace"
)

// Runtime executes deliveries through the native core. It implements
// worlds.Runtime.
type Runtime struct {
	world     worlds.World
	baseURL   string
	instances *instancePool
	// liveOrderDisabled records that the World answered a write that
	// carried consumedThrough without it, as the SDK's
	// disableRunAheadLiveOrderFor: the deliveries started after declare no
	// consumedThrough.
	liveOrderDisabled atomic.Bool
	// runAheadDisabled records that the World recorded an outcome written
	// ahead at a time other than the occurredAt it was sent, as the SDK's
	// disableRunAheadFor: the deliveries started after run no run-ahead.
	runAheadDisabled atomic.Bool
	// memories is what the process remembers of the World's runs between
	// their deliveries.
	memories memories
	// host describes the World and functions of the latest delivery.
	host atomic.Pointer[native.Host]
	// Now is the Runtime's clock. Nil is a Store World's clock, else
	// time.Now.
	Now func() time.Time
}

// Option configures a Runtime.
type Option func(*Runtime)

// WithConcurrency sets how many instances of the native core the Runtime's
// deliveries run on at once, which it keeps for reuse. It defaults to twice
// GOMAXPROCS. A delivery beyond them waits for one to be released; one
// runs on an instance of its own once none of them has been called for
// 50 ms, such as while every delivery holding one runs a step that waits
// for another run.
func WithConcurrency(n int) Option {
	return func(r *Runtime) { r.instances = newInstancePool(max(n, 1)) }
}

// WithBaseURL sets the app's absolute public URL, its origin and any base
// path, which runs make webhook URLs under and report in their metadata.
func WithBaseURL(baseURL string) Option {
	return func(r *Runtime) { r.baseURL = baseURL }
}

// New returns a Runtime that executes deliveries for runs recorded in
// world. It starts compiling the native core in the background.
func New(world worlds.World, options ...Option) *Runtime {
	nativecore.Preload()
	runtime := &Runtime{world: world}
	for _, option := range options {
		option(runtime)
	}
	if runtime.instances == nil {
		runtime.instances = newInstancePool(0)
	}
	return runtime
}

// Execute executes one delivery with functions: the workflows it replays and
// the steps it runs. A result without a Timeout acknowledges the message, one
// with a Timeout asks for it again, and an error retries it.
//
// Execute removes any Client NewClientContext put in ctx, so a run never
// uses a Client it inherited from the context its delivery runs in.
func (r *Runtime) Execute(ctx context.Context, functions worlds.Functions, message worlds.QueuePayload, meta worlds.QueueMeta) (_ worlds.QueueHandlerResult, err error) {
	ctx, span := r.startDeliverySpan(ctx, message, meta)
	defer func() { span.end(err) }()
	ctx = worlds.NewClientContext(ctx, nil)
	var failed failedCalls
	done, err := r.deliver(ctx, functions, message, meta, &failed)
	if err != nil {
		return worlds.QueueHandlerResult{}, err
	}
	for _, record := range done.Logs {
		logRecord(ctx, record)
	}
	r.reportRunEnds(ctx, done.RunEnded)
	span.lingered(done.Lingered)
	span.exit(done.ExitReason, done.Handoff)
	span.span.SetAttributes(spanAttributes(done.Attributes)...)
	if done.ExitReason != nil || done.Handoff {
		// As the Workflow SDK's runSpec9Delivery logs why its delivery
		// ended early.
		args := []any{"workflowRunId", message.RunID(), "handoff", done.Handoff, "deliveryCount", meta.DeliveryCount, "attempt", meta.Attempt, "messageId", meta.MessageID}
		if done.ExitReason != nil {
			args = append(args, "exit", *done.ExitReason)
		}
		if meta.RequestID != "" {
			args = append(args, "requestId", meta.RequestID)
		}
		slog.DebugContext(ctx, "Spec 9 delivery ended early", args...)
	}
	if done.DisableRunAheadLiveOrder {
		r.liveOrderDisabled.Store(true)
	}
	if done.DisableRunAhead {
		r.runAheadDisabled.Store(true)
	}
	if runID, ok := orchestratorRun(message); ok && done.Memory != nil {
		r.memories.set(runID, *done.Memory)
	}
	if message.WorkflowInvoke != nil && message.WorkflowInvoke.StepID == "" {
		span.turbo(done.Turbo, done.TurboSkippedMessageAgeMs)
	}
	switch outcome := done.Outcome; {
	case outcome.Ack != nil:
		return worlds.QueueHandlerResult{}, nil
	case outcome.Redeliver != nil:
		return worlds.RedeliverAfter(time.Duration(outcome.Redeliver.After) * time.Millisecond), nil
	case outcome.Retry != nil:
		// As the SDK rethrows the error its World threw.
		if outcome.Retry.Error != nil {
			if err := failed.errorOf(*outcome.Retry.Error); err != nil {
				return worlds.QueueHandlerResult{}, err
			}
		}
		return worlds.QueueHandlerResult{}, errors.New(outcome.Retry.Message)
	}
	return worlds.QueueHandlerResult{}, fmt.Errorf("%w: native core gave no outcome", worlds.ErrInternal)
}

// deliver runs one delivery through the native core and returns how it ended.
// It keeps the errors of its failed World calls in failed.
func (r *Runtime) deliver(ctx context.Context, functions worlds.Functions, message worlds.QueuePayload, meta worlds.QueueMeta, failed *failedCalls) (_ protocol.ActionDone, err error) {
	instance, err := r.instances.acquire(ctx)
	if err != nil {
		return protocol.ActionDone{}, err
	}
	// An instance whose delivery failed may hold a trapped module.
	defer func() { r.instances.release(ctx, instance, err == nil) }()

	payload, err := fromQueuePayload(message)
	if err != nil {
		return protocol.ActionDone{}, err
	}
	start := protocol.DeliveryStart{
		ProtocolVersion: protocol.Version,
		Message:         payload,
		Meta:            fromQueueMeta(meta),
		Now:             r.now(),
		Entropy:         make(protocol.Payload, 32),
		DeploymentID:    r.world.DeploymentID(),
		BaseURL:         r.baseURL,
		Codec:           worlds.CompressionCodec(),
		Limits:          r.limits(ctx),
		Optimizations:   optimizations(),
		// Values the core hands over from the run's state keep their
		// identities (devalue.Identities, Frozen).
		FrozenIdentity: true,
	}
	if deadline, ok := ctx.Deadline(); ok {
		start.RuntimeDeadline = new(timestampOf(deadline))
	}
	if runID, ok := orchestratorRun(message); ok {
		start.Memory = r.memories.get(runID)
	}
	rand.Read(start.Entropy)
	encoded, err := protocol.Marshal(start)
	if err != nil {
		return protocol.ActionDone{}, err
	}
	store, _ := r.world.(worlds.Store)
	host, err := r.describe(store, functions)
	if err != nil {
		return protocol.ActionDone{}, err
	}
	nativeSession, output, err := instance.Start(ctx, host, encoded)
	instance.called()
	if err != nil {
		return protocol.ActionDone{}, err
	}
	s := &session{native: nativeSession, instance: instance}
	defer s.free(ctx)
	var turn protocol.Turn
	if err := protocol.Unmarshal(output, &turn); err != nil {
		return protocol.ActionDone{}, fmt.Errorf("%w: decode native core output: %w", worlds.ErrInternal, err)
	}
	stepsCtx, stopSteps := context.WithCancel(ctx)
	defer stopSteps()
	d := &delivery{runtime: r, functions: functions, session: s, runID: message.RunID(), store: store, stepsCtx: stepsCtx, failed: failed}
	d.inbox.signal = make(chan struct{}, 1)
	defer d.close()
	return d.run(ctx, turn)
}

// describe returns what the runtime's deliveries have in common: its World and
// its functions. The deliveries share one description, so that an instance
// reads it once.
func (r *Runtime) describe(store worlds.Store, functions worlds.Functions) (*native.Host, error) {
	host := protocol.Host{
		Capabilities:    new(r.capabilities()),
		SpecVersion:     new(uint32(worlds.DeclaredSpecVersion(r.world))),
		Methods:         methods(r.world),
		MaxQueueDelayMs: maxQueueDelay(r.world),
		Registry:        registry(functions),
	}
	if environments, ok := r.world.(worlds.Environments); ok {
		host.Environment = environments.Environment()
	}
	if store != nil {
		host.Store = new(fromStoreConfig(store.StoreConfig()))
	}
	encoded, err := protocol.Marshal(host)
	if err != nil {
		return nil, err
	}
	last := r.host.Load()
	if last != nil && bytes.Equal(last.Encoded(), encoded) {
		return last, nil
	}
	described := native.NewHost(encoded)
	r.host.Store(described)
	return described, nil
}

// runWorkflow calls the workflow function on input. A runtime exit stands even
// when the workflow recovered its panic.
func (e *Execution) runWorkflow(function worlds.WorkflowFunction, input []byte) (output []byte, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = panicError(recovered)
		}
		if e.exitCause != nil {
			output, err = nil, e.exitCause
		}
	}()
	return function.Call(e.ctx, input)
}

// panicError returns a recovered panic value as an error.
func panicError(recovered any) error {
	if err, ok := recovered.(error); ok {
		return err
	}
	return fmt.Errorf("workflow: panic: %v", recovered)
}

// stepAttempt is how one attempt of a step went. An attempt of a step that
// is not registered has only an outcome.
type stepAttempt struct {
	outcome protocol.StepOutcome
	// codeStarted is when the step's code started.
	codeStarted *protocol.Timestamp
	// wroteToRun reports whether the attempt cancelled a cancellation
	// context or resumed a hook of its own run.
	wroteToRun bool
	// span is the attempt's span, which the caller ends once the core set
	// the attributes it reports for the attempt.
	span trace.Span
}

// runStep runs one attempt of a registered step.
func (r *Runtime) runStep(ctx context.Context, steps map[string]worlds.StepFunction, s *session, invocation protocol.StepInvocation) (attempt stepAttempt) {
	function, ok := lookupStep(steps, invocation.StepName)
	if !ok {
		attempt.outcome = failedOutcome(&worlds.StepNotRegisteredError{StepName: invocation.StepName})
		return attempt
	}
	// A step scheduled in this delivery sees the values of the context it
	// was scheduled with, as a direct call would, while the delivery's
	// context still bounds it.
	runCtx := ctx
	if caller, ok := s.caller(invocation.StepID); ok {
		runCtx = valuesFrom{Context: ctx, values: caller}
	}
	execution := newExecution(runCtx, r.world, invocation.Run, s, nil)
	execution.step = invocation.StepID
	metadata := StepMetadata{
		ID:          worlds.StepID(invocation.StepID),
		Name:        invocation.StepName,
		StartedAt:   timeOf(invocation.StartedAt),
		Attempt:     int(invocation.Attempt),
		MaxAttempts: int(invocation.MaxAttempts),
	}
	stepCtx, span := startStepSpan(execution.ctx, invocation)
	attempt.span = span
	var cause error
	defer func() {
		var retryAfter time.Duration
		attempt.wroteToRun = execution.wroteToRun.Load()
		failed := attempt.outcome.Failed
		if failed != nil && failed.RetryAfterMs != nil {
			retryAfter = time.Duration(*failed.RetryAfterMs) * time.Millisecond
		}
		traceStepOutcome(span, invocation, cause, failed != nil && failed.Aborted, retryAfter)
	}()
	stepCtx = context.WithValue(stepCtx, stepContextKey{}, metadata)
	returned := &stepReturn{}
	stepCtx = context.WithValue(stepCtx, stepReturnKey{}, returned)
	defer func() {
		if recovered := recover(); recovered != nil {
			cause = panicError(recovered)
			attempt.outcome = failedOutcome(cause)
		}
	}()
	input, ok := invocation.Input.Devalue()
	if !ok {
		cause = fmt.Errorf("%w: malformed step input", worlds.ErrInternal)
		attempt.outcome = failedOutcome(cause)
		return attempt
	}
	stepCtx, stop, err := stepCancelContext(stepCtx, execution, stepCancellations(input))
	if err != nil {
		cause = err
		attempt.outcome = failedOutcome(err)
		return attempt
	}
	defer stop()
	if executions, ok := r.world.(worlds.StepExecutions); ok {
		executions.RecordStepExecution(ctx, worlds.StepID(invocation.StepID))
	}
	started := r.now()
	attempt.codeStarted = &started
	output, err := runTraced(stepCtx, func(ctx context.Context) ([]byte, error) { return function.Call(ctx, input) })
	if returnErr := returned.run(); returnErr != nil && err == nil {
		err = returnErr
	}
	if err != nil {
		cause = err
		attempt.outcome = failedOutcome(err)
		// A step that returns its cancelled context's error is aborted,
		// unless the delivery itself stopped: the core fails it as the
		// SDK fails an AbortError.
		attempt.outcome.Failed.Aborted = aborted(err) && ctx.Err() == nil
		return attempt
	}
	attempt.outcome = protocol.StepOutcome{Completed: &protocol.StepOutcomeCompleted{Output: protocol.DevalueValue(output)}}
	return attempt
}

// valuesFrom is a context cancelled with its Context whose values come
// from values.
type valuesFrom struct {
	context.Context
	values context.Context
}

func (c valuesFrom) Value(key any) any { return c.values.Value(key) }

// aborted reports whether err, a step's error, is the abort itself: an
// error matching context.Canceled, as the Workflow SDK promotes an
// AbortError. Any other error, such as a cancellation's cause or
// context.DeadlineExceeded, is retried as usual.
func aborted(err error) bool {
	return errors.Is(err, context.Canceled) && !errors.As(err, new(worlds.FatalError))
}

// failedOutcome returns the outcome of a step attempt that failed with err.
// A retry's delay goes as it is, which the core makes a time by its clock.
func failedOutcome(err error) protocol.StepOutcome {
	failed := &protocol.StepOutcomeFailed{Error: protocol.DevalueValue(EncodeError(err)), Fatal: worlds.IsFatal(err), Message: err.Error()}
	var retryable worlds.RetryableError
	if errors.As(err, &retryable) && retryable.After > 0 {
		failed.RetryAfterMs = new(protocol.Millis(retryable.After.Milliseconds()))
	}
	return protocol.StepOutcome{Failed: failed}
}

// EncodeError encodes err as devalue text. An error always encodes.
func EncodeError(err error) []byte {
	text, encodeErr := devalueError(err)
	if encodeErr != nil {
		text, _ = devalueError(&worlds.Error{Message: err.Error()})
	}
	return text
}

func (r *Runtime) now() protocol.Timestamp { return timestampOf(r.clock()) }

// clock returns the time by the Runtime's clock. A delivery decides a Store
// World's writes, which take the Store's time.
func (r *Runtime) clock() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	if store, ok := r.world.(worlds.Store); ok {
		if now := store.StoreConfig().Now; now != nil {
			return now()
		}
	}
	return time.Now()
}

// session is a delivery's session with the native core, which the delivery
// loop, workflow code and running steps call. Its lock serializes the calls,
// since steps run alongside the loop.
type session struct {
	mu     sync.Mutex
	native *native.Session
	freed  bool
	// instance is the instance the session runs on, which counts the bytes
	// the calls move.
	instance *pooled
	// callers holds the context each step was scheduled with in this
	// delivery, by step ID, whose values the step sees when it runs inline.
	callersMu sync.Mutex
	callers   map[protocol.StepID]context.Context
}

// scheduled records ctx as the context step was scheduled with.
func (s *session) scheduled(step protocol.StepID, ctx context.Context) {
	s.callersMu.Lock()
	defer s.callersMu.Unlock()
	if s.callers == nil {
		s.callers = make(map[protocol.StepID]context.Context)
	}
	s.callers[step] = ctx
}

// caller returns the context step was scheduled with in this delivery.
func (s *session) caller(step protocol.StepID) (context.Context, bool) {
	s.callersMu.Lock()
	defer s.callersMu.Unlock()
	ctx, ok := s.callers[step]
	return ctx, ok
}

var errSessionFreed = errors.New("workflow: the run's execution has ended")

// feed feeds the core an encoded Feed and returns its encoded Turn.
func (s *session) feed(ctx context.Context, message []byte) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.freed {
		return nil, errSessionFreed
	}
	output, err := s.native.Feed(ctx, message)
	s.instance.called()
	return output, err
}

// free frees the session. A step still running after it gets errors.
func (s *session) free(ctx context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.freed {
		s.freed = true
		s.native.Free(ctx)
	}
}

// command sends a command of workflow code, or, given a step, of that
// running step's code.
func (s *session) command(ctx context.Context, step protocol.StepID, command protocol.Command) (protocol.CommandReply, error) {
	var encoded []byte
	var err error
	if step != "" {
		encoded, err = protocol.Marshal(protocol.StepCommand{StepID: step, Command: command})
	} else {
		encoded, err = protocol.Marshal(command)
	}
	if err != nil {
		return protocol.CommandReply{}, err
	}
	s.mu.Lock()
	var output []byte
	switch {
	case s.freed:
		err = errSessionFreed
	case step != "":
		output, err = s.native.StepCommand(ctx, encoded)
	default:
		output, err = s.native.Command(ctx, encoded)
	}
	if !s.freed {
		s.instance.called()
	}
	s.mu.Unlock()
	if err != nil {
		return protocol.CommandReply{}, err
	}
	var reply protocol.CommandReply
	if err := protocol.Unmarshal(output, &reply); err != nil {
		return protocol.CommandReply{}, fmt.Errorf("%w: decode native core reply: %w", worlds.ErrInternal, err)
	}
	return reply, nil
}

// methods returns the dotted names of the Workflow SDK World methods world
// has, by its features, from which the native core takes the members it
// uses.
func methods(world worlds.World) []string {
	declared := world.Features()
	var methods []string
	for _, method := range featureMethods {
		if method.has(declared) {
			methods = append(methods, method.name)
		}
	}
	return methods
}

// featureMethods names the Workflow SDK World method each feature stands
// for.
var featureMethods = []struct {
	name string
	has  func(worlds.Features) bool
}{
	{"analytics.*", func(f worlds.Features) bool { return f.Analytics }},
	{"runs.experimentalSetAttributes", func(f worlds.Features) bool { return f.SetAttributes }},
	{"runs.deleteDataMany", func(f worlds.Features) bool { return f.DeleteData }},
	{"regionForRunId", func(f worlds.Features) bool { return f.RegionalRunIDs }},
	{"events.createBatch", func(f worlds.Features) bool { return f.CreateBatch }},
	{"getManifest", func(f worlds.Features) bool { return f.Manifest }},
	{"streams.get", func(f worlds.Features) bool { return f.StreamRead }},
	{"experimental_usage.*", func(f worlds.Features) bool { return f.Usage }},
	{"runs.getMany", func(f worlds.Features) bool { return f.GetMany }},
	{"runs.cancelMany", func(f worlds.Features) bool { return f.CancelMany }},
	{"events.subscribe", func(f worlds.Features) bool { return f.EventsFeed }},
}

// maxQueueDelay returns the furthest ahead world's queue takes a message,
// when it has a limit.
func maxQueueDelay(world worlds.World) *protocol.Millis {
	delay := world.Features().MaxQueueDelay
	if delay <= 0 {
		return nil
	}
	return new(protocol.Millis(delay.Milliseconds()))
}

// registry lists the workflows and steps of functions.
func registry(functions worlds.Functions) protocol.Registry {
	registry := protocol.Registry{Workflows: []string{}, Steps: []protocol.RegisteredStep{}}
	steps := maps.Clone(builtinSteps)
	maps.Copy(steps, functions.Steps)
	for name, step := range steps {
		retries := uint32(step.MaxRetries())
		registry.Steps = append(registry.Steps, protocol.RegisteredStep{Name: name, MaxRetries: &retries})
	}
	for name := range functions.Workflows {
		registry.Workflows = append(registry.Workflows, name)
	}
	sort.Strings(registry.Workflows)
	sort.Slice(registry.Steps, func(i, j int) bool { return registry.Steps[i].Name < registry.Steps[j].Name })
	return registry
}

// lookupStep returns the step registered as name, or the built-in step of
// that name.
func lookupStep(steps map[string]worlds.StepFunction, name string) (worlds.StepFunction, bool) {
	if step, ok := steps[name]; ok {
		return step, true
	}
	step, ok := builtinSteps[name]
	return step, ok
}

// builtinSteps are the steps every Runtime registers: the ones go-workflow's
// own APIs call.
var builtinSteps = map[string]worlds.StepFunction{}

// RegisterStep registers a step every Runtime runs, for a step go-workflow's
// own APIs call. It is called from package initialization, and panics when a
// step with step's name is registered.
func RegisterStep(step worlds.StepFunction) {
	if _, ok := builtinSteps[step.Name()]; ok {
		panic(fmt.Sprintf("workflow: %s is registered twice", step.Name()))
	}
	builtinSteps[step.Name()] = step
}

// logRecord logs a record the core reports, as the Workflow SDK's runtime
// logger logs it: a record with a key only once per process, with its
// attributes.
func logRecord(ctx context.Context, record protocol.LogRecord) {
	if record.Once != nil && !claimWarning(*record.Once) {
		return
	}
	keys := make([]string, 0, len(record.Attributes))
	for key := range record.Attributes {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	args := make([]any, 0, 2*len(keys))
	for _, key := range keys {
		args = append(args, key, record.Attributes[key])
	}
	level := slog.LevelWarn
	switch record.Level {
	case protocol.LogLevelDebug:
		level = slog.LevelDebug
	case protocol.LogLevelInfo:
		level = slog.LevelInfo
	case protocol.LogLevelError:
		level = slog.LevelError
	}
	slog.Log(ctx, level, record.Message, args...)
}

// maxWarnedKeys is how many warnings claimWarning remembers before it
// forgets them all, as the Workflow SDK's MAX_WARNED_KEYS.
const maxWarnedKeys = 10_000

// warned holds the keys of the warnings this process logged.
var warned = struct {
	sync.Mutex
	keys map[string]struct{}
}{keys: map[string]struct{}{}}

// claimWarning records the warning of key as logged, and reports whether
// this process had not logged it before.
func claimWarning(key string) bool {
	warned.Lock()
	defer warned.Unlock()
	if _, ok := warned.keys[key]; ok {
		return false
	}
	if len(warned.keys) >= maxWarnedKeys {
		clear(warned.keys)
	}
	warned.keys[key] = struct{}{}
	return true
}

// limits returns the limits a delivery runs under: no run-ahead once the
// World recorded an outcome written ahead at another time.
func (r *Runtime) limits(ctx context.Context) *protocol.Limits {
	limits := limits(ctx)
	if r.runAheadDisabled.Load() {
		zero := uint32(0)
		limits.RunAheadDepth = &zero
	}
	return limits
}

// capabilities returns the World's capabilities as a delivery declares them:
// without consumedThrough once the World answered a marked write without it.
func (r *Runtime) capabilities() worlds.Capabilities {
	capabilities := r.world.Capabilities()
	if r.liveOrderDisabled.Load() {
		capabilities.ConsumedThrough = false
	}
	return capabilities
}

// orchestratorRun returns the run of an orchestrator message.
func orchestratorRun(message worlds.QueuePayload) (string, bool) {
	invoke := message.WorkflowInvoke
	if invoke == nil || invoke.StepID != "" {
		return "", false
	}
	return string(invoke.RunID), true
}
