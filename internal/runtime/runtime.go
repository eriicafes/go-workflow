package runtime

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"runtime/debug"
	"sort"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	native "github.com/eriicafes/workflow-sdk-native/go/core"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// Runtime executes deliveries through the native core. It implements
// worlds.Runtime.
type Runtime struct {
	world     worlds.World
	baseURL   string
	instances *instancePool
	// Now is the Runtime's clock.
	Now func() time.Time
}

// RuntimeOption configures a Runtime.
type RuntimeOption func(*Runtime)

// WithConcurrency sets how many instances of the native core the Runtime's
// deliveries run on at once, which it keeps for reuse. It defaults to twice
// GOMAXPROCS. A delivery beyond them waits for one to be released; one
// runs on an instance of its own once none of them has been called for
// 50 ms, such as while every delivery holding one runs a step that waits
// for another run.
func WithConcurrency(n int) RuntimeOption {
	return func(r *Runtime) { r.instances = newInstancePool(max(n, 1)) }
}

// WithBaseURL sets the app's absolute public URL, its origin and any base
// path, which runs make webhook URLs under and report in their metadata.
func WithBaseURL(baseURL string) RuntimeOption {
	return func(r *Runtime) { r.baseURL = baseURL }
}

// NewRuntime returns a Runtime that executes deliveries for runs recorded in
// world.
func NewRuntime(world worlds.World, options ...RuntimeOption) *Runtime {
	runtime := &Runtime{world: world, Now: time.Now}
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
	if check := message.HealthCheck; check != nil {
		return worlds.QueueHandlerResult{}, AnswerHealthCheck(ctx, r.world, *check)
	}
	ctx, span := r.startDeliverySpan(ctx, message, meta)
	defer func() { span.end(err) }()
	ctx = worlds.NewClientContext(ctx, nil)
	done, err := r.deliver(ctx, functions, message, meta)
	if err != nil {
		return worlds.QueueHandlerResult{}, err
	}
	if done.NotifyParent != nil {
		r.notifyParent(ctx, *done.NotifyParent)
	}
	if done.Refusal != nil {
		slog.ErrorContext(ctx, *done.Refusal, "runId", message.RunID())
	}
	switch outcome := done.Outcome; {
	case outcome.Ack != nil:
		return worlds.QueueHandlerResult{}, nil
	case outcome.Redeliver != nil:
		return worlds.RedeliverAfter(time.Duration(outcome.Redeliver.After) * time.Millisecond), nil
	case outcome.Retry != nil:
		return worlds.QueueHandlerResult{}, errors.New(outcome.Retry.Message)
	}
	return worlds.QueueHandlerResult{}, errors.New("workflow: the core ended the delivery without an outcome")
}

// deliver runs one delivery through the native core and returns how it ended.
func (r *Runtime) deliver(ctx context.Context, functions worlds.Functions, message worlds.QueuePayload, meta worlds.QueueMeta) (_ protocol.NextDone, err error) {
	instance, err := r.instances.acquire(ctx)
	if err != nil {
		return protocol.NextDone{}, err
	}
	// An instance whose delivery failed may hold a trapped module.
	defer func() { r.instances.release(ctx, instance, err == nil) }()

	payload, err := fromQueuePayload(message)
	if err != nil {
		return protocol.NextDone{}, err
	}
	start := protocol.DeliveryStart{
		ProtocolVersion: protocol.Version,
		Message:         payload,
		Meta:            fromQueueMeta(meta),
		Now:             r.now(),
		Entropy:         make(protocol.Payload, 32),
		DeploymentID:    r.world.DeploymentID(),
		Capabilities:    capabilities(r.world),
		Features:        features(r.world),
		Registry:        registry(functions),
		Limits:          limits(ctx),
	}
	if environments, ok := r.world.(worlds.Environments); ok {
		start.Environment = environments.Environment()
	}
	rand.Read(start.Entropy)
	encoded, err := protocol.Marshal(start)
	if err != nil {
		return protocol.NextDone{}, err
	}
	nativeSession, output, err := instance.Start(ctx, encoded)
	instance.called()
	if err != nil {
		return protocol.NextDone{}, err
	}
	s := &session{native: nativeSession, instance: instance}
	defer s.free(ctx)
	// Steps the core starts run until they return, unless the delivery
	// fails first.
	stepsCtx, stopSteps := context.WithCancel(ctx)
	defer stopSteps()
	invoke := message.WorkflowInvoke
	d := &delivery{runtime: r, stepFunctions: functions.Steps, session: s, runID: message.RunID(), flow: invoke != nil && invoke.StepID == "", known: map[worlds.EventID]struct{}{}}
	d.steps.signal = make(chan struct{}, 1)
	defer d.close()
	for {
		var next protocol.Next
		if err := protocol.Unmarshal(output, &next); err != nil {
			return protocol.NextDone{}, fmt.Errorf("workflow: decode the core's request: %w", err)
		}
		var answers []protocol.HostInput
		switch {
		case next.Done != nil:
			r.reportRunEnds(ctx, meta, d.ends)
			return *next.Done, nil
		case next.Effects != nil:
			answers = r.effects(ctx, next.Effects.Effects)
			d.observe(answers)
			d.ends = append(d.ends, runEnds(next.Effects.Effects, answers)...)
		case next.Activate != nil:
			result, err := r.activate(ctx, functions.Workflows, s, *next.Activate)
			if err != nil {
				return protocol.NextDone{}, err
			}
			answers = append(answers, protocol.HostInput{Yield: &protocol.HostInputYield{Result: result}})
		case next.AwaitSteps != nil:
			answer, err := d.awaitSteps(ctx, stepsCtx, *next.AwaitSteps)
			if err != nil {
				return protocol.NextDone{}, err
			}
			answers = append(answers, answer)
		case next.Wait != nil:
			wait := timeOf(next.Wait.Until).Sub(r.Now())
			select {
			case <-ctx.Done():
				return protocol.NextDone{}, ctx.Err()
			case <-time.After(wait):
			}
			answers = append(answers, protocol.HostInput{Woke: &protocol.HostInputWoke{}})
		default:
			return protocol.NextDone{}, errors.New("workflow: the core asked for something the runtime does not know")
		}
		for _, answer := range answers {
			message, err := protocol.Marshal(protocol.HostMessage{Now: r.now(), Input: answer})
			if err != nil {
				return protocol.NextDone{}, err
			}
			if output, err = s.send(ctx, message); err != nil {
				return protocol.NextDone{}, err
			}
		}
	}
}

// effects makes the World calls the native core asked for, at once. A lone
// call runs on the delivery's goroutine.
func (r *Runtime) effects(ctx context.Context, effects []protocol.Effect) []protocol.HostInput {
	answers := make([]protocol.HostInput, len(effects))
	if len(effects) == 1 {
		answers[0] = r.inlineEffect(ctx, effects[0])
		return answers
	}
	var wg sync.WaitGroup
	for i, effect := range effects {
		wg.Go(func() { answers[i] = r.effect(ctx, effect) })
	}
	wg.Wait()
	return answers
}

// effect makes one World call and returns its answer.
func (r *Runtime) effect(ctx context.Context, effect protocol.Effect) protocol.HostInput {
	return protocol.HostInput{EffectCompleted: &protocol.HostInputEffectCompleted{ID: effect.ID, Result: CallWorld(ctx, r.world, effect.Call)}}
}

// inlineEffect makes one World call on the calling goroutine. A panic in
// the call ends the process, as it does in a call on a goroutine of its
// own, rather than unwinding into the delivery's caller, which may recover
// it: the panic is raised again on a new goroutine with the call's stack.
func (r *Runtime) inlineEffect(ctx context.Context, effect protocol.Effect) protocol.HostInput {
	defer func() {
		if recovered := recover(); recovered != nil {
			stack := debug.Stack()
			go func() { panic(fmt.Sprintf("%v\n\n%s", recovered, stack)) }()
			select {}
		}
	}()
	return r.effect(ctx, effect)
}

// activate replays the run's workflow on the activation's jobs and returns
// where it stopped.
func (r *Runtime) activate(ctx context.Context, workflows map[string]worlds.WorkflowFunction, s *session, activation protocol.Activation) (protocol.WorkflowYield, error) {
	function, ok := workflows[activation.Run.WorkflowName]
	if !ok || len(activation.Jobs) == 0 || activation.Jobs[0].StartWorkflow == nil {
		return protocol.WorkflowYield{}, fmt.Errorf("workflow: the core activated workflow %q, which is not registered", activation.Run.WorkflowName)
	}
	ctx, span := startWorkflowRunSpan(ctx, activation)
	execution := newExecution(ctx, r.world, r.baseURL, activation.Run, s, activation.Jobs)
	output, err := execution.runWorkflow(function, activation.Jobs[0].StartWorkflow.Input)
	endWorkflowRunSpan(span, execution, err)
	var delivery deliveryError
	switch {
	case errors.Is(err, errReplaySuspended):
		return protocol.WorkflowYield{Blocked: &protocol.WorkflowYieldBlocked{}}, nil
	case errors.Is(err, errReplayStopped):
		return protocol.WorkflowYield{Stopped: &protocol.WorkflowYieldStopped{}}, nil
	case errors.As(err, &delivery):
		return protocol.WorkflowYield{}, delivery.cause
	case err != nil:
		return protocol.WorkflowYield{Failed: &protocol.WorkflowYieldFailed{Error: EncodeError(err)}}, nil
	}
	return protocol.WorkflowYield{Completed: &protocol.WorkflowYieldCompleted{Output: output}}, nil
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

// runStep runs one attempt of a registered step.
func (r *Runtime) runStep(ctx context.Context, steps map[string]worlds.StepFunction, s *session, invocation protocol.StepInvocation) (outcome protocol.StepOutcome) {
	function, ok := lookupStep(steps, invocation.StepName)
	if !ok {
		err := worlds.FatalError{Cause: fmt.Errorf("workflow: step %q is not registered", invocation.StepName)}
		return failedOutcome(err)
	}
	// A step scheduled in this delivery sees the values of the context it
	// was scheduled with, as a direct call would, while the delivery's
	// context still bounds it.
	runCtx := ctx
	if caller, ok := s.caller(invocation.StepID); ok {
		runCtx = valuesFrom{Context: ctx, values: caller}
	}
	execution := newExecution(runCtx, r.world, r.baseURL, invocation.Run, s, nil)
	execution.step = invocation.StepID
	metadata := StepMetadata{
		ID:          worlds.StepID(invocation.StepID),
		Name:        invocation.StepName,
		StartedAt:   timeOf(invocation.StartedAt),
		Attempt:     int(invocation.Attempt),
		MaxAttempts: int(invocation.MaxAttempts),
	}
	stepCtx, span := startStepSpan(execution.ctx, invocation)
	var cause error
	defer func() {
		var retryAfter *time.Time
		if failed := outcome.Failed; failed != nil && failed.RetryAfter != nil {
			due := timeOf(*failed.RetryAfter)
			retryAfter = &due
		}
		traceStepOutcome(span, invocation, cause, retryAfter)
		span.End()
	}()
	stepCtx = context.WithValue(stepCtx, stepContextKey{}, metadata)
	returned := &stepReturn{}
	stepCtx = context.WithValue(stepCtx, stepReturnKey{}, returned)
	defer func() {
		if recovered := recover(); recovered != nil {
			cause = panicError(recovered)
			outcome = failedOutcome(cause)
		}
	}()
	stepCtx, stop, err := stepCancelContext(stepCtx, execution, stepCancellations(invocation.Input))
	if err != nil {
		cause = err
		return failedOutcome(err)
	}
	defer stop()
	if executions, ok := r.world.(worlds.StepExecutions); ok {
		executions.RecordStepExecution(ctx, worlds.StepID(invocation.StepID))
	}
	output, err := runTraced(stepCtx, func(ctx context.Context) ([]byte, error) { return function.Call(ctx, invocation.Input) })
	if returnErr := returned.run(); returnErr != nil && err == nil {
		err = returnErr
	}
	// A step that returns its cancelled context's error is aborted, unless
	// the delivery itself stopped.
	if aborted(err) && ctx.Err() == nil {
		err = worlds.FatalError{Cause: fmt.Errorf("Aborted: %w", err)}
	}
	if err != nil {
		cause = err
		return failedOutcome(err)
	}
	return protocol.StepOutcome{Completed: &protocol.StepOutcomeCompleted{Output: output}}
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
func failedOutcome(err error) protocol.StepOutcome {
	failed := &protocol.StepOutcomeFailed{Error: EncodeError(err), Fatal: worlds.IsFatal(err), Message: err.Error()}
	var retryable worlds.RetryableError
	if errors.As(err, &retryable) && retryable.After > 0 {
		due := timestampOf(time.Now().Add(retryable.After))
		failed.RetryAfter = &due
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

func (r *Runtime) now() protocol.Timestamp { return timestampOf(r.Now()) }

var (
	coreOnce sync.Once
	coreErr  error
	theCore  *native.Core
)

// Warm compiles the process's native core, which the first delivery
// otherwise compiles. Tests call it before their deadlines start: the
// compile takes seconds under the race detector.
func Warm(ctx context.Context) error {
	_, err := nativeCore(ctx)
	return err
}

// nativeCore returns the process's native core, compiled once, or loaded
// from the compile cache CoreOptions names.
func nativeCore(ctx context.Context) (*native.Core, error) {
	coreOnce.Do(func() { theCore, coreErr = native.New(context.WithoutCancel(ctx), CoreOptions()...) })
	return theCore, coreErr
}

// CoreCacheDirEnv names the environment variable that sets the directory
// the compiled native core is cached in. Unset, the core is cached under
// the user's cache directory (os.UserCacheDir), and "off" caches nothing.
// The process compiles the core when the directory holds no compiled core
// and stores it there when the directory is writable; a directory it can't
// use, or no user cache directory, leaves it compiling each time.
const CoreCacheDirEnv = "WORKFLOW_CORE_CACHE_DIR"

// CoreOptions returns the options the process's native core is compiled
// with, from CoreCacheDirEnv.
func CoreOptions() []native.Option {
	switch dir := os.Getenv(CoreCacheDirEnv); dir {
	case "":
		return nil
	case "off":
		return []native.Option{native.WithoutCache()}
	default:
		return []native.Option{native.WithCacheDir(dir)}
	}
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

var errSessionFreed = errors.New("workflow: the delivery has ended")

// send answers the core with an encoded HostMessage.
func (s *session) send(ctx context.Context, message []byte) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.freed {
		return nil, errSessionFreed
	}
	output, err := s.native.Send(ctx, message)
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
		return protocol.CommandReply{}, fmt.Errorf("workflow: decode the core's reply: %w", err)
	}
	return reply, nil
}

// capabilities returns the capabilities world declares, which the native
// core relies on.
func capabilities(world worlds.World) *protocol.Capabilities {
	capabilities := world.Capabilities()
	return &protocol.Capabilities{
		HookRetention:       active(capabilities.HookRetention),
		AtomicStartHook:     active(capabilities.AtomicStartHook),
		MaxConcurrency:      capabilities.MaxConcurrency,
		InBandFence:         capabilities.InBandFence,
		ConsumedThrough:     capabilities.ConsumedThrough,
		BatchOutcomeBarrier: capabilities.BatchOutcomeBarrier,
		RateLimits:          capabilities.RateLimits,
		RateEventsInBatch:   capabilities.RateEventsInBatch,
		Locks:               capabilities.Locks,
		LockTicks:           capabilities.LockTicks,
		HookResumeDedup:     capabilities.HookResumeDedup,
		ResolvedHookResume:  capabilities.ResolvedHookResume,
		HookForceClaim:      capabilities.HookForceClaim,
		DeploymentAffinity:  capabilities.DeploymentAffinity,
	}
}

// features returns the optional members world declares, which the native
// core may use.
func features(world worlds.World) *protocol.Features {
	declared := world.Features()
	features := &protocol.Features{
		Analytics:      declared.Analytics,
		CreateBatch:    declared.CreateBatch,
		DeleteData:     declared.DeleteData,
		RegionalRunIDs: declared.RegionalRunIDs,
		SetAttributes:  declared.SetAttributes,
	}
	if declared.MaxQueueDelay > 0 {
		delay := uint64(declared.MaxQueueDelay.Milliseconds())
		features.MaxQueueDelayMs = &delay
	}
	return features
}

func active(capability *worlds.Active) *protocol.Active {
	if capability == nil {
		return nil
	}
	return &protocol.Active{Active: capability.Active}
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
var builtinSteps = map[string]worlds.StepFunction{cancelStepName: cancelStep}

// RegisterStep registers a step every Runtime runs, for a step go-workflow's
// own APIs call. It is called from package initialization.
func RegisterStep(step worlds.StepFunction) {
	builtinSteps[step.Name()] = step
}
