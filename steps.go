package workflow

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/eriicafes/go-workflow/internal/devalue"
	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// builtinStep is a step go-workflow's own API calls, which every Runtime runs.
type builtinStep[In, Out any] struct {
	name string
	run  func(context.Context, In) (Out, error)
}

// builtinStepName prefixes the names of the built-in steps go-workflow names.
const builtinStepName = "step//github.com/eriicafes/go-workflow//"

// newBuiltinStep declares the built-in step recorded as name and registers it
// with the runtime. Built-in steps are declared as package variables, so they
// are registered before any Runtime executes.
func newBuiltinStep[In, Out any](name string, run func(context.Context, In) (Out, error)) builtinStep[In, Out] {
	runtime.RegisterStep(namedStepFunction(name, run))
	return builtinStep[In, Out]{name: name, run: run}
}

// call runs s with input: as an inline step in workflow context, so a replay
// returns its recorded output, and directly with ctx elsewhere. The flow runs
// an inline step's first attempt itself, whatever its inline limit.
func (s builtinStep[In, Out]) call(ctx context.Context, input In) (Out, error) {
	execution, ok := workflowExecutionFromContext(ctx)
	if !ok {
		return s.run(ctx, input)
	}
	ctx = execution.Context()
	durable := runtime.DurableInlineStep[In, Out](ctx, runtime.DurableInlineStepOptions{
		Execution: execution,
		Name:      s.name,
	}, input)
	return stepResult(execution, durable).Value(ctx)
}

// The steps the native core schedules itself, which no call here makes.
func init() {
	runtime.RegisterStep(namedStepFunction(protocol.ReadFinishedRunsStep, readFinishedRuns))
	runtime.RegisterStep(worlds.NewStepFunction(protocol.ReadReturnValueStep, 3, readReturnValue))
}

// StepOptions holds the options a step is registered with.
type StepOptions struct {
	// MaxRetries is the number of times a failed step is retried before it
	// fails. Omitting StepOptions allows 3 retries, while the zero value
	// allows none. A FatalError is never retried.
	MaxRetries int
}

// stepFunction returns the StepFunction that executes the step fn, named by
// fn's function name, with the retries the last of options sets.
func stepFunction[In, Out any](fn func(context.Context, In) (Out, error), options ...StepOptions) worlds.StepFunction {
	return namedStepFunction(worlds.StepName(fn), fn, options...)
}

// namedStepFunction is stepFunction with the step's name, for a built-in
// step.
func namedStepFunction[In, Out any](name string, fn func(context.Context, In) (Out, error), options ...StepOptions) worlds.StepFunction {
	option := stepOptions(options)
	return worlds.NewStepFunction(name, option.MaxRetries, func(ctx context.Context, input []byte) ([]byte, error) {
		var args runtime.StepArgs[In]
		// The values the core hands over from the run's state keep their
		// identities in the step's output.
		identities := devalue.NewIdentities()
		// Readers and writers in the input open in this step.
		if err := devalue.UnmarshalContext(devalue.WithIdentities(ctx, identities), input, &args); err != nil {
			return nil, worlds.FatalError{Cause: fmt.Errorf("workflow: decode step input: %w", err)}
		}
		output, err := fn(ctx, args.Args[0])
		if err != nil {
			return nil, err
		}
		// Readers of other runs' streams, and readers made of sources, name
		// new streams of the step's run.
		execution, ok := stepExecutionFromContext(ctx)
		if !ok {
			return nil, ErrNoWorkflow
		}
		streams := &payloadStreams{runID: execution.Run().RunID}
		encoded, err := devalue.MarshalContext(devalue.WithIdentities(devalue.WithFrozenMarks(withPayloadStreams(ctx, streams)), identities), output)
		if err != nil {
			streams.notPiped()
			// A *SerializationError is fatal itself, and is recorded under
			// its own name, as the SDK records it.
			return nil, &worlds.SerializationError{Message: "Failed to serialize step return value", Cause: err}
		}
		if err := spawnStepStreams(ctx, execution, streams); err != nil {
			return nil, err
		}
		return encoded, nil
	})
}

// spawnStepStreams pipes the streams a step's return value claimed into the
// step's run in the background, values sealed to the run's public key, as
// the Workflow SDK's step pipes a ReadableStream it returns into a new
// stream of its run without waiting for it. Each attempt names new streams,
// so a retried step leaves an earlier attempt's copies unread.
func spawnStepStreams(ctx context.Context, execution *runtime.Execution, streams *payloadStreams) error {
	if len(streams.claimed) == 0 {
		return nil
	}
	keys, err := execution.Keys()
	if err != nil {
		streams.notPiped()
		return err
	}
	var publicKey []byte
	if keys != nil {
		publicKey = keys.PublicKey
	}
	streams.spawn(ctx, NewClient(execution.World()), execution.Run().RunID, publicKey)
	return nil
}

func stepOptions(values []StepOptions) StepOptions {
	if len(values) == 0 {
		return StepOptions{MaxRetries: 3}
	}
	return values[len(values)-1]
}

// Step calls the step fn with input from a workflow and returns its result,
// suspending the run until the step has settled. Step is Background followed by
// Value. It returns ErrNoWorkflow when ctx does not belong to a run.
//
// When the step fails, Step returns the step's error as an *Error, which
// errors.Is and errors.As match against the error the step returned.
func Step[In, Out any](ctx context.Context, fn func(context.Context, In) (Out, error), input In) (Out, error) {
	return Background(ctx, fn, input).Value(ctx)
}

// Background starts the step fn with input from a workflow and returns a
// promise for its result without waiting for it. Outside workflow context, the
// promise fails with ErrNoWorkflow.
//
// The step is identified by fn's function name and the ID it draws from the
// run's seed, so the workflow must declare its steps in the same order on every
// replay. fn must be registered with RegisterStep in the Registry of the Worlds
// that execute the run, which also sets how often it is retried on error. fn is
// executed at least once and should be idempotent.
func Background[In, Out any](ctx context.Context, fn func(context.Context, In) (Out, error), input In) *Result[Out] {
	execution, ok := workflowExecutionFromContext(ctx)
	if !ok {
		return &Result[Out]{err: noWorkflow("Background", inWorkflowCode)}
	}
	durable := runtime.DurableStep[In, Out](ctx, runtime.DurableStepOptions{
		Execution: execution,
		Name:      worlds.StepName(fn),
	}, input)
	return stepResult(execution, durable)
}

// stepResult returns the Result of the step durable declared.
func stepResult[Out any](execution *runtime.Execution, durable runtime.DurableStepResult[Out]) *Result[Out] {
	return &Result[Out]{
		err:     durable.Err,
		id:      string(durable.StepID),
		settled: func() bool { return execution.Settled(string(durable.StepID)) },
		outcome: func() (Out, error) {
			return runtime.StepOutcome[Out](execution, durable.StepID)
		},
	}
}

// Sleep suspends the run for duration. Use it instead of time.Sleep in a
// workflow. It is Timer followed by Value.
func Sleep(ctx context.Context, duration time.Duration) error {
	_, err := Timer(ctx, duration).Value(ctx)
	return err
}

// Timer returns a timer, which is a promise that settles after duration.
// Outside workflow context, the promise fails with ErrNoWorkflow.
func Timer(ctx context.Context, duration time.Duration) *Result[struct{}] {
	execution, ok := workflowExecutionFromContext(ctx)
	if !ok {
		return &Result[struct{}]{err: noWorkflow("Timer", inWorkflowCode)}
	}
	wait := runtime.DurableWait(runtime.DurableWaitOptions{
		Execution: execution,
		DueAt:     execution.Now().Add(duration),
	})
	return &Result[struct{}]{
		err:     wait.Err,
		id:      string(wait.WaitID),
		settled: func() bool { return execution.Settled(string(wait.WaitID)) || ctx.Err() != nil },
		outcome: func() (struct{}, error) {
			if !execution.Settled(string(wait.WaitID)) && ctx.Err() != nil {
				return struct{}{}, FatalError(context.Canceled)
			}
			return struct{}{}, nil
		},
	}
}

// Now returns the current time. In workflow context it returns the replay
// clock, which starts at the run's creation time and moves forward to the
// creation time of each result as it is delivered to the workflow, so every
// replay reads the same time at the same point. A workflow reads time only
// through Now. Elsewhere, including step context, it returns time.Now().
func Now(ctx context.Context) time.Time {
	if execution, ok := workflowExecutionFromContext(ctx); ok {
		return execution.Now()
	}
	return time.Now()
}

// RandReader returns a reader of random bytes for workflow code. The bytes
// are drawn from the run's seed, so every replay reads the same bytes in the
// same order. A workflow reads randomness only through RandReader. Outside
// workflow context, including step context, its Read returns ErrNoWorkflow.
func RandReader(ctx context.Context) io.Reader {
	execution, ok := workflowExecutionFromContext(ctx)
	if !ok {
		return errorReader{noWorkflow("RandReader", inWorkflowCode)}
	}
	return execution.RandReader()
}

// errorReader is a reader whose Read returns err.
type errorReader struct{ err error }

func (r errorReader) Read([]byte) (int, error) { return 0, r.err }

// Map starts one background step per input, returning results in input order.
func Map[In, Out any](ctx context.Context, step func(context.Context, In) (Out, error), inputs []In) []*Result[Out] {
	results := make([]*Result[Out], len(inputs))
	for index, input := range inputs {
		results[index] = Background(ctx, step, input)
	}
	return results
}

// MapResults converts results to promise inputs, preserving their order.
func MapResults[T any](results []*Result[T]) []Promise {
	inputs := make([]Promise, len(results))
	for i, result := range results {
		inputs[i] = result
	}
	return inputs
}

// All starts every step and collects successful values in input order.
// If any step fails, it cancels the others and returns that failure.
func All[In, Out any](ctx context.Context, step func(context.Context, In) (Out, error), inputs []In) ([]Out, error) {
	if len(inputs) == 0 {
		return []Out{}, nil
	}
	cancelCtx, cancel, err := WithCancel(ctx)
	if err != nil {
		return nil, err
	}
	results := Map(cancelCtx, step, inputs)
	pending := MapResults(results)
	values := make([]Out, len(results))
	for len(pending) != 0 {
		winner, err := Select(ctx, pending...)
		if err != nil {
			return nil, errors.Join(err, cancel())
		}
		result := winner.(*Result[Out])
		value, err := result.Value(ctx)
		if err != nil {
			return nil, errors.Join(err, cancel())
		}
		values[slices.Index(results, result)] = value
		i := slices.Index(pending, winner)
		pending = slices.Delete(pending, i, i+1)
	}
	return values, nil
}

// Join waits for every input to settle, ignoring operation failures.
func Join(ctx context.Context, results ...Promise) error {
	for _, result := range results {
		winner, err := Select(ctx, result)
		if err != nil && winner == nil {
			return err
		}
	}
	return nil
}

// JoinOk waits for every input to succeed and returns the first recorded failure.
// It does not cancel the remaining inputs when one fails.
func JoinOk(ctx context.Context, results ...Promise) error {
	pending := append([]Promise(nil), results...)
	for len(pending) != 0 {
		winner, err := Select(ctx, pending...)
		if err != nil {
			return err
		}
		i := slices.Index(pending, winner)
		pending = slices.Delete(pending, i, i+1)
	}
	return nil
}

// Select waits for the first recorded settlement and returns the original input.
func Select(ctx context.Context, results ...Promise) (Promise, error) {
	return selectPromise(ctx, false, results...)
}

// SelectOk skips failed inputs until one succeeds or every input fails.
func SelectOk(ctx context.Context, results ...Promise) (Promise, error) {
	return selectPromise(ctx, true, results...)
}

func selectPromise(ctx context.Context, successful bool, results ...Promise) (Promise, error) {
	execution, ok := workflowExecutionFromContext(ctx)
	if !ok {
		return nil, ErrNoWorkflow
	}
	for {
		var winner Promise
		var winnerErr, firstErr error
		var earliest int
		pending := false
		for _, result := range results {
			if result == nil {
				return nil, ErrNilResult
			}
			settled, settledErr, err := result.done(ctx)
			if err != nil {
				return nil, err
			}
			if !settled {
				pending = true
				continue
			}
			if successful && settledErr != nil {
				if firstErr == nil {
					firstErr = settledErr
				}
				continue
			}
			var slot int
			if id, ok := result.settlementID(); ok {
				slot, _ = execution.SettledOrder(id)
			}
			if winner == nil || slot < earliest {
				winner, winnerErr, earliest = result, settledErr, slot
			}
		}
		if winner != nil {
			return winner, winnerErr
		}
		if !pending {
			return nil, firstErr
		}
		execution.Wait()
	}
}
