package workflow

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/eriicafes/go-workflow/internal/devalue"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/core"
)

// StepOptions holds the options a step is registered with.
type StepOptions struct {
	// MaxRetries is the number of times a failed step is retried before it
	// fails. Omitting StepOptions allows 3 retries, while the zero value
	// allows none. A FatalError is never retried.
	MaxRetries int
}

// UseStep registers fn as a step, so a World can run it: every step a
// workflow calls is registered with the runners of the Worlds that execute
// it, as workflows are with Use. The step is named by fn's function name, and
// options set its retries, where the last option applies and the default
// allows 3 retries.
func UseStep[In, Out any](fn func(context.Context, In) (Out, error), options ...StepOptions) worlds.Runner {
	option := stepOptions(options)
	return worlds.NewStepRunner(worlds.StepName(fn), option.MaxRetries, func(ctx context.Context, input []byte) ([]byte, error) {
		var args core.StepArgs[In]
		if err := devalue.Unmarshal(input, &args); err != nil {
			return nil, worlds.FatalError{Cause: fmt.Errorf("workflow: decode step input: %w", err)}
		}
		output, err := fn(ctx, args.Args[0])
		if err != nil {
			return nil, err
		}
		encoded, err := devalue.Marshal(output)
		if err != nil {
			return nil, worlds.FatalError{Cause: &worlds.SerializationError{Message: "Failed to serialize step return value", Cause: err}}
		}
		return encoded, nil
	})
}

// UseRollback registers fn as a compensation step, which Rollback calls.
func UseRollback[In any](fn func(context.Context, In) error, options ...StepOptions) worlds.Runner {
	runner := UseStep(func(ctx context.Context, input In) (struct{}, error) { return struct{}{}, fn(ctx, input) }, options...)
	return worlds.NewStepRunner(worlds.StepName(fn), runner.MaxRetries(), runner.Run)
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
// run's seed, so the runner must declare its steps in the same order on every
// replay.
// It is retried on error according to options, where the last option applies
// and the default allows 3 retries. fn is executed at least once and should be
// idempotent.
func Background[In, Out any](ctx context.Context, fn func(context.Context, In) (Out, error), input In) *Result[Out] {
	execution, ok := workflowExecutionFromContext(ctx)
	if !ok {
		return &Result[Out]{err: ErrNoWorkflow}
	}
	durable := core.DurableStep[In, Out](ctx, core.DurableStepOptions{
		Execution: execution,
		Name:      worlds.StepName(fn),
	}, input)
	return stepResult(execution, durable)
}

// stepResult returns the Result of the step durable declared, which settles
// when the walk reaches its result.
func stepResult[Out any](execution *core.Execution, durable core.DurableStepResult[Out]) *Result[Out] {
	return &Result[Out]{
		err:     durable.Err,
		id:      string(durable.StepID),
		settled: func() bool { return execution.Settled(string(durable.StepID)) },
		outcome: func() (Out, error) {
			return core.StepOutcome[Out](execution, durable.StepID)
		},
	}
}

// InlineStep calls the step fn with input as an inline step and waits for it.
// It is InlineBackground followed by Value. It behaves like Step, except that
// the flow always runs its first attempt itself, whatever SetMaxInlineSteps
// allows. A retry runs as a step delivery.
// It returns the step's final error as an *Error, and ErrNoWorkflow when ctx
// does not belong to a run.
//
// Use InlineStep for short work that rarely fails, such as generating an ID or
// reading another run, and Step for anything else. fn is executed at least
// once, so it should be idempotent or free of side effects.
func InlineStep[In, Out any](ctx context.Context, fn func(context.Context, In) (Out, error), input In) (Out, error) {
	return InlineBackground(ctx, fn, input).Value(ctx)
}

// InlineBackground starts the step fn with input as an inline step and returns
// a promise for its result without waiting for it, like Background. When the
// runner waits, the flow runs it, at the same time as the other steps it runs
// inline, and the runner continues as each one finishes. It always runs inline,
// whatever SetMaxInlineSteps allows, and a retry runs as a step delivery once
// it is due. Outside workflow context, the promise fails with ErrNoWorkflow.
func InlineBackground[In, Out any](ctx context.Context, fn func(context.Context, In) (Out, error), input In) *Result[Out] {
	execution, ok := workflowExecutionFromContext(ctx)
	if !ok {
		return &Result[Out]{err: ErrNoWorkflow}
	}
	durable := core.DurableInlineStep[In, Out](ctx, core.DurableInlineStepOptions{
		Execution: execution,
		Name:      worlds.StepName(fn),
	}, input)
	return stepResult(execution, durable)
}

// SetMaxInlineSteps returns a copy of ctx that sets how many new steps a flow
// runs inline at once, instead of queueing a step delivery for each. The
// default is 3. Zero runs none inline, and other values are clamped to 1
// through 16. Steps beyond the limit are queued as usual.
//
// Set it on the ctx a World's handler executes deliveries with to set the
// limit for that worker, or in a runner for the steps it declares with the
// returned ctx.
func SetMaxInlineSteps(ctx context.Context, n int) context.Context {
	return core.WithMaxInlineSteps(ctx, n)
}

// SetMaxInlineStepsDuration returns a copy of ctx that sets how long after a
// flow delivery starts it may start new steps inline. The default is 2 minutes,
// and zero starts none inline. After it, new steps are queued, so a
// long-running flow hands them to other deliveries.
//
// A flow also stops starting steps inline halfway to the deadline of the ctx
// it executes with, so the steps it started can finish before it.
//
// Set it like SetMaxInlineSteps: on the ctx a World's handler executes
// deliveries with, or in a runner for the steps it declares with the returned
// ctx.
func SetMaxInlineStepsDuration(ctx context.Context, d time.Duration) context.Context {
	return core.WithMaxInlineStepsDuration(ctx, d)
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
		return &Result[struct{}]{err: ErrNoWorkflow}
	}
	wait := core.DurableWait(core.DurableWaitOptions{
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

// Rollback registers fn with input as a durable compensation for workflow failure.
// Defer it after the work it reverses. Compensations run in registration order
// and retry as fn's registration (UseRollback) allows. It panics with ErrNoWorkflow outside workflow context.
func Rollback[In any](ctx context.Context, fn func(context.Context, In) error, input In) {
	execution, ok := workflowExecutionFromContext(ctx)
	if !ok {
		panic(ErrNoWorkflow)
	}
	execution.AddRollback(func(ctx context.Context, execution *core.Execution) error {
		result := core.DurableStep[In, struct{}](ctx, core.DurableStepOptions{
			Execution: execution,
			Name:      worlds.StepName(fn),
		}, input)
		if result.Err != nil {
			return result.Err
		}
		// A compensation that fails is recorded and does not stop the others.
		return Join(ctx, stepResult(execution, result))
	})
}

// Now returns the current time. In workflow context it returns the replay
// clock: the run's creation time, moved forward to the creation time of each
// step result, timer, hook registration, hook payload, and cancellation as it
// is delivered to the runner, so every replay reads the same time at the same
// point and nothing is recorded. A runner reads time only through Now, never
// time.Now. Elsewhere, including step context, it returns time.Now().
func Now(ctx context.Context) time.Time {
	if execution, ok := workflowExecutionFromContext(ctx); ok {
		return execution.Now()
	}
	return time.Now()
}

// RandReader returns a reader of random bytes for workflow code. Each byte is
// drawn from the run's seed, which also draws its step, timer, and hook IDs,
// so every replay reads the same bytes in the same order. In workflow
// context, a runner reads randomness only through RandReader, never
// crypto/rand or math/rand. Outside workflow context, including step context,
// where crypto/rand is safe to use, its Read returns ErrNoWorkflow.
func RandReader(ctx context.Context) io.Reader {
	execution, ok := workflowExecutionFromContext(ctx)
	if !ok {
		return errorReader{ErrNoWorkflow}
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
func MapResults[T any](results []*Result[T]) []promise {
	inputs := make([]promise, len(results))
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
func Join(ctx context.Context, results ...promise) error {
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
func JoinOk(ctx context.Context, results ...promise) error {
	pending := append([]promise(nil), results...)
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
func Select(ctx context.Context, results ...promise) (promise, error) {
	return selectPromise(ctx, false, results...)
}

// SelectOk skips failed inputs until one succeeds or every input fails.
func SelectOk(ctx context.Context, results ...promise) (promise, error) {
	return selectPromise(ctx, true, results...)
}

func selectPromise(ctx context.Context, successful bool, results ...promise) (promise, error) {
	execution, ok := workflowExecutionFromContext(ctx)
	if !ok {
		return nil, ErrNoWorkflow
	}
	for {
		var winner promise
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
