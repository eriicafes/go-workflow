package runtime

import (
	"context"
	"errors"
	"fmt"

	"github.com/eriicafes/go-workflow/internal/devalue"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

type (
	// DurableStepOptions holds the arguments to DurableStep.
	DurableStepOptions struct {
		Execution *Execution
		Name      string
	}

	// DurableInlineStepOptions holds the arguments to DurableInlineStep.
	DurableInlineStepOptions = DurableStepOptions

	// DurableStepResult is the step DurableStep declared, or the error
	// declaring it failed with.
	DurableStepResult[T any] struct {
		StepID worlds.StepID
		Err    error
	}
)

// StepArgs is a step's input as it is recorded: its argument list, and in
// closureVars the cancellation contexts it was declared in.
type StepArgs[In any] struct {
	Args        [1]In        `json:"args"`
	ClosureVars *stepClosure `json:"closureVars,omitempty"`
}

// stepClosure is what a step's input carries besides its arguments.
type stepClosure struct {
	Cancellations []cancellationReference `json:"cancellations,omitempty"`
}

// DurableStep declares the next step, which the native core runs inline
// within its limits or as a step delivery.
func DurableStep[In, Out any](ctx context.Context, options DurableStepOptions, input In) DurableStepResult[Out] {
	inline := protocol.InlinePolicyAuto
	if ctx.Value(inlineStepsKey{}) != nil {
		inline = protocol.InlinePolicyAlways
	}
	return scheduleStep[Out](ctx, options, input, inline)
}

type inlineStepsKey struct{}

// WithInlineSteps returns a copy of ctx whose steps DurableStep runs inline
// whatever its limits. It is for steps that need values of the calling
// context, which a step delivery lacks.
func WithInlineSteps(ctx context.Context) context.Context {
	return context.WithValue(ctx, inlineStepsKey{}, true)
}

// DurableInlineStep declares the next step, which the native core runs
// inline whatever its limits.
func DurableInlineStep[In, Out any](ctx context.Context, options DurableInlineStepOptions, input In) DurableStepResult[Out] {
	return scheduleStep[Out](ctx, options, input, protocol.InlinePolicyAlways)
}

func scheduleStep[Out, In any](ctx context.Context, options DurableStepOptions, input In, inline protocol.InlinePolicy) DurableStepResult[Out] {
	execution := options.Execution
	if err := execution.LeaseLost(); err != nil {
		return DurableStepResult[Out]{Err: err}
	}
	schedule := &protocol.CommandStep{StepName: options.Name, Inline: inline, Input: protocol.EncodedValue{}}
	// A replay passes a recorded step without encoding its input, as the SDK
	// encodes only the steps it creates. The SDK runs an argument's own
	// serializer on every replay, so an input with one is always encoded.
	schedule.ReplayOnly = !execution.unrecorded && !devalue.RunsMarshaler(input)
	if !schedule.ReplayOnly {
		encodeStepInput(ctx, execution, input, schedule)
	}
	reply := execution.command(protocol.Command{Step: schedule})
	if reply.StepUnrecorded != nil {
		execution.unrecorded = true
		schedule.ReplayOnly = false
		encodeStepInput(ctx, execution, input, schedule)
		reply = execution.command(protocol.Command{Step: schedule})
	}
	if reply.Rejected != nil {
		return DurableStepResult[Out]{Err: worlds.FatalError{Cause: fmt.Errorf("%s", reply.Rejected.Message)}}
	}
	if reply.StepScheduled == nil {
		panic(execution.exit(deliveryError{cause: fmt.Errorf("%w: native core did not schedule step %q", worlds.ErrInternal, options.Name)}))
	}
	execution.session.scheduled(reply.StepScheduled.CorrelationID, ctx)
	return DurableStepResult[Out]{StepID: worlds.StepID(reply.StepScheduled.CorrelationID)}
}

// encodeStepInput sets the input of schedule to input, or its error when
// input fails to encode: the core records the step as failed with the error,
// as the SDK does, and the workflow takes it as the step's result.
func encodeStepInput[In any](ctx context.Context, execution *Execution, input In, schedule *protocol.CommandStep) {
	args := StepArgs[In]{Args: [1]In{input}}
	if refs := CancellationReferences(ctx); len(refs) > 0 {
		args.ClosureVars = &stepClosure{Cancellations: refs}
	}
	encoded, err := execution.EncodeStepArgs(args)
	if err != nil {
		schedule.InputError = protocol.DevalueValue(EncodeError(&worlds.SerializationError{Message: "Failed to serialize step arguments", Cause: err}))
		return
	}
	schedule.Input = encoded
}

// AwaitChildRun awaits the value of run runID, as the Workflow SDK's
// run.returnValue does, and returns the await, which settles once the
// value or the run's error arrives; ChildRunOutcome reads it. child says
// the run awaiting started runID: it is awaited on the run's child-run
// completion hook, which the native core keeps, so the wait holds no
// worker, and awaiting it again is the same await.
func AwaitChildRun(execution *Execution, runID worlds.RunID, child bool) (string, error) {
	reply := execution.command(protocol.Command{AwaitChildRun: &protocol.CommandAwaitChildRun{RunID: protocol.RunID(runID), Child: child}})
	if reply.Rejected != nil {
		return "", worlds.FatalError{Cause: fmt.Errorf("%s", reply.Rejected.Message)}
	}
	if reply.ChildRunAwaited == nil {
		panic(execution.exit(deliveryError{cause: fmt.Errorf("%w: native core did not await run %s", worlds.ErrInternal, runID)}))
	}
	return reply.ChildRunAwaited.AwaitID, nil
}

// ChildRunOutcome returns the outcome of a settled await of AwaitChildRun:
// the run's value as devalue text, or the error reading it failed with. The
// log records a run's *worlds.RunFailedError, *worlds.RunCancelledError or
// *worlds.RunExpiredError as a plain Error, which isn't fatal, so it is
// returned as its own type again.
func ChildRunOutcome(execution *Execution, awaitID string) ([]byte, error) {
	result, ok := execution.results[awaitID]
	if !ok {
		return nil, fmt.Errorf("%w: await %s has not settled", worlds.ErrInternal, awaitID)
	}
	if result.failed {
		var err error
		if decodeErr := execution.DecodePayload(result.err, &err); decodeErr != nil {
			return nil, &worlds.Error{Message: decodeErr.Error()}
		}
		if failed, ok := errors.AsType[*worlds.RunFailedError](err); ok {
			return nil, failed
		}
		if cancelled, ok := errors.AsType[*worlds.RunCancelledError](err); ok {
			return nil, cancelled
		}
		if expired, ok := errors.AsType[*worlds.RunExpiredError](err); ok {
			return nil, expired
		}
		return nil, err
	}
	text, ok := result.output.Devalue()
	if !ok {
		return nil, fmt.Errorf("%w: malformed native core value", worlds.ErrInternal)
	}
	return text, nil
}

// StepOutcome returns the result of a settled step: its output, or its error
// as an *worlds.Error.
func StepOutcome[Out any](execution *Execution, stepID worlds.StepID) (Out, error) {
	var data Out
	result, ok := execution.results[string(stepID)]
	if !ok {
		return data, fmt.Errorf("%w: step %s has not settled", worlds.ErrInternal, stepID)
	}
	if result.failed {
		return data, decodeError(result.err)
	}
	if err := execution.DecodePayload(result.output, &data); err != nil {
		return data, fmt.Errorf("workflow: decode step output: %w", err)
	}
	return data, nil
}

// decodeError decodes an error the native core hands back. A value that
// cannot be read becomes an Error saying so.
func decodeError(value protocol.EncodedValue) *worlds.Error {
	var err error
	if decodeErr := (&Execution{}).DecodePayload(value, &err); decodeErr != nil {
		return &worlds.Error{Message: decodeErr.Error()}
	}
	if recorded, ok := err.(*worlds.Error); ok {
		return recorded
	}
	return worlds.NewError(err)
}
