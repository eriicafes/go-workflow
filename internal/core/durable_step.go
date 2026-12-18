package core

import (
	"context"
	"fmt"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

type (
	// DurableStepOptions holds the arguments to DurableStep. A step's retries
	// come from its registration (worlds.NewStepRunner).
	DurableStepOptions struct {
		Execution *Execution
		Name      string
	}

	// DurableInlineStepOptions holds the arguments to DurableInlineStep.
	DurableInlineStepOptions = DurableStepOptions

	// DurableStepResult is a declared step: its ID, whose result StepOutcome
	// reads once its job is applied, or the Err declaring it failed with.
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
// whatever its limits, for go-workflow's own steps whose code needs values
// of the context they are called with, which a step delivery lacks.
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
	args := StepArgs[In]{Args: [1]In{input}}
	if refs := CancellationReferences(ctx); len(refs) > 0 {
		args.ClosureVars = &stepClosure{Cancellations: refs}
	}
	schedule := &protocol.CommandScheduleStep{Name: options.Name, Inline: inline}
	encoded, err := execution.EncodePayload(args)
	if err != nil {
		// The core records the step as failed with the error, as the SDK
		// does, and the workflow takes it as the step's result.
		schedule.Input = protocol.EncodedValue{}
		schedule.InputError = EncodeError(&worlds.SerializationError{Message: "Failed to serialize step arguments", Cause: err})
	} else {
		schedule.Input = encoded
	}
	reply := execution.command(protocol.Command{ScheduleStep: schedule})
	if reply.Rejected != nil {
		return DurableStepResult[Out]{Err: worlds.FatalError{Cause: fmt.Errorf("%s", reply.Rejected.Message)}}
	}
	if reply.StepScheduled == nil {
		panic(execution.exit(deliveryError{cause: fmt.Errorf("workflow: the core did not schedule step %q", options.Name)}))
	}
	execution.session.scheduled(reply.StepScheduled.StepID, ctx)
	return DurableStepResult[Out]{StepID: worlds.StepID(reply.StepScheduled.StepID)}
}

// StepOutcome returns the result of a settled step: its output, or its error
// as an *worlds.Error.
func StepOutcome[Out any](execution *Execution, stepID worlds.StepID) (Out, error) {
	var data Out
	result, ok := execution.results[string(stepID)]
	if !ok {
		return data, fmt.Errorf("workflow: step %s has not settled", stepID)
	}
	if result.Err != nil {
		return data, DecodeError(*result.Err)
	}
	if result.Ok != nil {
		if err := execution.DecodePayload(*result.Ok, &data); err != nil {
			return data, fmt.Errorf("workflow: decode step output: %w", err)
		}
	}
	return data, nil
}

// DecodeError decodes an error the native core hands back as devalue text.
// Text that cannot be read becomes an Error saying so.
func DecodeError(text []byte) *worlds.Error {
	var err error
	if decodeErr := (&Execution{}).DecodePayload(text, &err); decodeErr != nil {
		return &worlds.Error{Message: decodeErr.Error()}
	}
	if recorded, ok := err.(*worlds.Error); ok {
		return recorded
	}
	return worlds.NewError(err)
}
