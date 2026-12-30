package workflow

import (
	"context"
	"errors"
	"slices"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
)

// SetAttributesOptions holds the options for SetAttributes.
type SetAttributesOptions struct {
	// AllowReservedAttributes permits keys that start with "$", which are
	// reserved for framework and library code.
	AllowReservedAttributes bool
}

// SetAttributes changes the run's plain-text attributes as one attr_set
// event. A nil value deletes its key. Changes are recorded in key order, an
// empty map records nothing, and a nil map returns a FatalError. Changes
// outside the Workflow SDK's limits return a FatalError with the SDK's
// message. The last options apply.
//
// In workflow context the write draws its ID from the run's seed, so the
// workflow must reach its writes in the same order on every replay, and it
// returns once the write is recorded. In step context it records the write
// for the step's attempt at once. Elsewhere it returns ErrNoWorkflow.
func SetAttributes(ctx context.Context, attributes map[string]*string, options ...SetAttributesOptions) error {
	var option SetAttributesOptions
	if len(options) != 0 {
		option = options[len(options)-1]
	}
	execution, inWorkflow := workflowExecutionFromContext(ctx)
	stepExecution, inStep := stepExecutionFromContext(ctx)
	if !inWorkflow && !inStep {
		return noWorkflow("SetAttributes", inRun)
	}
	if attributes == nil {
		return FatalError(errors.New("workflow: SetAttributes requires a mapping, got nil"))
	}
	keys := make([]string, 0, len(attributes))
	for key := range attributes {
		keys = append(keys, key)
	}
	if len(keys) == 0 {
		return nil
	}
	slices.Sort(keys)
	changes := make([]worlds.AttributeChange, len(keys))
	for index, key := range keys {
		changes[index] = worlds.AttributeChange{Key: key, Value: attributes[key]}
	}
	// The run's attributes are not known here, so only the attributes set
	// count towards the limit: a removal adds none.
	if err := worlds.CheckAttributeChanges(nil, changes, option.AllowReservedAttributes); err != nil {
		return FatalError(err)
	}
	if inStep {
		return runtime.DurableSetAttributes(stepExecution, true, changes, option.AllowReservedAttributes)
	}
	return runtime.DurableSetAttributes(execution, false, changes, option.AllowReservedAttributes)
}
