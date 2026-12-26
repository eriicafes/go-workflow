package workflow

import (
	"context"
	"encoding/json"

	"github.com/eriicafes/go-workflow/internal/devalue"
)

// Frozen is a value the workflow freezes, as a JavaScript workflow freezes
// one with Object.freeze or immer: the state it passes from step to step.
//
// A frozen step argument or step result is stored as the Workflow SDK
// stores frozen values: as a reference to a version the run's log already
// holds, or as its changes from the version it was made from, so a value
// that grows a little with each step is not stored whole each time. A step
// that takes the state and returns it changed stores only the change:
//
//	var AddItem = workflow.Step(func(ctx context.Context, in AddItemInput) (workflow.Frozen[Cart], error) {
//		cart := in.Cart.Value()
//		cart.Items = append(slices.Clone(cart.Items), in.Item)
//		return workflow.Freeze(cart), nil
//	})
//
// A value that is not frozen is stored whole, as the Workflow SDK stores
// values a workflow didn't freeze. Freeze values that steps pass on and
// change a little; leave small or one-off values as they are, since each
// frozen value is stored with the ids of its version.
//
// Only step arguments and step results are stored as state; anywhere else,
// such as a workflow's input or a hook's payload, a frozen value is
// encoded as the value itself. Decoding a frozen value decodes the value
// itself, so a step can take as Frozen[T] a value encoded as T.
type Frozen[T any] struct {
	value T
}

// Freeze freezes value. Freeze doesn't copy it: value must not be changed
// after, as the Workflow SDK's frozen values can't be.
func Freeze[T any](value T) Frozen[T] {
	return Frozen[T]{value: value}
}

// Value returns the frozen value. Change a copy to make the next version.
func (f Frozen[T]) Value() T {
	return f.value
}

// MarshalPayloadContext encodes the value, marked frozen in a step's
// arguments and result.
func (f Frozen[T]) MarshalPayloadContext(ctx context.Context) (any, error) {
	if devalue.MarksFrozen(ctx) {
		return devalue.Reduced{Type: devalue.FrozenTag, Value: f.value}, nil
	}
	return f.value, nil
}

// UnmarshalPayload decodes the value.
func (f *Frozen[T]) UnmarshalPayload(decode func(any) error) error {
	return decode(&f.value)
}

// MarshalJSON encodes the value as JSON.
func (f Frozen[T]) MarshalJSON() ([]byte, error) {
	return json.Marshal(f.value)
}

// UnmarshalJSON decodes the value from JSON.
func (f *Frozen[T]) UnmarshalJSON(data []byte) error {
	return json.Unmarshal(data, &f.value)
}
