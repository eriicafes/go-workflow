package workflow

import (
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
// A frozen value has an identity, as a JavaScript object has: copies of a
// Frozen are the same frozen value, and Freeze makes a new one, however
// equal. The frozen value a step returned, passed on to the next step, is
// stored as a reference to the version it was read as, as the Workflow SDK
// knows the object a workflow got back from a step; a value frozen anew is
// a new value, compared with the versions it may be made from by value.
// The pointers, maps and slices a frozen value holds have identities too:
// those of a value read from a step keep theirs when a new version holds
// them, as immer's versions share the parts they didn't change, so keep the
// parts state carries from version to version as pointers, maps or slices,
// changing a copy of what changes. Value structs, arrays and strings have
// no identity of their own and are compared by value.
//
// Within one payload, a frozen value, pointer, map or slice is encoded once
// wherever it recurs, and decoded as one Go value wherever the Go type is a
// pointer, map or slice.
//
// Only step arguments and step results are stored as state; anywhere else,
// such as a workflow's input or a hook's payload, a frozen value is
// encoded as the value itself. Decoding a frozen value decodes the value
// itself, so a step can take as Frozen[T] a value encoded as T.
type Frozen[T any] struct {
	value T
	id    *devalue.FrozenID
}

// Freeze freezes value: a new frozen value. Freeze doesn't copy it: value
// must not be changed after, as the Workflow SDK's frozen values can't be.
func Freeze[T any](value T) Frozen[T] {
	return Frozen[T]{value: value, id: &devalue.FrozenID{}}
}

// Value returns the frozen value. Change a copy to make the next version.
func (f Frozen[T]) Value() T {
	return f.value
}

// MarshalPayload encodes the value with its identity, marked frozen in a
// step's arguments and result.
func (f Frozen[T]) MarshalPayload() (any, error) {
	return devalue.FrozenValue{ID: f.id, Value: f.value}, nil
}

// UnmarshalPayload decodes the value, a new frozen value.
func (f *Frozen[T]) UnmarshalPayload(decode func(any) error) error {
	f.id = &devalue.FrozenID{}
	return decode(&f.value)
}

// UnmarshalFrozen decodes a value the native core handed over with token,
// the identity it has in the run's state.
func (f *Frozen[T]) UnmarshalFrozen(token string, decode func(any) error) error {
	f.id = &devalue.FrozenID{Token: token}
	return decode(&f.value)
}

// MarshalJSON encodes the value as JSON.
func (f Frozen[T]) MarshalJSON() ([]byte, error) {
	return json.Marshal(f.value)
}

// UnmarshalJSON decodes the value from JSON, a new frozen value.
func (f *Frozen[T]) UnmarshalJSON(data []byte) error {
	f.id = &devalue.FrozenID{}
	return json.Unmarshal(data, &f.value)
}
