package devalue

import "context"

// FrozenTag is the devalue type a frozen value is wrapped in for the
// native core: ["Frozen", value].
const FrozenTag = "Frozen"

type marksFrozenKey struct{}

// WithFrozenMarks returns ctx for encoding a step's arguments or result:
// the frozen values encoded with it are wrapped in FrozenTag, so the native
// core stores them as state references.
func WithFrozenMarks(ctx context.Context) context.Context {
	return context.WithValue(ctx, marksFrozenKey{}, true)
}

// MarksFrozen reports whether values encoded with ctx wrap frozen values
// in FrozenTag.
func MarksFrozen(ctx context.Context) bool {
	marks, _ := ctx.Value(marksFrozenKey{}).(bool)
	return marks
}
