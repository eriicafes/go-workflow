package core

import (
	"context"
	"time"

	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

const (
	// DefaultMaxInlineSteps is how many new steps a flow runs inline at once,
	// unless WithMaxInlineSteps sets another limit.
	DefaultMaxInlineSteps = 3
	// maxInlineStepsLimit caps WithMaxInlineSteps.
	maxInlineStepsLimit = 16
	// DefaultMaxInlineStepsDuration is how long a flow delivery starts new
	// steps inline, unless WithMaxInlineStepsDuration sets another duration.
	DefaultMaxInlineStepsDuration = 2 * time.Minute
)

type maxInlineStepsKey struct{}
type maxInlineStepsDurationKey struct{}

// WithMaxInlineSteps returns a copy of ctx that sets how many new steps a
// flow delivery executed with it runs inline at once. Zero runs none inline,
// and other values are clamped to 1 through 16.
func WithMaxInlineSteps(ctx context.Context, n int) context.Context {
	if n != 0 {
		n = min(max(n, 1), maxInlineStepsLimit)
	}
	return context.WithValue(ctx, maxInlineStepsKey{}, n)
}

// WithMaxInlineStepsDuration returns a copy of ctx that sets how long after
// it starts a flow delivery executed with it may start new steps inline. Zero
// or less starts none inline.
func WithMaxInlineStepsDuration(ctx context.Context, d time.Duration) context.Context {
	return context.WithValue(ctx, maxInlineStepsDurationKey{}, max(d, 0))
}

// limits returns the delivery's execution limits: the inline step limits ctx
// sets, and the native core's defaults for the rest. A flow also stops
// starting steps inline halfway to ctx's deadline, so the steps it started
// can finish before it.
func limits(ctx context.Context) *protocol.Limits {
	n := DefaultMaxInlineSteps
	if value, ok := ctx.Value(maxInlineStepsKey{}).(int); ok {
		n = value
	}
	d := DefaultMaxInlineStepsDuration
	if value, ok := ctx.Value(maxInlineStepsDurationKey{}).(time.Duration); ok {
		d = value
	}
	if deadline, ok := ctx.Deadline(); ok {
		d = min(d, max(time.Until(deadline)/2, 0))
	}
	steps := uint32(n)
	duration := protocol.Millis(d.Milliseconds())
	return &protocol.Limits{MaxInlineSteps: &steps, MaxInlineStepsDuration: &duration}
}

// inlinePolicy returns how a step declared with ctx may run: never inline
// when ctx sets a limit of zero, and within the delivery's limits otherwise.
func inlinePolicy(ctx context.Context) protocol.InlinePolicy {
	if n, ok := ctx.Value(maxInlineStepsKey{}).(int); ok && n == 0 {
		return protocol.InlinePolicyNever
	}
	return protocol.InlinePolicyAuto
}
