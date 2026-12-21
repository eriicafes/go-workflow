package core

import (
	"context"
	"log/slog"
	"math"
	"os"
	"strconv"
	"sync"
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
// sets, the replay timeout and event ceiling the environment sets, and the
// native core's defaults for the rest. A flow also stops starting steps
// inline halfway to ctx's deadline, so the steps it started can finish
// before it.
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
	return &protocol.Limits{
		MaxInlineSteps:         &steps,
		MaxInlineStepsDuration: &duration,
		ReplayTimeout:          replayTimeout(),
		MaxEvents:              maxEventsOverride(),
	}
}

// replayTimeout returns the replay budget WORKFLOW_REPLAY_TIMEOUT_MS sets, as
// the Workflow SDK reads it, or nil for the native core's default of 240
// seconds. The core clamps it to 30 through 780 seconds.
func replayTimeout() *protocol.Millis {
	raw := os.Getenv("WORKFLOW_REPLAY_TIMEOUT_MS")
	if raw == "" {
		return nil
	}
	ms, err := strconv.ParseFloat(raw, 64)
	if err != nil || ms <= 0 || ms > math.MaxInt64 {
		warnEnvOnce(raw, "workflow: ignoring WORKFLOW_REPLAY_TIMEOUT_MS: not a positive finite number; using default")
		return nil
	}
	timeout := protocol.Millis(ms)
	return &timeout
}

// maxEventsOverride returns the event ceiling WORKFLOW_MAX_EVENTS_OVERRIDE
// sets, as the Workflow SDK reads it, or nil when it sets none. It only
// lowers the ceiling the World reports for a run, and applies alone when the
// World reports none.
func maxEventsOverride() *uint32 {
	raw := os.Getenv("WORKFLOW_MAX_EVENTS_OVERRIDE")
	if raw == "" {
		return nil
	}
	n, err := strconv.ParseUint(raw, 10, 32)
	if err != nil || n == 0 {
		warnEnvOnce(raw, "workflow: ignoring WORKFLOW_MAX_EVENTS_OVERRIDE: not a positive integer; using the World's limit")
		return nil
	}
	limit := uint32(n)
	return &limit
}

// warnedEnv holds the environment values warnEnvOnce has warned about.
var warnedEnv sync.Map

// warnEnvOnce logs message once per process for each ignored value raw.
func warnEnvOnce(raw, message string) {
	if _, warned := warnedEnv.LoadOrStore(message+"\x00"+raw, true); !warned {
		slog.Warn(message, "value", raw)
	}
}
