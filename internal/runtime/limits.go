package runtime

import (
	"context"
	"log/slog"
	"math"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// maxInlineStepsLimit caps WORKFLOW_MAX_INLINE_STEPS, as the Workflow SDK's
// MAX_MAX_INLINE_STEPS does.
const maxInlineStepsLimit = 16

// limits returns the delivery's execution limits, as the Workflow SDK sets
// them from the environment. The native core's defaults apply to those left
// unset. Without WORKFLOW_V2_TIMEOUT_MS, the inline window follows ctx's
// deadline as the SDK's follows the runtime deadline.
func limits(ctx context.Context) *protocol.Limits {
	return &protocol.Limits{
		MaxInlineSteps:           maxInlineSteps(),
		MaxInlineStepsDuration:   maxInlineDuration(ctx),
		InlineStepDeadlineMargin: inlineStepDeadlineMargin(),
		ReplayTimeout:            replayTimeout(),
		MaxEvents:                maxEventsOverride(),
		WaitContinuationMaxDelay: envSeconds("WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS", true, 1),
		NearElapsedWaitThreshold: envSeconds("WORKFLOW_NEAR_ELAPSED_WAIT_THRESHOLD_SECONDS", false, 0),
		// How often an orchestrator polls its run's log while it waits
		// without the World's push, 0 for never, and while the push is up.
		OrchestratorPollInterval:     envMillis("WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS"),
		OrchestratorFeedPollInterval: envMillis("WORKFLOW_ORCHESTRATOR_FEED_POLL_INTERVAL_MS"),
		// How many replays a delivery makes after its replay diverged, and
		// how many deliveries may run out of replay budget, before the run
		// fails.
		ReplayDivergenceMaxRetries: envCount("WORKFLOW_REPLAY_DIVERGENCE_MAX_RETRIES"),
		ReplayTimeoutMaxRetries:    envCount("WORKFLOW_REPLAY_TIMEOUT_MAX_RETRIES"),
		// The most deliveries of a message, which the core clamps to 1
		// through 48; how often a delivery that reached another deployment
		// queues its message again; and how far ahead a rate limit slot may
		// be for an orchestrator to wait for it, 0 for never.
		MaxDeliveries:                envCount("WORKFLOW_MAX_QUEUE_DELIVERIES"),
		DeploymentMismatchMaxRetries: envCount("WORKFLOW_DEPLOYMENT_MISMATCH_MAX_RETRIES"),
		RateWait:                     envMillis("WORKFLOW_ORCHESTRATOR_RATE_WAIT_MS"),
		// How many inline step outcomes an orchestrator hands its
		// workflow before they are written; 0 turns running ahead off.
		RunAheadDepth: envCount("WORKFLOW_RUN_AHEAD_DEPTH"),
		// How far ahead an open wait counts as about to fall due, before
		// which an orchestrator runs no further ahead.
		OpenWaitClockSkew: envMillis("WORKFLOW_OPEN_WAIT_CLOCK_SKEW_MS"),
		// Whether runs may make speculative decisions.
		AllowSpeculativeDecisions: SpeculativeDecisionsEnv(),
		// How long an orchestrator's poll of its run's log may take
		// before it is abandoned; 0 reads without a deadline.
		OrchestratorReadTimeout: envMillis("WORKFLOW_ORCHESTRATOR_READ_TIMEOUT_MS"),
		// When the core warns of a step the run keeps repeating and of one
		// that keeps running out of retries; 0 turns a warning off.
		RepeatedStepWarningThreshold:    envThreshold("WORKFLOW_REPEATED_STEP_WARNING_THRESHOLD"),
		RetryExhaustionWarningThreshold: envThreshold("WORKFLOW_RETRY_EXHAUSTION_WARNING_THRESHOLD"),
		// How long an orchestrator with nothing left to run stays while its
		// run waits on a background step, on open hooks, and for a wait due
		// soon; 0 turns a linger off.
		OrchestratorLinger:     envMillis("WORKFLOW_ORCHESTRATOR_LINGER_MS"),
		OrchestratorHookLinger: envMillis("WORKFLOW_ORCHESTRATOR_HOOK_LINGER_MS"),
		OrchestratorWaitLinger: envMillis("WORKFLOW_ORCHESTRATOR_WAIT_LINGER_MS"),
	}
}

// optimizations returns the runtime optimizations the environment turns on
// or off, as the Workflow SDK reads them. An empty or unknown value leaves
// a setting to the SDK's default.
func optimizations() *protocol.Optimizations {
	o := &protocol.Optimizations{
		OptimisticInlineStart:     envFlag("WORKFLOW_OPTIMISTIC_INLINE_START"),
		OptimisticBackgroundStart: envFlag("WORKFLOW_OPTIMISTIC_BACKGROUND_START"),
	}
	if os.Getenv("WORKFLOW_TURBO") != "" {
		flag := envFlag("WORKFLOW_TURBO")
		o.Turbo = new(flag == nil || *flag)
	}
	return o
}

// envFlag returns the setting the variable name makes: false for 0 or false,
// true for 1 or true, in any case, and nil for anything else.
func envFlag(name string) *bool {
	switch strings.ToLower(os.Getenv(name)) {
	case "0", "false":
		return new(false)
	case "1", "true":
		return new(true)
	}
	return nil
}

// envSeconds returns the seconds the variable name sets, in milliseconds, as
// the Workflow SDK's envNumber reads them, or nil for the native core's
// default: a value that isn't a finite number, or an integer when integer
// is set, is ignored, and one below min is clamped to it. The World's
// MaxQueueDelayMs caps the longest hop of a wait's timer it sets.
func envSeconds(name string, integer bool, min float64) *protocol.Millis {
	raw := os.Getenv(name)
	if raw == "" {
		return nil
	}
	seconds, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil || math.IsInf(seconds, 0) || math.IsNaN(seconds) || integer && seconds != math.Trunc(seconds) {
		kind := "finite number"
		if integer {
			kind = "finite integer"
		}
		warnEnvOnce(raw, "workflow: ignoring "+name+": not a "+kind+"; using default")
		return nil
	}
	if seconds < min {
		warnEnvOnce(raw, "workflow: "+name+" below minimum; clamped")
		seconds = min
	}
	ms := protocol.Millis(math.Min(seconds*1000, math.MaxInt64))
	return &ms
}

// maxInlineSteps returns how many new steps a flow runs inline at once, as
// WORKFLOW_MAX_INLINE_STEPS sets it, clamped to 16, or nil for the native
// core's default of 3. Zero runs none inline.
func maxInlineSteps() *uint32 {
	raw := os.Getenv("WORKFLOW_MAX_INLINE_STEPS")
	if raw == "" {
		return nil
	}
	n, err := strconv.ParseUint(raw, 10, 32)
	if err != nil {
		warnEnvOnce(raw, "workflow: ignoring WORKFLOW_MAX_INLINE_STEPS: not a nonnegative integer; using default")
		return nil
	}
	if n > maxInlineStepsLimit {
		warnEnvOnce(raw, "workflow: WORKFLOW_MAX_INLINE_STEPS above maximum; clamped")
		n = maxInlineStepsLimit
	}
	steps := uint32(n)
	return &steps
}

// maxInlineDuration returns how long after it starts a flow delivery may
// run steps inline, as the Workflow SDK's getMaxInlineDurationMs works it
// out, or nil for the native core's default.
func maxInlineDuration(ctx context.Context) *protocol.Millis {
	if raw := os.Getenv("WORKFLOW_V2_TIMEOUT_MS"); raw != "" {
		if ms, err := strconv.ParseFloat(raw, 64); err == nil && ms > 0 && ms <= math.MaxInt64 {
			duration := protocol.Millis(ms)
			return &duration
		}
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		return nil
	}
	var duration protocol.Millis
	switch remaining := time.Until(deadline); {
	case remaining >= 25*time.Minute:
		duration = protocol.Millis((10 * time.Minute).Milliseconds())
	case remaining >= 10*time.Minute:
		duration = protocol.Millis((5 * time.Minute).Milliseconds())
	default:
		return nil
	}
	return &duration
}

// inlineStepDeadlineMargin returns how long before the end of its inline
// window a flow stops starting steps inline, as
// WORKFLOW_INLINE_STEP_DEADLINE_MARGIN_MS sets it, or nil for the native
// core's default of 60 seconds.
func inlineStepDeadlineMargin() *protocol.Millis {
	raw := os.Getenv("WORKFLOW_INLINE_STEP_DEADLINE_MARGIN_MS")
	if raw == "" {
		return nil
	}
	ms, err := strconv.ParseFloat(raw, 64)
	if err != nil || ms < 0 || ms > math.MaxInt64 {
		return nil
	}
	margin := protocol.Millis(ms)
	return &margin
}

// envMillis returns the nonnegative milliseconds the variable name sets, or
// nil for the native core's default.
func envMillis(name string) *protocol.Millis {
	raw := os.Getenv(name)
	if raw == "" {
		return nil
	}
	ms, err := strconv.ParseFloat(raw, 64)
	if err != nil || ms < 0 || ms > math.MaxInt64 {
		return nil
	}
	millis := protocol.Millis(ms)
	return &millis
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

// envCount returns the integer the variable name sets, as the Workflow SDK's
// envNumber reads it, a negative one as 0, or nil for the native core's
// default.
func envCount(name string) *uint32 {
	raw := os.Getenv(name)
	if raw == "" {
		return nil
	}
	n, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil || math.IsInf(n, 0) || math.IsNaN(n) || n != math.Trunc(n) {
		warnEnvOnce(raw, "workflow: ignoring "+name+": not a finite integer; using default")
		return nil
	}
	count := uint32(math.Min(math.Max(n, 0), math.MaxUint32))
	return &count
}

// StreamLimits bound what a stream writer buffers and stores at once.
type StreamLimits struct {
	// BufferedBytes and BufferedChunks are how much a writer holds, buffered
	// or being stored, before a write waits.
	BufferedBytes, BufferedChunks int
	// BatchBytes and BatchChunks are the most one store takes. A larger chunk
	// is stored alone.
	BatchBytes, BatchChunks int
}

// StreamLimitsEnv returns the Workflow SDK's limits, or what their
// environment variables set.
func StreamLimitsEnv() StreamLimits {
	limit := func(name string, fallback int) int {
		if n := envCount(name); n != nil {
			return int(max(*n, 1))
		}
		return fallback
	}
	return StreamLimits{
		BufferedBytes:  limit("WORKFLOW_STREAM_MAX_BUFFERED_BYTES", 8<<20),
		BufferedChunks: limit("WORKFLOW_STREAM_MAX_INFLIGHT_CHUNKS", 1000),
		BatchBytes:     limit("WORKFLOW_STREAM_MAX_BYTES_PER_BATCH", 1<<20),
		BatchChunks:    limit("WORKFLOW_STREAM_MAX_CHUNKS_PER_BATCH", 1000),
	}
}

// SpeculativeDecisionsEnv reads WORKFLOW_ALLOW_SPECULATIVE_DECISIONS as the
// Workflow SDK does: "1" or "true" allows speculative decisions, "0" or
// "false" forbids them, and anything else says nothing (nil).
func SpeculativeDecisionsEnv() *bool {
	switch os.Getenv("WORKFLOW_ALLOW_SPECULATIVE_DECISIONS") {
	case "1", "true":
		allowed := true
		return &allowed
	case "0", "false":
		allowed := false
		return &allowed
	}
	return nil
}

// envThreshold reads the warning threshold in the environment variable name
// as the Workflow SDK does: a nonnegative integer, or else nil, with a
// warning, for the native core's default.
func envThreshold(name string) *uint32 {
	raw := os.Getenv(name)
	if raw == "" {
		return nil
	}
	n, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil || n != math.Trunc(n) || n < 0 || n > math.MaxUint32 {
		warnEnvOnce(raw, "workflow: ignoring "+name+": not a nonnegative integer; using default")
		return nil
	}
	threshold := uint32(n)
	return &threshold
}

// warnedEnv holds the environment values warnEnvOnce has warned about.
var warnedEnv sync.Map

// warnEnvOnce logs message once per process for each ignored value raw.
func warnEnvOnce(raw, message string) {
	if _, warned := warnedEnv.LoadOrStore(message+"\x00"+raw, true); !warned {
		slog.Warn(message, "value", raw)
	}
}
