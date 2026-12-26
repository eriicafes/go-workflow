package runtime

import (
	"context"
	"testing"
	"time"

	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

func TestLimitsReadTheReplayTimeoutAndEventCeilingFromTheEnvironment(t *testing.T) {
	for _, test := range []struct {
		name, replayTimeout, maxEvents string
		wantTimeout                    int64
		wantMaxEvents                  uint32
	}{
		{name: "unset"},
		{name: "set", replayTimeout: "60000", maxEvents: "100", wantTimeout: 60000, wantMaxEvents: 100},
		{name: "invalid", replayTimeout: "soon", maxEvents: "-1"},
		{name: "zero", replayTimeout: "0", maxEvents: "0"},
		{name: "fractional", replayTimeout: "1500.5", maxEvents: "1.5", wantTimeout: 1500},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("WORKFLOW_REPLAY_TIMEOUT_MS", test.replayTimeout)
			t.Setenv("WORKFLOW_MAX_EVENTS_OVERRIDE", test.maxEvents)
			got := limits(context.Background())
			if timeout := got.ReplayTimeout; (timeout == nil) != (test.wantTimeout == 0) || timeout != nil && int64(*timeout) != test.wantTimeout {
				t.Errorf("ReplayTimeout = %v, want %d", timeout, test.wantTimeout)
			}
			if maxEvents := got.MaxEvents; (maxEvents == nil) != (test.wantMaxEvents == 0) || maxEvents != nil && *maxEvents != test.wantMaxEvents {
				t.Errorf("MaxEvents = %v, want %d", maxEvents, test.wantMaxEvents)
			}
		})
	}
}

func TestLimitsReadTheWaitHopsFromTheEnvironment(t *testing.T) {
	for _, test := range []struct {
		name, maxDelay, threshold   string
		wantMaxDelay, wantThreshold int64 // -1 for unset
	}{
		{name: "unset", wantMaxDelay: -1, wantThreshold: -1},
		{name: "set", maxDelay: "60", threshold: "7.5", wantMaxDelay: 60000, wantThreshold: 7500},
		{name: "below minimum", maxDelay: "0", threshold: "-3", wantMaxDelay: 1000, wantThreshold: 0},
		{name: "invalid", maxDelay: "1.5", threshold: "soon", wantMaxDelay: -1, wantThreshold: -1},
		{name: "infinite", maxDelay: "Inf", threshold: "NaN", wantMaxDelay: -1, wantThreshold: -1},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS", test.maxDelay)
			t.Setenv("WORKFLOW_NEAR_ELAPSED_WAIT_THRESHOLD_SECONDS", test.threshold)
			got := limits(context.Background())
			check := func(field string, value *protocol.Millis, want int64) {
				if (value == nil) != (want < 0) || value != nil && int64(*value) != want {
					t.Errorf("%s = %v, want %d", field, value, want)
				}
			}
			check("WaitContinuationMaxDelay", got.WaitContinuationMaxDelay, test.wantMaxDelay)
			check("NearElapsedWaitThreshold", got.NearElapsedWaitThreshold, test.wantThreshold)
		})
	}
}

func TestLimitsReadThePollIntervalsFromTheEnvironment(t *testing.T) {
	t.Setenv("WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS", "0")
	t.Setenv("WORKFLOW_ORCHESTRATOR_FEED_POLL_INTERVAL_MS", "30000")
	got := limits(context.Background())
	if got.OrchestratorPollInterval == nil || *got.OrchestratorPollInterval != 0 {
		t.Errorf("OrchestratorPollInterval = %v, want 0", got.OrchestratorPollInterval)
	}
	if got.OrchestratorFeedPollInterval == nil || *got.OrchestratorFeedPollInterval != 30000 {
		t.Errorf("OrchestratorFeedPollInterval = %v, want 30000", got.OrchestratorFeedPollInterval)
	}
	t.Setenv("WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS", "-1")
	if got := limits(context.Background()); got.OrchestratorPollInterval != nil {
		t.Errorf("OrchestratorPollInterval = %v, want unset", *got.OrchestratorPollInterval)
	}
}

func TestOptimizationsReadTheSDKsSwitchesFromTheEnvironment(t *testing.T) {
	show := func(flag *bool) string {
		if flag == nil {
			return "unset"
		}
		if *flag {
			return "true"
		}
		return "false"
	}
	for _, test := range []struct {
		name, turbo, inline, background string
		wantTurbo, wantInline, wantBack string
	}{
		{name: "unset", wantTurbo: "unset", wantInline: "unset", wantBack: "unset"},
		{name: "off", turbo: "FALSE", inline: "0", background: "false", wantTurbo: "false", wantInline: "false", wantBack: "false"},
		{name: "on", turbo: "1", inline: "true", background: "TRUE", wantTurbo: "true", wantInline: "true", wantBack: "true"},
		{name: "other", turbo: "yes", inline: "maybe", background: "2", wantTurbo: "true", wantInline: "unset", wantBack: "unset"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("WORKFLOW_TURBO", test.turbo)
			t.Setenv("WORKFLOW_OPTIMISTIC_INLINE_START", test.inline)
			t.Setenv("WORKFLOW_OPTIMISTIC_BACKGROUND_START", test.background)
			got := optimizations()
			if show(got.Turbo) != test.wantTurbo {
				t.Errorf("Turbo = %s, want %s", show(got.Turbo), test.wantTurbo)
			}
			if show(got.OptimisticInlineStart) != test.wantInline {
				t.Errorf("OptimisticInlineStart = %s, want %s", show(got.OptimisticInlineStart), test.wantInline)
			}
			if show(got.OptimisticBackgroundStart) != test.wantBack {
				t.Errorf("OptimisticBackgroundStart = %s, want %s", show(got.OptimisticBackgroundStart), test.wantBack)
			}
		})
	}
}

func TestLimitsReadTheInlineStepLimitsFromTheEnvironment(t *testing.T) {
	for _, test := range []struct {
		name, steps, timeout, margin string
		wantSteps                    *uint32
		wantDuration, wantMargin     *protocol.Millis
	}{
		{name: "unset"},
		{name: "set", steps: "8", timeout: "30000", margin: "5000", wantSteps: ptr[uint32](8), wantDuration: ptr[protocol.Millis](30000), wantMargin: ptr[protocol.Millis](5000)},
		{name: "zero", steps: "0", timeout: "0", margin: "0", wantSteps: ptr[uint32](0), wantMargin: ptr[protocol.Millis](0)},
		{name: "clamped", steps: "40", wantSteps: ptr[uint32](16)},
		{name: "invalid", steps: "-1", timeout: "soon", margin: "-5"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("WORKFLOW_MAX_INLINE_STEPS", test.steps)
			t.Setenv("WORKFLOW_V2_TIMEOUT_MS", test.timeout)
			t.Setenv("WORKFLOW_INLINE_STEP_DEADLINE_MARGIN_MS", test.margin)
			got := limits(context.Background())
			if !equal(got.MaxInlineSteps, test.wantSteps) {
				t.Errorf("MaxInlineSteps = %v, want %v", got.MaxInlineSteps, test.wantSteps)
			}
			if !equal(got.MaxInlineStepsDuration, test.wantDuration) {
				t.Errorf("MaxInlineStepsDuration = %v, want %v", got.MaxInlineStepsDuration, test.wantDuration)
			}
			if !equal(got.InlineStepDeadlineMargin, test.wantMargin) {
				t.Errorf("InlineStepDeadlineMargin = %v, want %v", got.InlineStepDeadlineMargin, test.wantMargin)
			}
		})
	}
}

func TestLimitsSetTheInlineWindowFromTheDeadline(t *testing.T) {
	for _, test := range []struct {
		name     string
		deadline time.Duration
		want     *protocol.Millis
	}{
		{name: "none"},
		{name: "short", deadline: 5 * time.Minute},
		{name: "ten minutes", deadline: 15 * time.Minute, want: ptr(protocol.Millis(5 * 60 * 1000))},
		{name: "twenty-five minutes", deadline: 30 * time.Minute, want: ptr(protocol.Millis(10 * 60 * 1000))},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("WORKFLOW_V2_TIMEOUT_MS", "")
			ctx := context.Background()
			if test.deadline > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, test.deadline)
				defer cancel()
			}
			if got := limits(ctx).MaxInlineStepsDuration; !equal(got, test.want) {
				t.Errorf("MaxInlineStepsDuration = %v, want %v", got, test.want)
			}
		})
	}
	t.Run("environment first", func(t *testing.T) {
		t.Setenv("WORKFLOW_V2_TIMEOUT_MS", "1000")
		ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
		defer cancel()
		if got := limits(ctx).MaxInlineStepsDuration; !equal(got, ptr[protocol.Millis](1000)) {
			t.Errorf("MaxInlineStepsDuration = %v, want 1000", got)
		}
	})
}

func ptr[T any](value T) *T { return &value }

func equal[T comparable](a, b *T) bool {
	return a == nil && b == nil || a != nil && b != nil && *a == *b
}
