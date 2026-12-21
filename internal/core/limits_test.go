package core

import (
	"context"
	"testing"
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
