package runtime

import (
	"errors"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

func TestStepReturnFailsPastTheStreamDrainTimeout(t *testing.T) {
	t.Setenv("WORKFLOW_STEP_STREAM_DRAIN_TIMEOUT_MS", "20")
	release := make(chan struct{})
	defer close(release)
	returned := &stepReturn{funcs: []func() error{func() error { <-release; return nil }}}
	err := returned.run()
	var recorded *worlds.Error
	if !errors.As(err, &recorded) || recorded.Name != "WorkflowRuntimeError" || recorded.Message != "Timed out draining step stream writes after 20ms" {
		t.Fatalf("run() = %v, want the drain timeout's WorkflowRuntimeError", err)
	}
}

func TestStepReturnReportsWhatItsFunctionsReturn(t *testing.T) {
	failed := errors.New("store failed")
	returned := &stepReturn{funcs: []func() error{func() error { time.Sleep(time.Millisecond); return failed }}}
	if err := returned.run(); !errors.Is(err, failed) {
		t.Fatalf("run() = %v, want %v", err, failed)
	}
}
