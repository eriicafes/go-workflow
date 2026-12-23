package runtime_test

import (
	"testing"

	"github.com/eriicafes/go-workflow/internal/runtime"
)

func TestTraceModeFromEnvDefaultsToLinked(t *testing.T) {
	for value, want := range map[string]runtime.TraceMode{"": runtime.TraceLinked, "linked": runtime.TraceLinked, "continous": runtime.TraceLinked, "continuous": runtime.TraceContinuous} {
		t.Setenv("WORKFLOW_TRACE_MODE", value)
		if got := runtime.TraceModeFromEnv(); got != want {
			t.Errorf("WORKFLOW_TRACE_MODE=%q gives %q, want %q", value, got, want)
		}
	}
}
