package worlds_test

import (
	"testing"

	"github.com/eriicafes/go-workflow/worlds"
)

func TestDisplayNameIsTheFunctionsShortName(t *testing.T) {
	for name, want := range map[string]string{
		"workflow//example.com/app/flows//Order":              "Order",
		"step//example.com/app/flows//Publish.func1":          "Publish.func1",
		"step//example.com/app/flows//(*Report).publish":      "(*Report).publish",
		"workflow//./src/workflows/order//processOrder/inner": "inner",
		"plain": "plain",
	} {
		if got := worlds.DisplayName(name); got != want {
			t.Errorf("DisplayName(%q) = %q, want %q", name, got, want)
		}
	}
}

func TestTraceModeFromEnvDefaultsToLinked(t *testing.T) {
	for value, want := range map[string]worlds.TraceMode{"": worlds.TraceLinked, "linked": worlds.TraceLinked, "continous": worlds.TraceLinked, "continuous": worlds.TraceContinuous} {
		t.Setenv("WORKFLOW_TRACE_MODE", value)
		if got := worlds.TraceModeFromEnv(); got != want {
			t.Errorf("WORKFLOW_TRACE_MODE=%q gives %q, want %q", value, got, want)
		}
	}
}
