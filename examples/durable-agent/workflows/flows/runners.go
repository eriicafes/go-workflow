package flows

import (
	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/worlds"
)

// Runners returns the runners of the chat workflow and of its tools' steps,
// for a World's worker to execute. The agent's own steps are registered by
// workflowai.
func Runners() worlds.RunnerSet {
	return worlds.Runners(
		workflow.Use(Chat),
		workflow.UseStep(searchFlights),
		workflow.UseStep(bookFlight),
	)
}
