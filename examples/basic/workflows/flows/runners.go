package flows

import (
	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/worlds"
)

// Runners returns the runners of the report workflows and of every step and
// compensation they call, for a World's worker to execute.
func Runners() worlds.RunnerSet {
	return worlds.Runners(
		workflow.Use(GenerateReport),
		workflow.Use(PublishReport),
		workflow.UseStep(searchSources),
		workflow.UseStep(summarizeSource),
		workflow.UseStep(draftSection),
		workflow.UseStep(compileReport),
		workflow.UseStep(writeProgress),
		workflow.UseStep(endProgress),
		workflow.UseRollback(failProgress),
		workflow.UseStep(writeDraft),
		workflow.UseStep(reviseDraft),
		workflow.UseStep(announce),
		workflow.UseStep(publishDraft),
		workflow.UseRollback(abandonDraft),
	)
}
