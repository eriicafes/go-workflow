package workflowai_test

import (
	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/worlds"
)

// testRunners returns the runners of workflows and of every step the tests'
// tools and callbacks call.
func testRunners(workflows ...worlds.Runner) worlds.RunnerSet {
	return worlds.Runners(append(workflows,
		workflow.UseStep(getWeather),
		workflow.UseStep(bookFlight),
		workflow.UseStep(wait),
		workflow.UseStep(sdkAgentToolStep),
		workflow.UseStep(sdkApprovalExecute),
		workflow.UseStep(sdkApprovalCompletedWork),
		workflow.UseStep(sdkApprovalPerformApprovedAction),
		workflow.UseStep(sdkCallbacksClientTool),
		workflow.UseStep(sdkCallbacksEcho),
		workflow.UseStep(sdkCallbacksFailingTool),
		workflow.UseStep(sdkModelCallReadFile),
		workflow.UseStep(sdkModelCallSleep),
		workflow.UseStep(sdkModelCallWeather),
		workflow.UseStep(sdkModelCallRecord),
		workflow.UseStep(sdkRunAdd),
		workflow.UseStep(sdkRunEchoStep),
		workflow.UseStep(sdkRunExecuteApprovedAction),
		workflow.UseStep(sdkRunGatedAction),
		workflow.UseStep(sdkRunPeakAction),
		workflow.UseStep(sdkRunThrowingStep),
		workflow.UseStep(sdkTelemetryAdd),
	)...)
}
