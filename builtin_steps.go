package workflow

import "github.com/eriicafes/go-workflow/internal/core"

// The steps go-workflow's own APIs call, which every Runtime runs.
func init() {
	core.RegisterStep(UseStep(runStatus))
	core.RegisterStep(UseStep(runExists))
	core.RegisterStep(UseStep(runWorkflowName))
	core.RegisterStep(UseStep(runTimes))
	core.RegisterStep(UseStep(runPendingWaits))
	core.RegisterStep(UseStep(runWakeUp))
	core.RegisterStep(UseStep(waitForRun))
	core.RegisterStep(UseStep(readFinishedRuns))
	core.RegisterStep(UseStep(runCancel))
	core.RegisterStep(UseStep(runsCancel))
	core.RegisterStep(UseStep(startChild))
}
