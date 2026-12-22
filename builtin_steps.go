package workflow

import "github.com/eriicafes/go-workflow/internal/core"

// The steps go-workflow's own APIs call, which every Runtime runs.
func init() {
	core.RegisterStep(stepFunction(runStatus))
	core.RegisterStep(stepFunction(runExists))
	core.RegisterStep(stepFunction(runWorkflowName))
	core.RegisterStep(stepFunction(runTimes))
	core.RegisterStep(stepFunction(runPendingWaits))
	core.RegisterStep(stepFunction(runWakeUp))
	core.RegisterStep(stepFunction(waitForRun))
	core.RegisterStep(stepFunction(readFinishedRuns))
	core.RegisterStep(stepFunction(runCancel))
	core.RegisterStep(stepFunction(runsCancel))
	core.RegisterStep(stepFunction(startChild))
}
