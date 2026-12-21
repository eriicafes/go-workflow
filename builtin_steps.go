package workflow

import "github.com/eriicafes/go-workflow/internal/core"

// The steps go-workflow's own APIs call, which every Runtime runs.
func init() {
	core.RegisterStep(stepRunner(runStatus))
	core.RegisterStep(stepRunner(runExists))
	core.RegisterStep(stepRunner(runWorkflowName))
	core.RegisterStep(stepRunner(runTimes))
	core.RegisterStep(stepRunner(runPendingWaits))
	core.RegisterStep(stepRunner(runWakeUp))
	core.RegisterStep(stepRunner(waitForRun))
	core.RegisterStep(stepRunner(readFinishedRuns))
	core.RegisterStep(stepRunner(runCancel))
	core.RegisterStep(stepRunner(runsCancel))
	core.RegisterStep(stepRunner(startChild))
}
