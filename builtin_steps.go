package workflow

import (
	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// The steps go-workflow's own APIs call, which every Runtime runs.
func init() {
	runtime.RegisterStep(stepFunction(runStatus))
	runtime.RegisterStep(stepFunction(runExists))
	runtime.RegisterStep(stepFunction(runWorkflowName))
	runtime.RegisterStep(stepFunction(runTimes))
	runtime.RegisterStep(stepFunction(runPendingWaits))
	runtime.RegisterStep(stepFunction(runWakeUp))
	runtime.RegisterStep(readReturnValue)
	runtime.RegisterStep(namedStepFunction(protocol.ReadFinishedRunsStep, readFinishedRuns))
	runtime.RegisterStep(stepFunction(runCancel))
	runtime.RegisterStep(stepFunction(runsCancel))
	runtime.RegisterStep(stepFunction(startChild))
}
