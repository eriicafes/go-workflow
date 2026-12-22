package workflowai_test

import (
	"context"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/worlds"
)

// testRegistry returns a Registry holding the workflow fn and every step the
// tests' tools and callbacks call.
func testRegistry[In worlds.Workflow[Out], Out any](fn func(context.Context, In) (Out, error)) *workflow.Registry {
	r := new(workflow.Registry)
	workflow.Register(r, fn)
	workflow.RegisterStep(r, getWeather)
	workflow.RegisterStep(r, bookFlight)
	workflow.RegisterStep(r, wait)
	workflow.RegisterStep(r, sdkAgentToolStep)
	workflow.RegisterStep(r, sdkApprovalExecute)
	workflow.RegisterStep(r, sdkApprovalCompletedWork)
	workflow.RegisterStep(r, sdkApprovalPerformApprovedAction)
	workflow.RegisterStep(r, sdkCallbacksClientTool)
	workflow.RegisterStep(r, sdkCallbacksEcho)
	workflow.RegisterStep(r, sdkCallbacksFailingTool)
	workflow.RegisterStep(r, sdkModelCallReadFile)
	workflow.RegisterStep(r, sdkModelCallSleep)
	workflow.RegisterStep(r, sdkModelCallWeather)
	workflow.RegisterStep(r, sdkModelCallRecord)
	workflow.RegisterStep(r, sdkRunAdd)
	workflow.RegisterStep(r, sdkRunEchoStep)
	workflow.RegisterStep(r, sdkRunExecuteApprovedAction)
	workflow.RegisterStep(r, sdkRunGatedAction)
	workflow.RegisterStep(r, sdkRunPeakAction)
	workflow.RegisterStep(r, sdkRunThrowingStep)
	workflow.RegisterStep(r, sdkTelemetryAdd)
	return r
}
