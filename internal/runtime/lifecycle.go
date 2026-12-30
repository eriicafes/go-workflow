package runtime

import (
	"context"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// RunEnd is a run_completed or run_failed a Runtime wrote.
type RunEnd struct {
	RunID        worlds.RunID
	WorkflowName string
	Status       worlds.Status
	// Error is the run_failed's error payload.
	Error []byte
	// ErrorCode is the run_failed's error category.
	ErrorCode string
}

// RunEnded, when set, is called once for each run_completed and run_failed
// a Runtime wrote, after the delivery that wrote it, with the delivery's
// context detached from its cancellation. It must not block the delivery.
var RunEnded func(ctx context.Context, world worlds.World, end RunEnd)

// reportRunEnds hands the runs the core reports ended to RunEnded.
func (r *Runtime) reportRunEnds(ctx context.Context, ends []protocol.RunEnded) {
	report := RunEnded
	if report == nil || len(ends) == 0 {
		return
	}
	ctx = context.WithoutCancel(ctx)
	for _, end := range ends {
		report(ctx, r.world, RunEnd{
			RunID:        worlds.RunID(end.RunID),
			WorkflowName: end.WorkflowName,
			Status:       worlds.Status(end.Status),
			Error:        end.Error,
			ErrorCode:    end.ErrorCode,
		})
	}
}
