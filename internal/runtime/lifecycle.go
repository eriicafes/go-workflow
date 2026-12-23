package runtime

import (
	"context"
	"log/slog"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// RunEnd is a run_completed or run_failed a Runtime wrote.
type RunEnd struct {
	RunID        worlds.RunID
	WorkflowName string
	Status       worlds.Status
	// Error and ErrorCode are the run_failed's error payload and category.
	Error     []byte
	ErrorCode string
}

// RunEnded, when set, is called once for each run_completed and run_failed
// a Runtime wrote, after the delivery that wrote it, with the delivery's
// context detached from its cancellation. It must not block the delivery.
var RunEnded func(ctx context.Context, world worlds.World, end RunEnd)

// runEnds returns the run_completed and run_failed events among calls that
// the World recorded, as answers report.
func runEnds(effects []protocol.Effect, answers []protocol.HostInput) []RunEnd {
	var ends []RunEnd
	for i, effect := range effects {
		result := answers[i].EffectCompleted.Result.Ok
		switch call := effect.Call; {
		case result == nil:
		case call.EventsCreate != nil:
			ends = appendRunEnd(ends, call.EventsCreate.Input.RunID, call.EventsCreate.Input.Event)
		case call.EventsCreateBatch != nil && result.EventBatch != nil:
			for j, event := range call.EventsCreateBatch.Input.Events {
				if j < len(result.EventBatch.Results) && result.EventBatch.Results[j].Ok != nil {
					ends = appendRunEnd(ends, call.EventsCreateBatch.Input.RunID, event)
				}
			}
		}
	}
	return ends
}

// appendRunEnd appends event to ends when it ends its run.
func appendRunEnd(ends []RunEnd, runID protocol.RunID, given protocol.NewEvent) []RunEnd {
	event, err := toNewEvent(given)
	if err != nil {
		return ends
	}
	end := RunEnd{RunID: worlds.RunID(runID)}
	switch event.EventType {
	case worlds.EventTypeRunCompleted:
		end.Status = worlds.StatusCompleted
	case worlds.EventTypeRunFailed:
		end.Status = worlds.StatusFailed
		end.Error, end.ErrorCode = worlds.DecodeRunFailed(event.Data), worlds.RunFailedErrorCode(event.Data)
	default:
		return ends
	}
	return append(ends, end)
}

// reportRunEnds hands ends to RunEnded, naming each run's workflow from the
// queue the delivery came from, or from the run.
func (r *Runtime) reportRunEnds(ctx context.Context, meta worlds.QueueMeta, ends []RunEnd) {
	report := RunEnded
	if report == nil || len(ends) == 0 {
		return
	}
	ctx = context.WithoutCancel(ctx)
	name, named := worlds.QueueWorkflowName(meta.QueueName)
	for _, end := range ends {
		end.WorkflowName = name
		if !named {
			run, err := r.world.RunsGet(ctx, worlds.RunsGetParams{RunID: end.RunID, ResolveData: worlds.ResolveDataNone})
			if err != nil {
				slog.ErrorContext(ctx, "workflow: read the run to report its end", "runId", end.RunID, "error", err)
				continue
			}
			end.WorkflowName = run.WorkflowName
		}
		report(ctx, r.world, end)
	}
}
