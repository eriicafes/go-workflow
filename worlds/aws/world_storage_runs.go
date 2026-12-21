package awsworld

import (
	"context"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

const (
	terminalPollMin = 50 * time.Millisecond
	terminalPollMax = 500 * time.Millisecond
)

func (w *World) RunsGet(ctx context.Context, input worlds.RunsGetParams) (worlds.Run, error) {
	if err := ctx.Err(); err != nil {
		return worlds.Run{}, err
	}
	item, found, err := w.item(ctx, runKey(string(input.RunID)))
	if err != nil {
		return worlds.Run{}, err
	}
	if !found {
		return worlds.Run{}, worlds.ErrRunNotFound
	}
	runs, err := w.resolveRuns(ctx, []runView{runFromItem(item)}, input.ResolveData)
	if err != nil {
		return worlds.Run{}, err
	}
	return runs[0], nil
}

// RunsList reads a global secondary index, which is eventually consistent. A
// run created a moment ago may be missing from the result. The runs it returns
// are read consistently.
func (w *World) RunsList(ctx context.Context, input worlds.RunsListParams) (worlds.PaginatedResponse[worlds.Run], error) {
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderDescending, 200)
	// An empty, non-nil status filter matches no runs. A nil one matches
	// every status.
	if input.Status != nil && len(input.Status) == 0 {
		return worlds.PaginatedResponse[worlds.Run]{Data: []worlds.Run{}}, nil
	}
	if err := ctx.Err(); err != nil {
		return worlds.PaginatedResponse[worlds.Run]{}, err
	}
	items, cursor, more, err := w.indexPage(ctx, runsIndex(input.WorkflowName, input.Status), input.Pagination, nil)
	if err != nil {
		return worlds.PaginatedResponse[worlds.Run]{}, err
	}
	views := make([]runView, len(items))
	for index, item := range items {
		views[index] = runFromItem(item)
	}
	runs, err := w.resolveRuns(ctx, views, input.ResolveData)
	if err != nil {
		return worlds.PaginatedResponse[worlds.Run]{}, err
	}
	return worlds.PaginatedResponse[worlds.Run]{Data: runs, Cursor: cursor, HasMore: more}, nil
}

func (w *World) RunsWaitForTerminalStatus(ctx context.Context, input worlds.RunsWaitForTerminalStatusParams) (worlds.Run, error) {
	// Poll the run with backoff from 50ms to 500ms.
	deadline := time.Now().Add(input.Timeout)
	delay := terminalPollMin
	for {
		run, err := w.RunsGet(ctx, worlds.RunsGetParams{RunID: input.RunID, ResolveData: input.ResolveData})
		if err != nil || run.Status.Terminal() || input.Timeout <= 0 {
			return run, err
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return run, nil
		}
		if err := sleep(ctx, min(delay, remaining)); err != nil {
			return worlds.Run{}, err
		}
		delay = min(delay*2, terminalPollMax)
	}
}

func (w *World) RunsSetAttributes(ctx context.Context, input worlds.RunsSetAttributesParams) error {
	data, err := worlds.EncodeAttrSet(input)
	if err != nil {
		return err
	}
	_, err = w.EventsCreate(ctx, worlds.EventsCreateParams{RunID: input.RunID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeAttrSet, Data: data}})
	return err
}

func runsIndex(workflowName string, status []worlds.Status) indexQuery {
	if workflowName != "" {
		return indexQuery{index: listGroupIndex, partition: "RUNS#" + workflowName, status: status}
	}
	return indexQuery{index: listIndex, partition: "RUNS", status: status}
}

func (w *World) RunsDeleteDataMany(ctx context.Context, input worlds.RunsDeleteDataManyRequest) (worlds.RunsDeleteDataManyResult, error) {
	if err := worlds.CheckDeleteDataInput(input); err != nil {
		return worlds.RunsDeleteDataManyResult{}, err
	}
	results := make([]worlds.RunsDeleteDataResult, len(input.RunIDs))
	for index, id := range input.RunIDs {
		results[index] = worlds.RunsDeleteDataResult{RunID: id}
		item, found, err := w.item(ctx, runKey(string(id)))
		switch {
		case err != nil:
			results[index].Outcome, results[index].Code, results[index].Retryable = worlds.DeleteDataFailed, "internal_error", true
			continue
		case !found:
			results[index].Outcome = worlds.DeleteDataNotFound
			continue
		}
		if status := runFromItem(item).Status; !status.Terminal() {
			results[index].Outcome, results[index].Reason, results[index].Status = worlds.DeleteDataSkipped, worlds.DeleteDataRunNotTerminal, status
			continue
		}
		alreadyExpired, err := w.purgeRun(ctx, id)
		switch {
		case err != nil:
			results[index].Outcome, results[index].Code, results[index].Retryable = worlds.DeleteDataFailed, "internal_error", true
		case alreadyExpired:
			results[index].Outcome = worlds.DeleteDataAlreadyDeleted
		default:
			results[index].Outcome = worlds.DeleteDataDeleted
		}
	}
	return worlds.NewDeleteDataResult(results), nil
}
