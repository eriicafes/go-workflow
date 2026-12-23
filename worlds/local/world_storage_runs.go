package localworld

import (
	"context"
	"errors"
	"log"
	"slices"
	"time"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

func (w *World) RunsGet(ctx context.Context, input worlds.RunsGetParams) (worlds.Run, error) {
	if err := checkID("run ID", string(input.RunID)); err != nil {
		return worlds.Run{}, err
	}
	var run worlds.Run
	err := w.read(ctx, func(s *store) error {
		record, err := s.getRun(input.RunID)
		if err != nil {
			return err
		}
		run, err = runView(record, s.committed(record.RunID), input.ResolveData)
		return err
	})
	return run, err
}

var _ worlds.RunReadBatches = (*World)(nil)

func (w *World) RunsGetMany(ctx context.Context, input worlds.RunsGetManyParams) ([]*worlds.Run, error) {
	runs := make([]*worlds.Run, len(input.RunIDs))
	err := w.read(ctx, func(s *store) error {
		for index, id := range input.RunIDs {
			if checkID("run ID", string(id)) != nil {
				// No run is stored under an unsafe ID.
				continue
			}
			record, err := s.getRun(id)
			if errors.Is(err, worlds.ErrRunNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			run, err := runView(record, s.committed(record.RunID), input.ResolveData)
			if err != nil {
				return err
			}
			runs[index] = &run
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return runs, nil
}

func (w *World) RunsList(ctx context.Context, input worlds.RunsListParams) (worlds.PaginatedResponse[worlds.Run], error) {
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderDescending, 200)
	// The list holds the runs of every tag: only a read of one run is scoped
	// by tag. An empty status filter matches no runs, and a nil one matches
	// every status.
	if input.Status != nil && len(input.Status) == 0 {
		return worlds.PaginatedResponse[worlds.Run]{Data: []worlds.Run{}}, nil
	}
	var page worlds.PaginatedResponse[worlds.Run]
	err := w.read(ctx, func(s *store) error {
		records, err := s.listRuns(runFilter{workflowName: input.WorkflowName, statuses: input.Status})
		if err != nil {
			return err
		}
		runs := make([]worlds.Run, 0, len(records))
		for _, record := range records {
			run, err := runView(record, s.committed(record.RunID), input.ResolveData)
			if err != nil {
				return err
			}
			runs = append(runs, run)
		}
		page = entityPage(runs, input.Pagination, func(run worlds.Run) (time.Time, string) { return run.CreatedAt, string(run.RunID) })
		return nil
	})
	return page, err
}

func (w *World) RunsWaitForTerminalStatus(ctx context.Context, input worlds.RunsWaitForTerminalStatusParams) (worlds.Run, error) {
	// Sleep on this process's commits, polling for other processes'.
	deadline := time.Now().Add(input.Timeout)
	timer := time.NewTimer(input.Timeout)
	defer timer.Stop()
	for {
		mark, err := w.mark(ctx)
		if err != nil {
			return worlds.Run{}, err
		}
		run, err := w.RunsGet(ctx, worlds.RunsGetParams{RunID: input.RunID, ResolveData: input.ResolveData})
		if err != nil || run.Status.Terminal() || !time.Now().Before(deadline) {
			return run, err
		}
		if err := w.waitChange(ctx, mark, timer.C); err != nil {
			return worlds.Run{}, err
		}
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

func matchesRun(run worlds.Run, workflowName string, statuses []worlds.Status) bool {
	return (workflowName == "" || run.WorkflowName == workflowName) && (len(statuses) == 0 || slices.Contains(statuses, run.Status))
}

// RunsDeleteDataMany deletes the data of each run as the World rules decide
// it, in a write transaction per run.
func (w *World) RunsDeleteDataMany(ctx context.Context, input worlds.RunsDeleteDataManyRequest) (worlds.RunsDeleteDataManyResult, error) {
	if _, err := w.usable(); err != nil {
		return worlds.RunsDeleteDataManyResult{}, err
	}
	deleted := false
	result, err := runtime.DeleteRunsData(ctx, input, func(ctx context.Context, call protocol.RulesCall) (protocol.RulesDecision, error) {
		var decision protocol.RulesDecision
		err := w.write(ctx, func(s *store) error {
			var err error
			if decision, err = runtime.Decide(ctx, rulesStore{s}, runtime.NewRulesStart(call, s.clock(), s.tag, w.limits)); err != nil {
				return err
			}
			purged, err := s.commit(decision)
			deleted = deleted || purged
			return err
		})
		if err != nil && ctx.Err() == nil {
			log.Printf("workflow/local: delete the data of run %s: %v", call.RunsDeleteData.Input.RunID, err)
		}
		return decision, err
	})
	// The deleted bytes stay in the WAL until it is checkpointed.
	if deleted {
		w.maintain(ctx)
	}
	return result, err
}
