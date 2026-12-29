package rpc

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/eriicafes/go-workflow/worlds"
)

func (s *Server) eventsCreate(ctx context.Context, wire eventsCreateInput) (eventsCreateOutput, error) {
	input := wire.params()
	if input.Event.EventType != worlds.EventTypeRunCreated {
		result, err := s.world.EventsCreate(ctx, input)
		if err != nil {
			return eventsCreateOutput{}, err
		}
		// ResolveData selects the replay events only. The created event is
		// always returned with its data.
		return s.eventResult(ctx, input.RunID, input.Event.CorrelationID, result)
	}
	run, err := worlds.NewEventRunCreatedRequest(input.RunID, input.Event)
	if err != nil {
		return eventsCreateOutput{}, err
	}
	if run.RunID == "" {
		run.RunID = worlds.NewRunID()
	}
	result, err := s.world.EventsCreateRun(ctx, run)
	if err != nil {
		return eventsCreateOutput{}, err
	}
	return s.eventResult(ctx, run.RunID, "", result)
}

func (s *Server) eventsCreateBatch(ctx context.Context, input worlds.EventsCreateBatchParams) (eventsCreateBatchOutput, error) {
	if !s.world.Features().CreateBatch {
		return eventsCreateBatchOutput{}, fmt.Errorf("%w: the World does not write events in batches", errors.ErrUnsupported)
	}
	batch, err := s.world.EventsCreateBatch(ctx, input)
	if err != nil {
		return eventsCreateBatchOutput{}, err
	}
	value := eventsCreateBatchOutput{Results: make([]eventsCreateBatchItem, len(batch.Results)), Allocated: &batch.Allocated}
	if batch.Events != nil {
		more := batch.HasMore
		value.Events, value.HasMore = batch.Events, &more
	}
	for index, item := range batch.Results {
		if item.Err != nil {
			failure := newRPCError(item.Err)
			value.Results[index] = eventsCreateBatchItem{Status: failure.status(), Error: cmp.Or(failure.SDKCode, failure.Code), Message: failure.Message, Failure: failure}
			continue
		}
		event, err := s.eventResult(ctx, input.RunID, input.Events[index].CorrelationID, item.EventResult)
		if err != nil {
			return eventsCreateBatchOutput{}, err
		}
		value.Results[index] = eventsCreateBatchItem{Status: http.StatusOK, Event: event.Event, Run: event.Run, Step: event.Step, Wait: event.Wait}
	}
	return value, nil
}

func (s *Server) eventResult(ctx context.Context, runID worlds.RunID, correlationID string, result worlds.EventResult) (eventsCreateOutput, error) {
	if result.EventID == "" {
		// An event accepted without appending, such as a run_started of a
		// running run, is answered with the run alone.
		value := eventsCreateOutput{Allocated: &result.Allocated, LockHandoffs: result.LockHandoffs, LockTick: result.LockTick, MaxEvents: result.MaxEvents}
		run, err := s.world.RunsGet(ctx, worlds.RunsGetParams{RunID: runID})
		if err != nil {
			return eventsCreateOutput{}, err
		}
		value.Run = &run
		if result.Events != nil {
			hasMore := result.HasMore
			value.Events, value.HasMore = result.Events, &hasMore
		}
		return value, nil
	}
	value := eventsCreateOutput{Event: result.Event, Run: result.Run, Step: result.Step, Hook: result.Hook, Wait: result.Wait, StepCreated: result.StepCreated, Allocated: &result.Allocated, LockHandoffs: result.LockHandoffs, LockTick: result.LockTick, MaxEvents: result.MaxEvents}
	if result.Event == nil {
		// The World answered with the event's ID alone, so the event and the
		// entity it changed are read.
		event, err := s.world.EventsGet(ctx, worlds.EventsGetParams{RunID: runID, EventID: result.EventID})
		if err != nil {
			return eventsCreateOutput{}, err
		}
		value.Event = &event
		if value.Run, value.Step, err = s.eventEntity(ctx, event, correlationID, result.Step); err != nil {
			return eventsCreateOutput{}, err
		}
	}
	if result.Events != nil {
		hasMore := result.HasMore
		value.Events, value.HasMore = result.Events, &hasMore
	}
	return value, nil
}

// eventEntity uses step, when set, instead of reading the step.
func (s *Server) eventEntity(ctx context.Context, event worlds.Event, correlationID string, step *worlds.Step) (*worlds.Run, *worlds.Step, error) {
	switch event.EventType {
	case worlds.EventTypeRunCreated, worlds.EventTypeRunStarted, worlds.EventTypeRunCompleted, worlds.EventTypeRunFailed, worlds.EventTypeRunCancelled, worlds.EventTypeAttrSet:
		run, err := s.world.RunsGet(ctx, worlds.RunsGetParams{RunID: event.RunID})
		if err != nil {
			return nil, nil, err
		}
		return &run, nil, nil
	case worlds.EventTypeStepCreated, worlds.EventTypeStepStarted, worlds.EventTypeStepCompleted, worlds.EventTypeStepFailed, worlds.EventTypeStepRetrying:
		if step != nil {
			return nil, step, nil
		}
		value, err := s.world.StepsGet(ctx, worlds.StepsGetParams{RunID: event.RunID, StepID: worlds.StepID(correlationID)})
		if err != nil {
			return nil, nil, err
		}
		return nil, &value, nil
	}
	return nil, nil, nil
}
