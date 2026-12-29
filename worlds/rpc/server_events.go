package rpc

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

type eventsCreateInput struct {
	RunID   worlds.RunID
	Event   worlds.EventsCreateRequest
	Options eventsCreateOptions
}

type eventsCreateOptions struct {
	EventCount               *int
	SinceCursor              string
	ResolveData              worlds.EventsResolveData
	InBand                   bool `cbor:",omitempty"`
	ExpectedSeqInBand        *int `cbor:",omitempty"`
	ResumeID                 string
	ResumePayloadDigest      string
	AfterStepBody            bool
	StepCreatedAt            time.Time
	SkipPreload              bool             `cbor:",omitempty"`
	ReplayDivergenceCount    int              `cbor:",omitempty"`
	ReplayDivergenceEventIDs []worlds.EventID `cbor:",omitempty"`
}

func (w eventsCreateInput) params() worlds.EventsCreateInput {
	return worlds.EventsCreateInput{
		RunID: w.RunID, Event: w.Event,
		EventCount: w.Options.EventCount, SinceCursor: w.Options.SinceCursor, ResolveData: w.Options.ResolveData,
		InBand: w.Options.InBand, ExpectedSeqInBand: w.Options.ExpectedSeqInBand, ResumeID: w.Options.ResumeID, ResumePayloadDigest: w.Options.ResumePayloadDigest,
		AfterStepBody: w.Options.AfterStepBody, StepCreatedAt: w.Options.StepCreatedAt, SkipPreload: w.Options.SkipPreload,
		ReplayDivergenceCount: w.Options.ReplayDivergenceCount, ReplayDivergenceEventIDs: w.Options.ReplayDivergenceEventIDs,
	}
}

// eventsCreateOutput's Event is nil for an event accepted without appending, such as
// a run_started of a running run.
type eventsCreateOutput struct {
	Event       *worlds.Event `cbor:",omitempty"`
	Run         *worlds.Run   `cbor:",omitempty"`
	Step        *worlds.Step  `cbor:",omitempty"`
	Hook        *worlds.Hook  `cbor:",omitempty"`
	Wait        *worlds.Wait  `cbor:",omitempty"`
	StepCreated bool          `cbor:",omitempty"`
	// Allocated is the number of positions the write allocated in the log.
	// A server that leaves it out lets the caller infer it.
	Allocated *int `cbor:",omitempty"`
	// Events holds the events EventsCreateInput selected.
	Events []worlds.Event `cbor:",omitempty"`
	// HasMore is set with Events, and reports whether more follow.
	HasMore      *bool                `cbor:",omitempty"`
	LockHandoffs []worlds.LockHandoff `cbor:",omitempty"`
	LockTick     *worlds.LockTickRef  `cbor:",omitempty"`
	MaxEvents    *int                 `cbor:",omitempty"`
}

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
	run, err := worlds.NewEventsCreateRunInput(input.RunID, input.Event)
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

type eventsCreateBatchOutput struct {
	Results []eventsCreateBatchItem
	// Allocated is the number of positions the batch allocated. A server
	// that leaves it out lets the caller infer it.
	Allocated *int `cbor:",omitempty"`
	// Events is the skipped-slot report of an in-band batch.
	Events []worlds.Event `cbor:",omitempty"`
	// HasMore reports that Events is incomplete.
	HasMore *bool `cbor:",omitempty"`
}

type eventsCreateBatchItem struct {
	// Status is 200, or the status a single events.create would have failed
	// with.
	Status int
	// Error is the SDKCode of Failure, or its Code when it has none.
	Error   string `cbor:",omitempty"`
	Message string `cbor:",omitempty"`
	// Failure is the error a single events.create would have failed with.
	Failure *wireError    `cbor:",omitempty"`
	Event   *worlds.Event `cbor:",omitempty"`
	Run     *worlds.Run   `cbor:",omitempty"`
	Step    *worlds.Step  `cbor:",omitempty"`
	Wait    *worlds.Wait  `cbor:",omitempty"`
}

func (s *Server) eventsCreateBatch(ctx context.Context, input worlds.EventsCreateBatchInput) (eventsCreateBatchOutput, error) {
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
		run, err := s.world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID})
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
		event, err := s.world.EventsGet(ctx, worlds.EventsGetInput{RunID: runID, EventID: result.EventID})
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
		run, err := s.world.RunsGet(ctx, worlds.RunsGetInput{RunID: event.RunID})
		if err != nil {
			return nil, nil, err
		}
		return &run, nil, nil
	case worlds.EventTypeStepCreated, worlds.EventTypeStepStarted, worlds.EventTypeStepCompleted, worlds.EventTypeStepFailed, worlds.EventTypeStepRetrying:
		if step != nil {
			return nil, step, nil
		}
		value, err := s.world.StepsGet(ctx, worlds.StepsGetInput{RunID: event.RunID, StepID: worlds.StepID(correlationID)})
		if err != nil {
			return nil, nil, err
		}
		return nil, &value, nil
	}
	return nil, nil, nil
}
