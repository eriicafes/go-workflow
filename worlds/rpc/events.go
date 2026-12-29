package rpc

import (
	"slices"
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

func newEventsCreateInput(params worlds.EventsCreateParams) eventsCreateInput {
	return eventsCreateInput{RunID: params.RunID, Event: params.Event, Options: eventsCreateOptions{
		EventCount: params.EventCount, SinceCursor: params.SinceCursor, ResolveData: params.ResolveData,
		InBand: params.InBand, ExpectedSeqInBand: params.ExpectedSeqInBand, ResumeID: params.ResumeID, ResumePayloadDigest: params.ResumePayloadDigest,
		AfterStepBody: params.AfterStepBody, StepCreatedAt: params.StepCreatedAt, SkipPreload: params.SkipPreload,
		ReplayDivergenceCount: params.ReplayDivergenceCount, ReplayDivergenceEventIDs: params.ReplayDivergenceEventIDs,
	}}
}

func (w eventsCreateInput) params() worlds.EventsCreateParams {
	return worlds.EventsCreateParams{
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
	// Events holds the events EventsCreateParams selected.
	Events []worlds.Event `cbor:",omitempty"`
	// HasMore is set with Events, and reports whether more follow.
	HasMore      *bool                `cbor:",omitempty"`
	LockHandoffs []worlds.LockHandoff `cbor:",omitempty"`
	LockTick     *worlds.LockTickRef  `cbor:",omitempty"`
	MaxEvents    *int                 `cbor:",omitempty"`
}

func (r eventsCreateOutput) EventResult() worlds.EventResult {
	result := worlds.EventResult{Event: r.Event, Run: r.Run, Step: r.Step, Hook: r.Hook, Wait: r.Wait, StepCreated: r.StepCreated, Events: r.Events, LockHandoffs: r.LockHandoffs, LockTick: r.LockTick, MaxEvents: r.MaxEvents}
	if r.Event != nil {
		result.EventID, result.EventType, result.CreatedAt, result.Data = r.Event.EventID, r.Event.EventType, r.Event.CreatedAt, r.Event.Data
	}
	if r.Allocated != nil {
		result.Allocated = *r.Allocated
	}
	if r.HasMore != nil {
		result.HasMore = *r.HasMore
	}
	return result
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

func (r eventsCreateBatchOutput) EventBatchResult() worlds.EventBatchResult {
	result := worlds.EventBatchResult{Results: make([]worlds.EventBatchItemResult, len(r.Results)), Events: r.Events}
	if r.HasMore != nil {
		result.HasMore = *r.HasMore
	}
	for index, item := range r.Results {
		if item.Failure != nil {
			result.Results[index].Err = newRPCClientError(*item.Failure)
			continue
		}
		result.Results[index].EventResult = eventsCreateOutput{Event: item.Event, Run: item.Run, Step: item.Step, Wait: item.Wait}.EventResult()
		result.Allocated += result.Results[index].Allocated
	}
	if r.Allocated != nil {
		result.Allocated = *r.Allocated
	}
	return result
}

// Event data travels in JSON, which a World holds in CBOR. eventDataToJSON and
// eventDataFromJSON convert copies, so the value's sources are left as they were.

func eventDataToJSON(value any) error {
	return convertEvents(value, worlds.EventDataJSON)
}

func eventDataFromJSON(value any) error {
	return convertEvents(value, worlds.EventDataFromJSON)
}

// convertEvents leaves a value of a type without events as it is.
func convertEvents(value any, convert func(worlds.EventType, []byte) ([]byte, error)) error {
	var err error
	data := func(eventType worlds.EventType, data *[]byte) {
		if err == nil && len(*data) > 0 {
			*data, err = convert(eventType, *data)
		}
	}
	event := func(event **worlds.Event) {
		if *event != nil {
			copied := **event
			data(copied.EventType, &copied.Data)
			*event = &copied
		}
	}
	events := func(list *[]worlds.Event) {
		if *list == nil {
			return
		}
		*list = slices.Clone(*list)
		for i := range *list {
			data((*list)[i].EventType, &(*list)[i].Data)
		}
	}
	switch value := value.(type) {
	case *worlds.Event:
		data(value.EventType, &value.Data)
	case *worlds.EventsListResponse:
		events(&value.Data)
	case *worlds.PaginatedResponse[worlds.Event]:
		events(&value.Data)
	case *eventsCreateOutput:
		event(&value.Event)
		events(&value.Events)
	case *eventsCreateBatchOutput:
		value.Results = slices.Clone(value.Results)
		for i := range value.Results {
			event(&value.Results[i].Event)
		}
		events(&value.Events)
	case *eventsCreateInput:
		data(value.Event.EventType, &value.Event.Data)
	case *worlds.EventsCreateBatchParams:
		value.Events = slices.Clone(value.Events)
		for i := range value.Events {
			data(value.Events[i].EventType, &value.Events[i].Data)
		}
	}
	return err
}
