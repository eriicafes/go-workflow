package localworld

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/eriicafes/workflow-sdk-native/go/protocol"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
)

// EventsCreateRun creates the run input describes, as the World rules
// decide it. A run without a SpecVersion is created at the newest one the
// World's capabilities allow, so its calls can use them.
func (w *World) EventsCreateRun(ctx context.Context, input worlds.EventRunCreatedRequest) (worlds.EventResult, error) {
	if input.StartHook != nil && input.StartHook.Token == "" {
		return worlds.EventResult{}, fmt.Errorf("%w: a start hook needs a token", worlds.ErrEventInvalid)
	}
	input.SpecVersion = cmp.Or(input.SpecVersion, worlds.MintedSpecVersion(w.Capabilities()))
	call, err := runtime.RulesCreateRun(input)
	if err != nil {
		return worlds.EventResult{}, err
	}
	var result worlds.EventResult
	_, err = w.decide(ctx, input.RunID, call, false, func(s *store, decision protocol.RulesDecision, _ *worlds.LockTickRef) error {
		var err error
		if result, err = eventResult(s, decision, false); err != nil {
			return err
		}
		result.Allocated = appended(decision, input.RunID, result.EventID)
		return nil
	})
	return result, err
}

// EventsCreate appends input's event as the World rules decide it. The
// events after SinceCursor are those the writer skipped, unless it gives
// EventCount.
func (w *World) EventsCreate(ctx context.Context, input worlds.EventsCreateParams) (worlds.EventResult, error) {
	if err := checkRequest(input.RunID, input.Event); err != nil {
		return worlds.EventResult{}, err
	}
	if input.Event.EventType == worlds.EventTypeRunStarted && len(input.Event.Data) > 0 && input.Event.SpecVersion == 0 {
		// A run_started that creates its run creates it at the newest spec
		// version the World's capabilities allow.
		input.Event.SpecVersion = worlds.MintedSpecVersion(w.Capabilities())
	}
	if input.EventCount == nil {
		if slot := eventCursor(input.SinceCursor); slot > 0 {
			input.EventCount = &slot
		}
	}
	call, err := runtime.RulesCreate(input)
	if err != nil {
		return worlds.EventResult{}, err
	}
	var result worlds.EventResult
	handoffs, err := w.decide(ctx, input.RunID, call, lockEvent(input.Event.EventType), func(s *store, decision protocol.RulesDecision, tick *worlds.LockTickRef) error {
		var err error
		if result, err = eventResult(s, decision, input.OmitEntityPayloads); err != nil {
			return err
		}
		if result.Allocated == 0 {
			result.Allocated = appended(decision, input.RunID, result.EventID)
		}
		if input.EventCount != nil && *input.EventCount < 1 && result.EventID != "" {
			// The World rules report the events behind a write from the
			// writer's first event on; a writer that held none is sent all.
			if result.Events, err = s.readEvents(input.RunID, 1, eventSlot(*result.Event)-1); err != nil {
				return err
			}
		}
		result.Events = worlds.ResolveEvents(result.Events, input.ResolveData)
		if tick != nil {
			result.LockTick = tick
		}
		return nil
	})
	result.LockHandoffs = append(result.LockHandoffs, handoffs...)
	if runtime.RunAlreadyStarted(err) {
		// A run_started of a started run appends nothing, and answers with
		// the run, as the Workflow SDK's Worlds do, and the events after the
		// writer's.
		run, readErr := w.RunsGet(ctx, worlds.RunsGetParams{RunID: input.RunID, ResolveData: worlds.ResolveDataAll})
		if readErr != nil {
			return worlds.EventResult{}, readErr
		}
		result = worlds.EventResult{Run: &run}
		if input.EventCount == nil {
			return result, nil
		}
		err = w.read(ctx, func(s *store) error {
			events, err := s.readEvents(input.RunID, *input.EventCount+1, maxSlot)
			result.Events = worlds.ResolveEvents(events, input.ResolveData)
			return err
		})
	}
	return result, err
}

// EventsCreateBatch appends input's events as the World rules decide them,
// in one transaction.
func (w *World) EventsCreateBatch(ctx context.Context, input worlds.EventsCreateBatchParams) (worlds.EventBatchResult, error) {
	for _, event := range input.Events {
		if lockEvent(event.EventType) {
			// A lock write answers with its handoffs and tick, or is refused
			// while it waits keeping what it decided: it goes alone.
			return worlds.EventBatchResult{}, fmt.Errorf("%w: %s cannot be written in a batch", worlds.ErrEventInvalid, event.EventType)
		}
		if err := checkRequest(input.RunID, event); err != nil {
			return worlds.EventBatchResult{}, err
		}
	}
	call, err := runtime.RulesCreateBatch(input)
	if err != nil {
		return worlds.EventBatchResult{}, err
	}
	locks := slices.ContainsFunc(input.Events, func(event worlds.EventsCreateRequest) bool { return lockEvent(event.EventType) })
	var result worlds.EventBatchResult
	handoffs, err := w.decide(ctx, input.RunID, call, locks, func(s *store, decision protocol.RulesDecision, tick *worlds.LockTickRef) error {
		batch := decision.Result.EventBatch
		if batch == nil {
			return errors.New("workflow/local: the World rules answered a batch without its results")
		}
		var err error
		if result, err = runtime.ToEventBatchResult(*batch); err != nil {
			return err
		}
		allocated := 0
		for i := range result.Results {
			item := &result.Results[i]
			if item.Err != nil {
				continue
			}
			if item.Allocated == 0 {
				item.Allocated = appended(decision, input.RunID, item.EventID)
			}
			if tick != nil && i < len(input.Events) && lockEvent(input.Events[i].EventType) {
				item.LockTick = tick
			}
			allocated += item.Allocated
			if input.OmitEntityPayloads {
				continue
			}
			if err := s.withPayloads(&item.EventResult); err != nil {
				return err
			}
		}
		result.Allocated = cmp.Or(result.Allocated, allocated)
		return nil
	})
	runtime.AddReclaimHandoffs(&result, handoffs)
	return result, err
}

func (w *World) EventsGet(ctx context.Context, input worlds.EventsGetParams) (worlds.Event, error) {
	if err := errors.Join(checkID("run ID", string(input.RunID)), checkID("event ID", string(input.EventID))); err != nil {
		return worlds.Event{}, err
	}
	var event worlds.Event
	err := w.read(ctx, func(s *store) error {
		// A run's events are read whatever its tag: only runs are scoped by
		// tag.
		run, err := s.getRunAnyTag(input.RunID)
		if err != nil {
			return err
		}
		slot, err := worlds.EventSlot(input.EventID)
		if err != nil || int(slot) > run.EventCount {
			return worlds.ErrEventNotFound
		}
		events, err := s.readEvents(input.RunID, int(slot), int(slot))
		if err != nil {
			return err
		}
		if len(events) == 0 {
			return worlds.ErrEventNotFound
		}
		event = worlds.ResolveEvents(events, input.ResolveData)[0]
		return nil
	})
	return event, err
}

func (w *World) EventsList(ctx context.Context, input worlds.EventsListParams) (worlds.EventsListResponse, error) {
	if err := checkID("run ID", string(input.RunID)); err != nil {
		return worlds.EventsListResponse{}, err
	}
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderAscending, worlds.DefaultMaxEventsPerRun)
	// Pages are by slot. The cursor names the last returned event, in either
	// order, and a page ends early once it holds maxEventPageBytes.
	var page worlds.EventsListResponse
	err := w.read(ctx, func(s *store) error {
		// A run's events are read whatever its tag, and a missing run has
		// none.
		run, err := s.getRunAnyTag(input.RunID)
		if errors.Is(err, worlds.ErrRunNotFound) {
			page = worlds.EventsListResponse{PaginatedResponse: worlds.PaginatedResponse[worlds.Event]{Data: []worlds.Event{}}, Snapshot: worlds.EventLogSnapshot{SeqInBand: 1}}
			return nil
		}
		if err != nil {
			return err
		}
		events, hasMore, err := s.listEvents(eventQuery{runID: input.RunID, after: eventCursor(input.Pagination.Cursor), descending: input.Pagination.SortOrder == worlds.SortOrderDescending, limit: input.Pagination.Limit, capped: true})
		if err != nil {
			return err
		}
		// The run's row holds both counters, read in the page's snapshot.
		page = worlds.EventsListResponse{PaginatedResponse: eventsPage(worlds.ResolveEvents(events, input.ResolveData), hasMore), Snapshot: worlds.EventLogSnapshot{Seq: run.EventCount, SeqInBand: run.SeqInBand}, MaxEvents: new(worlds.MaxEventsPerRun())}
		return nil
	})
	return page, err
}

func (w *World) EventsListByCorrelationID(ctx context.Context, input worlds.EventsListByCorrelationIDParams) (worlds.PaginatedResponse[worlds.Event], error) {
	if err := errors.Join(checkID("run ID", string(input.RunID)), checkID("correlation ID", input.CorrelationID)); err != nil {
		return worlds.PaginatedResponse[worlds.Event]{}, err
	}
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderAscending, 20)
	var page worlds.PaginatedResponse[worlds.Event]
	err := w.read(ctx, func(s *store) error {
		// A missing run has no events.
		events, hasMore, err := s.listEvents(eventQuery{runID: input.RunID, correlationID: input.CorrelationID, after: eventCursor(input.Pagination.Cursor), descending: input.Pagination.SortOrder == worlds.SortOrderDescending, limit: input.Pagination.Limit, capped: true})
		if err != nil {
			return err
		}
		page = eventsPage(worlds.ResolveEvents(events, input.ResolveData), hasMore)
		return nil
	})
	return page, err
}

// checkRequest refuses, before the World rules decide it, an event the
// World never appends:
//   - one of a type a writer may not append;
//   - one whose run ID or correlation ID, when it has one, is unsafe;
//   - a hook_created, or a run_started's start hook, without a token;
//   - an attr_set whose data is over worlds.MaxAttrSetDataBytes.
//
// A step, hook, wait, rate limit, or lock event names its entity by its
// correlation ID, so it must have one.
func checkRequest(runID worlds.RunID, event worlds.EventsCreateRequest) error {
	if !event.EventType.Creatable() {
		return fmt.Errorf("%w: %s is not appended by a writer", worlds.ErrEventInvalid, event.EventType)
	}
	if runID != "" {
		if err := checkID("run ID", string(runID)); err != nil {
			return err
		}
	}
	if event.CorrelationID != "" || correlated(event.EventType) {
		if err := checkID("correlation ID", event.CorrelationID); err != nil {
			return err
		}
	}
	switch event.EventType {
	case worlds.EventTypeHookCreated:
		var created protocol.HookCreatedData
		if protocol.Unmarshal(event.Data, &created) != nil || created.Token == "" {
			return fmt.Errorf("%w: a hook needs a token", worlds.ErrEventInvalid)
		}
	case worlds.EventTypeRunStarted:
		if start := worlds.RunStartHook(event.Data); start != nil && start.Token == "" {
			return fmt.Errorf("%w: a start hook needs a token", worlds.ErrEventInvalid)
		}
	case worlds.EventTypeAttrSet:
		if worlds.AttrSetDataSize(event.Data) > worlds.MaxAttrSetDataBytes {
			return worlds.CheckAttrSet(nil, event.Data)
		}
	}
	return nil
}

// correlated reports whether an event of eventType belongs to the step,
// hook, wait, or rate limit or lock call its correlation ID names.
func correlated(eventType worlds.EventType) bool {
	switch eventType {
	case worlds.EventTypeStepCreated, worlds.EventTypeStepStarted, worlds.EventTypeStepCompleted, worlds.EventTypeStepFailed, worlds.EventTypeStepRetrying,
		worlds.EventTypeHookCreated, worlds.EventTypeHookReceived, worlds.EventTypeHookDisposed,
		worlds.EventTypeWaitCreated, worlds.EventTypeWaitCompleted,
		worlds.EventTypeRateCreated, worlds.EventTypeRateAcquired, worlds.EventTypeRateFailed,
		worlds.EventTypeLockCreated, worlds.EventTypeLockAcquired, worlds.EventTypeLockReleased, worlds.EventTypeLockFailed:
		return true
	}
	return false
}

// lockEvent reports whether eventType is a lock call's.
func lockEvent(eventType worlds.EventType) bool {
	switch eventType {
	case worlds.EventTypeLockCreated, worlds.EventTypeLockAcquired, worlds.EventTypeLockReleased, worlds.EventTypeLockFailed:
		return true
	}
	return false
}

func eventsPage(events []worlds.Event, hasMore bool) worlds.PaginatedResponse[worlds.Event] {
	page := worlds.PaginatedResponse[worlds.Event]{Data: events, HasMore: hasMore && len(events) > 0}
	// The last page's cursor resumes after it.
	if len(events) > 0 {
		page.Cursor = eventCursorPrefix + string(events[len(events)-1].EventID)
	}
	return page
}

// maintain returns the space a purge freed, after its commit.
func (w *World) maintain(ctx context.Context) {
	if db, err := w.usable(); err == nil {
		db.maintain(ctx)
	}
}

// eventResult returns the result of a decision on one event, with the
// payloads of its entities unless omitted.
func eventResult(s *store, decision protocol.RulesDecision, omitPayloads bool) (worlds.EventResult, error) {
	answer := decision.Result.Event
	if answer == nil {
		return worlds.EventResult{}, errors.New("workflow/local: the World rules answered a write without its event")
	}
	result, err := runtime.ToEventResult(*answer)
	if err != nil {
		return worlds.EventResult{}, err
	}
	if omitPayloads {
		return result, nil
	}
	return result, s.withPayloads(&result)
}
