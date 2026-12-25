package localworld

import (
	"context"
	"errors"
	"fmt"

	"github.com/eriicafes/workflow-sdk-native/go/protocol"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
)

// EventsCreateRun creates the run input describes, as the native core
// decides it. A run without a SpecVersion is created at the newest one the
// World's capabilities allow, so its calls can use them.
func (w *World) EventsCreateRun(ctx context.Context, input worlds.EventRunCreatedRequest) (worlds.EventResult, error) {
	return runtime.CreateRun(ctx, w, input)
}

// EventsCreate appends input's event as the native core decides it. The
// events after SinceCursor, an event ID or a page's cursor, are those the
// writer skipped, unless it gives EventCount.
func (w *World) EventsCreate(ctx context.Context, input worlds.EventsCreateParams) (worlds.EventResult, error) {
	if err := checkRequest(input.RunID, input.Event); err != nil {
		return worlds.EventResult{}, err
	}
	if input.EventCount == nil {
		if slot := eventCursor(input.SinceCursor); slot > 0 {
			input.EventCount = &slot
		}
	}
	return runtime.CreateEvent(ctx, w, input)
}

// EventsCreateBatch appends input's events as the native core decides
// them, in one transaction.
func (w *World) EventsCreateBatch(ctx context.Context, input worlds.EventsCreateBatchParams) (worlds.EventBatchResult, error) {
	for _, event := range input.Events {
		if err := checkRequest(input.RunID, event); err != nil {
			return worlds.EventBatchResult{}, err
		}
	}
	return runtime.CreateEventBatch(ctx, w, input)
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

// checkRequest refuses, before the native core decides it, an event the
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
