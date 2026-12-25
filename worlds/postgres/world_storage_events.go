package postgresworld

import (
	"cmp"
	"context"
	"errors"
	"fmt"

	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	"github.com/jackc/pgx/v5"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
)

// EventsCreateRun creates the run input describes, as the World rules
// decide it. A run without a SpecVersion is created at the newest one the
// World's capabilities allow, so its calls can use them. A run
// Config.MetadataRetention deleted is not created again: it is deleted only
// once run creation refuses its ID as too old.
func (w *World) EventsCreateRun(ctx context.Context, input worlds.EventRunCreatedRequest) (worlds.EventResult, error) {
	if input.RunID == "" {
		return worlds.EventResult{}, fmt.Errorf("%w: a run needs an ID", worlds.ErrEventInvalid)
	}
	if input.StartHook != nil && input.StartHook.Token == "" {
		return worlds.EventResult{}, fmt.Errorf("%w: a start hook needs a token", worlds.ErrEventInvalid)
	}
	input.SpecVersion = cmp.Or(input.SpecVersion, worlds.MintedSpecVersion(w.Capabilities()))
	call, err := runtime.RulesCreateRun(input)
	if err != nil {
		return worlds.EventResult{}, err
	}
	var result worlds.EventResult
	_, err = w.decide(ctx, input.RunID, call, nil, false, func(s *rulesStore, decision protocol.RulesDecision, _ *worlds.LockTickRef) error {
		var err error
		if result, err = eventResult(ctx, s, decision, false); err != nil {
			return err
		}
		result.Allocated = appended(decision, input.RunID, result.EventID)
		return nil
	})
	return result, err
}

// EventsCreate appends input's event as the World rules decide it. The
// events after SinceCursor are those the writer skipped, unless it gives
// EventCount. A resume sent without its payload's digest is recorded with
// it, so a repeat of the resume with another payload is refused. A write to
// a run Config.MetadataRetention deleted, a resilient start included, is
// refused as one to a finished run (see sweptRunError).
func (w *World) EventsCreate(ctx context.Context, input worlds.EventsCreateParams) (worlds.EventResult, error) {
	if err := checkRequest(input.RunID, input.Event); err != nil {
		return worlds.EventResult{}, err
	}
	if input.Event.EventType == worlds.EventTypeRunStarted && len(input.Event.Data) > 0 && input.Event.SpecVersion == 0 {
		// A run_started that creates its run creates it at the newest spec
		// version the World's capabilities allow.
		input.Event.SpecVersion = worlds.MintedSpecVersion(w.Capabilities())
	}
	if input.ResumeID != "" && input.ResumePayloadDigest == "" && input.Event.EventType == worlds.EventTypeHookReceived {
		input.ResumePayloadDigest = worlds.ResumeDigest(worlds.DecodeHookReceived(input.Event.Data))
	}
	if input.EventCount == nil && input.SinceCursor != "" {
		if slot, err := worlds.EventSlot(worlds.EventID(input.SinceCursor)); err == nil {
			input.EventCount = new(int(min(slot, maxSlot)))
		}
	}
	call, err := runtime.RulesCreate(input)
	if err != nil {
		return worlds.EventResult{}, err
	}
	var result worlds.EventResult
	handoffs, err := w.decide(ctx, input.RunID, call, sweptRunError(input.RunID, input.Event), lockEvent(input.Event.EventType), func(s *rulesStore, decision protocol.RulesDecision, tick *worlds.LockTickRef) error {
		var err error
		if result, err = eventResult(ctx, s, decision, input.OmitEntityPayloads); err != nil {
			return err
		}
		if result.Allocated == 0 {
			result.Allocated = appended(decision, input.RunID, result.EventID)
		}
		if input.EventCount != nil && *input.EventCount < 1 && result.Event != nil {
			// The World rules report the events behind a write from the
			// writer's first event on; a writer that held none is sent all.
			if result.Events, err = s.w.eventsBetween(ctx, s.tx, input.RunID, 0, uint64(eventSlot(*result.Event))); err != nil {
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
		run, err := w.RunsGet(ctx, worlds.RunsGetParams{RunID: input.RunID, ResolveData: worlds.ResolveDataAll})
		if err != nil {
			return worlds.EventResult{}, err
		}
		result = worlds.EventResult{Run: &run}
		if input.EventCount == nil {
			return result, nil
		}
		events, err := w.eventsBetween(ctx, w.pool, input.RunID, uint64(max(*input.EventCount, 0)), maxSlot+1)
		result.Events = worlds.ResolveEvents(events, input.ResolveData)
		return result, err
	}
	return result, err
}

// EventsCreateBatch appends input's events as the World rules decide them,
// in one transaction. A batch to a run Config.MetadataRetention deleted is
// refused as its first event alone would be.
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
	var result worlds.EventBatchResult
	var first worlds.EventsCreateRequest
	if len(input.Events) > 0 {
		first = input.Events[0]
	}
	handoffs, err := w.decide(ctx, input.RunID, call, sweptRunError(input.RunID, first), false, func(s *rulesStore, decision protocol.RulesDecision, _ *worlds.LockTickRef) error {
		batch := decision.Result.EventBatch
		if batch == nil {
			return errors.New("workflow/postgres: the World rules answered a batch without its results")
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
			allocated += item.Allocated
			if input.OmitEntityPayloads {
				continue
			}
			if err := s.withPayloads(ctx, &item.EventResult); err != nil {
				return err
			}
		}
		result.Allocated = cmp.Or(result.Allocated, allocated)
		return nil
	})
	runtime.AddReclaimHandoffs(&result, handoffs)
	return result, err
}

// checkRequest refuses, before the World rules decide it, an event the
// World never appends:
//   - one of a type a writer may not append;
//   - a step, hook, wait, rate limit, or lock event without the correlation
//     ID that names its entity;
//   - a hook_created, or a run_started's start hook, without a token;
//   - an attr_set whose data is over worlds.MaxAttrSetDataBytes.
func checkRequest(runID worlds.RunID, event worlds.EventsCreateRequest) error {
	if !event.EventType.Creatable() {
		return fmt.Errorf("%w: %s is not appended by a writer", worlds.ErrEventInvalid, event.EventType)
	}
	if runID == "" {
		return fmt.Errorf("%w: an event needs a run ID", worlds.ErrEventInvalid)
	}
	if event.CorrelationID == "" && correlated(event.EventType) {
		return fmt.Errorf("%w: %s needs a correlation ID", worlds.ErrEventInvalid, event.EventType)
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

// eventResult returns the result of a decision on one event, with the
// payloads of its entities unless omitted.
func eventResult(ctx context.Context, s *rulesStore, decision protocol.RulesDecision, omitPayloads bool) (worlds.EventResult, error) {
	answer := decision.Result.Event
	if answer == nil {
		return worlds.EventResult{}, errors.New("workflow/postgres: the World rules answered a write without its event")
	}
	result, err := runtime.ToEventResult(*answer)
	if err != nil {
		return worlds.EventResult{}, err
	}
	if omitPayloads {
		return result, nil
	}
	return result, s.withPayloads(ctx, &result)
}

// eventsBetween returns the run's events strictly between slots after and
// before, in order.
func (w *World) eventsBetween(ctx context.Context, db interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}, runID worlds.RunID, after, before uint64) ([]worlds.Event, error) {
	rows, err := db.Query(ctx, w.q(`SELECT `+eventColumns+` FROM workflow.workflow_events WHERE run_id = $1 AND id > $2 AND id < $3 ORDER BY id`), runID, worlds.EventIDForSlot(after), worlds.EventIDForSlot(before))
	if err != nil {
		return nil, err
	}
	return collect(rows, scanEvent)
}

func (w *World) EventsGet(ctx context.Context, input worlds.EventsGetParams) (worlds.Event, error) {
	if _, err := worlds.EventSlot(input.EventID); err == nil {
		event, err := scanEvent(w.pool.QueryRow(ctx, w.q(`SELECT `+eventColumns+` FROM workflow.workflow_events WHERE run_id = $1 AND id = $2`), input.RunID, input.EventID))
		if err == nil {
			resolve := input.ResolveData
			if expired, err := w.runDataExpired(ctx, input.RunID); err != nil {
				return worlds.Event{}, err
			} else if expired {
				resolve = worlds.EventsResolveDataNone
			}
			event.Data = worlds.ResolveEventData(event.EventType, event.Data, resolve)
			return event, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return worlds.Event{}, err
		}
	}
	if err := w.runExists(ctx, input.RunID); err != nil {
		return worlds.Event{}, err
	}
	return worlds.Event{}, worlds.ErrEventNotFound
}

func (w *World) runExists(ctx context.Context, runID worlds.RunID) error {
	var exists bool
	if err := w.pool.QueryRow(ctx, w.q(`SELECT EXISTS (SELECT 1 FROM workflow.workflow_runs WHERE id = $1)`), runID).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		return worlds.ErrRunNotFound
	}
	return nil
}

// EventsList reads the run's counters before its page, so the page covers
// every position the snapshot counts.
func (w *World) EventsList(ctx context.Context, input worlds.EventsListParams) (worlds.EventsListResponse, error) {
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderAscending, worlds.DefaultMaxEventsPerRun)
	var inBandCount int64
	var last *string
	err := w.pool.QueryRow(ctx, w.q(`SELECT s.seq_in_band, (SELECT max(e.id) FROM workflow.workflow_events e WHERE e.run_id = s.run_id)
		FROM workflow.workflow_event_slots s WHERE s.run_id = $1`), input.RunID).Scan(&inBandCount, &last)
	if errors.Is(err, pgx.ErrNoRows) {
		// A missing run has no events and no snapshot.
		return worlds.EventsListResponse{PaginatedResponse: worlds.PaginatedResponse[worlds.Event]{Data: []worlds.Event{}}}, nil
	}
	if err != nil {
		return worlds.EventsListResponse{}, err
	}
	page, err := w.listEvents(ctx, input.RunID, nil, input.Pagination, input.ResolveData)
	if err != nil {
		return worlds.EventsListResponse{}, err
	}
	return worlds.EventsListResponse{PaginatedResponse: page, Snapshot: worlds.EventLogSnapshot{Seq: int(slotOf(last)), SeqInBand: int(inBandCount)}}, nil
}

func (w *World) EventsListByCorrelationID(ctx context.Context, input worlds.EventsListByCorrelationIDParams) (worlds.PaginatedResponse[worlds.Event], error) {
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderAscending, 100)
	return w.listEvents(ctx, input.RunID, &input.CorrelationID, input.Pagination, input.ResolveData)
}

// listEvents pages a run's events by slot. The cursor is the last returned
// event ID in either direction.
func (w *World) listEvents(ctx context.Context, runID worlds.RunID, correlationID *string, pagination worlds.PaginationOptions, resolve worlds.EventsResolveData) (worlds.PaginatedResponse[worlds.Event], error) {
	var q query
	q.where("run_id = " + q.arg(runID))
	switch {
	case correlationID == nil:
	case *correlationID == "":
		q.where("correlation_id IS NULL")
	default:
		q.where("correlation_id = " + q.arg(*correlationID))
	}
	descending := pagination.SortOrder == worlds.SortOrderDescending
	if pagination.Cursor != "" {
		slot, err := worlds.EventSlot(worlds.EventID(pagination.Cursor))
		if err != nil {
			return worlds.PaginatedResponse[worlds.Event]{}, errInvalidCursor
		}
		if descending {
			q.where("id < " + q.arg(worlds.EventIDForSlot(slot)))
		} else {
			q.where("id > " + q.arg(worlds.EventIDForSlot(slot)))
		}
	}
	sql := `SELECT ` + eventColumns + ` FROM workflow.workflow_events` + q.clause() + " ORDER BY id"
	if descending {
		sql += " DESC"
	}
	rows, err := w.pool.Query(ctx, w.q(sql+q.limit(pagination.Limit)), q.args...)
	if err != nil {
		return worlds.PaginatedResponse[worlds.Event]{}, err
	}
	events, err := collect(rows, scanEvent)
	if err != nil {
		return worlds.PaginatedResponse[worlds.Event]{}, err
	}
	if expired, err := w.runDataExpired(ctx, runID); err != nil {
		return worlds.PaginatedResponse[worlds.Event]{}, err
	} else if expired {
		resolve = worlds.EventsResolveDataNone
	}
	events = worlds.ResolveEvents(events, resolve)
	// A missing run has no events. The last page's cursor resumes after its
	// last event.
	page := worlds.PaginatedResponse[worlds.Event]{Data: events}
	if pagination.Limit > 0 && len(events) > pagination.Limit {
		page.Data, page.HasMore = events[:pagination.Limit], true
	}
	if len(page.Data) > 0 {
		page.Cursor = string(page.Data[len(page.Data)-1].EventID)
	}
	return page, nil
}

// eventColumns are the columns scanEvent reads. Data is always read, since
// worlds.ResolveEventData keeps its metadata when payloads are omitted.
const eventColumns = "run_id, id, type, coalesce(correlation_id, ''), payload_cbor, created_at, coalesce(spec_version, 0), coalesce(resume_id, ''), consumed_through"

func scanEvent(row pgx.Row) (worlds.Event, error) {
	var event worlds.Event
	var data []byte
	var consumedThrough *int64
	if err := row.Scan(&event.RunID, &event.EventID, &event.EventType, &event.CorrelationID, &data, &event.CreatedAt, &event.SpecVersion, &event.ResumeID, &consumedThrough); err != nil {
		return worlds.Event{}, err
	}
	if consumedThrough != nil {
		event.ConsumedThrough = new(uint64(*consumedThrough))
	}
	event.Data = data
	event.CreatedAt = event.CreatedAt.UTC()
	return event, nil
}

// slotOf returns the slot of an event ID, or 0 for none.
func slotOf(id *string) uint64 {
	if id == nil {
		return 0
	}
	slot, _ := worlds.EventSlot(worlds.EventID(*id))
	return slot
}

func nullable(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

// nullableBytes returns value, or NULL for empty bytes.
func nullableBytes(value []byte) any {
	if len(value) == 0 {
		return nil
	}
	return value
}

// EventsSubscribe pushes the run's events after afterSlot as they commit,
// woken by the workflow_run_events notification each write sends.
func (w *World) EventsSubscribe(ctx context.Context, runID worlds.RunID, afterSlot uint64, onEvent func(worlds.Event), onError func(error)) func() {
	return worlds.FeedEvents(ctx, w, runID, afterSlot, func() (<-chan struct{}, func()) {
		return w.notifier.wait(channelEvents, string(runID))
	}, onEvent, onError)
}
