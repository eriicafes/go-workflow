package localworld

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// cursorTime is the time of an entity cursor: UTC with milliseconds.
const cursorTime = "2006-01-02T15:04:05.000Z"

// eventCursorPrefix starts the cursor of an events page, which names the last
// event of the page.
const eventCursorPrefix = "key:"

// hookBatch is the fewest hooks a list reads at a time.
const hookBatch = 100

func (w *World) RunsGet(ctx context.Context, input worlds.RunsGetInput) (worlds.Run, error) {
	if err := checkID("run ID", string(input.RunID)); err != nil {
		return worlds.Run{}, err
	}
	var run worlds.Run
	err := w.read(ctx, func(s *store) error {
		record, err := s.getRun(input.RunID)
		if err != nil {
			return err
		}
		run = runView(record.Run, input.ResolveData)
		return nil
	})
	return run, err
}

func (w *World) RunsGetMany(ctx context.Context, input worlds.RunsGetManyInput) ([]*worlds.Run, error) {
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
			run := runView(record.Run, input.ResolveData)
			runs[index] = &run
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return runs, nil
}

func (w *World) RunsList(ctx context.Context, input worlds.RunsListInput) (worlds.PaginatedResponse[worlds.Run], error) {
	input.Pagination = entityPagination(input.Pagination, worlds.SortOrderDescending, 200)
	// The list holds the runs of every tag: only a read of one run is scoped
	// by tag. An empty status filter matches no runs, and a nil one matches
	// every status.
	if input.Status != nil && len(input.Status) == 0 {
		return worlds.PaginatedResponse[worlds.Run]{Data: []worlds.Run{}}, nil
	}
	var page worlds.PaginatedResponse[worlds.Run]
	err := w.read(ctx, func(s *store) error {
		records, err := s.listRuns(runFilter{workflowName: input.WorkflowName, statuses: input.Status}, pageQuery(input.Pagination))
		if err != nil {
			return err
		}
		runs := make([]worlds.Run, 0, len(records))
		for _, record := range records {
			runs = append(runs, runView(record.Run, input.ResolveData))
		}
		page = entityPage(runs, input.Pagination.Limit, func(run worlds.Run) (time.Time, string) { return run.CreatedAt, string(run.RunID) })
		return nil
	})
	return page, err
}

func (w *World) RunsWaitForTerminalStatus(ctx context.Context, input worlds.RunsWaitForTerminalStatusInput) (worlds.Run, error) {
	// Sleep on this process's commits, polling for other processes'.
	deadline := time.Now().Add(input.Timeout)
	timer := time.NewTimer(input.Timeout)
	defer timer.Stop()
	for {
		mark, err := w.mark(ctx)
		if err != nil {
			return worlds.Run{}, err
		}
		run, err := w.RunsGet(ctx, worlds.RunsGetInput{RunID: input.RunID, ResolveData: input.ResolveData})
		if err != nil || run.Status.Terminal() || !time.Now().Before(deadline) {
			return run, err
		}
		if err := w.waitChange(ctx, mark, timer.C); err != nil {
			return worlds.Run{}, err
		}
	}
}

// RunsSetAttributes updates the run in one write transaction. As in the
// Workflow SDK's local World, it appends no event.
func (w *World) RunsSetAttributes(ctx context.Context, input worlds.RunsSetAttributesInput) (worlds.RunsSetAttributesResult, error) {
	var result worlds.RunsSetAttributesResult
	err := w.write(ctx, func(s *store) error {
		run, err := s.getRun(input.RunID)
		if err != nil {
			return err
		}
		if run.Attributes, err = runtime.ChangeAttributes(run.Attributes, input); err != nil {
			return err
		}
		run.UpdatedAt = s.clock()
		result.Attributes = run.Attributes
		return s.putRun(run)
	})
	if err != nil {
		return worlds.RunsSetAttributesResult{}, err
	}
	return result, nil
}

// RunsDeleteDataMany deletes the data of each run as the native core
// decides it, in a write transaction per run.
func (w *World) RunsDeleteDataMany(ctx context.Context, input worlds.RunsDeleteDataManyInput) (worlds.RunsDeleteDataManyResult, error) {
	if _, err := w.usable(); err != nil {
		return worlds.RunsDeleteDataManyResult{}, err
	}
	return runtime.DeleteRunsData(ctx, w, input)
}

// StepsGet and StepsList read a run's steps whatever its tag: only runs are
// scoped by tag.
func (w *World) StepsGet(ctx context.Context, input worlds.StepsGetInput) (worlds.Step, error) {
	if err := errors.Join(checkID("run ID", string(input.RunID)), checkID("step ID", string(input.StepID))); err != nil {
		return worlds.Step{}, err
	}
	var step worlds.Step
	err := w.read(ctx, func(s *store) error {
		record, err := s.getStep(input.RunID, input.StepID)
		if err != nil {
			return err
		}
		if record == nil {
			return worlds.ErrStepNotFound
		}
		step = stepView(*record, input.ResolveData)
		return nil
	})
	return step, err
}

func (w *World) StepsList(ctx context.Context, input worlds.StepsListInput) (worlds.PaginatedResponse[worlds.Step], error) {
	if err := checkID("run ID", string(input.RunID)); err != nil {
		return worlds.PaginatedResponse[worlds.Step]{}, err
	}
	input.Pagination = entityPagination(input.Pagination, worlds.SortOrderDescending, 20)
	var page worlds.PaginatedResponse[worlds.Step]
	err := w.read(ctx, func(s *store) error {
		steps, err := s.listSteps(input.RunID, pageQuery(input.Pagination))
		if err != nil {
			return err
		}
		for index, step := range steps {
			steps[index] = stepView(step, input.ResolveData)
		}
		page = entityPage(steps, input.Pagination.Limit, func(step worlds.Step) (time.Time, string) { return step.CreatedAt, string(step.StepID) })
		return nil
	})
	return page, err
}

// EventsCreateRun creates the run input describes, as the native core
// decides it. A run without a SpecVersion is created at the newest one the
// World's capabilities allow, so its calls can use them.
func (w *World) EventsCreateRun(ctx context.Context, input worlds.EventsCreateRunInput) (worlds.EventResult, error) {
	return runtime.CreateRun(ctx, w, input)
}

// EventsCreate appends input's event as the native core decides it. The
// events after SinceCursor, an event ID or a page's cursor, are those the
// writer skipped, unless it gives EventCount.
func (w *World) EventsCreate(ctx context.Context, input worlds.EventsCreateInput) (worlds.EventResult, error) {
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
func (w *World) EventsCreateBatch(ctx context.Context, input worlds.EventsCreateBatchInput) (worlds.EventBatchResult, error) {
	for _, event := range input.Events {
		if err := checkRequest(input.RunID, event); err != nil {
			return worlds.EventBatchResult{}, err
		}
	}
	return runtime.CreateEventBatch(ctx, w, input)
}

func (w *World) EventsGet(ctx context.Context, input worlds.EventsGetInput) (worlds.Event, error) {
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

func (w *World) EventsList(ctx context.Context, input worlds.EventsListInput) (worlds.EventsListResponse, error) {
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

func (w *World) EventsListByCorrelationID(ctx context.Context, input worlds.EventsListByCorrelationIDInput) (worlds.PaginatedResponse[worlds.Event], error) {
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

func (w *World) HooksGet(ctx context.Context, input worlds.HooksGetInput) (worlds.Hook, error) {
	if err := checkID("hook ID", string(input.HookID)); err != nil {
		return worlds.Hook{}, err
	}
	var hook worlds.Hook
	err := w.read(ctx, func(s *store) error {
		record, err := s.getHook(input.HookID)
		if err != nil {
			return err
		}
		if record == nil {
			return &worlds.HookNotFoundError{Token: string(input.HookID)}
		}
		if available, err := s.hookAvailable(*record, w.clock()); err != nil || !available {
			if err == nil {
				err = &worlds.HookNotFoundError{Token: string(input.HookID)}
			}
			return err
		}
		hook, err = s.hookView(*record, input.ResolveData)
		return err
	})
	return hook, err
}

func (w *World) HooksGetByToken(ctx context.Context, input worlds.HooksGetByTokenInput) (worlds.Hook, error) {
	// The token's owner answers while its hook is readable. One snapshot
	// reads both: a claim moves the token and deletes the previous owner's
	// hook in one commit.
	var hook worlds.Hook
	err := w.read(ctx, func(s *store) error {
		owner, err := s.getToken(input.Token)
		if err != nil {
			return err
		}
		if owner == nil {
			return &worlds.HookNotFoundError{Token: input.Token}
		}
		record, err := s.getHook(owner.HookID)
		if err != nil {
			return err
		}
		if record == nil || record.Token != input.Token {
			return &worlds.HookNotFoundError{Token: input.Token}
		}
		if available, err := s.hookAvailable(*record, w.clock()); err != nil {
			return err
		} else if !available {
			return &worlds.HookNotFoundError{Token: input.Token}
		}
		hook, err = s.hookView(*record, input.ResolveData)
		return err
	})
	return hook, err
}

func (w *World) HooksList(ctx context.Context, input worlds.HooksListInput) (worlds.PaginatedResponse[worlds.Hook], error) {
	input.Pagination = entityPagination(input.Pagination, worlds.SortOrderAscending, 20)
	var page worlds.PaginatedResponse[worlds.Hook]
	err := w.read(ctx, func(s *store) error {
		var hooks []worlds.Hook
		now := w.clock()
		// Whether a hook is available depends on the clock and on other rows,
		// so hooks are read in batches until available ones fill the page and
		// show whether more follow.
		query := pageQuery(input.Pagination)
		query.limit = max(query.limit, hookBatch)
		for {
			records, err := s.listHooks(input.RunID, query)
			if err != nil {
				return err
			}
			for _, record := range records {
				if available, err := s.hookAvailable(record, now); err != nil {
					return err
				} else if !available {
					continue
				}
				hook, err := s.hookView(record, input.ResolveData)
				if err != nil {
					return err
				}
				if hooks = append(hooks, hook); len(hooks) > input.Pagination.Limit {
					break
				}
			}
			if len(hooks) > input.Pagination.Limit || len(records) < query.limit {
				break
			}
			last := records[len(records)-1]
			query.after = &entityPosition{at: millis(last.CreatedAt), id: string(last.HookID)}
		}
		page = entityPage(hooks, input.Pagination.Limit, func(hook worlds.Hook) (time.Time, string) { return hook.CreatedAt, string(hook.HookID) })
		return nil
	})
	return page, err
}

// maintain returns the space a purge freed, after its commit.
func (w *World) maintain(ctx context.Context) {
	if db, err := w.usable(); err == nil {
		db.maintain(ctx)
	}
}

// runRecord is a run with the counters its row keeps beside its document.
type runRecord struct {
	worlds.Run
	EventCount int
	SeqInBand  int
}

// disposalRecord is a disposed hook's run, and the hook that took its token
// when a forced claim disposed it.
type disposalRecord struct {
	RunID          worlds.RunID
	ForceClaimedBy *worlds.HookClaimedFrom
}

// tokenRecord is a token's owner, with the retention its hook asked for.
type tokenRecord struct {
	HookID              worlds.HookID
	RunID               worlds.RunID
	TokenRetentionUntil *time.Time
}

// hookAvailable reports whether a hook's row is readable at now: one that
// is not disposed, while its run is unfinished or its token retention
// lasts.
func (s *store) hookAvailable(record worlds.Hook, now time.Time) (bool, error) {
	if disposal, err := s.getDisposal(record.HookID); err != nil || disposal != nil {
		return false, err
	}
	if record.TokenRetentionUntil != nil && record.TokenRetentionUntil.After(now) {
		return true, nil
	}
	run, err := s.getRunAnyTag(record.RunID)
	if errors.Is(err, worlds.ErrRunNotFound) {
		return false, nil
	}
	return err == nil && !run.Status.Terminal(), err
}

// runView returns the run as a read with resolve does: ResolveDataNone
// leaves out the input and output, and no read has the start hook's metadata.
func runView(run worlds.Run, resolve worlds.ResolveData) worlds.Run {
	if run.StartHook != nil {
		run.StartHook.Metadata = nil
	}
	if resolve == worlds.ResolveDataNone {
		run.Input, run.Output = nil, nil
	}
	return run
}

// stepView returns the step as a read with resolve does: ResolveDataNone
// leaves out the input and output.
func stepView(step worlds.Step, resolve worlds.ResolveData) worlds.Step {
	if resolve == worlds.ResolveDataNone {
		step.Input, step.Output = nil, nil
	}
	return step
}

// hookView returns the hook with its run's resume context. ResolveDataNone
// leaves out the metadata.
func (s *store) hookView(hook worlds.Hook, resolve worlds.ResolveData) (worlds.Hook, error) {
	if resolve == worlds.ResolveDataNone {
		hook.Metadata = nil
	}
	run, err := s.getRunAnyTag(hook.RunID)
	if errors.Is(err, worlds.ErrRunNotFound) {
		return hook, nil
	}
	hook.ResumeContext = run.HookResumeContext()
	return hook, err
}

// entityCursor is the cursor of a run, step, or hook page: the creation time
// and ID of its last record, as "<time>|<id>".
func entityCursor(at time.Time, id string) string {
	return at.UTC().Format(cursorTime) + "|" + id
}

// parseEntityCursor returns the position an entity cursor names, or nil for a
// cursor whose time does not parse.
func parseEntityCursor(cursor string) *entityPosition {
	parts := strings.Split(cursor, "|")
	at, err := time.Parse(time.RFC3339Nano, parts[0])
	if err != nil {
		return nil
	}
	position := &entityPosition{at: at.UnixMilli()}
	if len(parts) > 1 {
		position.id = parts[1]
	}
	return position
}

// entityPagination returns the pagination of an entity list, with defaults for
// what it does not set. A page holds at least one record.
func entityPagination(pagination worlds.PaginationOptions, order worlds.SortOrder, limit int) worlds.PaginationOptions {
	pagination = pagination.WithDefaults(order, limit)
	pagination.Limit = max(pagination.Limit, 1)
	return pagination
}

// pageQuery selects the records of a page, and one more when more follow it.
func pageQuery(pagination worlds.PaginationOptions) entityQuery {
	return entityQuery{after: parseEntityCursor(pagination.Cursor), descending: pagination.SortOrder == worlds.SortOrderDescending, limit: pagination.Limit + 1}
}

// entityPage returns the page of the first limit values. A value past them
// means more follow.
func entityPage[T any](values []T, limit int, key func(T) (time.Time, string)) worlds.PaginatedResponse[T] {
	page := worlds.PaginatedResponse[T]{Data: values}
	if len(values) > limit {
		page.Data, page.HasMore = values[:limit], true
	}
	if len(page.Data) == 0 {
		return worlds.PaginatedResponse[T]{Data: []T{}}
	}
	// The last page's cursor resumes after it.
	page.Cursor = entityCursor(key(page.Data[len(page.Data)-1]))
	return page
}

// eventCursor returns the slot named by an event cursor: "key:<event ID>", a
// bare event ID, or "<time>|<event ID>". An empty cursor, and one that names
// no slot, is 0, the start of the log.
func eventCursor(cursor string) int {
	id := cursor
	if rest, ok := strings.CutPrefix(id, eventCursorPrefix); ok {
		id = rest
	} else if _, rest, ok := strings.Cut(id, "|"); ok {
		id = rest
	}
	slot, err := worlds.EventSlot(worlds.EventID(id))
	if err != nil {
		return 0
	}
	return int(slot)
}

// chunkCursor is the cursor of a chunks page: how many chunks precede the
// next one, as base64 of the JSON {"i": count}.
func chunkCursor(count int) string {
	return base64.StdEncoding.EncodeToString([]byte(`{"i":` + strconv.Itoa(count) + `}`))
}

// parseChunkCursor returns the count a chunk cursor holds. A plain decimal
// count is read too, and anything else is 0, the start of the stream.
func parseChunkCursor(cursor string) int {
	if value, err := strconv.Atoi(cursor); err == nil {
		return max(value, 0)
	}
	raw, err := base64.StdEncoding.DecodeString(cursor)
	if err != nil {
		return 0
	}
	var position struct {
		I int `json:"i"`
	}
	if json.Unmarshal(raw, &position) != nil {
		return 0
	}
	return max(position.I, 0)
}

// checkID refuses an ID a caller supplied that is empty or holds ".", "/",
// "\", or a NUL byte, with ErrEventInvalid. No record is stored under one.
func checkID(kind, id string) error {
	if id != "" && !strings.ContainsAny(id, "./\\\x00") {
		return nil
	}
	shown := id
	if runes := []rune(shown); len(runes) > 48 {
		shown = string(runes[:48]) + "…"
	}
	return fmt.Errorf("%w: unsafe %s %q: it must not be empty or contain a dot, a slash, a backslash, or a NUL byte", worlds.ErrEventInvalid, kind, shown)
}

// checkRequest refuses, before the native core decides it, an event the
// World never appends.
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

// correlated reports whether an event of eventType belongs to the entity
// its correlation ID names.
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
