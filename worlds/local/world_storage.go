package localworld

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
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

var _ worlds.RunReadBatches = (*World)(nil)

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

// RunsDeleteDataMany deletes the data of each run as the native core
// decides it, in a write transaction per run.
func (w *World) RunsDeleteDataMany(ctx context.Context, input worlds.RunsDeleteDataManyRequest) (worlds.RunsDeleteDataManyResult, error) {
	if _, err := w.usable(); err != nil {
		return worlds.RunsDeleteDataManyResult{}, err
	}
	return runtime.DeleteRunsData(ctx, w, input)
}

// StepsGet and StepsList read a run's steps whatever its tag: only runs are
// scoped by tag.
func (w *World) StepsGet(ctx context.Context, input worlds.StepsGetParams) (worlds.Step, error) {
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
		step, err = stepView(*record, s.committed(input.RunID), input.ResolveData)
		return err
	})
	return step, err
}

func (w *World) StepsList(ctx context.Context, input worlds.StepsListParams) (worlds.PaginatedResponse[worlds.Step], error) {
	if err := checkID("run ID", string(input.RunID)); err != nil {
		return worlds.PaginatedResponse[worlds.Step]{}, err
	}
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderDescending, 20)
	var page worlds.PaginatedResponse[worlds.Step]
	err := w.read(ctx, func(s *store) error {
		records, err := s.listSteps(input.RunID)
		if err != nil {
			return err
		}
		steps := make([]worlds.Step, 0, len(records))
		for _, record := range records {
			step, err := stepView(record, s.committed(input.RunID), input.ResolveData)
			if err != nil {
				return err
			}
			steps = append(steps, step)
		}
		page = entityPage(steps, input.Pagination, func(step worlds.Step) (time.Time, string) { return step.CreatedAt, string(step.StepID) })
		return nil
	})
	return page, err
}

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

func (w *World) HooksGet(ctx context.Context, input worlds.HooksGetParams) (worlds.Hook, error) {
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
		hook, err = hookView(*record, s.committed(record.RunID), input.ResolveData)
		return err
	})
	return hook, err
}

func (w *World) HooksGetByToken(ctx context.Context, input worlds.HooksGetByTokenParams) (worlds.Hook, error) {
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
		hook, err = hookView(*record, s.committed(record.RunID), input.ResolveData)
		return err
	})
	return hook, err
}

func (w *World) HooksList(ctx context.Context, input worlds.HooksListParams) (worlds.PaginatedResponse[worlds.Hook], error) {
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderAscending, 20)
	var page worlds.PaginatedResponse[worlds.Hook]
	err := w.read(ctx, func(s *store) error {
		records, err := s.listHooks(input.RunID)
		if err != nil {
			return err
		}
		hooks := make([]worlds.Hook, 0, len(records))
		now := w.clock()
		for _, record := range records {
			if available, err := s.hookAvailable(record, now); err != nil {
				return err
			} else if !available {
				continue
			}
			hook, err := hookView(record, s.committed(record.RunID), input.ResolveData)
			if err != nil {
				return err
			}
			hooks = append(hooks, hook)
		}
		page = entityPage(hooks, input.Pagination, func(hook worlds.Hook) (time.Time, string) { return hook.CreatedAt, string(hook.HookID) })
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

// The run, step, and hook views hold no payloads. The event log is their only
// copy: a view records the slot of each event holding one, and reads load it
// with worlds.EventPayload. A slot of 0 means no such event.

// runRecord is the materialized run. Its view is its row's doc, the CBOR of
// the protocol's run, and EventCount, SeqInBand and its slots are columns of
// the row. The run's input is always in slot 1, its run_created event.
type runRecord struct {
	worlds.Run
	EventCount int
	SeqInBand  int
	// OutputSlot is the run_completed event.
	OutputSlot int
	// ErrorSlot is the run_failed event.
	ErrorSlot int
}

// stepRecord is the materialized step. Its view is its row's doc, the CBOR
// of the protocol's step, and its slots are columns of the row. InputSlot is
// its step_created event, or the step_started that created an inline step.
// OutputSlot is its step_completed, and ErrorSlot its latest step_failed or
// step_retrying, which a step_completed keeps.
type stepRecord struct {
	worlds.Step
	InputSlot  int
	OutputSlot int
	ErrorSlot  int
}

// hookRecord is the materialized hook. MetadataSlot is its hook_created event
// in the hook's own run.
type hookRecord struct {
	worlds.Hook
	MetadataSlot int `json:"metadataSlot,omitempty"`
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

// eventLoader returns the event in a run's slot, or false for slot 0.
type eventLoader func(slot int) (worlds.Event, bool, error)

// payload returns the payload of the event in slot, or nil for slot 0.
func (load eventLoader) payload(slot int) ([]byte, error) {
	event, ok, err := load(slot)
	if !ok || err != nil {
		return nil, err
	}
	return worlds.EventPayload(event), nil
}

// committed loads a run's committed events.
func (s *store) committed(runID worlds.RunID) eventLoader {
	return func(slot int) (worlds.Event, bool, error) { return s.readEvent(runID, slot) }
}

// hookAvailable reports whether a hook's row is readable at now: one that
// is not disposed, while its run is unfinished or its token retention
// lasts.
func (s *store) hookAvailable(record hookRecord, now time.Time) (bool, error) {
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

// runView returns the run with its payloads loaded from its events.
// ResolveDataNone leaves out the input and output.
func runView(record runRecord, load eventLoader, resolve worlds.ResolveData) (worlds.Run, error) {
	value := record.Run
	value.Input, value.Output, value.Error = nil, nil, nil
	value.Attributes = maps.Clone(value.Attributes)
	if value.Attributes == nil {
		value.Attributes = map[string]string{}
	}
	var err error
	if resolve != worlds.ResolveDataNone {
		if value.Input, err = load.payload(1); err != nil {
			return worlds.Run{}, err
		}
		if value.Output, err = load.payload(record.OutputSlot); err != nil {
			return worlds.Run{}, err
		}
	}
	if value.Error, err = load.payload(record.ErrorSlot); err != nil {
		return worlds.Run{}, err
	}
	return value, nil
}

// stepView returns the step with its payloads loaded from its events.
// ResolveDataNone leaves out the input and output.
func stepView(record stepRecord, load eventLoader, resolve worlds.ResolveData) (worlds.Step, error) {
	value := record.Step
	value.Input, value.Output, value.Error = nil, nil, nil
	var err error
	if resolve != worlds.ResolveDataNone {
		if value.Input, err = load.payload(record.InputSlot); err != nil {
			return worlds.Step{}, err
		}
		if value.Output, err = load.payload(record.OutputSlot); err != nil {
			return worlds.Step{}, err
		}
	}
	if value.Error, err = load.payload(record.ErrorSlot); err != nil {
		return worlds.Step{}, err
	}
	return value, nil
}

// hookView returns the hook with its metadata loaded from hook_created.
// ResolveDataNone leaves out the metadata.
func hookView(record hookRecord, load eventLoader, resolve worlds.ResolveData) (worlds.Hook, error) {
	value := record.Hook
	value.Metadata = nil
	if resolve == worlds.ResolveDataNone {
		return value, nil
	}
	if value.HookID == worlds.StartHookID(value.RunID) {
		// A start hook's metadata is in its run's run_created.
		event, ok, err := load(1)
		if ok && err == nil {
			if start := worlds.RunStartHook(event.Data); start != nil {
				value.Metadata = start.Metadata
			}
		}
		return value, err
	}
	var err error
	value.Metadata, err = load.payload(record.MetadataSlot)
	return value, err
}

// entityCursor is the cursor of a run, step, or hook page: the creation time
// and ID of its last record, as "<time>|<id>".
func entityCursor(at time.Time, id string) string {
	return at.UTC().Format(cursorTime) + "|" + id
}

// parseEntityCursor returns the creation time, in milliseconds, and the ID an
// entity cursor names. A cursor without an ID names every record of its
// time, and one whose time does not parse is no cursor.
func parseEntityCursor(cursor string) (int64, string, bool) {
	if cursor == "" {
		return 0, "", false
	}
	parts := strings.Split(cursor, "|")
	at, err := time.Parse(time.RFC3339Nano, parts[0])
	if err != nil {
		return 0, "", false
	}
	id := ""
	if len(parts) > 1 {
		id = parts[1]
	}
	return at.UnixMilli(), id, true
}

// entityPage sorts values by creation time in milliseconds, then ID, in the
// requested order, and returns the page after the cursor. A cursor that does
// not parse starts from the first page.
func entityPage[T any](values []T, pagination worlds.PaginationOptions, key func(T) (time.Time, string)) worlds.PaginatedResponse[T] {
	descending := pagination.SortOrder == worlds.SortOrderDescending
	compare := func(at int64, id string, value T) int {
		valueAt, valueID := key(value)
		order := cmp.Compare(valueAt.UnixMilli(), at)
		if order == 0 && id != "" {
			order = strings.Compare(valueID, id)
		}
		if descending {
			return -order
		}
		return order
	}
	slices.SortFunc(values, func(a, b T) int {
		at, id := key(a)
		// compare orders its value against a's key, so b after a is positive.
		return -compare(at.UnixMilli(), id, b)
	})
	start := 0
	if at, id, ok := parseEntityCursor(pagination.Cursor); ok {
		start = len(values)
		for index, value := range values {
			if compare(at, id, value) > 0 {
				start = index
				break
			}
		}
	}
	end := len(values)
	if pagination.Limit > 0 {
		end = min(start+pagination.Limit, len(values))
	}
	page := worlds.PaginatedResponse[T]{Data: values[start:end], HasMore: end < len(values)}
	if page.Data == nil {
		page.Data = []T{}
	}
	// The last page's cursor resumes after it.
	if end > start {
		page.Cursor = entityCursor(key(values[end-1]))
	}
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

func matchesRun(run worlds.Run, workflowName string, statuses []worlds.Status) bool {
	return (workflowName == "" || run.WorkflowName == workflowName) && (len(statuses) == 0 || slices.Contains(statuses, run.Status))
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
