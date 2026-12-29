package postgresworld

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	"github.com/fxamacker/cbor/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const txAttempts = 5

var _ worlds.RunReadBatches = (*World)(nil)

// eventColumns are the columns scanEvent reads. Data is always read, since
// worlds.ResolveEventData keeps its metadata when payloads are omitted.
const eventColumns = "run_id, id, type, coalesce(correlation_id, ''), payload_cbor, created_at, coalesce(spec_version, 0), coalesce(resume_id, ''), consumed_through"

func (w *World) RunsGet(ctx context.Context, input worlds.RunsGetParams) (worlds.Run, error) {
	run, err := scanRun(w.pool.QueryRow(ctx, w.q(runSelect(input.ResolveData, "$2")+` WHERE r.id = $1`), input.RunID, w.now()))
	if errors.Is(err, pgx.ErrNoRows) {
		return worlds.Run{}, &worlds.RunNotFoundError{RunID: input.RunID}
	}
	return run, err
}

func (w *World) RunsGetMany(ctx context.Context, input worlds.RunsGetManyParams) ([]*worlds.Run, error) {
	ids := make([]string, len(input.RunIDs))
	for index, id := range input.RunIDs {
		ids[index] = string(id)
	}
	rows, err := w.pool.Query(ctx, w.q(runSelect(input.ResolveData, "$2")+` WHERE r.id = ANY($1)`), ids, w.now())
	if err != nil {
		return nil, err
	}
	found, err := collect(rows, scanRun)
	if err != nil {
		return nil, err
	}
	byID := make(map[worlds.RunID]*worlds.Run, len(found))
	for index := range found {
		byID[found[index].RunID] = &found[index]
	}
	runs := make([]*worlds.Run, len(input.RunIDs))
	for index, id := range input.RunIDs {
		// A run asked for twice gets its own copy each time.
		if run, ok := byID[id]; ok {
			runs[index] = new(*run)
		}
	}
	return runs, nil
}

func (w *World) RunsList(ctx context.Context, input worlds.RunsListParams) (worlds.PaginatedResponse[worlds.Run], error) {
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderDescending, 20)
	// An empty, non-nil status filter matches no runs. A nil one matches
	// every status.
	if input.Status != nil && len(input.Status) == 0 {
		return worlds.PaginatedResponse[worlds.Run]{Data: []worlds.Run{}}, nil
	}
	var q query
	if input.WorkflowName != "" {
		q.where("r.name = " + q.arg(input.WorkflowName))
	}
	if len(input.Status) > 0 {
		q.where("r.status::text = ANY(" + q.arg(statusStrings(input.Status)) + ")")
	}
	descending := input.Pagination.SortOrder == worlds.SortOrderDescending
	q.keyset(input.Pagination.Cursor, "r.id", descending)
	sql := runSelect(input.ResolveData, q.arg(w.now())) + q.clause() + order("r.id", descending) + q.limit(input.Pagination.Limit)
	rows, err := w.pool.Query(ctx, w.q(sql), q.args...)
	if err != nil {
		return worlds.PaginatedResponse[worlds.Run]{}, err
	}
	runs, err := collect(rows, scanRun)
	if err != nil {
		return worlds.PaginatedResponse[worlds.Run]{}, err
	}
	return keysetPage(runs, input.Pagination.Limit, func(run worlds.Run) string { return string(run.RunID) }), nil
}

func (w *World) RunsWaitForTerminalStatus(ctx context.Context, input worlds.RunsWaitForTerminalStatusParams) (worlds.Run, error) {
	// Re-read the run on every workflow_run_status notification for it and at
	// least every PollInterval.
	deadline := time.Now().Add(input.Timeout)
	for {
		wake, release := w.notifier.wait(channelRuns, string(input.RunID))
		run, err := w.RunsGet(ctx, worlds.RunsGetParams{RunID: input.RunID, ResolveData: input.ResolveData})
		remaining := time.Until(deadline)
		if err != nil || run.Status.Terminal() || input.Timeout <= 0 || remaining <= 0 {
			release()
			return run, err
		}
		timer := time.NewTimer(min(remaining, w.interval))
		select {
		case <-ctx.Done():
			release()
			return worlds.Run{}, ctx.Err()
		case <-wake:
		case <-timer.C:
		}
		release()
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
// decides it, in a transaction per run, so a failure leaves the other runs of the
// request deleted.
func (w *World) RunsDeleteDataMany(ctx context.Context, input worlds.RunsDeleteDataManyRequest) (worlds.RunsDeleteDataManyResult, error) {
	return runtime.DeleteRunsData(ctx, w, input)
}

func (w *World) StepsGet(ctx context.Context, input worlds.StepsGetParams) (worlds.Step, error) {
	step, err := scanStep(w.pool.QueryRow(ctx, w.q(stepSelect(input.ResolveData, "$3")+` WHERE s.run_id = $1 AND s.step_id = $2`), input.RunID, input.StepID, w.now()))
	if errors.Is(err, pgx.ErrNoRows) {
		return worlds.Step{}, worlds.ErrStepNotFound
	}
	return step, err
}

func (w *World) StepsList(ctx context.Context, input worlds.StepsListParams) (worlds.PaginatedResponse[worlds.Step], error) {
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderDescending, 20)
	var q query
	at := q.arg(w.now())
	q.where("s.run_id = " + q.arg(input.RunID))
	descending := input.Pagination.SortOrder == worlds.SortOrderDescending
	q.keyset(input.Pagination.Cursor, "s.step_id", descending)
	rows, err := w.pool.Query(ctx, w.q(stepSelect(input.ResolveData, at)+q.clause()+order("s.step_id", descending)+q.limit(input.Pagination.Limit)), q.args...)
	if err != nil {
		return worlds.PaginatedResponse[worlds.Step]{}, err
	}
	steps, err := collect(rows, scanStep)
	if err != nil {
		return worlds.PaginatedResponse[worlds.Step]{}, err
	}
	return keysetPage(steps, input.Pagination.Limit, func(step worlds.Step) string { return string(step.StepID) }), nil
}

// EventsCreateRun creates the run input describes, as the native core
// decides it. A run without a SpecVersion is created at the newest one the
// World's capabilities allow, so its calls can use them. A run
// Config.MetadataRetention deleted is not created again: it is deleted only
// once run creation refuses its ID as too old.
func (w *World) EventsCreateRun(ctx context.Context, input worlds.EventRunCreatedRequest) (worlds.EventResult, error) {
	if input.RunID == "" {
		return worlds.EventResult{}, fmt.Errorf("%w: a run needs an ID", worlds.ErrEventInvalid)
	}
	return runtime.CreateRun(ctx, w, input)
}

// EventsCreate appends input's event as the native core decides it. The
// events after SinceCursor are those the writer skipped, unless it gives
// EventCount. A resume sent without its payload's digest is recorded with
// it, as world-postgres records it, so a repeat of the resume with another
// payload is refused. A write to a run Config.MetadataRetention deleted, a
// resilient start included, is refused as one to a finished run.
func (w *World) EventsCreate(ctx context.Context, input worlds.EventsCreateParams) (worlds.EventResult, error) {
	if err := checkRequest(input.RunID, input.Event); err != nil {
		return worlds.EventResult{}, err
	}
	if input.ResumeID != "" && input.ResumePayloadDigest == "" && input.Event.EventType == worlds.EventTypeHookReceived {
		input.ResumePayloadDigest = worlds.ResumeDigest(worlds.DecodeHookReceived(input.Event.Data))
	}
	return runtime.CreateEvent(ctx, w, input)
}

// EventsCreateBatch appends input's events as the native core decides
// them, in one transaction. A batch to a run Config.MetadataRetention
// deleted is refused as its first event alone would be.
func (w *World) EventsCreateBatch(ctx context.Context, input worlds.EventsCreateBatchParams) (worlds.EventBatchResult, error) {
	for _, event := range input.Events {
		if err := checkRequest(input.RunID, event); err != nil {
			return worlds.EventBatchResult{}, err
		}
	}
	return runtime.CreateEventBatch(ctx, w, input)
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

func (w *World) HooksGet(ctx context.Context, input worlds.HooksGetParams) (worlds.Hook, error) {
	hook, err := scanHook(w.pool.QueryRow(ctx, w.q(`SELECT `+hookColumns(input.ResolveData)+` FROM workflow.workflow_hooks h`+hookJoin(input.ResolveData, "$2")+` WHERE h.hook_id = $1 AND `+hookAvailable("$2")), input.HookID, w.now()))
	if errors.Is(err, pgx.ErrNoRows) {
		return worlds.Hook{}, &worlds.HookNotFoundError{Token: string(input.HookID)}
	}
	return hook, err
}

func (w *World) HooksGetByToken(ctx context.Context, input worlds.HooksGetByTokenParams) (worlds.Hook, error) {
	// The hook that claims the token answers while it is readable. An
	// expired retention counts as released without writing: the hook's row
	// goes with the next claim of its token.
	hook, err := scanHook(w.pool.QueryRow(ctx, w.q(`SELECT `+hookColumns(input.ResolveData)+` FROM workflow.workflow_hooks h`+hookJoin(input.ResolveData, "$2")+` WHERE h.token = $1 AND h.claims_token AND `+hookAvailable("$2")), input.Token, w.now()))
	if errors.Is(err, pgx.ErrNoRows) {
		return worlds.Hook{}, &worlds.HookNotFoundError{Token: input.Token}
	}
	return hook, err
}

func (w *World) HooksList(ctx context.Context, input worlds.HooksListParams) (worlds.PaginatedResponse[worlds.Hook], error) {
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderAscending, 100)
	var q query
	at := q.arg(w.now())
	q.where(hookAvailable(at))
	if input.RunID != "" {
		q.where("h.run_id = " + q.arg(input.RunID))
	}
	descending := input.Pagination.SortOrder == worlds.SortOrderDescending
	q.keyset(input.Pagination.Cursor, "h.hook_id", descending)
	rows, err := w.pool.Query(ctx, w.q(`SELECT `+hookColumns(input.ResolveData)+` FROM workflow.workflow_hooks h`+hookJoin(input.ResolveData, at)+q.clause()+order("h.hook_id", descending)+q.limit(input.Pagination.Limit)), q.args...)
	if err != nil {
		return worlds.PaginatedResponse[worlds.Hook]{}, err
	}
	hooks, err := collect(rows, scanHook)
	if err != nil {
		return worlds.PaginatedResponse[worlds.Hook]{}, err
	}
	return keysetPage(hooks, input.Pagination.Limit, func(hook worlds.Hook) string { return string(hook.HookID) }), nil
}

// inTx runs fn in a transaction and retries serialization failures and
// deadlocks, which Postgres may raise between concurrent row-locking writers.
// The notifications fn queues with notify are sent once it commits.
func (w *World) inTx(ctx context.Context, fn func(pgx.Tx) error) error {
	for attempt := 1; ; attempt++ {
		var tx *notifyingTx
		err := pgx.BeginFunc(ctx, w.pool, func(inner pgx.Tx) error {
			tx = &notifyingTx{Tx: inner}
			return fn(tx)
		})
		if err == nil {
			w.announce(ctx, tx.pending)
		}
		if err == nil || attempt == txAttempts || !retryable(err) {
			return err
		}
		timer := time.NewTimer(time.Duration(attempt*attempt) * 5 * time.Millisecond)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// now returns the time the World decides calls by, Config.Now, at the
// microsecond precision Postgres stores.
func (w *World) now() time.Time { return w.clock().UTC().Truncate(time.Microsecond) }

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

func (w *World) runExists(ctx context.Context, runID worlds.RunID) error {
	var exists bool
	if err := w.pool.QueryRow(ctx, w.q(`SELECT EXISTS (SELECT 1 FROM workflow.workflow_runs WHERE id = $1)`), runID).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		return &worlds.RunNotFoundError{RunID: runID}
	}
	return nil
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
			return worlds.PaginatedResponse[worlds.Event]{}, invalidCursor(pagination.Cursor)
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

// query accumulates WHERE conditions and positional arguments.
type query struct {
	conditions []string
	args       []any
}

func (q *query) arg(value any) string {
	q.args = append(q.args, value)
	return "$" + strconv.Itoa(len(q.args))
}

func (q *query) where(condition string) { q.conditions = append(q.conditions, condition) }

func (q *query) clause() string {
	if len(q.conditions) == 0 {
		return ""
	}
	return " WHERE " + strings.Join(q.conditions, " AND ")
}

// limit returns a LIMIT clause fetching one extra row to detect HasMore.
func (q *query) limit(limit int) string {
	if limit <= 0 {
		return ""
	}
	return " LIMIT " + q.arg(limit+1)
}

// keyset adds the condition continuing after cursor, the last returned ID,
// for rows ordered by id, ascending or descending.
func (q *query) keyset(cursor string, id string, descending bool) {
	if cursor == "" {
		return
	}
	operator := ">"
	if descending {
		operator = "<"
	}
	q.where(id + " " + operator + " " + q.arg(cursor))
}

// resumeContext is a hook's resume_context: the part of its run that
// addresses the deliveries its payloads queue, as CBOR.
type resumeContext struct {
	DeploymentID        string            `cbor:"deploymentId"`
	WorkflowName        string            `cbor:"workflowName"`
	EncryptionPublicKey string            `cbor:"encryptionPublicKey,omitempty"`
	RunSpecVersion      int               `cbor:"runSpecVersion,omitempty"`
	WorkflowCoreVersion string            `cbor:"workflowCoreVersion,omitempty"`
	NodeVersion         string            `cbor:"nodeVersion,omitempty"`
	TraceCarrier        map[string]string `cbor:"traceCarrier,omitempty"`
}

func retryable(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && (pgErr.Code == "40001" || pgErr.Code == "40P01")
}

func utc(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	result := value.UTC()
	return &result
}

// order returns the ORDER BY of rows listed by id. Run, step, and hook IDs
// end in a ULID, so it is the order they were minted in.
func order(id string, descending bool) string {
	if descending {
		return " ORDER BY " + id + " DESC"
	}
	return " ORDER BY " + id
}

// keysetPage trims the extra row fetched by query.limit and sets the cursor
// to the last returned row's ID, on the last page too.
func keysetPage[T any](values []T, limit int, id func(T) string) worlds.PaginatedResponse[T] {
	page := worlds.PaginatedResponse[T]{Data: values}
	if limit > 0 && len(values) > limit {
		page.Data, page.HasMore = values[:limit], true
	}
	if len(page.Data) > 0 {
		page.Cursor = id(page.Data[len(page.Data)-1])
	}
	return page
}

// offsetPage pages an in-memory slice with a decimal offset cursor.
func offsetPage[T any](values []T, pagination worlds.PaginationOptions) (worlds.PaginatedResponse[T], error) {
	start := 0
	if pagination.Cursor != "" {
		value, err := strconv.Atoi(pagination.Cursor)
		if err != nil || value < 0 {
			return worlds.PaginatedResponse[T]{}, invalidCursor(pagination.Cursor)
		}
		start = min(value, len(values))
	}
	end := len(values)
	if pagination.Limit > 0 {
		end = min(start+pagination.Limit, len(values))
	}
	result := worlds.PaginatedResponse[T]{Data: values[start:end], HasMore: end < len(values)}
	if end > start {
		result.Cursor = strconv.Itoa(end)
	}
	return result, nil
}

func collect[T any](rows pgx.Rows, scan func(pgx.Row) (T, error)) ([]T, error) {
	defer rows.Close()
	values := []T{}
	for rows.Next() {
		value, err := scan(rows)
		if err != nil {
			return nil, err
		}
		values = append(values, value)
	}
	return values, rows.Err()
}

// invalidCursor returns the error of a page asked for at cursor, which the
// World did not write.
func invalidCursor(cursor string) error {
	return fmt.Errorf("%w: cursor %q", worlds.ErrInvalidArgument, cursor)
}

// runSelect selects runs as r with their payloads joined from the event log:
// the input from run_created in slot 1 and the output or error from the
// result slot. ResolveDataNone joins only a run_failed result, for the error.
// at is the parameter holding the current time.
func runSelect(resolve worlds.ResolveData, at string) string {
	// Payloads read as NULL once the run's expired_at has passed.
	live := runLive("r.id", at)
	input, result, join := "ie.payload_cbor", "re.payload_cbor", " LEFT JOIN workflow.workflow_events ie ON ie.run_id = r.id AND ie.id = '"+string(worlds.EventIDForSlot(1))+"'"+live
	if resolve == worlds.ResolveDataNone {
		input, result, join = "NULL::bytea", "CASE WHEN re.type = '"+string(worlds.EventTypeRunFailed)+"' THEN re.payload_cbor END", ""
	}
	return "SELECT r.id, r.name, r.status::text, " + input + ", re.type, " + result + ", r.attributes, r.deployment_id, coalesce(r.encryption_public_key, ''), coalesce(r.error_code, ''), coalesce(r.spec_version, 0), r.created_at, r.updated_at, r.started_at, r.completed_at, r.expired_at, r.execution_context_cbor, r.start_hook_cbor" +
		" FROM workflow.workflow_runs r" + join + " LEFT JOIN workflow.workflow_events re ON re.run_id = r.id AND re.id = " + slotID("r.result_slot") + live
}

// slotID is the SQL of the event ID of the slot in column.
func slotID(column string) string {
	return "'evnt_' || lpad(" + column + "::text, 26, '0')"
}

func scanRun(row pgx.Row) (worlds.Run, error) {
	var run worlds.Run
	var attributes, input, result, executionContext, startHook []byte
	var resultType *worlds.EventType
	if err := row.Scan(&run.RunID, &run.WorkflowName, &run.Status, &input, &resultType, &result, &attributes, &run.DeploymentID, &run.EncryptionPublicKey, &run.ErrorCode, &run.SpecVersion, &run.CreatedAt, &run.UpdatedAt, &run.StartedAt, &run.CompletedAt, &run.ExpiredAt, &executionContext, &startHook); err != nil {
		return worlds.Run{}, err
	}
	if len(startHook) > 0 {
		if err := cborDecoding.Unmarshal(startHook, &run.StartHook); err != nil {
			return worlds.Run{}, err
		}
		// A fractional epoch time reads back to the millisecond it was.
		if until := run.StartHook.TokenRetentionUntil; until != nil {
			rounded := until.Round(time.Millisecond).UTC()
			run.StartHook.TokenRetentionUntil = &rounded
		}
	}
	if input != nil {
		data := input
		run.Input = worlds.EventPayload(worlds.Event{EventType: worlds.EventTypeRunCreated, Data: data})
	}
	if resultType != nil && result != nil {
		data := result
		payload := worlds.EventPayload(worlds.Event{EventType: *resultType, Data: data})
		if *resultType == worlds.EventTypeRunCompleted {
			run.Output = payload
		} else {
			run.Error = payload
		}
	}
	run.Attributes = map[string]string{}
	if err := json.Unmarshal(attributes, &run.Attributes); err != nil {
		return worlds.Run{}, err
	}
	if len(executionContext) > 0 {
		if err := cborDecoding.Unmarshal(executionContext, &run.ExecutionContext); err != nil {
			return worlds.Run{}, err
		}
	}
	run.CreatedAt, run.UpdatedAt = run.CreatedAt.UTC(), run.UpdatedAt.UTC()
	run.StartedAt, run.CompletedAt, run.ExpiredAt = utc(run.StartedAt), utc(run.CompletedAt), utc(run.ExpiredAt)
	return run, nil
}

func statusStrings(values []worlds.Status) []string {
	result := make([]string, len(values))
	for i, value := range values {
		result[i] = string(value)
	}
	return result
}

// stepSelect selects steps as s with their payloads joined from the event
// log: the input from the event that created the step, the output from its
// step_completed, and the error from its latest step_failed or
// step_retrying. ResolveDataNone joins only the error. at is the parameter
// holding the current time.
func stepSelect(resolve worlds.ResolveData, at string) string {
	input, output := "ie.type, ie.payload_cbor", "oe.payload_cbor"
	join := " LEFT JOIN workflow.workflow_events ie ON ie.run_id = s.run_id AND ie.id = " + slotID("s.input_slot") + runLive("s.run_id", at) +
		" LEFT JOIN workflow.workflow_events oe ON oe.run_id = s.run_id AND oe.id = " + slotID("s.output_slot") + runLive("s.run_id", at)
	if resolve == worlds.ResolveDataNone {
		input, output, join = "NULL::varchar, NULL::bytea", "NULL::bytea", ""
	}
	return "SELECT s.run_id, s.step_id, s.step_name, s.status::text, " + input + ", " + output + ", ee.type, ee.payload_cbor, s.attempt, s.created_at, s.updated_at, s.started_at, s.completed_at, s.retry_after, coalesce(s.spec_version, 0)" +
		" FROM workflow.workflow_steps s" + join + " LEFT JOIN workflow.workflow_events ee ON ee.run_id = s.run_id AND ee.id = " + slotID("s.error_slot") + runLive("s.run_id", at)
}

func scanStep(row pgx.Row) (worlds.Step, error) {
	var step worlds.Step
	var input, output, failure []byte
	var inputType, errorType *worlds.EventType
	if err := row.Scan(&step.RunID, &step.StepID, &step.StepName, &step.Status, &inputType, &input, &output, &errorType, &failure, &step.Attempt, &step.CreatedAt, &step.UpdatedAt, &step.StartedAt, &step.CompletedAt, &step.RetryAfter, &step.SpecVersion); err != nil {
		return worlds.Step{}, err
	}
	if inputType != nil && input != nil {
		// The input slot holds a step_created, or the step_started that
		// created an inline step.
		data := input
		step.Input = worlds.EventPayload(worlds.Event{EventType: *inputType, Data: data})
	}
	if output != nil {
		data := output
		step.Output = worlds.EventPayload(worlds.Event{EventType: worlds.EventTypeStepCompleted, Data: data})
	}
	if errorType != nil && failure != nil {
		data := failure
		step.Error = worlds.EventPayload(worlds.Event{EventType: *errorType, Data: data})
	}
	step.CreatedAt, step.UpdatedAt = step.CreatedAt.UTC(), step.UpdatedAt.UTC()
	step.StartedAt, step.CompletedAt, step.RetryAfter = utc(step.StartedAt), utc(step.CompletedAt), utc(step.RetryAfter)
	return step, nil
}

// checkRequest refuses, before the native core decides it, an event the
// World never appends.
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

// hookAvailable is the condition on hooks h under which a hook is readable
// at the time the argument at names: while its token retention lasts or its
// run is unfinished.
func hookAvailable(at string) string {
	return "(h.token_retention_until > " + at + " OR EXISTS (SELECT 1 FROM workflow.workflow_runs ar WHERE ar.id = h.run_id AND ar.status IN ('pending', 'running')))"
}

// hookColumns are the columns scanHook reads from hooks as h, with the
// metadata from the event hookJoin joins, unless resolve is ResolveDataNone.
func hookColumns(resolve worlds.ResolveData) string {
	metadata := "me.type, me.payload_cbor"
	if resolve == worlds.ResolveDataNone {
		metadata = "NULL::varchar, NULL::bytea"
	}
	return "h.hook_id, h.run_id, h.resume_context, h.token, " + metadata + ", coalesce(h.is_webhook, false), coalesce(h.is_system, false), h.created_at, h.token_retention_until, h.claimed_from, coalesce(h.spec_version, 0)"
}

// hookJoin joins the event holding the hook's metadata, its hook_created or
// its run's run_created for a start hook, unless resolve is
// ResolveDataNone. at is the parameter holding the current time.
func hookJoin(resolve worlds.ResolveData, at string) string {
	if resolve == worlds.ResolveDataNone {
		return ""
	}
	return " LEFT JOIN workflow.workflow_events me ON me.run_id = h.run_id AND me.id = 'evnt_' || lpad(h.metadata_slot::text, 26, '0')" + runLive("h.run_id", at)
}

func scanHook(row pgx.Row) (worlds.Hook, error) {
	var hook worlds.Hook
	var metadataType *worlds.EventType
	var resume, metadata, claimed []byte
	if err := row.Scan(&hook.HookID, &hook.RunID, &resume, &hook.Token, &metadataType, &metadata, &hook.IsWebhook, &hook.IsSystem, &hook.CreatedAt, &hook.TokenRetentionUntil, &claimed, &hook.SpecVersion); err != nil {
		return worlds.Hook{}, err
	}
	if len(resume) > 0 {
		var decoded resumeContext
		if err := cbor.Unmarshal(resume, &decoded); err != nil {
			return worlds.Hook{}, fmt.Errorf("workflow/postgres: hook %s resume_context: %w", hook.HookID, err)
		}
		hook.ResumeContext = worlds.HookResumeContext(decoded)
	}
	if metadataType != nil && metadata != nil {
		data := metadata
		if *metadataType == worlds.EventTypeRunCreated {
			// A start hook's metadata is in its run's run_created.
			if start := worlds.RunStartHook(data); start != nil {
				hook.Metadata = start.Metadata
			}
		} else {
			hook.Metadata = worlds.EventPayload(worlds.Event{EventType: *metadataType, Data: data})
		}
	}
	if len(claimed) > 0 {
		if err := cborDecoding.Unmarshal(claimed, &hook.ClaimedFrom); err != nil {
			return worlds.Hook{}, err
		}
	}
	hook.CreatedAt, hook.TokenRetentionUntil = hook.CreatedAt.UTC(), utc(hook.TokenRetentionUntil)
	return hook, nil
}

// encodeResumeContext returns a hook's resume_context.
func encodeResumeContext(resume worlds.HookResumeContext) []byte {
	encoded, err := cbor.Marshal(resumeContext(resume))
	if err != nil {
		panic(err) // A struct of strings, an int and a string map always encodes.
	}
	return encoded
}
