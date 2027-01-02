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
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const txAttempts = 5

// eventColumns are the columns scanEvent reads. Data is always read, since
// worlds.ResolveEventData keeps its metadata when payloads are omitted.
const eventColumns = "run_id, id, type, coalesce(correlation_id, ''), payload_cbor, created_at, coalesce(spec_version, 0), coalesce(resume_id, ''), consumed_through"

func (w *World) RunsGet(ctx context.Context, input worlds.RunsGetInput) (worlds.Run, error) {
	run, err := scanRun(w.pool.QueryRow(ctx, w.q(runSelect(input.ResolveData)+` WHERE r.id = $1`), input.RunID))
	if errors.Is(err, pgx.ErrNoRows) {
		return worlds.Run{}, &worlds.RunNotFoundError{RunID: input.RunID}
	}
	return run, err
}

func (w *World) RunsGetMany(ctx context.Context, input worlds.RunsGetManyInput) ([]*worlds.Run, error) {
	ids := make([]string, len(input.RunIDs))
	for index, id := range input.RunIDs {
		ids[index] = string(id)
	}
	rows, err := w.pool.Query(ctx, w.q(runSelect(input.ResolveData)+` WHERE r.id = ANY($1)`), ids)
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

func (w *World) RunsList(ctx context.Context, input worlds.RunsListInput) (worlds.PaginatedResponse[worlds.Run], error) {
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
		q.status("r.status", input.Status)
	}
	descending := input.Pagination.SortOrder == worlds.SortOrderDescending
	q.keyset(input.Pagination.Cursor, "r.id", descending)
	sql := runSelect(input.ResolveData) + q.clause() + order("r.id", descending) + q.limit(input.Pagination.Limit)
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

func (w *World) RunsWaitForTerminalStatus(ctx context.Context, input worlds.RunsWaitForTerminalStatusInput) (worlds.Run, error) {
	// Re-read the run on every workflow_run_status notification for it and at
	// least every PollInterval.
	deadline := time.Now().Add(input.Timeout)
	for {
		wake, release := w.notifier.wait(channelRuns, string(input.RunID))
		run, err := w.RunsGet(ctx, worlds.RunsGetInput{RunID: input.RunID, ResolveData: input.ResolveData})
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

// RunsSetAttributes updates the run's row under the run's lock. As in the
// Workflow SDK's Postgres World, it appends no event.
func (w *World) RunsSetAttributes(ctx context.Context, input worlds.RunsSetAttributesInput) (worlds.RunsSetAttributesResult, error) {
	var result worlds.RunsSetAttributesResult
	err := w.inTx(ctx, func(tx pgx.Tx) error {
		if err := w.lockRecord(ctx, tx, lockOfRun, string(input.RunID)); err != nil {
			return err
		}
		var stored []byte
		err := tx.QueryRow(ctx, w.q(`SELECT attributes FROM workflow.workflow_runs WHERE id = $1`), input.RunID).Scan(&stored)
		if errors.Is(err, pgx.ErrNoRows) {
			return &worlds.RunNotFoundError{RunID: input.RunID}
		}
		if err != nil {
			return err
		}
		var attributes map[string]string
		if err := json.Unmarshal(stored, &attributes); err != nil {
			return err
		}
		if result.Attributes, err = runtime.ChangeAttributes(attributes, input); err != nil {
			return err
		}
		encoded, err := json.Marshal(result.Attributes)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, w.q(`UPDATE workflow.workflow_runs SET attributes = $2, updated_at = $3 WHERE id = $1`), input.RunID, encoded, w.now())
		return err
	})
	if err != nil {
		return worlds.RunsSetAttributesResult{}, err
	}
	return result, nil
}

// RunsDeleteDataMany deletes the data of each run as the native core
// decides it, in a transaction per run, so a failure leaves the other runs of the
// request deleted.
func (w *World) RunsDeleteDataMany(ctx context.Context, input worlds.RunsDeleteDataManyInput) (worlds.RunsDeleteDataManyResult, error) {
	return runtime.DeleteRunsData(ctx, w, input)
}

func (w *World) StepsGet(ctx context.Context, input worlds.StepsGetInput) (worlds.Step, error) {
	step, err := scanStep(w.pool.QueryRow(ctx, w.q(stepSelect(input.ResolveData)+` WHERE s.run_id = $1 AND s.step_id = $2`), input.RunID, input.StepID))
	if errors.Is(err, pgx.ErrNoRows) {
		return worlds.Step{}, worlds.ErrStepNotFound
	}
	return step, err
}

func (w *World) StepsList(ctx context.Context, input worlds.StepsListInput) (worlds.PaginatedResponse[worlds.Step], error) {
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderDescending, 20)
	var q query
	q.where("s.run_id = " + q.arg(input.RunID))
	descending := input.Pagination.SortOrder == worlds.SortOrderDescending
	q.keyset(input.Pagination.Cursor, "s.step_id", descending)
	rows, err := w.pool.Query(ctx, w.q(stepSelect(input.ResolveData)+q.clause()+order("s.step_id", descending)+q.limit(input.Pagination.Limit)), q.args...)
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
func (w *World) EventsCreateRun(ctx context.Context, input worlds.EventsCreateRunInput) (worlds.EventResult, error) {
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
func (w *World) EventsCreate(ctx context.Context, input worlds.EventsCreateInput) (worlds.EventResult, error) {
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
func (w *World) EventsCreateBatch(ctx context.Context, input worlds.EventsCreateBatchInput) (worlds.EventBatchResult, error) {
	for _, event := range input.Events {
		if err := checkRequest(input.RunID, event); err != nil {
			return worlds.EventBatchResult{}, err
		}
	}
	return runtime.CreateEventBatch(ctx, w, input)
}

func (w *World) EventsGet(ctx context.Context, input worlds.EventsGetInput) (worlds.Event, error) {
	if _, err := worlds.EventSlot(input.EventID); err == nil {
		event, err := scanEvent(w.pool.QueryRow(ctx, w.q(`SELECT `+eventColumns+` FROM workflow.workflow_events WHERE run_id = $1 AND id = $2`), input.RunID, input.EventID))
		if err == nil {
			event.Data = worlds.ResolveEventData(event.EventType, event.Data, input.ResolveData)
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
func (w *World) EventsList(ctx context.Context, input worlds.EventsListInput) (worlds.EventsListResponse, error) {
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

func (w *World) EventsListByCorrelationID(ctx context.Context, input worlds.EventsListByCorrelationIDInput) (worlds.PaginatedResponse[worlds.Event], error) {
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderAscending, 100)
	return w.listEvents(ctx, input.RunID, &input.CorrelationID, input.Pagination, input.ResolveData)
}

func (w *World) HooksGet(ctx context.Context, input worlds.HooksGetInput) (worlds.Hook, error) {
	hook, err := scanHook(w.pool.QueryRow(ctx, w.q(hookSelect(input.ResolveData)+` WHERE h.hook_id = $1 AND `+hookAvailable("$2")), input.HookID, w.now()))
	if errors.Is(err, pgx.ErrNoRows) {
		return worlds.Hook{}, &worlds.HookNotFoundError{Token: string(input.HookID)}
	}
	return hook, err
}

func (w *World) HooksGetByToken(ctx context.Context, input worlds.HooksGetByTokenInput) (worlds.Hook, error) {
	// The hook that claims the token answers while it is readable. An
	// expired retention counts as released without writing: the hook's row
	// goes with the next claim of its token.
	hook, err := scanHook(w.pool.QueryRow(ctx, w.q(hookSelect(input.ResolveData)+` WHERE h.token = $1 AND h.claims_token AND `+hookAvailable("$2")), input.Token, w.now()))
	if errors.Is(err, pgx.ErrNoRows) {
		return worlds.Hook{}, &worlds.HookNotFoundError{Token: input.Token}
	}
	return hook, err
}

func (w *World) HooksList(ctx context.Context, input worlds.HooksListInput) (worlds.PaginatedResponse[worlds.Hook], error) {
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderAscending, 100)
	var q query
	at := q.arg(w.now())
	q.where(hookAvailable(at))
	if input.RunID != "" {
		q.where("h.run_id = " + q.arg(input.RunID))
	}
	descending := input.Pagination.SortOrder == worlds.SortOrderDescending
	q.keyset(input.Pagination.Cursor, "h.hook_id", descending)
	rows, err := w.pool.Query(ctx, w.q(hookSelect(input.ResolveData)+q.clause()+order("h.hook_id", descending)+q.limit(input.Pagination.Limit)), q.args...)
	if err != nil {
		return worlds.PaginatedResponse[worlds.Hook]{}, err
	}
	hooks, err := collect(rows, scanHook)
	if err != nil {
		return worlds.PaginatedResponse[worlds.Hook]{}, err
	}
	return keysetPage(hooks, input.Pagination.Limit, func(hook worlds.Hook) string { return string(hook.HookID) }), nil
}

// inTx runs fn in a transaction and retries serialization failures,
// deadlocks and lost races on a unique index, which Postgres may raise
// between concurrent writers.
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

// status adds the condition that column is one of statuses, each an argument
// of the column's enum type: the status index doesn't serve a condition on the
// column's text. Postgres refuses an unknown status.
func (q *query) status(column string, statuses []worlds.Status) {
	values := make([]string, len(statuses))
	for i, status := range statuses {
		values[i] = q.arg(string(status)) + "::workflow.status"
	}
	q.where(column + " IN (" + strings.Join(values, ", ") + ")")
}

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

func retryable(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && (pgErr.Code == "40001" || pgErr.Code == "40P01" || pgErr.Code == "23505" && pgErr.ConstraintName != entityCreationUnique)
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

// noPayloads takes the place of an entity's payload columns.
const noPayloads = "NULL::bytea, NULL::bytea, NULL::bytea"

// runColumns are the columns of a run r scanRunRow reads before its input,
// output and error.
const runColumns = `r.id, r.name, r.status::text, r.attributes, r.deployment_id, coalesce(r.encryption_public_key, ''), coalesce(r.error_code, ''), coalesce(r.spec_version::int4, 0),
	r.created_at, r.updated_at, r.started_at, r.completed_at, r.expired_at, r.execution_context_cbor, r.start_hook_cbor`

// runSelect selects runs as r, with only the error of their payloads for
// ResolveDataNone.
func runSelect(resolve worlds.ResolveData) string {
	payloads := "r.input_cbor, r.output_cbor, r.error_cbor"
	if resolve == worlds.ResolveDataNone {
		payloads = "NULL::bytea, NULL::bytea, r.error_cbor"
	}
	return "SELECT " + runColumns + ", " + payloads + " FROM workflow.workflow_runs r"
}

// scanRun reads a run as the World answers it, without its start hook's
// metadata.
func scanRun(row pgx.Row) (worlds.Run, error) {
	run, err := scanRunRow(row)
	if run.StartHook != nil {
		run.StartHook.Metadata = nil
	}
	return runtime.ToRun(run), err
}

// scanRunRow reads a run, and the columns after it into more.
func scanRunRow(row pgx.Row, more ...any) (protocol.Run, error) {
	var run protocol.Run
	var createdAt, updatedAt time.Time
	var startedAt, completedAt, expiredAt *time.Time
	var attributes, executionContext, startHook, input, output, failure []byte
	if err := row.Scan(append([]any{&run.RunID, &run.WorkflowName, &run.Status, &attributes, &run.DeploymentID, &run.EncryptionPublicKey, &run.ErrorCode, &run.SpecVersion,
		&createdAt, &updatedAt, &startedAt, &completedAt, &expiredAt, &executionContext, &startHook, &input, &output, &failure}, more...)...); err != nil {
		return protocol.Run{}, err
	}
	run.CreatedAt, run.UpdatedAt = timestamp(createdAt), timestamp(updatedAt)
	run.StartedAt, run.CompletedAt, run.ExpiredAt = optionalTimestamp(startedAt), optionalTimestamp(completedAt), optionalTimestamp(expiredAt)
	if err := json.Unmarshal(attributes, &run.Attributes); err != nil {
		return protocol.Run{}, err
	}
	if err := decodeColumn(executionContext, &run.ExecutionContext); err != nil {
		return protocol.Run{}, err
	}
	if len(startHook) > 0 {
		run.StartHook = &protocol.StartHook{}
		if err := decodeColumn(startHook, run.StartHook); err != nil {
			return protocol.Run{}, err
		}
	}
	return run, decodePayloads([]payloadColumn{{input, &run.Input}, {output, &run.Output}, {failure, &run.Error}})
}

// payloadColumn is a payload's column and the field it is read into.
type payloadColumn struct {
	column  []byte
	payload *protocol.Payload
}

func decodePayloads(columns []payloadColumn) error {
	for _, value := range columns {
		payload, err := decodePayload(value.column)
		if err != nil {
			return err
		}
		*value.payload = payload
	}
	return nil
}

// stepColumns are the columns of a step s scanStepRow reads before its
// input, output and error.
const stepColumns = `s.run_id, s.step_id, s.step_name, s.status::text, s.attempt, coalesce(s.spec_version, 0), s.created_at, s.updated_at, s.started_at, s.completed_at, s.retry_after`

// stepSelect selects steps as s, with only the error of their payloads for
// ResolveDataNone.
func stepSelect(resolve worlds.ResolveData) string {
	payloads := "s.input_cbor, s.output_cbor, s.error_cbor"
	if resolve == worlds.ResolveDataNone {
		payloads = "NULL::bytea, NULL::bytea, s.error_cbor"
	}
	return "SELECT " + stepColumns + ", " + payloads + " FROM workflow.workflow_steps s"
}

func scanStep(row pgx.Row) (worlds.Step, error) {
	step, err := scanStepRow(row)
	return runtime.ToStep(step), err
}

func scanStepRow(row pgx.Row) (protocol.Step, error) {
	var step protocol.Step
	var createdAt, updatedAt time.Time
	var startedAt, completedAt, retryAfter *time.Time
	var input, output, failure []byte
	if err := row.Scan(&step.RunID, &step.StepID, &step.StepName, &step.Status, &step.Attempt, &step.SpecVersion, &createdAt, &updatedAt, &startedAt, &completedAt, &retryAfter, &input, &output, &failure); err != nil {
		return protocol.Step{}, err
	}
	step.CreatedAt, step.UpdatedAt = timestamp(createdAt), timestamp(updatedAt)
	step.StartedAt, step.CompletedAt, step.RetryAfter = optionalTimestamp(startedAt), optionalTimestamp(completedAt), optionalTimestamp(retryAfter)
	return step, decodePayloads([]payloadColumn{{input, &step.Input}, {output, &step.Output}, {failure, &step.Error}})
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
	event.CreatedAt = event.CreatedAt.UTC()
	var err error
	event.Data, err = decodeCBOR(data)
	return event, err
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

// hookAvailable is the condition on hooks h under which a hook is readable
// at the time the argument at names: while its token retention lasts or its
// run is unfinished.
func hookAvailable(at string) string {
	return "(h.token_retention_until > " + at + " OR EXISTS (SELECT 1 FROM workflow.workflow_runs ar WHERE ar.id = h.run_id AND ar.status IN ('pending', 'running')))"
}

// hookSelect selects hooks as h, without their metadata for
// ResolveDataNone.
func hookSelect(resolve worlds.ResolveData) string {
	metadata := "h.metadata_cbor"
	if resolve == worlds.ResolveDataNone {
		metadata = "NULL::bytea"
	}
	return "SELECT h.hook_id, h.run_id, h.token, h.resume_context, " + metadata + ", coalesce(h.is_webhook, true), coalesce(h.is_system, false), h.created_at, h.token_retention_until, h.claimed_from, coalesce(h.spec_version, 0) FROM workflow.workflow_hooks h"
}

func scanHook(row pgx.Row) (worlds.Hook, error) {
	hook, err := scanHookRow(row)
	if err != nil {
		return worlds.Hook{}, err
	}
	return runtime.ToHook(hook), nil
}

func scanHookRow(row pgx.Row) (protocol.Hook, error) {
	hook := protocol.Hook{ResumeContext: &protocol.HookResumeContext{}}
	var createdAt time.Time
	var retentionUntil *time.Time
	var resume, metadata, claimed []byte
	if err := row.Scan(&hook.HookID, &hook.RunID, &hook.Token, &resume, &metadata, &hook.IsWebhook, &hook.IsSystem, &createdAt, &retentionUntil, &claimed, &hook.SpecVersion); err != nil {
		return protocol.Hook{}, err
	}
	hook.CreatedAt, hook.TokenRetentionUntil = timestamp(createdAt), optionalTimestamp(retentionUntil)
	if err := decodeColumn(resume, hook.ResumeContext); err != nil {
		return protocol.Hook{}, fmt.Errorf("workflow/postgres: hook %s resume_context: %w", hook.HookID, err)
	}
	if len(claimed) > 0 {
		hook.ClaimedFrom = &protocol.HookForceClaim{}
		if err := decodeColumn(claimed, hook.ClaimedFrom); err != nil {
			return protocol.Hook{}, err
		}
	}
	return hook, decodePayloads([]payloadColumn{{metadata, &hook.Metadata}})
}
