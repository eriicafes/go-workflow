package localworld

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// runColumns are the columns of a run that scanRun reads.
const runColumns = "seq, seq_in_band, output_slot, error_slot, doc"

// Events.

// eventColumns are the columns of an event that scanEvent reads.
const eventColumns = "seq, event_type, coalesce(correlation_id, ''), data, created_at, spec_version, coalesce(resume_id, ''), consumed_through"

// maxEventPageBytes is the most bytes of Data one page of a run's events
// holds before it ends early with more to read. A page always holds one
// event.
var maxEventPageBytes = 8 << 20

// stepColumns are the columns of a step that scanStep reads.
const stepColumns = "input_slot, output_slot, error_slot, doc"

// clock returns the current time as the World records it.
func (w *World) clock() time.Time { return recorded(w.now()) }

// querier is a transaction of the database.
type querier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// store reads and writes the World's rows in one transaction. A read of one
// run is scoped by tag: a tagged World finds the runs of its tag and the
// untagged ones, and an untagged World only untagged runs. Lists and the
// rows a run owns are not scoped.
type store struct {
	ctx context.Context
	q   querier
	tag string
	// now is the World's Config.Now.
	now func() time.Time
}

// tagged returns the condition on column that limits rows to the store's tag,
// with its arguments.
func (s *store) tagged(column string) (string, []any) {
	if s.tag == "" {
		return column + " IS NULL", nil
	}
	return "(" + column + " IS NULL OR " + column + " = ?)", []any{s.tag}
}

// tagValue is the tag the store writes on new rows.
func (s *store) tagValue() any {
	if s.tag == "" {
		return nil
	}
	return s.tag
}

func (s *store) exec(query string, args ...any) error {
	_, err := s.q.ExecContext(s.ctx, query, args...)
	return err
}

// clock returns the current time as the World records it: UTC, to the
// millisecond.
func (s *store) clock() time.Time { return recorded(s.now()) }

// Runs.

// getRun returns the run, with its counters and slots from their columns,
// or ErrRunNotFound when the store's tag cannot see it.
func (s *store) getRun(runID worlds.RunID) (runRecord, error) {
	condition, args := s.tagged("tag")
	return s.scanRun(runID, s.q.QueryRowContext(s.ctx, "SELECT "+runColumns+" FROM runs WHERE run_id = ? AND "+condition, append([]any{string(runID)}, args...)...))
}

// getRunAnyTag returns the run whatever its tag, as a forced claim reads the
// run whose hook it takes the token from.
func (s *store) getRunAnyTag(runID worlds.RunID) (runRecord, error) {
	return s.scanRun(runID, s.q.QueryRowContext(s.ctx, "SELECT "+runColumns+" FROM runs WHERE run_id = ?", string(runID)))
}

// scanRun reads run runID from the runColumns of row: its view from the CBOR
// of its doc, and its counters and slots from their columns.
func (s *store) scanRun(runID worlds.RunID, row interface{ Scan(...any) error }) (runRecord, error) {
	var record runRecord
	var doc []byte
	if err := row.Scan(&record.EventCount, &record.SeqInBand, &record.OutputSlot, &record.ErrorSlot, &doc); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return runRecord{}, &worlds.RunNotFoundError{RunID: runID}
		}
		return runRecord{}, err
	}
	var run protocol.Run
	if err := run.UnmarshalCBOR(doc); err != nil {
		return runRecord{}, fmt.Errorf("workflow/local: decode run: %w", err)
	}
	record.Run = runtime.ToRun(run)
	return record, nil
}

// putRun inserts or updates the run, its view as CBOR in its doc. An update
// keeps the run's tag.
func (s *store) putRun(record runRecord) error {
	doc, err := runtime.FromRun(record.Run).MarshalCBOR()
	if err != nil {
		return fmt.Errorf("workflow/local: encode run: %w", err)
	}
	return s.exec(`INSERT INTO runs (run_id, tag, workflow_name, status, created_at, seq, seq_in_band, output_slot, error_slot, doc) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (run_id) DO UPDATE SET status = excluded.status, seq = excluded.seq, seq_in_band = excluded.seq_in_band, output_slot = excluded.output_slot, error_slot = excluded.error_slot, doc = excluded.doc`,
		string(record.RunID), s.tagValue(), record.WorkflowName, string(record.Status), millis(record.CreatedAt), record.EventCount, record.SeqInBand, record.OutputSlot, record.ErrorSlot, doc)
}

// listRuns returns the runs of every tag, oldest first: a list is not scoped
// by tag unless the filter asks for the store's own.
func (s *store) listRuns(filter runFilter) ([]runRecord, error) {
	condition, args := "1 = 1", []any(nil)
	if filter.ownTag {
		condition = "tag IS NULL"
		if s.tag != "" {
			condition, args = "tag = ?", []any{s.tag}
		}
	}
	query := "SELECT " + runColumns + " FROM runs WHERE " + condition
	if filter.workflowName != "" {
		query += " AND workflow_name = ?"
		args = append(args, filter.workflowName)
	}
	statuses := filter.statuses
	if filter.active {
		statuses = []worlds.Status{worlds.StatusPending, worlds.StatusRunning}
	}
	if len(statuses) > 0 {
		query += " AND status IN (" + strings.TrimSuffix(strings.Repeat("?, ", len(statuses)), ", ") + ")"
		for _, status := range statuses {
			args = append(args, string(status))
		}
	}
	rows, err := s.q.QueryContext(s.ctx, query+" ORDER BY created_at, run_id", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var records []runRecord
	for rows.Next() {
		record, err := s.scanRun("", rows)
		if err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	return records, rows.Err()
}

// insertEvent stores an event, its Data as the core wrote it and its
// creation time in Unix nanoseconds.
func (s *store) insertEvent(event worlds.Event) error {
	return s.exec("INSERT INTO events (run_id, seq, event_type, correlation_id, data, created_at, spec_version, resume_id, consumed_through) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
		string(event.RunID), eventSlot(event), string(event.EventType), nullable(event.CorrelationID), nullableBytes(event.Data), event.CreatedAt.UnixNano(), event.SpecVersion, nullable(event.ResumeID), event.ConsumedThrough)
}

// updateEventData replaces the Data of the event in slot.
func (s *store) updateEventData(event worlds.Event) error {
	return s.exec("UPDATE events SET data = ? WHERE run_id = ? AND seq = ?", nullableBytes(event.Data), string(event.RunID), eventSlot(event))
}

// readEvents returns the run's events in slots from..to inclusive, in order.
func (s *store) readEvents(runID worlds.RunID, from, to int) ([]worlds.Event, error) {
	from = max(from, 1)
	if to < from {
		return []worlds.Event{}, nil
	}
	return s.queryEvents("SELECT "+eventColumns+" FROM events WHERE run_id = ? AND seq BETWEEN ? AND ? ORDER BY seq", runID, string(runID), from, to)
}

// readEvent returns the event in slot, or false for slot 0 or a missing one.
func (s *store) readEvent(runID worlds.RunID, slot int) (worlds.Event, bool, error) {
	if slot < 1 {
		return worlds.Event{}, false, nil
	}
	events, err := s.readEvents(runID, slot, slot)
	if err != nil || len(events) == 0 {
		return worlds.Event{}, false, err
	}
	return events[0], true, nil
}

// listEvents returns the events query selects, and whether more follow them.
func (s *store) listEvents(query eventQuery) ([]worlds.Event, bool, error) {
	source := "events"
	if query.correlationID != "" {
		// Without the hint SQLite scans the run by its primary key.
		source = "events INDEXED BY events_by_correlation"
	}
	statement := "SELECT " + eventColumns + " FROM " + source + " WHERE run_id = ?"
	args := []any{string(query.runID)}
	if query.correlationID != "" {
		statement += " AND correlation_id = ?"
		args = append(args, query.correlationID)
	}
	if query.after > 0 {
		if query.descending {
			statement += " AND seq < ?"
		} else {
			statement += " AND seq > ?"
		}
		args = append(args, query.after)
	}
	statement += " ORDER BY seq"
	if query.descending {
		statement += " DESC"
	}
	if query.limit > 0 {
		statement += " LIMIT ?"
		args = append(args, query.limit+1)
	}
	rows, err := s.q.QueryContext(s.ctx, statement, args...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	events := []worlds.Event{}
	size := 0
	for rows.Next() {
		event, err := scanEvent(rows, query.runID)
		if err != nil {
			return nil, false, err
		}
		if query.limit > 0 && len(events) == query.limit || query.capped && len(events) > 0 && size+len(event.Data) > maxEventPageBytes {
			return events, true, nil
		}
		size += len(event.Data)
		events = append(events, event)
	}
	return events, false, rows.Err()
}

// correlated returns the run's events of correlationID, in order.
func (s *store) correlated(runID worlds.RunID, correlationID string) ([]worlds.Event, error) {
	if correlationID == "" {
		return []worlds.Event{}, nil
	}
	events, _, err := s.listEvents(eventQuery{runID: runID, correlationID: correlationID})
	return events, err
}

func (s *store) queryEvents(query string, runID worlds.RunID, args ...any) ([]worlds.Event, error) {
	rows, err := s.q.QueryContext(s.ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	events := []worlds.Event{}
	for rows.Next() {
		event, err := scanEvent(rows, runID)
		if err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	return events, rows.Err()
}

// Steps.

// getStep returns the step, or nil when the run has none of stepID.
func (s *store) getStep(runID worlds.RunID, stepID worlds.StepID) (*stepRecord, error) {
	record, err := scanStep(s.q.QueryRowContext(s.ctx, "SELECT "+stepColumns+" FROM steps WHERE run_id = ? AND step_id = ?", string(runID), string(stepID)))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &record, nil
}

// putStep inserts or updates the step, its view as CBOR in its doc.
func (s *store) putStep(record *stepRecord) error {
	doc, err := runtime.FromStep(record.Step).MarshalCBOR()
	if err != nil {
		return fmt.Errorf("workflow/local: encode step: %w", err)
	}
	return s.exec(`INSERT INTO steps (run_id, step_id, created_at, input_slot, output_slot, error_slot, doc) VALUES (?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (run_id, step_id) DO UPDATE SET input_slot = excluded.input_slot, output_slot = excluded.output_slot, error_slot = excluded.error_slot, doc = excluded.doc`,
		string(record.RunID), string(record.StepID), millis(record.CreatedAt), record.InputSlot, record.OutputSlot, record.ErrorSlot, doc)
}

// listSteps returns the run's steps, oldest first.
func (s *store) listSteps(runID worlds.RunID) ([]stepRecord, error) {
	rows, err := s.q.QueryContext(s.ctx, "SELECT "+stepColumns+" FROM steps WHERE run_id = ? ORDER BY created_at, step_id", string(runID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var records []stepRecord
	for rows.Next() {
		record, err := scanStep(rows)
		if err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	return records, rows.Err()
}

// Waits.

// putWait inserts or updates the wait of correlationID, which keys its row:
// the wait's own WaitID, which also names its run, is in its doc.
func (s *store) putWait(correlationID string, wait worlds.Wait) error {
	doc, err := json.Marshal(wait)
	if err != nil {
		return err
	}
	return s.exec("INSERT INTO waits (run_id, wait_id, doc) VALUES (?, ?, ?) ON CONFLICT (run_id, wait_id) DO UPDATE SET doc = excluded.doc", string(wait.RunID), correlationID, string(doc))
}

// deleteWaits deletes a run's waits, as it ends.
func (s *store) deleteWaits(runID worlds.RunID) error {
	return s.exec("DELETE FROM waits WHERE run_id = ?", string(runID))
}

// openWaits returns the run's waits that have not completed.
func (s *store) openWaits(runID worlds.RunID) ([]worlds.Wait, error) {
	rows, err := s.q.QueryContext(s.ctx, "SELECT doc FROM waits WHERE run_id = ? ORDER BY wait_id", string(runID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var waits []worlds.Wait
	for rows.Next() {
		var doc string
		if err := rows.Scan(&doc); err != nil {
			return nil, err
		}
		var wait worlds.Wait
		if err := json.Unmarshal([]byte(doc), &wait); err != nil {
			return nil, fmt.Errorf("workflow/local: decode wait: %w", err)
		}
		if wait.Status != worlds.WaitStatusCompleted {
			waits = append(waits, wait)
		}
	}
	return waits, rows.Err()
}

// Hooks.

// getHook returns the hook, whatever its tag, or nil: only runs are scoped
// by tag.
func (s *store) getHook(hookID worlds.HookID) (*hookRecord, error) {
	return s.scanHook(s.q.QueryRowContext(s.ctx, "SELECT doc FROM hooks WHERE hook_id = ?", string(hookID)))
}

func (s *store) scanHook(row interface{ Scan(...any) error }) (*hookRecord, error) {
	var doc string
	err := row.Scan(&doc)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var record hookRecord
	if err := json.Unmarshal([]byte(doc), &record); err != nil {
		return nil, fmt.Errorf("workflow/local: decode hook: %w", err)
	}
	return &record, nil
}

// putHook inserts or updates the hook. An update keeps the hook's tag.
func (s *store) putHook(record *hookRecord) error {
	doc, err := json.Marshal(record)
	if err != nil {
		return err
	}
	return s.exec("INSERT INTO hooks (hook_id, run_id, token, tag, created_at, doc) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (hook_id) DO UPDATE SET token = excluded.token, doc = excluded.doc",
		string(record.HookID), string(record.RunID), record.Token, s.tagValue(), millis(record.CreatedAt), string(doc))
}

// listHooks returns the hooks, whatever their tag, of runID when it is set,
// oldest first.
func (s *store) listHooks(runID worlds.RunID) ([]hookRecord, error) {
	query, args := "SELECT doc FROM hooks WHERE 1 = 1", []any{}
	if runID != "" {
		query += " AND run_id = ?"
		args = append(args, string(runID))
	}
	rows, err := s.q.QueryContext(s.ctx, query+" ORDER BY created_at, hook_id", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var records []hookRecord
	for rows.Next() {
		record, err := s.scanHook(rows)
		if err != nil {
			return nil, err
		}
		records = append(records, *record)
	}
	return records, rows.Err()
}

// deleteHook deletes the hook.
func (s *store) deleteHook(hookID worlds.HookID) error {
	return s.exec("DELETE FROM hooks WHERE hook_id = ?", string(hookID))
}

// getDisposal returns the hook's disposal, or nil when it was not disposed.
func (s *store) getDisposal(hookID worlds.HookID) (*disposalRecord, error) {
	var record disposalRecord
	var runID string
	var claimedBy sql.NullString
	err := s.q.QueryRowContext(s.ctx, "SELECT run_id, force_claimed_by FROM hook_disposals WHERE hook_id = ?", string(hookID)).Scan(&runID, &claimedBy)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	record.RunID = worlds.RunID(runID)
	if claimedBy.Valid {
		if err := json.Unmarshal([]byte(claimedBy.String), &record.ForceClaimedBy); err != nil {
			return nil, fmt.Errorf("workflow/local: decode hook disposal: %w", err)
		}
	}
	return &record, nil
}

// putDisposal records that the hook's disposal committed, and the hook that
// took its token when a forced claim disposed it.
func (s *store) putDisposal(hookID worlds.HookID, record *disposalRecord) error {
	var claimedBy any
	if record.ForceClaimedBy != nil {
		data, err := json.Marshal(record.ForceClaimedBy)
		if err != nil {
			return err
		}
		claimedBy = string(data)
	}
	return s.exec("INSERT INTO hook_disposals (hook_id, run_id, force_claimed_by) VALUES (?, ?, ?) ON CONFLICT (hook_id) DO NOTHING", string(hookID), string(record.RunID), claimedBy)
}

// Tokens.

func (s *store) getToken(token string) (*tokenRecord, error) {
	var record tokenRecord
	var retention sql.NullInt64
	err := s.q.QueryRowContext(s.ctx, "SELECT hook_id, run_id, retention_until FROM hook_tokens WHERE token = ?", token).Scan(&record.HookID, &record.RunID, &retention)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if retention.Valid {
		until := time.UnixMilli(retention.Int64).UTC()
		record.TokenRetentionUntil = &until
	}
	return &record, nil
}

// putToken records token's owner, or frees it for a nil record.
func (s *store) putToken(token string, record *tokenRecord) error {
	if record == nil {
		return s.exec("DELETE FROM hook_tokens WHERE token = ?", token)
	}
	var retention any
	if record.TokenRetentionUntil != nil {
		retention = millis(*record.TokenRetentionUntil)
	}
	return s.exec("INSERT INTO hook_tokens (token, hook_id, run_id, retention_until) VALUES (?, ?, ?, ?) ON CONFLICT (token) DO UPDATE SET hook_id = excluded.hook_id, run_id = excluded.run_id, retention_until = excluded.retention_until",
		token, string(record.HookID), string(record.RunID), retention)
}

// Resumes.

// getResume returns the hook, digest, and slot of a deduplicated resume of
// the run.
func (s *store) getResume(runID worlds.RunID, resumeID string) (worlds.HookID, string, int, bool, error) {
	var hookID string
	var digest sql.NullString
	var slot int
	err := s.q.QueryRowContext(s.ctx, "SELECT hook_id, payload_digest, seq FROM hook_resumes WHERE run_id = ? AND resume_id = ?", string(runID), resumeID).Scan(&hookID, &digest, &slot)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", 0, false, nil
	}
	return worlds.HookID(hookID), digest.String, slot, err == nil, err
}

// putResume records a deduplicated resume of the run: the hook it resumed,
// the slot of its hook_received, and its payload's digest.
func (s *store) putResume(runID worlds.RunID, resumeID string, hookID worlds.HookID, slot int, digest string) error {
	return s.exec("INSERT INTO hook_resumes (run_id, resume_id, hook_id, seq, payload_digest) VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING", string(runID), resumeID, string(hookID), slot, nullable(digest))
}

// Start hook rejections.

// getRejection returns the refusal of the run's start hook candidate, or nil.
func (s *store) getRejection(runID worlds.RunID) (*worlds.StartHookDecision, error) {
	var decision worlds.StartHookDecision
	var conflicting string
	err := s.q.QueryRowContext(s.ctx, "SELECT token, conflicting_run_id FROM start_hook_rejections WHERE run_id = ?", string(runID)).Scan(&decision.Token, &conflicting)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	decision.ConflictingRunID = worlds.RunID(conflicting)
	return &decision, nil
}

func (s *store) putRejection(runID worlds.RunID, decision worlds.StartHookDecision) error {
	return s.exec("INSERT INTO start_hook_rejections (run_id, tag, token, conflicting_run_id) VALUES (?, ?, ?, ?) ON CONFLICT (run_id) DO NOTHING", string(runID), s.tagValue(), decision.Token, string(decision.ConflictingRunID))
}

// runHooks returns the run's hooks, whatever their tag, by ID.
func (s *store) runHooks(runID worlds.RunID) ([]hookRecord, error) {
	rows, err := s.q.QueryContext(s.ctx, "SELECT doc FROM hooks WHERE run_id = ? ORDER BY hook_id", string(runID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var records []hookRecord
	for rows.Next() {
		record, err := s.scanHook(rows)
		if err != nil {
			return nil, err
		}
		records = append(records, *record)
	}
	return records, rows.Err()
}

// purgeRun deletes the data of a run whose ExpiredAt is set: the payloads in
// its events, which are also its run, step, and hook payloads, and its
// streams' chunks, leaving each stream only an end marker in row 0, so it
// reads as empty and closed.
func (s *store) purgeRun(run runRecord) error {
	events, err := s.readEvents(run.RunID, 1, run.EventCount)
	if err != nil {
		return err
	}
	for _, event := range events {
		scrubbed := worlds.ScrubEventData(event.EventType, event.Data)
		if bytes.Equal(scrubbed, event.Data) {
			continue
		}
		event.Data = scrubbed
		if err := s.updateEventData(event); err != nil {
			return err
		}
	}
	rows, err := s.q.QueryContext(s.ctx, "SELECT DISTINCT name, tag FROM stream_chunks WHERE run_id = ?", string(run.RunID))
	if err != nil {
		return err
	}
	type stream struct {
		name string
		tag  sql.NullString
	}
	var streams []stream
	for rows.Next() {
		var value stream
		if err := rows.Scan(&value.name, &value.tag); err != nil {
			rows.Close()
			return err
		}
		streams = append(streams, value)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, table := range []string{"stream_chunks", "stream_writers"} {
		if err := s.exec("DELETE FROM "+table+" WHERE run_id = ?", string(run.RunID)); err != nil {
			return err
		}
	}
	// A snapshot holds the run's heap, and a finished run never resumes
	// from it.
	if err := s.exec("DELETE FROM snapshots WHERE run_id = ?", string(run.RunID)); err != nil {
		return err
	}
	for _, value := range streams {
		var tag any
		if value.tag.Valid {
			tag = value.tag.String
		}
		if err := s.exec("INSERT INTO stream_chunks (name, idx, run_id, tag, data, eof) VALUES (?, 0, ?, ?, NULL, 1)", value.name, string(run.RunID), tag); err != nil {
			return err
		}
	}
	return nil
}

// runFilter selects runs.
type runFilter struct {
	workflowName string
	statuses     []worlds.Status
	// active selects runs that have not finished.
	active bool
	// ownTag selects only the runs of the store's tag: the untagged ones for
	// an untagged store.
	ownTag bool
}

// eventQuery selects events of a run.
type eventQuery struct {
	runID worlds.RunID
	// correlationID selects the events of one correlation ID when set.
	correlationID string
	// after is the slot the events follow, or precede when descending. 0 is
	// no bound.
	after      int
	descending bool
	// limit is the most events returned. 0 is no limit.
	limit int
	// capped ends the page at maxEventPageBytes.
	capped bool
}

// millis returns at as epoch milliseconds, as the columns hold times.
func millis(at time.Time) int64 { return at.UnixMilli() }

// recorded returns at as the World records times: UTC, to the millisecond.
func recorded(at time.Time) time.Time { return at.UTC().Truncate(time.Millisecond) }

func nullable(value string) any {
	if value == "" {
		return nil
	}
	return value
}

// nullableBytes returns value, or NULL for empty bytes.
func nullableBytes(value []byte) any {
	if len(value) == 0 {
		return nil
	}
	return value
}

// scanEvent reads an event of run runID from the eventColumns of row.
func scanEvent(row interface{ Scan(...any) error }, runID worlds.RunID) (worlds.Event, error) {
	var slot, createdAt, specVersion int64
	var eventType, correlationID, resumeID string
	var consumedThrough sql.NullInt64
	event := worlds.Event{RunID: runID}
	if err := row.Scan(&slot, &eventType, &correlationID, &event.Data, &createdAt, &specVersion, &resumeID, &consumedThrough); err != nil {
		return worlds.Event{}, err
	}
	event.EventID = worlds.EventIDForSlot(uint64(slot))
	event.EventType, event.CorrelationID, event.ResumeID = worlds.EventType(eventType), correlationID, resumeID
	event.CreatedAt, event.SpecVersion = time.Unix(0, createdAt).UTC(), int(specVersion)
	if consumedThrough.Valid {
		event.ConsumedThrough = new(uint64(consumedThrough.Int64))
	}
	return event, nil
}

// eventSlot returns the slot of an event this World allocated.
func eventSlot(event worlds.Event) int {
	slot, _ := worlds.EventSlot(event.EventID)
	return int(slot)
}

// scanStep reads a step from the stepColumns of row: its view from the CBOR
// of its doc, and its slots from their columns.
func scanStep(row interface{ Scan(...any) error }) (stepRecord, error) {
	var record stepRecord
	var doc []byte
	if err := row.Scan(&record.InputSlot, &record.OutputSlot, &record.ErrorSlot, &doc); err != nil {
		return stepRecord{}, err
	}
	var step protocol.Step
	if err := step.UnmarshalCBOR(doc); err != nil {
		return stepRecord{}, fmt.Errorf("workflow/local: decode step: %w", err)
	}
	record.Step = runtime.ToStep(step)
	return record, nil
}
