package localworld

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// runColumns are the columns of a run that scanRun reads.
const runColumns = "seq, seq_in_band, doc"

// maxEventPageBytes is the most bytes of documents one page of a run's events
// holds before it ends early with more to read. A page always holds one
// event.
var maxEventPageBytes = 8 << 20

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

// getRun returns the run, with its counters from their columns, or ErrRunNotFound when the store's tag cannot see it.
func (s *store) getRun(runID worlds.RunID) (runRecord, error) {
	condition, args := s.tagged("tag")
	return s.scanRun(runID, s.q.QueryRowContext(s.ctx, "SELECT "+runColumns+" FROM runs WHERE run_id = ? AND "+condition, append([]any{string(runID)}, args...)...))
}

// getRunAnyTag returns the run whatever its tag, as a forced claim reads the
// run whose hook it takes the token from.
func (s *store) getRunAnyTag(runID worlds.RunID) (runRecord, error) {
	return s.scanRun(runID, s.q.QueryRowContext(s.ctx, "SELECT "+runColumns+" FROM runs WHERE run_id = ?", string(runID)))
}

// scanRun reads run runID from the runColumns of row.
func (s *store) scanRun(runID worlds.RunID, row interface{ Scan(...any) error }) (runRecord, error) {
	var record runRecord
	var doc []byte
	err := row.Scan(&record.EventCount, &record.SeqInBand, &doc)
	if errors.Is(err, sql.ErrNoRows) {
		return runRecord{}, &worlds.RunNotFoundError{RunID: runID}
	}
	if err != nil {
		return runRecord{}, err
	}
	record.Run, err = decodeRun(doc)
	return record, err
}

// putRun inserts or updates the run. An update keeps the run's tag, and its
// event count when its log is longer.
func (s *store) putRun(record runRecord) error {
	doc, err := encodeRun(record.Run)
	if err != nil {
		return fmt.Errorf("workflow/local: encode run: %w", err)
	}
	return s.exec(`INSERT INTO runs (run_id, tag, workflow_name, status, created_at, seq, seq_in_band, doc) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (run_id) DO UPDATE SET status = excluded.status, seq = max(seq, excluded.seq), seq_in_band = excluded.seq_in_band, doc = excluded.doc`,
		string(record.RunID), s.tagValue(), record.WorkflowName, string(record.Status), millis(record.CreatedAt), record.EventCount, record.SeqInBand, string(doc))
}

// listRuns returns the page's runs of every tag: a list is not scoped by tag
// unless the filter asks for the store's own.
func (s *store) listRuns(filter runFilter, page entityQuery) ([]runRecord, error) {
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
	after, afterArgs := page.clauses("run_id")
	rows, err := s.q.QueryContext(s.ctx, query+after, append(args, afterArgs...)...)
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

// insertEvent stores an event.
func (s *store) insertEvent(event worlds.Event) error {
	doc, err := encodeEvent(event)
	if err != nil {
		return fmt.Errorf("workflow/local: encode event: %w", err)
	}
	return s.exec("INSERT INTO events (run_id, seq, event_type, correlation_id, doc) VALUES (?, ?, ?, ?, ?)",
		string(event.RunID), eventSlot(event), string(event.EventType), nullable(event.CorrelationID), string(doc))
}

// updateEvent replaces the document of an event.
func (s *store) updateEvent(event worlds.Event) error {
	doc, err := encodeEvent(event)
	if err != nil {
		return fmt.Errorf("workflow/local: encode event: %w", err)
	}
	return s.exec("UPDATE events SET doc = ? WHERE run_id = ? AND seq = ?", string(doc), string(event.RunID), eventSlot(event))
}

// readEvents returns the run's events in slots from..to inclusive, in order.
func (s *store) readEvents(runID worlds.RunID, from, to int) ([]worlds.Event, error) {
	from = max(from, 1)
	if to < from {
		return []worlds.Event{}, nil
	}
	return s.queryEvents("SELECT doc FROM events WHERE run_id = ? AND seq BETWEEN ? AND ? ORDER BY seq", string(runID), from, to)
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
	statement := "SELECT doc FROM " + source + " WHERE run_id = ?"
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
		var doc []byte
		if err := rows.Scan(&doc); err != nil {
			return nil, false, err
		}
		if query.limit > 0 && len(events) == query.limit || query.capped && len(events) > 0 && size+len(doc) > maxEventPageBytes {
			return events, true, nil
		}
		event, err := decodeEvent(doc)
		if err != nil {
			return nil, false, err
		}
		size += len(doc)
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

func (s *store) queryEvents(query string, args ...any) ([]worlds.Event, error) {
	rows, err := s.q.QueryContext(s.ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	events := []worlds.Event{}
	for rows.Next() {
		var doc []byte
		if err := rows.Scan(&doc); err != nil {
			return nil, err
		}
		event, err := decodeEvent(doc)
		if err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	return events, rows.Err()
}

// Steps.

// getStep returns the step, or nil when the run has none of stepID.
func (s *store) getStep(runID worlds.RunID, stepID worlds.StepID) (*worlds.Step, error) {
	var doc []byte
	err := s.q.QueryRowContext(s.ctx, "SELECT doc FROM steps WHERE run_id = ? AND step_id = ?", string(runID), string(stepID)).Scan(&doc)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	step, err := decodeStep(doc)
	return &step, err
}

// putStep inserts or updates the step.
func (s *store) putStep(step worlds.Step) error {
	doc, err := encodeStep(step)
	if err != nil {
		return fmt.Errorf("workflow/local: encode step: %w", err)
	}
	return s.exec("INSERT INTO steps (run_id, step_id, created_at, doc) VALUES (?, ?, ?, ?) ON CONFLICT (run_id, step_id) DO UPDATE SET doc = excluded.doc",
		string(step.RunID), string(step.StepID), millis(step.CreatedAt), string(doc))
}

// listSteps returns the page's steps of the run.
func (s *store) listSteps(runID worlds.RunID, page entityQuery) ([]worlds.Step, error) {
	after, args := page.clauses("step_id")
	rows, err := s.q.QueryContext(s.ctx, "SELECT doc FROM steps WHERE run_id = ?"+after, append([]any{string(runID)}, args...)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var steps []worlds.Step
	for rows.Next() {
		var doc []byte
		if err := rows.Scan(&doc); err != nil {
			return nil, err
		}
		step, err := decodeStep(doc)
		if err != nil {
			return nil, err
		}
		steps = append(steps, step)
	}
	return steps, rows.Err()
}

// Waits.

// putWait inserts or updates the wait of correlationID, which keys its row:
// the wait's own WaitID, which also names its run, is in its doc.
func (s *store) putWait(correlationID string, wait worlds.Wait) error {
	doc, err := encodeWait(wait)
	if err != nil {
		return fmt.Errorf("workflow/local: encode wait: %w", err)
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
		var doc []byte
		if err := rows.Scan(&doc); err != nil {
			return nil, err
		}
		wait, err := decodeWait(doc)
		if err != nil {
			return nil, err
		}
		if wait.Status != worlds.WaitStatusCompleted {
			waits = append(waits, wait)
		}
	}
	return waits, rows.Err()
}

// Hooks.

// getHook returns the hook, whatever its tag, or nil: only runs are scoped
// by tag. A stored hook has no resume context: hookView adds its run's.
func (s *store) getHook(hookID worlds.HookID) (*worlds.Hook, error) {
	hooks, err := s.queryHooks("SELECT doc FROM hooks WHERE hook_id = ?", string(hookID))
	if err != nil || len(hooks) == 0 {
		return nil, err
	}
	return &hooks[0], nil
}

// listHooks returns the page's hooks, whatever their tag, of runID when it is
// set.
func (s *store) listHooks(runID worlds.RunID, page entityQuery) ([]worlds.Hook, error) {
	after, args := page.clauses("hook_id")
	if runID == "" {
		return s.queryHooks("SELECT doc FROM hooks WHERE 1 = 1"+after, args...)
	}
	return s.queryHooks("SELECT doc FROM hooks WHERE run_id = ?"+after, append([]any{string(runID)}, args...)...)
}

// runHooks returns the run's hooks, whatever their tag, by ID.
func (s *store) runHooks(runID worlds.RunID) ([]worlds.Hook, error) {
	return s.queryHooks("SELECT doc FROM hooks WHERE run_id = ? ORDER BY hook_id", string(runID))
}

func (s *store) queryHooks(query string, args ...any) ([]worlds.Hook, error) {
	rows, err := s.q.QueryContext(s.ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var hooks []worlds.Hook
	for rows.Next() {
		var doc []byte
		if err := rows.Scan(&doc); err != nil {
			return nil, err
		}
		hook, err := decodeHook(doc)
		if err != nil {
			return nil, err
		}
		hooks = append(hooks, hook)
	}
	return hooks, rows.Err()
}

// putHook inserts or updates the hook.
func (s *store) putHook(hook worlds.Hook) error {
	doc, err := encodeHook(hook)
	if err != nil {
		return fmt.Errorf("workflow/local: encode hook: %w", err)
	}
	return s.exec(`INSERT INTO hooks (hook_id, run_id, token, tag, created_at, doc) VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT (hook_id) DO UPDATE SET run_id = excluded.run_id, token = excluded.token, tag = excluded.tag, created_at = excluded.created_at, doc = excluded.doc`,
		string(hook.HookID), string(hook.RunID), hook.Token, s.tagValue(), millis(hook.CreatedAt), string(doc))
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
		data, err := json.Marshal(worlds.HookClaimedFrom{RunID: record.ForceClaimedBy.RunID, HookID: record.ForceClaimedBy.HookID})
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

// entityQuery is a page of runs, steps or hooks, by creation time then ID. Its
// zero value is every row, oldest first.
type entityQuery struct {
	// after is the position the rows follow. nil is no bound.
	after      *entityPosition
	descending bool
	// limit is the most rows returned. 0 is no limit.
	limit int
}

// clauses returns the end of the page's statement, which follows a condition,
// with its arguments. idColumn holds the IDs.
func (q entityQuery) clauses(idColumn string) (string, []any) {
	operator, direction := ">", ""
	if q.descending {
		operator, direction = "<", " DESC"
	}
	var statement string
	var args []any
	if q.after != nil && q.after.id == "" {
		statement, args = " AND created_at "+operator+" ?", []any{q.after.at}
	} else if q.after != nil {
		// SQLite seeks an index to a row value, and scans it for the same
		// condition written with OR.
		statement, args = " AND (created_at, "+idColumn+") "+operator+" (?, ?)", []any{q.after.at, q.after.id}
	}
	statement += " ORDER BY created_at" + direction + ", " + idColumn + direction
	if q.limit > 0 {
		statement += " LIMIT ?"
		args = append(args, q.limit)
	}
	return statement, args
}

// entityPosition is a creation time, in milliseconds, and an ID. One without
// an ID is every record of its time.
type entityPosition struct {
	at int64
	id string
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

// eventSlot returns the slot of an event this World allocated.
func eventSlot(event worlds.Event) int {
	slot, _ := worlds.EventSlot(event.EventID)
	return int(slot)
}
