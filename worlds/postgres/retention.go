package postgresworld

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
)

const (
	// retentionInterval is how often Worker enforces the retentions.
	retentionInterval = time.Minute
	// expireBatch is the most runs one query finds due.
	expireBatch = 100
	// dataRetentionEnv and metadataRetentionEnv are the environment
	// variables Config.DataRetention and Config.MetadataRetention default
	// to, in days, as the Workflow SDK's world-postgres reads them.
	dataRetentionEnv     = "WORKFLOW_POSTGRES_DATA_RETENTION_DAYS"
	metadataRetentionEnv = "WORKFLOW_POSTGRES_METADATA_RETENTION_DAYS"
)

// The World rules decide retention. The write that ends a run sets its
// expired_at Config.DataRetention after its end, and runs.expire, which
// Worker calls for each run its indexes find due, deletes the run's data
// once that has passed: the run, step, event, and hook rows stay, the
// payloads in its events go, its streams are left empty and closed, and
// data_purged records that its rows no longer hold its data. Reads hide a
// run's payloads once expired_at has passed, so the deadline takes effect
// before Worker gets to it.
//
// runs.expire also deletes a run's hooks whose token retention has ended,
// and, Config.MetadataRetention after the run ended, or once its last
// retained token's retention ends, the run with every row of it. Its ID is
// then recorded in workflow_swept_runs, as the Workflow SDK's world-postgres
// records it: a late message for the run, such as a step settling after the
// run ended, is refused as on a finished run (sweptRunError) instead of
// creating the run again, and a write to one of its streams is dropped.
// Reads find the run missing, as any other. The records are never deleted:
// what they refuse can arrive at any time, such as a message whose
// deployment's workers are down.

// retentionSetting returns a retention: configured, or the days the
// environment variable env holds, or zero to keep. A value that is set but
// not positive is an error rather than read as keeping.
func retentionSetting(option, env string, configured time.Duration) (time.Duration, error) {
	if configured < 0 {
		return 0, fmt.Errorf("workflow/postgres: %s cannot be negative", option)
	}
	if configured > 0 {
		return configured, nil
	}
	raw := strings.TrimSpace(os.Getenv(env))
	if raw == "" {
		return 0, nil
	}
	days, err := strconv.ParseFloat(raw, 64)
	if err != nil || days <= 0 || math.IsInf(days, 0) {
		return 0, fmt.Errorf("workflow/postgres: %s must be a positive number of days, got %q", env, raw)
	}
	return time.Duration(days * float64(24*time.Hour)), nil
}

// retentionLoop enforces the retentions every retentionInterval until ctx
// is done.
func (w *World) retentionLoop(ctx context.Context) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		w.expireDue(ctx)
		if w.limits.MaxRunEndRecords > 0 {
			if err := w.reclaimEndedRuns(ctx); err != nil && ctx.Err() == nil {
				log.Printf("workflow/postgres: release ended runs: %v", err)
			}
		}
		timer.Reset(retentionInterval)
	}
}

// expireDue calls runs.expire, through ExpireRun, for each run the World's
// indexes find due, a batch at a time, until a batch is short or changes
// nothing, and wakes the runs of the waiting calls the expiries handed
// slots to.
func (w *World) expireDue(ctx context.Context) {
	for ctx.Err() == nil {
		ids, err := w.dueRuns(ctx)
		if err != nil {
			if ctx.Err() == nil {
				log.Printf("workflow/postgres: find runs due to expire: %v", err)
			}
			return
		}
		changed := false
		for _, id := range ids {
			expired, err := w.expire(ctx, id)
			if err != nil {
				if ctx.Err() == nil {
					log.Printf("workflow/postgres: expire run %s: %v", id, err)
				}
				continue
			}
			changed = changed || expired.Purged || expired.Deleted || expired.HooksDeleted > 0
		}
		if len(ids) < expireBatch || !changed {
			return
		}
	}
}

// dueRuns returns up to expireBatch runs that may have something due, by
// ID: runs whose expired_at has passed and whose rows still hold their data,
// with Config.MetadataRetention runs that ended that long ago and hold no
// hook whose token is still retained, and ended runs with a hook whose token
// retention has ended.
func (w *World) dueRuns(ctx context.Context) ([]worlds.RunID, error) {
	now := w.now()
	query := `(SELECT id FROM workflow.workflow_runs WHERE expired_at <= $1 AND NOT data_purged ORDER BY id LIMIT $2)
		UNION (SELECT h.run_id FROM workflow.workflow_hooks h JOIN workflow.workflow_runs r ON r.id = h.run_id
			WHERE h.token_retention_until <= $1 AND r.status IN ('completed', 'failed', 'cancelled') ORDER BY h.run_id LIMIT $2)`
	args := []any{now, expireBatch}
	if retention := w.limits.MetadataRetention; retention > 0 {
		query += ` UNION (SELECT r.id FROM workflow.workflow_runs r WHERE r.completed_at < $3 AND r.status IN ('completed', 'failed', 'cancelled')
			AND NOT EXISTS (SELECT 1 FROM workflow.workflow_hooks h WHERE h.run_id = r.id AND h.token_retention_until > $1) ORDER BY r.id LIMIT $2)`
		args = append(args, now.Add(-retention))
	}
	rows, err := w.pool.Query(ctx, w.q(query+` ORDER BY 1 LIMIT $2`), args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[worlds.RunID])
}

// expire does what retention has made due for the run runID, a transaction
// per runs.expire or runs.reclaim, and wakes the runs of the waiting calls
// the run's release handed slots to.
func (w *World) expire(ctx context.Context, runID worlds.RunID) (runtime.RunExpired, error) {
	expired, err := runtime.ExpireRun(ctx, runID, w.commitCall)
	w.wake(ctx, expired.LockHandoffs)
	return expired, err
}

// reclaimEndedRuns continues the release of up to expireBatch runs that
// ended more than retentionInterval ago and still hold an open lock call,
// or a hook whose token is not retained, and wakes the waiting calls that
// handed slots to. Those are runs whose process stopped between their end
// and its release; a run that ended since is left to the process ending
// it.
func (w *World) reclaimEndedRuns(ctx context.Context) error {
	rows, err := w.pool.Query(ctx, w.q(`SELECT r.id FROM workflow.workflow_runs r
		WHERE r.status IN ('completed', 'failed', 'cancelled') AND r.completed_at < $1 AND r.id IN (
			SELECT c.run_id FROM workflow.workflow_lock_calls c WHERE c.closed_reason IS NULL
			UNION
			SELECT h.run_id FROM workflow.workflow_hooks h WHERE h.token_retention_until IS NULL)
		ORDER BY r.id LIMIT $2`), w.now().Add(-retentionInterval), expireBatch)
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[worlds.RunID])
	if err != nil {
		return err
	}
	for _, id := range ids {
		w.wake(ctx, w.reclaim(ctx, id))
	}
	return nil
}

// wake queues the deliveries that wake the runs handoffs gave slots to.
func (w *World) wake(ctx context.Context, handoffs []worlds.LockHandoff) {
	for _, wake := range runtime.LockHandoffWakes(handoffs) {
		if _, err := w.Queue(ctx, wake); err != nil {
			log.Printf("workflow/postgres: wake run %s for its lock slot: %v", wake.Message.WorkflowInvoke.RunID, err)
		}
	}
}

// runSwept reports whether Config.MetadataRetention deleted the run.
func (w *World) runSwept(ctx context.Context, tx pgx.Tx, runID worlds.RunID) (bool, error) {
	var swept bool
	err := tx.QueryRow(ctx, w.q(`SELECT EXISTS (SELECT 1 FROM workflow.workflow_swept_runs WHERE run_id = $1)`), runID).Scan(&swept)
	return swept, err
}

// sweptRunError is the refusal of event, written to the run runID once
// Config.MetadataRetention deleted it, as the Workflow SDK's world-postgres
// refuses it. Only finished runs are deleted, so it is the refusal event
// gets on a finished run: a *RunExpiredError for a run_started, a
// hook_received and a step_started that does not create its step, which
// the runtime drops rather than retries, and ErrEntityConflict for every
// other event.
func sweptRunError(runID worlds.RunID, event worlds.EventsCreateRequest) error {
	switch {
	case event.EventType == worlds.EventTypeRunStarted, event.EventType == worlds.EventTypeHookReceived,
		event.EventType == worlds.EventTypeStepStarted && !startCreatesStep(event.Data):
		return &worlds.RunExpiredError{RunID: runID}
	}
	return fmt.Errorf("%w: run %s was deleted by retention", worlds.ErrEntityConflict, runID)
}

// startCreatesStep reports whether a step_started's data creates its step,
// as the World rules read it: it names the step and carries its input.
func startCreatesStep(data []byte) bool {
	var started worlds.DataStepStarted
	return len(data) != 0 && json.Unmarshal(data, &started) == nil && started.StepName != "" && started.Input != nil
}

// purgeRunData deletes a run's data in tx, which holds the run's lock,
// after the write that marked the run's data purged: the payloads in its
// events, which are also its run, step, and hook payloads, and its streams'
// chunks, leaving each stream empty and closed. A stream write takes the
// run's row lock to read expired_at, so it waits for the purge.
func (w *World) purgeRunData(ctx context.Context, tx pgx.Tx, runID worlds.RunID) error {
	// Event data is CBOR, so its payloads are scrubbed here rather than in
	// SQL, keeping the metadata worlds.ScrubEventData keeps.
	fields := worlds.EventPayloadFields()
	types := make([]string, 0, len(fields))
	for eventType := range fields {
		types = append(types, string(eventType))
	}
	slices.Sort(types)
	rows, err := tx.Query(ctx, w.q(`SELECT `+eventColumns+` FROM workflow.workflow_events WHERE run_id = $1 AND payload_cbor IS NOT NULL AND type = ANY($2) FOR UPDATE`), runID, types)
	if err != nil {
		return err
	}
	events, err := collect(rows, scanEvent)
	if err != nil {
		return err
	}
	for _, event := range events {
		scrubbed := worlds.ScrubEventData(event.EventType, event.Data)
		if bytes.Equal(scrubbed, event.Data) {
			continue
		}
		data, err := worlds.EncodeEventData(event.EventType, scrubbed)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, w.q(`UPDATE workflow.workflow_events SET payload_cbor = $3 WHERE run_id = $1 AND id = $2`), runID, event.EventID, data); err != nil {
			return err
		}
	}
	return w.purgeStreams(ctx, tx, runID)
}

// runDataExpired reports whether a run's data is gone: its expired_at has
// passed. A run that does not exist has no data to hide.
func (w *World) runDataExpired(ctx context.Context, runID worlds.RunID) (bool, error) {
	var expired bool
	err := w.pool.QueryRow(ctx, w.q(`SELECT coalesce(expired_at <= $2, false) FROM workflow.workflow_runs WHERE id = $1`), runID, w.now()).Scan(&expired)
	if err == pgx.ErrNoRows {
		return false, nil
	}
	return expired, err
}

// runLive is a join condition that holds while the run named by column has
// its data at the time the parameter at holds, so payloads joined under it
// read as NULL once the run's expired_at has passed. With no at it is
// empty: the reader knows the run's data is there.
func runLive(column, at string) string {
	if at == "" {
		return ""
	}
	return " AND NOT EXISTS (SELECT 1 FROM workflow.workflow_runs xr WHERE xr.id = " + column + " AND xr.expired_at <= " + at + ")"
}
