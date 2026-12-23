package postgresworld

import (
	"bytes"
	"context"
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
	// expireBatch is the most runs one transaction deletes the data, or the
	// rows, of.
	expireBatch = 100
	// dataRetentionEnv and metadataRetentionEnv are the environment
	// variables Config.DataRetention and Config.MetadataRetention default
	// to, in days, as the Workflow SDK's world-postgres reads them.
	dataRetentionEnv     = "WORKFLOW_POSTGRES_DATA_RETENTION_DAYS"
	metadataRetentionEnv = "WORKFLOW_POSTGRES_METADATA_RETENTION_DAYS"
)

// When a run's data is deleted, the run, step, event, and hook rows stay, the
// payloads in its events go, and its streams are left empty and closed. The
// run's expired_at is when its data is gone, and data_purged records that its
// rows no longer hold it. Reads hide a run's payloads once expired_at has
// passed, so a Config.DataRetention deadline takes effect before Worker gets
// to it.
//
// When a run is deleted by Config.MetadataRetention, every row of it goes,
// and its ID is recorded in workflow_swept_runs: a late message for the run,
// such as a step settling after the run ended, is refused instead of
// creating the run again.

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
		w.drain(ctx, "expire runs", w.expireRuns)
		if w.metadataRetention > 0 {
			w.drain(ctx, "delete runs", w.sweepRuns)
		}
		if w.limits.MaxRunEndRecords > 0 {
			if err := w.reclaimEndedRuns(ctx); err != nil && ctx.Err() == nil {
				log.Printf("workflow/postgres: release ended runs: %v", err)
			}
		}
		timer.Reset(retentionInterval)
	}
}

// expireRuns deletes the data of up to expireBatch runs whose expired_at has
// passed and whose rows still hold it, in one transaction, each under its
// run's lock. A run another worker purged meanwhile is left alone. It
// returns how many runs it found due.
func (w *World) expireRuns(ctx context.Context) (int, error) {
	due := 0
	err := w.inTx(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, w.q(`SELECT id FROM workflow.workflow_runs
			WHERE expired_at <= $2 AND NOT data_purged
			ORDER BY id LIMIT $1`), expireBatch, w.now())
		if err != nil {
			return err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[worlds.RunID])
		if err != nil {
			return err
		}
		for _, id := range ids {
			if err := w.lockRecord(ctx, tx, lockOfRun, string(id)); err != nil {
				return err
			}
			var still bool
			if err := tx.QueryRow(ctx, w.q(`SELECT EXISTS (SELECT 1 FROM workflow.workflow_runs WHERE id = $1 AND expired_at <= $2 AND NOT data_purged)`), id, w.now()).Scan(&still); err != nil {
				return err
			}
			if still {
				if err := w.purgeRunData(ctx, tx, id); err != nil {
					return err
				}
			}
		}
		due = len(ids)
		return nil
	})
	return due, err
}

// reclaimEndedRuns continues the release of up to expireBatch runs that
// ended more than retentionInterval ago and still hold an open lock call,
// or a hook whose token is not retained, and wakes the waiting calls that
// handed slots to. Those are runs whose process stopped between their end
// and its release; a run that ended since is left to the process ending
// it.
func (w *World) reclaimEndedRuns(ctx context.Context) error {
	now := w.now()
	rows, err := w.pool.Query(ctx, w.q(`SELECT r.id FROM workflow.workflow_runs r
		WHERE r.status IN ('completed', 'failed', 'cancelled') AND r.completed_at < $1 AND r.id IN (
			SELECT c.run_id FROM workflow.workflow_lock_calls c WHERE c.closed_reason IS NULL
			UNION
			SELECT h.run_id FROM workflow.workflow_hooks h WHERE h.token_retention_until IS NULL OR h.token_retention_until <= $2)
		ORDER BY r.id LIMIT $3`), now.Add(-retentionInterval), now, expireBatch)
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[worlds.RunID])
	if err != nil {
		return err
	}
	for _, id := range ids {
		for _, wake := range runtime.LockHandoffWakes(w.reclaim(ctx, id)) {
			if _, err := w.Queue(ctx, wake); err != nil {
				log.Printf("workflow/postgres: wake run %s for its lock slot: %v", wake.Message.WorkflowInvoke.RunID, err)
			}
		}
	}
	return nil
}

// drain calls batch until it handles fewer than expireBatch runs or fails.
func (w *World) drain(ctx context.Context, what string, batch func(context.Context) (int, error)) {
	for {
		n, err := batch(ctx)
		if err != nil {
			if ctx.Err() == nil {
				log.Printf("workflow/postgres: %s: %v", what, err)
			}
			return
		}
		if n < expireBatch {
			return
		}
	}
}

// sweepRuns deletes up to expireBatch runs that finished more than
// Config.MetadataRetention ago, with every row of them, in one transaction,
// each under its run's lock, recording each in workflow_swept_runs. A run
// with a hook whose token is still retained is kept. It returns how many
// runs it deleted.
func (w *World) sweepRuns(ctx context.Context) (int, error) {
	deleted := 0
	err := w.inTx(ctx, func(tx pgx.Tx) error {
		now := w.now()
		const finished = `r.completed_at < $1 AND r.status IN ('completed', 'failed', 'cancelled')
			AND NOT EXISTS (SELECT 1 FROM workflow.workflow_hooks h WHERE h.run_id = r.id AND h.token_retention_until > $2)`
		rows, err := tx.Query(ctx, w.q(`SELECT r.id FROM workflow.workflow_runs r WHERE `+finished+` ORDER BY r.id LIMIT $3`), now.Add(-w.metadataRetention), now, expireBatch)
		if err != nil {
			return err
		}
		candidates, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		var ids []string
		for _, id := range candidates {
			if err := w.lockRecord(ctx, tx, lockOfRun, id); err != nil {
				return err
			}
			var still bool
			if err := tx.QueryRow(ctx, w.q(`SELECT EXISTS (SELECT 1 FROM workflow.workflow_runs r WHERE r.id = $3 AND `+finished+`)`), now.Add(-w.metadataRetention), now, id).Scan(&still); err != nil {
				return err
			}
			if still {
				ids = append(ids, id)
			}
		}
		if len(ids) == 0 {
			return nil
		}
		if _, err := tx.Exec(ctx, w.q(`INSERT INTO workflow.workflow_swept_runs (run_id) SELECT unnest($1::varchar[]) ON CONFLICT DO NOTHING`), ids); err != nil {
			return err
		}
		for _, table := range []string{"workflow_steps", "workflow_hooks", "workflow_hook_tokens", "workflow_hook_disposals", "workflow_hook_resumes", "workflow_waits", "workflow_events", "workflow_event_slots", "workflow_stream_chunks", "workflow_lock_calls", "workflow_start_hook_rejections", "workflow_queue", "workflow_runs"} {
			column := "run_id"
			if table == "workflow_runs" {
				column = "id"
			}
			if _, err := tx.Exec(ctx, w.q(`DELETE FROM workflow.`+table+` WHERE `+column+` = ANY($1)`), ids); err != nil {
				return err
			}
		}
		deleted = len(ids)
		return nil
	})
	return deleted, err
}

// runSwept reports whether Config.MetadataRetention deleted the run.
func (w *World) runSwept(ctx context.Context, tx pgx.Tx, runID worlds.RunID) (bool, error) {
	var swept bool
	err := tx.QueryRow(ctx, w.q(`SELECT EXISTS (SELECT 1 FROM workflow.workflow_swept_runs WHERE run_id = $1)`), runID).Scan(&swept)
	return swept, err
}

// sweptRunError is the refusal of a write to a run Config.MetadataRetention
// deleted: the refusal of a write to a finished run.
func sweptRunError(runID worlds.RunID) error {
	return fmt.Errorf("%w: run %s was deleted by retention: %w", worlds.ErrEntityConflict, runID, &worlds.RunExpiredError{RunID: runID})
}

// purgeRunData deletes a run's data in tx, which holds the run's lock:
// the payloads in its events, which are also its run, step, and hook
// payloads, and its streams' chunks, leaving each stream empty and closed.
// It sets the run's expired_at unless it has already passed. The run's row
// is updated first, so a stream write, which takes the run's row lock to read
// expired_at, waits for the purge.
func (w *World) purgeRunData(ctx context.Context, tx pgx.Tx, runID worlds.RunID) error {
	if _, err := tx.Exec(ctx, w.q(`UPDATE workflow.workflow_runs SET expired_at = CASE WHEN expired_at <= $2 THEN expired_at ELSE $2 END, data_purged = true WHERE id = $1`), runID, w.now()); err != nil {
		return err
	}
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
// read as NULL once the run's expired_at has passed.
func runLive(column, at string) string {
	return " AND NOT EXISTS (SELECT 1 FROM workflow.workflow_runs xr WHERE xr.id = " + column + " AND xr.expired_at <= " + at + ")"
}
