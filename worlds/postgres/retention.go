package postgresworld

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/jackc/pgx/v5"
)

const (
	// retentionInterval is how often the retentions are enforced.
	retentionInterval = 5 * time.Minute
	// retentionTask names the sweep's Graphile Worker task, after the app's
	// job prefix, which its deployments share.
	retentionTask = "retention_sweep"
	// expireBatch is the most runs one query finds due of a kind.
	expireBatch = 100
	// dataRetentionEnv and metadataRetentionEnv are the environment
	// variables Config.DataRetention and Config.MetadataRetention default
	// to, in days, as the Workflow SDK's world-postgres reads them.
	dataRetentionEnv     = "WORKFLOW_POSTGRES_DATA_RETENTION_DAYS"
	metadataRetentionEnv = "WORKFLOW_POSTGRES_METADATA_RETENTION_DAYS"
)

// retentionLoop enforces the retentions each time the clock reaches a
// multiple of interval, until ctx is done, as the Workflow SDK's Graphile
// Worker cron does. A tick missed is not made up: the next takes whatever is
// due by then.
func (w *World) retentionLoop(ctx context.Context, interval time.Duration) {
	for {
		next := time.Now().Truncate(interval).Add(interval)
		timer := time.NewTimer(time.Until(next))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if err := w.sweep(ctx, next); err != nil && ctx.Err() == nil {
			slog.Warn("workflow/postgres: retention sweep failed", "error", err)
		}
	}
}

// sweep adds the sweep job of tick, unless another process of the app has,
// and enforces the retentions if it claims a sweep job, which one process
// does. The job is not tried again: that would only overlap the next one.
func (w *World) sweep(ctx context.Context, tick time.Time) error {
	task := w.appPrefix + retentionTask
	if err := w.jobs.AddCron(ctx, task, tick); err != nil {
		return err
	}
	jobs, err := w.jobs.Claim(ctx, task, 1)
	if err != nil || len(jobs) == 0 {
		return err
	}
	w.expireDue(ctx)
	settleCtx, stop := settling(ctx)
	defer stop()
	_, err = w.jobs.Complete(settleCtx, jobs[0])
	return err
}

// expireDue deletes the data that is due, then calls runs.expire, through
// ExpireRun, for each run the World's indexes find due, a batch at a time,
// until a batch is short or changes nothing, and wakes the runs of the
// waiting calls the expiries handed slots to.
func (w *World) expireDue(ctx context.Context) {
	w.deleteDueData(ctx)
	for ctx.Err() == nil {
		ids, err := w.dueRuns(ctx)
		if err != nil {
			if ctx.Err() == nil {
				slog.Warn("workflow/postgres: find runs due to expire failed", "error", err)
			}
			return
		}
		changed := false
		for _, id := range ids {
			expired, err := w.expire(ctx, id)
			if err != nil {
				if ctx.Err() == nil {
					slog.Warn("workflow/postgres: expire run failed", "runId", id, "error", err)
				}
				continue
			}
			changed = changed || expired.Deleted || expired.HooksDeleted > 0
		}
		if len(ids) < expireBatch || !changed {
			return
		}
	}
}

// deleteDueData deletes the data of the runs that ended Config.DataRetention
// ago, a batch at a time, until a batch is short or deletes nothing.
func (w *World) deleteDueData(ctx context.Context) {
	for w.dataRetention > 0 && ctx.Err() == nil {
		var result worlds.RunsDeleteDataManyResult
		ids, err := w.runsWithDueData(ctx)
		if err == nil && len(ids) > 0 {
			result, err = runtime.DeleteRunsData(ctx, w, worlds.RunsDeleteDataManyInput{RunIDs: ids})
		}
		if err != nil && ctx.Err() == nil {
			slog.Warn("workflow/postgres: delete the data of ended runs failed", "error", err)
		}
		if err != nil || len(ids) < expireBatch || result.Summary.Deleted == 0 {
			return
		}
	}
}

// runsWithDueData returns up to expireBatch runs that ended
// Config.DataRetention ago and still have their data, by when they ended.
func (w *World) runsWithDueData(ctx context.Context) ([]worlds.RunID, error) {
	rows, err := w.pool.Query(ctx, w.q(`SELECT id FROM workflow.workflow_runs
		WHERE completed_at IS NOT NULL AND expired_at IS NULL AND completed_at <= $1 AND (app_prefix IS NULL OR app_prefix = $3)
		ORDER BY completed_at LIMIT $2`), w.now().Add(-w.dataRetention), expireBatch, w.appPrefix)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[worlds.RunID])
}

// dueRuns returns runs runs.expire may have something due for, by ID, up to
// expireBatch of each kind: of the ended runs with a hook whose token
// retention has ended, those with the lowest IDs, and with
// Config.MetadataRetention, of the runs that ended that long ago and hold no
// hook whose token is still retained, the first to have ended. The index on
// completed_at finds those without reading the whole backlog.
func (w *World) dueRuns(ctx context.Context) ([]worlds.RunID, error) {
	now := w.now()
	query := `SELECT DISTINCT h.run_id FROM workflow.workflow_hooks h JOIN workflow.workflow_runs r ON r.id = h.run_id
		WHERE h.token_retention_until <= $1 AND r.status IN ('completed', 'failed', 'cancelled') AND (r.app_prefix IS NULL OR r.app_prefix = $3)
		ORDER BY 1 LIMIT $2`
	args := []any{now, expireBatch, w.appPrefix}
	if retention := w.limits.MetadataRetention; retention > 0 {
		query = `(` + query + `) UNION (SELECT r.id FROM workflow.workflow_runs r WHERE r.completed_at < $4 AND r.status IN ('completed', 'failed', 'cancelled')
			AND (r.app_prefix IS NULL OR r.app_prefix = $3)
			AND NOT EXISTS (SELECT 1 FROM workflow.workflow_hooks h WHERE h.run_id = r.id AND h.token_retention_until > $1)
			ORDER BY r.completed_at LIMIT $2) ORDER BY 1`
		args = append(args, now.Add(-retention))
	}
	rows, err := w.pool.Query(ctx, w.q(query), args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[worlds.RunID])
}

// expire does what retention has made due for the run runID, a transaction
// per runs.expire or runs.reclaim, and wakes the runs of the waiting calls
// the run's release handed slots to.
func (w *World) expire(ctx context.Context, runID worlds.RunID) (runtime.RunExpired, error) {
	expired, err := runtime.ExpireRun(ctx, w, runID)
	w.wake(ctx, expired.LockHandoffs)
	return expired, err
}

// wake queues the deliveries that wake the runs handoffs gave slots to.
func (w *World) wake(ctx context.Context, handoffs []worlds.LockHandoff) {
	for _, wake := range runtime.LockHandoffWakes(handoffs) {
		if _, err := w.Queue(ctx, wake); err != nil {
			slog.Warn("workflow/postgres: wake run for its lock slot failed", "runId", wake.Message.WorkflowInvoke.RunID, "error", err)
		}
	}
}

// runSwept reports whether Config.MetadataRetention deleted the run.
func (w *World) runSwept(ctx context.Context, tx pgx.Tx, runID worlds.RunID) (bool, error) {
	var swept bool
	err := tx.QueryRow(ctx, w.q(`SELECT EXISTS (SELECT 1 FROM workflow.workflow_swept_runs WHERE run_id = $1)`), runID).Scan(&swept)
	return swept, err
}

// purgeRunData deletes a run's data in tx, which holds the run's lock: its
// payloads, its steps' and hooks', those in its events, and its streams'
// chunks, leaving each stream empty and closed. A stream write takes the
// run's row lock to read expired_at, so it waits for the purge.
func (w *World) purgeRunData(ctx context.Context, tx pgx.Tx, runID worlds.RunID) error {
	for _, statement := range []string{
		`UPDATE workflow.workflow_runs SET input_cbor = NULL, output_cbor = NULL, error_cbor = NULL WHERE id = $1`,
		`UPDATE workflow.workflow_steps SET input_cbor = NULL, output_cbor = NULL, error_cbor = NULL WHERE run_id = $1`,
		`UPDATE workflow.workflow_hooks SET metadata_cbor = NULL WHERE run_id = $1`,
	} {
		if _, err := tx.Exec(ctx, w.q(statement), runID); err != nil {
			return err
		}
	}
	rows, err := tx.Query(ctx, w.q(`SELECT `+eventColumns+` FROM workflow.workflow_events WHERE run_id = $1 AND payload_cbor IS NOT NULL`), runID)
	if err != nil {
		return err
	}
	events, err := collect(rows, scanEvent)
	if err != nil {
		return err
	}
	if err := w.scrubEvents(ctx, tx, events); err != nil {
		return err
	}
	return w.purgeStreams(ctx, tx, runID)
}

// scrubEvents deletes the payloads of events in tx, keeping the metadata
// worlds.ScrubEventData keeps.
func (w *World) scrubEvents(ctx context.Context, tx pgx.Tx, events []worlds.Event) error {
	batch := &pgx.Batch{}
	for _, event := range events {
		scrubbed := worlds.ScrubEventData(event.EventType, event.Data)
		if bytes.Equal(scrubbed, event.Data) {
			continue
		}
		data, err := encodeCBOR(scrubbed)
		if err != nil {
			return err
		}
		batch.Queue(w.q(`UPDATE workflow.workflow_events SET payload_cbor = $3 WHERE run_id = $1 AND id = $2`), event.RunID, event.EventID, data)
	}
	return tx.SendBatch(ctx, batch).Close()
}

// The retention sweep deletes the data of each run that ended Config.DataRetention ago,
// as runs.deleteData decides it: the run, step, event and hook rows stay,
// their payloads go, its streams are left empty and closed, and expired_at
// records when.
//
// runs.expire deletes a run's hooks whose token retention has ended,
// and, Config.MetadataRetention after the run ended, or once its last
// retained token's retention ends, the run with every row of it. Its ID is
// then recorded in workflow_swept_runs, as the Workflow SDK's world-postgres
// records it, and read as swept: a late message for the run, such as a step
// settling after the run ended, is refused as on a finished run instead of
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
