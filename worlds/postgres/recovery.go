package postgresworld

import (
	"context"
	"log/slog"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/jackc/pgx/v5"
)

// specVersionLegacy is the spec version of runs from before spec versions
// were recorded, which recovery never treats as parked.
const specVersionLegacy = 1

// recoverActiveRuns queues a flow for every active run when the World runs
// workers, so a run whose delivery was lost, as when its process exited
// before it queued the run's first delivery, resumes. The queue persists, so
// the flow is not a Recovery flow: the run's queued messages still arrive.
//
// A run parked on a hook or a wait is left out, and each run's job has the
// key startup-recovery:<run ID>, so a later start replaces the job of an
// earlier one that is still queued.
func (w *World) recoverActiveRuns(ctx context.Context) error {
	runs, err := w.recoverableRuns(ctx)
	if err != nil {
		return err
	}
	for _, run := range runs {
		flow := worlds.QueueInput{
			QueueName: worlds.WorkflowQueueName(run.workflowName),
			Message:   worlds.QueuePayload{WorkflowInvoke: &worlds.WorkflowInvokePayload{RunID: run.runID, RunSpecVersion: run.specVersion}},
			Opts:      worlds.QueueOptions{DeploymentID: run.deploymentID},
		}
		if _, err := w.queue(ctx, flow, w.flowsTask, "startup-recovery:"+string(run.runID)); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			slog.Warn("workflow/postgres: re-enqueue run failed", "runId", run.runID, "error", err)
		}
	}
	return nil
}

// recoverableRuns lists the pending and running runs startup recovery queues
// a flow for: those created with the World's job prefix. It leaves out a
// running run that is parked: one of spec 2 or later with a hook or an open
// wait, no pending or running step, no open wait that is due, no wake pending
// and no flow being delivered. Its next wake is a hook delivery or a wait
// timer that queues its own flow, so replaying it on every start only adds
// load.
func (w *World) recoverableRuns(ctx context.Context) ([]recoveryRun, error) {
	locked, err := w.lockedFlows(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := w.pool.Query(ctx, w.q(`SELECT r.id, r.name, r.deployment_id, coalesce(r.spec_version::int4, 0) FROM workflow.workflow_runs r
		WHERE r.status IN ('pending', 'running') AND (r.job_prefix IS NULL OR r.job_prefix = $2)
			AND NOT (
				r.status = 'running'
				AND NOT r.wake_pending
				AND r.id <> ALL($3)
				AND coalesce(r.spec_version::int4, 0) > $1
				AND (EXISTS (SELECT 1 FROM workflow.workflow_hooks h WHERE h.run_id = r.id)
					OR EXISTS (SELECT 1 FROM workflow.workflow_waits wt WHERE wt.run_id = r.id AND wt.status = 'waiting'))
				AND NOT EXISTS (SELECT 1 FROM workflow.workflow_steps s WHERE s.run_id = r.id AND s.status IN ('pending', 'running'))
				AND NOT EXISTS (SELECT 1 FROM workflow.workflow_waits wt WHERE wt.run_id = r.id AND wt.status = 'waiting' AND wt.resume_at <= now())
			)
		ORDER BY r.id`), specVersionLegacy, w.jobPrefix, locked)
	if err != nil {
		return nil, err
	}
	return collect(rows, func(row pgx.Row) (recoveryRun, error) {
		var run recoveryRun
		var runID string
		err := row.Scan(&runID, &run.workflowName, &run.deploymentID, &run.specVersion)
		run.runID = worlds.RunID(runID)
		return run, err
	})
}

// recoverOnce recovers the active runs unless Config.DisableRecoverActiveRuns or the
// World already did.
func (w *World) recoverOnce(ctx context.Context) error {
	if w.disableRecoverActiveRuns {
		return nil
	}
	w.recovery.Lock()
	defer w.recovery.Unlock()
	if w.recovered {
		return nil
	}
	if err := w.recoverActiveRuns(ctx); err != nil {
		return err
	}
	w.recovered = true
	return nil
}

// recoveryRun is an active run startup recovery queues a flow for.
type recoveryRun struct {
	runID        worlds.RunID
	workflowName string
	deploymentID string
	specVersion  int
}
