package postgresworld

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/postgres/internal/graphile"
	"github.com/jackc/pgx/v5"
)

// A run's flows are delivered one at a time, across every process sharing
// the database, under the run's delivery lease, as the Workflow SDK's Postgres
// World keeps it: a row of workflow_run_delivery_leases that exists while a
// flow of the run is delivered and names the job that owns it. The lease
// lives while its owner can still run, so when the owner's process crashes,
// the job's next delivery owns the lease again.
//
// A flow that finds the lease owned leaves its message on the row, and its
// job completes. A message that a later flow of the run covers is the row's
// one wake, which the owner runs again for, and any other is deferred: the
// owner adds it as a job when it releases the lease.

const (
	// maxLeaseClaims is how often a flow tries to claim a lease that keeps
	// changing hands, before it is delivered without one: the World's
	// refusal of superseded in-band writes keeps an overlap safe.
	maxLeaseClaims = 5
	// maxDeferred is the most deferred messages a lease holds.
	maxDeferred = 100
	// orphanBatch is the most leases one recovery of orphans recovers.
	orphanBatch = 1000
)

// leaseLive and leaseHeld are conditions on a lease named leases: that its
// owner can still run, and that its owner's lock is worker $3's.
const (
	leaseLive = `EXISTS (SELECT 1 FROM graphile_worker._private_jobs AS owner WHERE owner.id = leases.owner_job_id AND (owner.locked_at IS NOT NULL OR owner.attempts < owner.max_attempts))`
	leaseHeld = `EXISTS (SELECT 1 FROM graphile_worker._private_jobs AS owner WHERE owner.id = leases.owner_job_id AND owner.locked_by = $3)`
)

// leftJob is a message left on a lease, the Workflow SDK's LeftJob.
type leftJob struct {
	Task        string      `json:"task"`
	Payload     messageData `json:"payload"`
	JobKey      string      `json:"jobKey"`
	MaxAttempts int         `json:"maxAttempts"`
}

// leaseClaim is what a flow found when it claimed its run's lease.
type leaseClaim int

const (
	// leaseOwned: the flow's job owns the lease.
	leaseOwned leaseClaim = iota
	// leaseLeft: another job owns it, and the message was left on it.
	leaseLeft
	// leaseFull: another job owns it, and it holds maxDeferred messages.
	leaseFull
	// leaseContended: the lease changed hands on every try.
	leaseContended
)

// claimLease claims the run's lease for job, or leaves the job's message on
// it, as its wake when covered.
func (w *World) claimLease(ctx context.Context, runID worlds.RunID, job claimedJob, covered bool) (leaseClaim, error) {
	left, err := json.Marshal(leftJob{Task: w.flowsTask, Payload: job.continued(), JobKey: job.data.key(), MaxAttempts: job.remainingAttempts()})
	if err != nil {
		return 0, err
	}
	leave, args := `UPDATE workflow.workflow_run_delivery_leases AS leases SET wake = coalesce(leases.wake, $3::jsonb)
		WHERE leases.run_id = $1 AND leases.owner_job_id <> $2 AND `+leaseLive, []any{runID, job.ID, string(left)}
	if !covered {
		leave, args = `UPDATE workflow.workflow_run_delivery_leases AS leases SET deferred = leases.deferred || jsonb_build_array($3::jsonb)
			WHERE leases.run_id = $1 AND leases.owner_job_id <> $2 AND jsonb_array_length(leases.deferred) < $4 AND `+leaseLive, append(args, maxDeferred)
	}
	for range maxLeaseClaims {
		tag, err := w.pool.Exec(ctx, w.q(`INSERT INTO workflow.workflow_run_delivery_leases AS leases (run_id, owner_job_id) VALUES ($1, $2)
			ON CONFLICT (run_id) DO UPDATE SET owner_job_id = excluded.owner_job_id, claimed_at = now()
			WHERE leases.owner_job_id = excluded.owner_job_id OR NOT `+leaseLive), runID, job.ID)
		if err != nil {
			return 0, err
		}
		if tag.RowsAffected() > 0 {
			return leaseOwned, nil
		}
		if tag, err = w.pool.Exec(ctx, w.q(leave), args...); err != nil {
			return 0, err
		}
		if tag.RowsAffected() > 0 {
			return leaseLeft, nil
		}
		if covered {
			continue
		}
		var full bool
		if err := w.pool.QueryRow(ctx, w.q(`SELECT EXISTS (SELECT 1 FROM workflow.workflow_run_delivery_leases AS leases
			WHERE leases.run_id = $1 AND leases.owner_job_id <> $2 AND jsonb_array_length(leases.deferred) >= $3 AND `+leaseLive+`)`), runID, job.ID, maxDeferred).Scan(&full); err != nil {
			return 0, err
		}
		if full {
			return leaseFull, nil
		}
	}
	return leaseContended, nil
}

// takeWake clears the wake of the lease job owns, and reports whether there
// was one.
func (w *World) takeWake(ctx context.Context, runID worlds.RunID, job claimedJob) (bool, error) {
	tag, err := w.pool.Exec(ctx, w.q(`UPDATE workflow.workflow_run_delivery_leases AS leases SET wake = NULL, wake_resume = false
		WHERE leases.run_id = $1 AND leases.owner_job_id = $2 AND leases.wake IS NOT NULL AND `+leaseHeld), runID, job.ID, job.WorkerID)
	return tag.RowsAffected() > 0, err
}

// handOffLease adds next, the job that continues job's handoff, and gives it
// the lease job owns, in one transaction, so that no worker takes next
// before it owns the lease. It reports whether job still owned the lease.
func (w *World) handOffLease(ctx context.Context, runID worlds.RunID, job claimedJob, next newJob) (handedOff bool, err error) {
	err = pgx.BeginFunc(ctx, w.pool, func(tx pgx.Tx) error {
		id, _, err := w.addJob(ctx, tx, next)
		if err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, w.q(`UPDATE workflow.workflow_run_delivery_leases AS leases SET owner_job_id = $4, claimed_at = now()
			WHERE leases.run_id = $1 AND leases.owner_job_id = $2 AND `+leaseHeld), runID, job.ID, job.WorkerID, id)
		handedOff = tag.RowsAffected() > 0
		return err
	})
	return handedOff, err
}

// releaseLease deletes the lease job owns, and adds what was left on it as
// jobs in the same transaction.
func (w *World) releaseLease(ctx context.Context, runID worlds.RunID, job claimedJob) error {
	return pgx.BeginFunc(ctx, w.pool, func(tx pgx.Tx) error {
		var wake, deferred []byte
		err := tx.QueryRow(ctx, w.q(`DELETE FROM workflow.workflow_run_delivery_leases AS leases
			WHERE leases.run_id = $1 AND leases.owner_job_id = $2 AND `+leaseHeld+` RETURNING wake, deferred`), runID, job.ID, job.WorkerID).Scan(&wake, &deferred)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		return w.addLeft(ctx, tx, wake, deferred)
	})
}

// addLeft adds the messages left on a deleted lease as jobs.
func (w *World) addLeft(ctx context.Context, tx pgx.Tx, wake, deferred []byte) error {
	var left []leftJob
	if err := json.Unmarshal(deferred, &left); err != nil {
		return err
	}
	if wake != nil {
		var job leftJob
		if err := json.Unmarshal(wake, &job); err != nil {
			return err
		}
		left = append(left, job)
	}
	for _, job := range left {
		if _, _, err := w.addJob(ctx, tx, newJob{task: job.Task, data: job.Payload, mode: graphile.PreserveRunAt, maxAttempts: job.MaxAttempts}); err != nil {
			return err
		}
	}
	return nil
}

// recoverOrphans deletes the leases whose owners can't run anymore, of every
// deployment, and adds what was left on them as jobs.
func (w *World) recoverOrphans(ctx context.Context) error {
	return pgx.BeginFunc(ctx, w.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, w.q(`DELETE FROM workflow.workflow_run_delivery_leases WHERE run_id IN (
				SELECT leases.run_id FROM workflow.workflow_run_delivery_leases AS leases WHERE NOT `+leaseLive+` LIMIT $1 FOR UPDATE SKIP LOCKED)
			RETURNING wake, deferred`), orphanBatch)
		if err != nil {
			return err
		}
		orphans, err := collect(rows, func(row pgx.Row) (orphan [2][]byte, err error) {
			return orphan, row.Scan(&orphan[0], &orphan[1])
		})
		if err != nil {
			return err
		}
		for _, orphan := range orphans {
			if err := w.addLeft(ctx, tx, orphan[0], orphan[1]); err != nil {
				return err
			}
		}
		return nil
	})
}
