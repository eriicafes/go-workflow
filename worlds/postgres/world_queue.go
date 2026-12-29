package postgresworld

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/internal/flowroute"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oklog/ulid/v2"
)

const (
	// backoffCap is the most failed deliveries the retry delay grows over.
	backoffCap = 10
	// maxJobAttempts is the most deliveries of one job: the delivery on
	// which the core fails a step with MAX_DELIVERIES_EXCEEDED, the 49th,
	// plus 24 retries of its terminal write. A row's job starts when it is queued and again on every
	// Redelivery, and a row whose job failed this many deliveries is deleted.
	maxJobAttempts = 49 + 24
	// specVersionSingleOrchestrator is the first spec version whose runs
	// have one orchestrator delivery at a time.
	specVersionSingleOrchestrator = 9
)

// Queue stores a row holding the message. A message with an IdempotencyKey is
// stored once while it lives: a Queue with the key of a run's message that is
// still queued or executing stores nothing and returns that message's ID.
//
// A message does not expire: its row stays until a delivery succeeds or its
// job runs out of attempts, since dropping it would leave its step or flow
// with nothing to run it. QueueOptions.Retention is a limit of queues that do
// expire messages, which the runtime keeps a step's retries within.
func (w *World) Queue(ctx context.Context, input worlds.QueueParams) (worlds.QueueResult, error) {
	if err := ctx.Err(); err != nil {
		return worlds.QueueResult{}, err
	}
	// The message is created now.
	createdAt := time.Now().UTC().Truncate(time.Millisecond)
	payload, err := json.Marshal(storedMessage{QueueName: input.QueueName, Message: input.Message, Opts: input.Opts, CreatedAt: createdAt})
	if err != nil {
		return worlds.QueueResult{}, fmt.Errorf("workflow/postgres: queue: %w", err)
	}
	var stepID *string
	if invoke := input.Message.WorkflowInvoke; invoke != nil && invoke.StepID != "" {
		value := string(invoke.StepID)
		stepID = &value
	}
	// A message is serialized under its gate: a run's flows under the run,
	// and a lock tick's messages under the tick, so one delivery per tick
	// runs at a time.
	route, err := worlds.RouteMessage(input.Message, input.Opts)
	if err != nil {
		return worlds.QueueResult{}, fmt.Errorf("workflow/postgres: queue: %w", err)
	}
	runID, serialized := cmp.Or(route.GateKey, string(input.Message.RunID())), route.GateKey != ""
	for attempt := 1; ; attempt++ {
		var id string
		err := w.inTx(ctx, func(tx pgx.Tx) error {
			id = ""
			var inserted bool
			err := tx.QueryRow(ctx, w.q(`WITH inserted AS (
					INSERT INTO workflow.workflow_queue (id, run_id, step_id, idempotency_key, not_before, payload, serialized)
					VALUES ($1, $2, $3, $4, now() + make_interval(secs => $5), $6, $7)
					ON CONFLICT (run_id, idempotency_key) WHERE idempotency_key <> '' DO NOTHING
					RETURNING id
				)
				SELECT id, true FROM inserted
				UNION ALL
				SELECT id, false FROM workflow.workflow_queue WHERE $4 <> '' AND run_id = $2 AND idempotency_key = $4
				LIMIT 1`),
				newMessageID(), runID, stepID, input.Opts.IdempotencyKey, input.Opts.Delay.Seconds(), payload, serialized).Scan(&id, &inserted)
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			if err != nil || !inserted {
				return err
			}
			notify(tx, channelQueue, "")
			return nil
		})
		if err != nil {
			return worlds.QueueResult{}, err
		}
		// No row means the conflicting row was committed or deleted after this
		// statement's snapshot, so try again.
		if id != "" {
			return worlds.QueueResult{MessageID: id}, nil
		}
		if attempt == txAttempts {
			return worlds.QueueResult{}, fmt.Errorf("workflow/postgres: idempotency key %q of run %s is contended", input.Opts.IdempotencyKey, input.Message.RunID())
		}
	}
}

// QueueBatch queues the items one after another, and reports an item that
// failed in its result.
func (w *World) QueueBatch(ctx context.Context, input worlds.QueueBatchParams) ([]worlds.QueueBatchResult, error) {
	return worlds.QueueEach(ctx, w.Queue, input), nil
}

// post delivers message to the flow route with the app's queue key.
func (w *World) post(ctx context.Context, message worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
	return flowroute.Send(ctx, nil, w.flowURL, http.Header{flowroute.AuthHeader: {w.queueKey}}, message, meta)
}

// claim leases up to limit due rows that are not leased by a live worker. A
// serialized flow is claimed only while no other serialized flow of its run is
// running, at most one per run, and the unique index on running flows turns a
// race between two workers into a retry. The deliveries counter doubles as a
// fencing token for later updates.
func (w *World) claim(ctx context.Context, limit int) ([]delivery, error) {
	for attempt := 1; ; attempt++ {
		claimed, err := w.claimOnce(ctx, limit)
		var pgErr *pgconn.PgError
		if attempt < txAttempts && errors.As(err, &pgErr) && pgErr.Code == "23505" {
			continue
		}
		if err != nil {
			return nil, err
		}
		return w.dropExhausted(ctx, claimed), nil
	}
}

// dropExhausted deletes the claimed rows whose job has no attempts left,
// as after workers that claimed it crashed, and returns the others. A row
// that fails to delete stays leased, and is dropped when it is claimed again.
func (w *World) dropExhausted(ctx context.Context, claimed []delivery) []delivery {
	kept := claimed[:0]
	for _, item := range claimed {
		if item.jobAttempts() <= maxJobAttempts {
			kept = append(kept, item)
			continue
		}
		slog.Warn("workflow/postgres: dropping message with no attempts left", "messageId", item.id, "runId", item.stored.Message.RunID(), "deliveries", item.deliveries)
		if err := w.dropDelivery(ctx, item); err != nil {
			slog.Warn("workflow/postgres: drop message failed", "messageId", item.id, "error", err)
		}
	}
	return kept
}

// dropDelivery deletes a claimed row and wakes the workers when it was a
// running flow, which may let another flow of its run be claimed.
func (w *World) dropDelivery(ctx context.Context, item delivery) error {
	if _, err := w.pool.Exec(ctx, w.q(`DELETE FROM workflow.workflow_queue WHERE id = $1 AND deliveries = $2`), item.id, item.deliveries); err != nil {
		return err
	}
	if item.serialized {
		_, err := w.pool.Exec(ctx, `SELECT pg_notify($1, '')`, channelQueue)
		return err
	}
	return nil
}

func (w *World) claimOnce(ctx context.Context, limit int) ([]delivery, error) {
	rows, err := w.pool.Query(ctx, w.q(`WITH locked AS (
			SELECT q.id, q.run_id, q.serialized, q.not_before FROM workflow.workflow_queue q
			WHERE q.not_before <= now() AND (q.lease_until IS NULL OR q.lease_until < now())
				AND (NOT q.serialized OR NOT EXISTS (
					SELECT 1 FROM workflow.workflow_queue r WHERE r.run_id = q.run_id AND r.running AND r.id <> q.id))
			ORDER BY q.not_before, q.id
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		), candidate AS (
			SELECT id FROM locked WHERE NOT serialized
			UNION ALL
			(SELECT DISTINCT ON (run_id) id FROM locked WHERE serialized ORDER BY run_id, not_before, id)
		)
		UPDATE workflow.workflow_queue q
		SET lease_until = now() + make_interval(secs => $2), deliveries = q.deliveries + 1, running = q.serialized
		FROM candidate WHERE q.id = candidate.id
		RETURNING q.id, q.deliveries, q.handoffs, q.serialized, q.payload`),
		limit, w.lease.Seconds())
	if err != nil {
		return nil, err
	}
	return collect(rows, func(row pgx.Row) (delivery, error) {
		var value delivery
		var handoffs int
		var payload []byte
		if err := row.Scan(&value.id, &value.deliveries, &handoffs, &value.serialized, &payload); err != nil {
			return delivery{}, err
		}
		if err := json.Unmarshal(payload, &value.stored); err != nil {
			return delivery{}, fmt.Errorf("delivery %s: %w", value.id, err)
		}
		value.jobStart = value.stored.JobStart
		value.meta = worlds.QueueMeta{
			QueueName:     value.stored.QueueName,
			MessageID:     value.id,
			Attempt:       value.deliveries - handoffs,
			CreatedAt:     value.stored.CreatedAt,
			DeliveryCount: value.deliveries,
			DeploymentID:  value.stored.Opts.DeploymentID,
		}
		return value, nil
	})
}

// work is the delivery loop. It claims as many due rows as there are free slots,
// executes each in its own goroutine, and sleeps until a notification, a free
// slot, or PollInterval.
func (w *World) work(ctx context.Context) {
	var group sync.WaitGroup
	defer group.Wait()
	finished := make(chan struct{}, w.concurrency)
	inflight := 0
	for {
		wake, release := w.notifier.wait(channelQueue, "")
		claimedAll := false
		if free := w.concurrency - inflight; free > 0 {
			deliveries, err := w.claim(ctx, free)
			if err != nil && ctx.Err() == nil {
				slog.Warn("workflow/postgres: claim failed", "error", err)
			}
			for _, item := range deliveries {
				inflight++
				group.Go(func() {
					w.deliver(ctx, item)
					finished <- struct{}{}
				})
			}
			claimedAll = len(deliveries) == free
		}
		if claimedAll {
			release()
			continue
		}
		timer := time.NewTimer(w.interval)
		select {
		case <-ctx.Done():
			release()
			for ; inflight > 0; inflight-- {
				<-finished
			}
			return
		case <-wake:
		case <-timer.C:
		case <-finished:
			inflight--
		}
		release()
		for drained := false; !drained; {
			select {
			case <-finished:
				inflight--
			default:
				drained = true
			}
		}
	}
}

// deliver executes one claimed row, renewing its lease meanwhile. Success
// deletes the row. A result with a Timeout keeps it, due after the timeout,
// and starts the row's next job, counting Attempt as redeliveryHandoffs describes. Failure
// schedules a retry after backoff, until the row's job has failed
// maxJobAttempts deliveries, which deletes it. A shutdown releases the
// lease so another worker takes it now. A lease lost to another worker, as
// after this worker stalled past it, cancels the execution.
func (w *World) deliver(ctx context.Context, item delivery) {
	executeCtx, loseLease := context.WithCancel(ctx)
	defer loseLease()
	renewCtx, stopRenew := context.WithCancel(ctx)
	renewed := make(chan struct{})
	go func() {
		defer close(renewed)
		ticker := time.NewTicker(w.lease / 3)
		for {
			select {
			case <-renewCtx.Done():
				return
			case <-ticker.C:
				tag, err := w.pool.Exec(renewCtx, w.q(`UPDATE workflow.workflow_queue SET lease_until = now() + make_interval(secs => $3) WHERE id = $1 AND deliveries = $2`),
					item.id, item.deliveries, w.lease.Seconds())
				if err != nil && renewCtx.Err() == nil {
					slog.Warn("workflow/postgres: renew lease failed", "messageId", item.id, "error", err)
				}
				if err == nil && tag.RowsAffected() == 0 {
					slog.Warn("workflow/postgres: message lost its lease, cancelling it", "messageId", item.id)
					loseLease()
					return
				}
			}
		}
	}()
	result, err := w.execute(executeCtx, item.stored.Message, item.meta)
	stopRenew()
	<-renewed

	finish, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	var updateErr error
	notify := item.serialized
	switch {
	case err == nil && result.Timeout == nil:
		_, updateErr = w.pool.Exec(finish, w.q(`DELETE FROM workflow.workflow_queue WHERE id = $1 AND deliveries = $2`), item.id, item.deliveries)
	case ctx.Err() != nil:
		_, updateErr = w.pool.Exec(finish, w.q(`UPDATE workflow.workflow_queue SET lease_until = NULL, running = false WHERE id = $1 AND deliveries = $2`), item.id, item.deliveries)
	case err == nil:
		// The same row is delivered again after the timeout, as the next job
		// of its message.
		timeout := *result.Timeout
		if timeout == 0 {
			notify = true
		}
		stored := item.stored
		stored.JobStart = item.deliveries
		payload, err := json.Marshal(stored)
		if err != nil {
			updateErr = err
			break
		}
		_, updateErr = w.pool.Exec(finish, w.q(`UPDATE workflow.workflow_queue SET lease_until = NULL, running = false, not_before = now() + make_interval(secs => $3), handoffs = handoffs + $4, payload = $5 WHERE id = $1 AND deliveries = $2`),
			item.id, item.deliveries, timeout.Seconds(), redeliveryHandoffs(item, timeout), payload)
	case item.jobAttempts() >= maxJobAttempts:
		slog.Warn("workflow/postgres: dropping failed message with no attempts left", "messageId", item.id, "runId", item.stored.Message.RunID(), "attempt", item.meta.Attempt, "error", err)
		updateErr = w.dropDelivery(finish, item)
		notify = false
	default:
		delay := worlds.DeliveryRetryDelay(err, backoff(item.jobAttempts()))
		slog.Warn("workflow/postgres: message failed", "messageId", item.id, "runId", item.stored.Message.RunID(), "attempt", item.meta.Attempt, "retryIn", delay, "error", err)
		_, updateErr = w.pool.Exec(finish, w.q(`UPDATE workflow.workflow_queue SET lease_until = NULL, running = false, not_before = now() + make_interval(secs => $3) WHERE id = $1 AND deliveries = $2`),
			item.id, item.deliveries, delay.Seconds())
	}
	// A finished flow may let another flow of its run be claimed, and a
	// handoff is due now, so wake the workers.
	if updateErr == nil && notify {
		_, updateErr = w.pool.Exec(finish, `SELECT pg_notify($1, '')`, channelQueue)
	}
	if updateErr != nil {
		slog.Warn("workflow/postgres: settle message failed", "messageId", item.id, "error", updateErr)
	}
}

// storedMessage is a queue row's payload. deliveries - JobStart is the
// attempts of the row's current job.
type storedMessage struct {
	QueueName string              `json:"queueName"`
	Message   worlds.QueuePayload `json:"message"`
	Opts      worlds.QueueOptions `json:"opts"`
	CreatedAt time.Time           `json:"createdAt"`
	JobStart  int                 `json:"jobStart,omitempty"`
}

type delivery struct {
	id         string
	deliveries int
	// jobStart is the deliveries when the row's current job began.
	jobStart   int
	serialized bool
	stored     storedMessage
	meta       worlds.QueueMeta
}

// jobAttempts is how many times the row's current job was delivered, this
// delivery included.
func (d delivery) jobAttempts() int { return d.deliveries - d.jobStart }

// loadQueueKey returns the app's queue key, generating it when the
// database has none.
func loadQueueKey(ctx context.Context, pool *pgxpool.Pool, schema qualifier) (string, error) {
	if _, err := pool.Exec(ctx, schema.q(`INSERT INTO workflow.workflow_settings (name, value) VALUES ('queue_auth_key', $1) ON CONFLICT (name) DO NOTHING`), flowroute.NewKey()); err != nil {
		return "", fmt.Errorf("workflow/postgres: store the queue key: %w", err)
	}
	var key string
	if err := pool.QueryRow(ctx, schema.q(`SELECT value FROM workflow.workflow_settings WHERE name = 'queue_auth_key'`)).Scan(&key); err != nil {
		return "", fmt.Errorf("workflow/postgres: read the queue key: %w", err)
	}
	return key, nil
}

// newMessageID returns a queue message ID, msg_<ULID>.
func newMessageID() string { return "msg_" + ulid.Make().String() }

// redeliveryHandoffs returns how many of a redelivered row's deliveries are
// added to those not counted in Attempt, which sets its next delivery's
// Attempt. A handoff, a zero Timeout of a single-orchestrator run's message,
// keeps Attempt, and such a run's flow redelivered after a delay is a counted
// redelivery, which adds one to it. Any other redelivery, as a step's
// in-place retry, starts Attempt over from where the row's job started it, so
// a step retried in place many times on one message is not failed for
// exceeding its deliveries.
func redeliveryHandoffs(item delivery, after time.Duration) int {
	// The run's spec version is the message's, as the core reads it.
	route, _ := worlds.RouteMessage(item.stored.Message, item.stored.Opts)
	single := max(item.stored.Opts.SpecVersion, route.SpecVersion) >= specVersionSingleOrchestrator
	switch {
	case after == 0 && single:
		return 1
	case single && item.stored.Message.SerializedFlow():
		return 0
	default:
		return item.jobAttempts()
	}
}

// backoff returns the retry delay after a job's given number of failed
// deliveries: e^attempts seconds, growing over the first backoffCap, so 2.7s,
// 7.4s, 20s, 55s, ... up to about 6 hours. The 24 deliveries a job has past
// the core's MAX_DELIVERIES_EXCEEDED failure of a step then retry its
// terminal write for about 6 days.
func backoff(attempts int) time.Duration {
	attempts = min(max(attempts, 1), backoffCap)
	return time.Duration(math.Exp(float64(attempts)) * float64(time.Second))
}
