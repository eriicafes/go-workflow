package postgresworld

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/internal/flowroute"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/postgres/internal/graphile"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oklog/ulid/v2"
)

const (
	// maxReruns is the most times a flow runs again for the wakes left on
	// its run's lease.
	maxReruns = 32
	// maxCompletedKeys is the most idempotency keys of delivered messages a
	// World remembers.
	maxCompletedKeys = 10_000
	// orphanInterval is how often a World with workers recovers orphaned leases.
	orphanInterval = time.Minute
	// settleTimeout bounds the statements that settle a delivery, which run
	// even as the World closes.
	settleTimeout = 30 * time.Second
	// settleAttempts is how many times a statement that settles a job is
	// tried when its connection is lost, first again after settleRetryDelay,
	// which doubles each time.
	settleAttempts   = 5
	settleRetryDelay = 100 * time.Millisecond
)

// Queue adds a Graphile Worker job holding the message, as the Workflow SDK's
// Postgres World does. The job's key is the message's IdempotencyKey, or its
// ID. A step's message, and a keyed message of a run of spec version 9 or
// later, is stored once while any job holds its key: Queue then returns the
// ID of the message that job holds. Any other keyed message takes the place
// of the one queued under its key, and is due when that one was.
//
// A message does not expire: its job stays until a delivery succeeds or its
// attempts run out, since dropping it would leave its step or flow with
// nothing to run it. QueueOptions.Retention is a limit of queues that do
// expire messages, which the runtime keeps a step's retries within.
func (w *World) Queue(ctx context.Context, input worlds.QueueInput) (worlds.QueueResult, error) {
	return w.queue(ctx, input, w.taskOf(input.Opts.DeploymentID), "")
}

// queue is Queue for a job of task, under jobKey when it is set.
func (w *World) queue(ctx context.Context, input worlds.QueueInput, task, jobKey string) (worlds.QueueResult, error) {
	if err := ctx.Err(); err != nil {
		return worlds.QueueResult{}, err
	}
	message, err := json.Marshal(input.Message)
	if err != nil {
		return worlds.QueueResult{}, fmt.Errorf("workflow/postgres: queue: %w", err)
	}
	route, err := worlds.RouteMessage(input.Message, worlds.QueueOptions{})
	if err != nil {
		return worlds.QueueResult{}, fmt.Errorf("workflow/postgres: queue: %w", err)
	}
	prefix, id := "", input.QueueName
	if workflowName, ok := worlds.QueueWorkflowName(input.QueueName); ok {
		prefix, id = strings.TrimSuffix(input.QueueName, workflowName), workflowName
	}
	mode, invoke := graphile.PreserveRunAt, input.Message.WorkflowInvoke
	if input.Opts.IdempotencyKey != "" && (route.SpecVersion >= worlds.SpecVersion || invoke != nil && invoke.StepID != "") {
		mode = graphile.UnsafeDedupe
	}
	_, messageID, err := w.addJob(ctx, w.pool, newJob{
		task: task,
		data: messageData{
			Attempt:        1,
			MessageID:      newMessageID(),
			CreatedAt:      time.Now().UTC().Truncate(time.Millisecond),
			IdempotencyKey: input.Opts.IdempotencyKey,
			JobKey:         jobKey,
			ID:             id,
			Prefix:         prefix,
			DeploymentID:   input.Opts.DeploymentID,
			Data:           base64.StdEncoding.EncodeToString(message),
		},
		delay:       input.Opts.Delay,
		mode:        mode,
		maxAttempts: maxJobAttempts,
	})
	if err != nil {
		return worlds.QueueResult{}, err
	}
	return worlds.QueueResult{MessageID: messageID}, nil
}

// QueueBatch queues the items one after another, and reports an item that
// failed in its result.
func (w *World) QueueBatch(ctx context.Context, input worlds.QueueBatchInput) ([]worlds.QueueBatchResult, error) {
	return worlds.QueueEach(ctx, w.Queue, input), nil
}

// taskOf returns the task whose workers deliver the messages addressed to a
// deployment: the World's own, unless each deployment has its own workers
// and the message is another deployment's.
func (w *World) taskOf(deploymentID string) string {
	if deploymentID == "" || deploymentID == w.deploymentID || w.deploymentAffinity {
		return w.flowsTask
	}
	prefix := w.appPrefix
	if deploymentID != DefaultDeploymentID {
		var err error
		if prefix, err = deploymentPrefix(w.appPrefix, deploymentID); err != nil {
			return w.flowsTask
		}
	}
	return prefix + "flows"
}

// post delivers message to the flow route with the app's queue key.
func (w *World) post(ctx context.Context, message worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
	return flowroute.Send(ctx, nil, w.baseURL+flowroute.Path, http.Header{flowroute.AuthHeader: {w.queueKey}}, message, meta)
}

// work is the delivery loop. It claims as many due jobs as there are free slots,
// executes each in its own goroutine, and sleeps until a notification, a free
// slot, or PollInterval.
func (w *World) work(ctx context.Context) {
	var group sync.WaitGroup
	defer group.Wait()
	// Deliveries outlive ctx by the shutdown grace.
	deliveries, abort := context.WithCancel(context.WithoutCancel(ctx))
	defer abort()
	finished := make(chan struct{}, w.concurrency)
	inflight := 0
	for {
		wake, release := w.notifier.wait(graphile.Channel, "")
		claimedAll := false
		if free := w.concurrency - inflight; free > 0 {
			jobs, err := w.claimJobs(ctx, free)
			if err != nil && ctx.Err() == nil {
				slog.Warn("workflow/postgres: claim failed", "error", err)
			}
			for _, job := range jobs {
				inflight++
				group.Go(func() {
					w.deliver(deliveries, job)
					finished <- struct{}{}
				})
			}
			claimedAll = len(jobs) == free
		}
		if claimedAll {
			release()
			continue
		}
		timer := time.NewTimer(w.interval)
		select {
		case <-ctx.Done():
			release()
			defer time.AfterFunc(w.shutdownGrace, abort).Stop()
			for ; inflight > 0; inflight-- {
				<-finished
			}
			settleCtx, stop := settling(ctx)
			defer stop()
			if err := w.jobs.ReleaseAbandoned(settleCtx); err != nil {
				slog.Warn("workflow/postgres: release jobs failed", "error", err)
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

// maintain releases stale job locks and recovers orphaned leases until ctx
// is done.
func (w *World) maintain(ctx context.Context) {
	orphans := time.NewTicker(orphanInterval)
	defer orphans.Stop()
	var stale <-chan time.Time
	if w.jobLockStale > 0 {
		ticker := time.NewTicker(max(w.jobLockStale/2, 100*time.Millisecond))
		defer ticker.Stop()
		stale = ticker.C
	}
	for {
		var err error
		select {
		case <-ctx.Done():
			return
		case <-stale:
			err = w.releaseStaleJobs(ctx)
		case <-orphans.C:
			err = w.recoverOrphans(ctx)
		}
		if err != nil && ctx.Err() == nil {
			slog.Warn("workflow/postgres: release what stopped processes held failed", "error", err)
		}
	}
}

// deliver delivers one claimed job's message, renewing the job's lock
// meanwhile, and completes the job, or fails it for a retry. When ctx ends,
// it releases the job so that another worker takes it now. A lock lost to
// another worker, as after this worker stalled until the lock went stale,
// cancels the delivery.
func (w *World) deliver(ctx context.Context, job claimedJob) {
	deliverCtx, cancel := context.WithCancelCause(ctx)
	renewed := make(chan struct{})
	go func() {
		defer close(renewed)
		if w.jobLockStale <= 0 {
			return
		}
		ticker := time.NewTicker(min(w.jobLockStale/4, 10*time.Second))
		defer ticker.Stop()
		for {
			select {
			case <-deliverCtx.Done():
				return
			case <-ticker.C:
				held, err := w.jobs.Renew(deliverCtx, job.Job)
				if err != nil && deliverCtx.Err() == nil {
					slog.Warn("workflow/postgres: renew job lock failed", "messageId", job.data.MessageID, "error", err)
				}
				if err == nil && !held {
					cancel(errJobLost)
					return
				}
			}
		}
	}()
	err := w.deliverOnce(deliverCtx, job)
	cancel(nil)
	<-renewed

	settleCtx, stop := settling(ctx)
	defer stop()
	switch {
	case err == nil:
		w.settle(settleCtx, job, func() (bool, error) { return w.jobs.Complete(settleCtx, job.Job) })
	case ctx.Err() != nil:
		w.settle(settleCtx, job, func() (bool, error) { return w.jobs.Release(settleCtx, job.Job) })
	default:
		slog.Warn("workflow/postgres: message failed", "messageId", job.data.MessageID, "attempt", job.attempt(), "attemptsLeft", job.remainingAttempts()-1, "error", err)
		w.settle(settleCtx, job, func() (bool, error) {
			return w.jobs.Fail(settleCtx, job.Job, err.Error(), worlds.DeliveryRetryDelay(err, 0))
		})
	}
}

// settle settles a delivered job with statement, which reports whether the
// job was still locked. A statement whose connection is lost is tried again,
// up to settleAttempts times; the job is then abandoned, and delivered again.
func (w *World) settle(ctx context.Context, job claimedJob, statement func() (bool, error)) {
	delay := settleRetryDelay
	for attempt := 1; ; attempt++ {
		held, err := statement()
		switch {
		case err == nil && !held && attempt == 1:
			slog.Warn("workflow/postgres: message lost its job lock, leaving it to another worker", "messageId", job.data.MessageID)
		case err != nil:
			slog.Warn("workflow/postgres: settle message failed", "messageId", job.data.MessageID, "attempt", attempt, "error", err)
		}
		// One tried again may have settled the job before.
		if err == nil || !connectionLost(err) {
			return
		}
		if attempt == settleAttempts || ctx.Err() != nil {
			w.jobs.Abandon(job.Job)
			return
		}
		select {
		case <-ctx.Done():
		case <-time.After(delay):
		}
		delay *= 2
	}
}

// connectionLost reports whether a statement failed for its connection or
// the server's state, rather than one Postgres refused, which would be
// refused again.
func connectionLost(err error) bool {
	refused, ok := errors.AsType[*pgconn.PgError](err)
	if !ok {
		return true
	}
	switch refused.Code[:min(2, len(refused.Code))] {
	// Connection exceptions, rolled back transactions, insufficient
	// resources and operator interventions, such as a shutdown.
	case "08", "40", "53", "57":
		return true
	}
	return false
}

// settling returns a context for the statements that settle a delivery,
// which outlives ctx.
func settling(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), settleTimeout)
}

// deliverOnce delivers the job's message unless a delivery of its
// idempotency key completed in this process: a job whose key is being
// delivered waits for that delivery's outcome.
func (w *World) deliverOnce(ctx context.Context, job claimedJob) error {
	if job.data.IdempotencyKey == "" {
		_, err := w.deliverMessage(ctx, job)
		return err
	}
	finish, err := w.delivered.begin(ctx, job.data.IdempotencyKey)
	if err != nil || finish == nil {
		return err
	}
	completed, err := w.deliverMessage(ctx, job)
	finish(completed && err == nil)
	return err
}

// deliverMessage delivers the job's message, a flow of a run of spec
// version 9 or later under its run's lease. It reports whether the message is
// done, rather than continued by another job.
func (w *World) deliverMessage(ctx context.Context, job claimedJob) (completed bool, err error) {
	message, err := job.data.message()
	if err != nil {
		return false, fmt.Errorf("workflow/postgres: read the message: %w", err)
	}
	route, err := worlds.RouteMessage(message, worlds.QueueOptions{})
	if err != nil {
		return false, err
	}
	if route.SpecVersion == 0 && message.SerializedFlow() {
		// The sender did not know the run's spec version.
		if route.SpecVersion, err = w.runSpecVersion(ctx, message.RunID()); err != nil {
			return false, err
		}
		message.WorkflowInvoke.RunSpecVersion = route.SpecVersion
	}
	if route.SpecVersion < worlds.SpecVersion || !message.SerializedFlow() {
		return w.runMessage(ctx, job, message, route.SpecVersion, nil)
	}
	runID := message.RunID()
	claim, err := w.claimLease(ctx, runID, job, route.Coalescible)
	if err != nil {
		return false, fmt.Errorf("workflow/postgres: claim the delivery lease of run %s: %w", runID, err)
	}
	switch claim {
	case leaseLeft:
		return false, nil
	case leaseFull:
		// Tried again after half the message's age, from 1 to 60 seconds.
		_, _, err := w.addJob(ctx, w.pool, newJob{
			task:        w.flowsTask,
			data:        job.continued(),
			delay:       min(max(time.Since(job.data.CreatedAt)/2, time.Second), time.Minute),
			mode:        graphile.PreserveRunAt,
			maxAttempts: job.remainingAttempts(),
		})
		return false, err
	case leaseContended:
		return w.runMessage(ctx, job, message, route.SpecVersion, nil)
	}
	lease := &runLease{runID: runID}
	completed, err = w.runMessage(ctx, job, message, route.SpecVersion, lease)
	if lease.handedOff {
		return completed, err
	}
	settleCtx, stop := settling(ctx)
	defer stop()
	if releaseErr := w.releaseLease(settleCtx, runID, job); releaseErr != nil {
		return false, errors.Join(err, fmt.Errorf("workflow/postgres: release the delivery lease of run %s: %w", runID, releaseErr))
	}
	return completed, err
}

// runLease is the lease a delivery owns.
type runLease struct {
	runID worlds.RunID
	// handedOff is set once the job that continues the delivery owns it.
	handedOff bool
}

// runMessage executes the message, again for each wake left on lease
// meanwhile, and adds the job that continues it when the execution asks for
// a redelivery.
func (w *World) runMessage(ctx context.Context, job claimedJob, message worlds.QueuePayload, specVersion int, lease *runLease) (completed bool, err error) {
	meta := worlds.QueueMeta{
		QueueName:           job.data.Prefix + job.data.ID,
		MessageID:           job.data.MessageID,
		Attempt:             job.attempt(),
		CreatedAt:           job.data.CreatedAt,
		DeliveryCount:       job.deliveryCount(),
		DeploymentID:        job.data.DeploymentID,
		InvocationStartedAt: time.Now(),
	}
	var result worlds.QueueHandlerResult
	for reruns := 0; ; reruns++ {
		if result, err = w.execute(ctx, message, meta); err != nil {
			return false, err
		}
		if lease == nil || result.Timeout != nil || reruns == maxReruns || ctx.Err() != nil {
			break
		}
		wakeCtx, stop := settling(ctx)
		woken, err := w.takeWake(wakeCtx, lease.runID, job)
		stop()
		if err != nil {
			return false, fmt.Errorf("workflow/postgres: read the wake of run %s: %w", lease.runID, err)
		}
		if !woken {
			break
		}
		meta.DeliveryCount++
	}
	if errors.Is(context.Cause(ctx), errJobLost) {
		// The message is the other worker's to complete or continue.
		return false, errJobLost
	}
	settleCtx, stop := settling(ctx)
	defer stop()
	if result.Timeout == nil {
		if message.SerializedFlow() {
			// The run has read what woke it, so startup recovery may find
			// it parked again.
			if _, err := w.pool.Exec(settleCtx, w.q(`UPDATE workflow.workflow_runs SET wake_pending = false WHERE id = $1 AND wake_pending`), message.RunID()); err != nil {
				slog.Warn("workflow/postgres: clear the run's pending wake failed", "runId", message.RunID(), "error", err)
			}
		}
		return true, nil
	}
	next := newJob{task: w.flowsTask, data: job.data, delay: *result.Timeout, mode: graphile.PreserveRunAt, maxAttempts: maxJobAttempts}
	next.data.Attempt, next.data.DeliveryOffset = meta.Attempt+1, meta.DeliveryCount
	switch single := specVersion >= worlds.SpecVersion; {
	case single && *result.Timeout == 0:
		// A handoff keeps its attempt.
		next.data.Attempt, next.data.AttemptOffset, next.priority = meta.Attempt, meta.Attempt-1, handoffPriority
	case single && message.SerializedFlow():
		next.data.AttemptOffset = meta.Attempt
	}
	// Any other redelivery, as a step's in-place retry, starts the attempts
	// over from where its job did, so that a step retried in place many times
	// on one message is not failed for exceeding its deliveries.
	if next.priority == handoffPriority && lease != nil {
		lease.handedOff, err = w.handOffLease(settleCtx, lease.runID, job, next)
		return false, err
	}
	_, _, err = w.addJob(settleCtx, w.pool, next)
	return false, err
}

// runSpecVersion returns the spec version the run records, or zero for a run
// that doesn't exist.
func (w *World) runSpecVersion(ctx context.Context, runID worlds.RunID) (version int, err error) {
	err = w.pool.QueryRow(ctx, w.q(`SELECT coalesce(spec_version::int4, 0) FROM workflow.workflow_runs WHERE id = $1`), runID).Scan(&version)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	return version, err
}

// deliveredKeys are the idempotency keys a World is delivering, and the
// latest whose delivery completed.
type deliveredKeys struct {
	mu        sync.Mutex
	inflight  map[string]chan struct{}
	completed map[string]bool
	// order holds the completed keys, oldest first.
	order []string
}

// begin returns a function to call with whether the delivery of key
// completed, or nil when an earlier delivery of it did. It waits for a
// delivery of the key that is in flight.
func (k *deliveredKeys) begin(ctx context.Context, key string) (finish func(completed bool), err error) {
	for {
		k.mu.Lock()
		if k.completed[key] {
			k.mu.Unlock()
			return nil, nil
		}
		done, waiting := k.inflight[key]
		if !waiting {
			done = make(chan struct{})
			k.inflight[key] = done
		}
		k.mu.Unlock()
		if !waiting {
			return func(completed bool) { k.finish(key, done, completed) }, nil
		}
		select {
		case <-done:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (k *deliveredKeys) finish(key string, done chan struct{}, completed bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	delete(k.inflight, key)
	close(done)
	if !completed {
		return
	}
	k.completed[key] = true
	k.order = append(k.order, key)
	if len(k.order) > maxCompletedKeys {
		delete(k.completed, k.order[0])
		k.order = slices.Delete(k.order, 0, 1)
	}
}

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
