package postgresworld

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

func TestBackoff(t *testing.T) {
	// The delay is e^attempts seconds over the first ten attempts.
	cases := map[int]float64{0: math.E, 1: math.E, 2: math.Exp(2), 3: math.Exp(3), 9: math.Exp(9), 10: math.Exp(10), 11: math.Exp(10), 1000: math.Exp(10)}
	for attempts, seconds := range cases {
		want := time.Duration(seconds * float64(time.Second))
		if got := backoff(attempts); got != want {
			t.Errorf("backoff(%d) = %v, want %v", attempts, got, want)
		}
	}
	if longest := backoff(73); longest < 6*time.Hour || longest > 7*time.Hour {
		t.Errorf("longest backoff = %v, want about 6 hours", longest)
	}
}

func TestQueueRoundTripsEveryField(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	due := time.Now().Add(-time.Second).UTC().Round(time.Millisecond)
	resumeAt, hopAt := due.Add(time.Hour), due
	want := worlds.QueueParams{
		QueueName: worlds.WorkflowQueueName("wf"),
		Message: worlds.QueuePayload{WorkflowInvoke: &worlds.WorkflowInvokePayload{
			RunID: runA, StepID: "step_a", DeploymentMismatchRetryCount: 3,
			ReplayDivergence: &worlds.ReplayDivergence{EventID: "evnt_a", Count: 2},
			StepName:         "step", StepAttempt: 4, StepResent: true, StepCreatedAt: resumeAt, RunSpecVersion: worlds.SpecVersion,
			CompleteWaits:    []string{"wait_a", "wait_b"},
			Recovery:         true,
			WaitContinuation: &worlds.WaitContinuation{CorrelationID: "wait_a", Attempt: 1, ResumeAt: &resumeAt, HopAt: &hopAt},
		}},
		Opts: worlds.QueueOptions{IdempotencyKey: "key", DeploymentID: "dpl_1", Retention: time.Hour, SpecVersion: worlds.SpecVersion},
	}
	queued, err := world.Queue(ctx, want)
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := world.claim(ctx, 10)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claimed = %#v err=%v", claimed, err)
	}
	if !strings.HasPrefix(queued.MessageID, "msg_") {
		t.Fatalf("message ID %q, want msg_<ULID>", queued.MessageID)
	}
	got := claimed[0]
	if !reflect.DeepEqual(got.stored.Message, want.Message) || got.stored.Opts != want.Opts {
		t.Fatalf("claimed message = %#v %#v\nwant %#v %#v", got.stored.Message.WorkflowInvoke, got.stored.Opts, want.Message.WorkflowInvoke, want.Opts)
	}
	// The World stamps when the message was queued.
	if created := got.meta.CreatedAt; created.IsZero() || time.Since(created) > time.Minute {
		t.Fatalf("CreatedAt = %s", created)
	}
	wantMeta := worlds.QueueMeta{QueueName: want.QueueName, MessageID: queued.MessageID, Attempt: 1, CreatedAt: got.meta.CreatedAt, DeliveryCount: 1, DeploymentID: "dpl_1"}
	if got.meta != wantMeta {
		t.Fatalf("meta = %#v, want %#v", got.meta, wantMeta)
	}
}

// TestQueueHoldsAMessageForItsDelay checks a message with a Delay is not
// claimed before it.
func TestQueueHoldsAMessageForItsDelay(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	input := flowInput(runA, worlds.QueueOptions{Delay: time.Hour})
	if _, err := world.Queue(ctx, input); err != nil {
		t.Fatal(err)
	}
	if claimed, err := world.claim(ctx, 10); err != nil || len(claimed) != 0 {
		t.Fatalf("claimed before the delay = %#v err=%v", claimed, err)
	}
}

func TestQueueDeduplicatesByIdempotencyKey(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	first, err := world.Queue(ctx, flowInput(runA, worlds.QueueOptions{IdempotencyKey: "key"}))
	if err != nil {
		t.Fatal(err)
	}
	// The key belongs to its run, and conformance checks the rest of the
	// contract.
	other, err := world.Queue(ctx, flowInput("wrun_b", worlds.QueueOptions{IdempotencyKey: "key"}))
	if err != nil || other.MessageID == first.MessageID {
		t.Fatalf("same key in another run = %#v err=%v", other, err)
	}
	// An executing message still deduplicates.
	claimed, err := world.claim(ctx, 10)
	if err != nil || !slices.ContainsFunc(claimed, func(item delivery) bool { return item.id == first.MessageID }) {
		t.Fatalf("claimed = %#v err=%v", claimed, err)
	}
	if again, err := world.Queue(ctx, flowInput(runA, worlds.QueueOptions{IdempotencyKey: "key"})); err != nil || again.MessageID != first.MessageID {
		t.Fatalf("key while executing = %#v err=%v", again, err)
	}
	// Once the message is gone, the key queues a new one.
	if _, err := world.pool.Exec(ctx, `DELETE FROM workflow_queue WHERE id = $1`, first.MessageID); err != nil {
		t.Fatal(err)
	}
	if fresh, err := world.Queue(ctx, flowInput(runA, worlds.QueueOptions{IdempotencyKey: "key"})); err != nil || fresh.MessageID == first.MessageID {
		t.Fatalf("key after delete = %#v err=%v", fresh, err)
	}
}

// TestQueueKeepsAMessagePastItsRetention checks a message does not expire:
// past its Retention it is still claimed, with its Retention, and still
// holds its idempotency key.
func TestQueueKeepsAMessagePastItsRetention(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	queued, err := world.Queue(ctx, flowInput(runA, worlds.QueueOptions{IdempotencyKey: "key", Retention: time.Millisecond}))
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Millisecond)
	if repeat, err := world.Queue(ctx, flowInput(runA, worlds.QueueOptions{IdempotencyKey: "key"})); err != nil || repeat.MessageID != queued.MessageID {
		t.Fatalf("key past the retention = %#v err=%v, want message %s", repeat, err, queued.MessageID)
	}
	claimed, err := world.claim(ctx, 10)
	if err != nil || len(claimed) != 1 || claimed[0].id != queued.MessageID || claimed[0].stored.Opts.Retention != time.Millisecond {
		t.Fatalf("claimed past the retention = %#v err=%v", claimed, err)
	}
}

// executorFunc executes deliveries with a function.
// executorFunc executes a delivery in place of the World's executor.
type executorFunc = func(context.Context, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error)

// runWork runs world's delivery loop with execute and concurrency until ctx
// ends, and closes the returned channel when it has returned.
func runWork(ctx context.Context, world *World, execute executorFunc, concurrency int) <-chan struct{} {
	world.execute, world.concurrency = execute, concurrency
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		world.work(ctx)
	}()
	return stopped
}

// outcome is a delivery's result.
type outcome struct {
	result worlds.QueueHandlerResult
	err    error
}

// redeliver is the outcome of a delivery redelivered after timeout.
func redeliver(timeout time.Duration) outcome { return outcome{result: worlds.RedeliverAfter(timeout)} }

// flowInput returns the input of a flow message of runID.
func flowInput(runID worlds.RunID, opts worlds.QueueOptions) worlds.QueueParams {
	return invokeInput(worlds.WorkflowInvokePayload{RunID: runID}, opts)
}

// invokeInput returns the input of a run's message.
func invokeInput(message worlds.WorkflowInvokePayload, opts worlds.QueueOptions) worlds.QueueParams {
	return worlds.QueueParams{QueueName: worlds.WorkflowQueueName("wf"), Message: worlds.QueuePayload{WorkflowInvoke: &message}, Opts: opts}
}

func TestRedeliveryKeepsTheMessageAndCountsAttempts(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	queued, err := world.Queue(ctx, flowInput(runA, worlds.QueueOptions{IdempotencyKey: "key", SpecVersion: worlds.SpecVersion}))
	if err != nil {
		t.Fatal(err)
	}
	// A spec 9 flow's handoff, then a delayed redelivery, then a handoff,
	// then success.
	results := []outcome{redeliver(0), redeliver(50 * time.Millisecond), redeliver(0), {}}
	var mu sync.Mutex
	var seen []worlds.QueueMeta
	done := make(chan struct{})
	execute := executorFunc(func(_ context.Context, _ worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, meta)
		result := results[len(seen)-1]
		if len(seen) == len(results) {
			close(done)
		}
		return result.result, result.err
	})
	workerCtx, stop := context.WithCancel(ctx)
	stopped := runWork(workerCtx, world, execute, 2)
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("deliveries did not finish")
	}
	stop()
	<-stopped
	wantCounts := [][2]int{{1, 1}, {2, 1}, {3, 2}, {4, 2}}
	for index, meta := range seen {
		if meta.MessageID != queued.MessageID || meta.DeliveryCount != wantCounts[index][0] || meta.Attempt != wantCounts[index][1] {
			t.Errorf("delivery %d: message %s count %d attempt %d, want %s %v", index, meta.MessageID, meta.DeliveryCount, meta.Attempt, queued.MessageID, wantCounts[index])
		}
	}
	var rows int
	if err := world.pool.QueryRow(ctx, `SELECT count(*) FROM workflow_queue`).Scan(&rows); err != nil || rows != 0 {
		t.Fatalf("rows after success = %d err=%v", rows, err)
	}
}

func TestClaimHoldsAFlowWhileAnotherOfItsRunRuns(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	resumeAt, hopAt := time.Now().Add(time.Hour), time.Now()
	ids := map[string]string{}
	for name, input := range map[string]worlds.QueueParams{
		"flowA1": flowInput(runA, worlds.QueueOptions{IdempotencyKey: "1"}),
		"flowA2": flowInput(runA, worlds.QueueOptions{IdempotencyKey: "2"}),
		"stepA":  invokeInput(worlds.WorkflowInvokePayload{RunID: runA, StepID: "step_a"}, worlds.QueueOptions{}),
		"hopA":   invokeInput(worlds.WorkflowInvokePayload{RunID: runA, WaitContinuation: &worlds.WaitContinuation{CorrelationID: "wait", ResumeAt: &resumeAt, HopAt: &hopAt}}, worlds.QueueOptions{}),
		"flowB":  flowInput("wrun_b", worlds.QueueOptions{}),
	} {
		queued, err := world.Queue(ctx, input)
		if err != nil {
			t.Fatal(err)
		}
		ids[queued.MessageID] = name
	}
	claimed, err := world.claim(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{}
	var flowA delivery
	for _, item := range claimed {
		names[ids[item.id]] = true
		if name := ids[item.id]; name == "flowA1" || name == "flowA2" {
			flowA = item
		}
	}
	if len(claimed) != 4 || !names["stepA"] || !names["hopA"] || !names["flowB"] || names["flowA1"] == names["flowA2"] {
		t.Fatalf("first claim = %v", names)
	}
	if again, err := world.claim(ctx, 10); err != nil || len(again) != 0 {
		t.Fatalf("flow claimed while another flow of its run executes: %#v err=%v", again, err)
	}
	deliverWith(ctx, world, executorFunc(func(context.Context, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		return worlds.QueueHandlerResult{}, nil
	}), flowA)
	again, err := world.claim(ctx, 10)
	if err != nil || len(again) != 1 || again[0].id == flowA.id || !again[0].stored.Message.SerializedFlow() || again[0].stored.Message.RunID() != runA {
		t.Fatalf("claim after flow finished = %#v err=%v", again, err)
	}
}

// TestQueueDeliversOneFlowOfARunAtATime runs workers in two Worlds and checks
// two flows of one run never execute at once, while step deliveries run beside
// them.
func TestQueueDeliversOneFlowOfARunAtATime(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	a := testWorld(t, testPool(t, url, schema), Config{})
	b := testWorld(t, testPool(t, url, schema), Config{})
	ctx := context.Background()
	const flows, steps = 8, 8
	for i := range flows {
		if _, err := a.Queue(ctx, flowInput(runA, worlds.QueueOptions{})); err != nil {
			t.Fatal(err)
		}
		stepID := worlds.StepID(fmt.Sprintf("step_%d", i))
		if i < steps {
			if _, err := a.Queue(ctx, invokeInput(worlds.WorkflowInvokePayload{RunID: runA, StepID: stepID}, worlds.QueueOptions{})); err != nil {
				t.Fatal(err)
			}
		}
	}
	var mu sync.Mutex
	runningFlows, runningSteps, maxFlows, maxSteps, finished := 0, 0, 0, 0, 0
	done := make(chan struct{})
	execute := executorFunc(func(_ context.Context, message worlds.QueuePayload, _ worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		mu.Lock()
		if message.SerializedFlow() {
			runningFlows++
			maxFlows = max(maxFlows, runningFlows)
		} else {
			runningSteps++
			maxSteps = max(maxSteps, runningSteps)
		}
		mu.Unlock()
		time.Sleep(30 * time.Millisecond)
		mu.Lock()
		defer mu.Unlock()
		if message.SerializedFlow() {
			runningFlows--
		} else {
			runningSteps--
		}
		if finished++; finished == flows+steps {
			close(done)
		}
		return worlds.QueueHandlerResult{}, nil
	})
	workerCtx, stop := context.WithCancel(ctx)
	stoppedA, stoppedB := runWork(workerCtx, a, execute, 4), runWork(workerCtx, b, execute, 4)
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("deliveries did not finish")
	}
	stop()
	<-stoppedA
	<-stoppedB
	if maxFlows != 1 || maxSteps < 2 {
		t.Fatalf("most flows at once = %d, steps = %d", maxFlows, maxSteps)
	}
}

// TestQueueDeliversOneMessageOfALockTickAtATime queues a lock tick's
// messages for two grid points, deduplicated by their keys, and checks one
// is claimed at a time.
func TestQueueDeliversOneMessageOfALockTickAtATime(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	const id = "lk:tick"
	queueName := worlds.LockTickQueueName(worlds.WorkflowQueueName("wf"))
	var ids []string
	for _, point := range []time.Time{worlds.LockTickGridTime(time.Now()), worlds.LockTickGridTime(time.Now().Add(time.Minute)), worlds.LockTickGridTime(time.Now())} {
		key, _ := worlds.LockTickMessageKeys(id, point)
		queued, err := world.Queue(ctx, worlds.QueueParams{QueueName: queueName, Message: worlds.QueuePayload{LockTick: &worlds.LockTickPayload{ID: id, DeploymentID: "dpl_1"}}, Opts: worlds.QueueOptions{IdempotencyKey: key}})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, queued.MessageID)
	}
	if ids[0] != ids[2] || ids[0] == ids[1] || queueRows(t, world) != 2 {
		t.Fatalf("tick messages = %v, rows %d", ids, queueRows(t, world))
	}
	if _, err := world.pool.Exec(ctx, `UPDATE workflow_queue SET not_before = now() - interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	claimed, err := world.claim(ctx, 10)
	if err != nil || len(claimed) != 1 || claimed[0].stored.Message.LockTick == nil || claimed[0].stored.Message.LockTick.ID != id {
		t.Fatalf("claimed = %+v err=%v", claimed, err)
	}
	if again, err := world.claim(ctx, 10); err != nil || len(again) != 0 {
		t.Fatalf("claimed while the tick runs = %+v err=%v", again, err)
	}
	deliverWith(ctx, world, executorFunc(func(context.Context, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		return worlds.QueueHandlerResult{}, nil
	}), claimed[0])
	if next, err := world.claim(ctx, 10); err != nil || len(next) != 1 || next[0].id == claimed[0].id {
		t.Fatalf("claimed after the tick ran = %+v err=%v", next, err)
	}
}

// deliverDue makes the message's row due, claims it, and delivers it with
// result, returning the meta its delivery saw, or false when nothing was
// claimed.
func deliverDue(t *testing.T, world *World, id string, result outcome) (worlds.QueueMeta, bool) {
	t.Helper()
	ctx := context.Background()
	if _, err := world.pool.Exec(ctx, `UPDATE workflow_queue SET not_before = now() - interval '1 second' WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	claimed, err := world.claim(ctx, 10)
	if err != nil || len(claimed) > 1 {
		t.Fatalf("claimed = %#v err=%v", claimed, err)
	}
	if len(claimed) == 0 {
		return worlds.QueueMeta{}, false
	}
	var seen worlds.QueueMeta
	deliverWith(ctx, world, executorFunc(func(_ context.Context, _ worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		seen = meta
		return result.result, result.err
	}), claimed[0])
	return seen, true
}

// queueRows counts the queue's rows.
func queueRows(t *testing.T, world *World) int {
	t.Helper()
	var rows int
	if err := world.pool.QueryRow(context.Background(), `SELECT count(*) FROM workflow_queue`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	return rows
}

// TestRedeliveryCountsAttemptsAsWorldPostgres checks Attempt across
// redeliveries and failures: a spec 9 handoff keeps it, a spec 9 flow's
// delayed redelivery counts, a failure counts, and any other redelivery, as a
// step's in-place retry, starts it over from where the message's job started
// it, which after a handoff is the attempt it carried. DeliveryCount counts
// every delivery.
func TestRedeliveryCountsAttemptsAsWorldPostgres(t *testing.T) {
	t.Parallel()
	failed := outcome{err: errors.New("failed")}
	resumeAt, hopAt := time.Now().Add(time.Hour), time.Now()
	later, handoff, ack := redeliver(50*time.Millisecond), redeliver(0), outcome{}
	for name, test := range map[string]struct {
		input    worlds.QueueParams
		results  []outcome
		attempts []int
	}{
		"spec 9 flow": {
			invokeInput(worlds.WorkflowInvokePayload{RunID: runA, RunSpecVersion: worlds.SpecVersion}, worlds.QueueOptions{}),
			[]outcome{failed, handoff, later, failed, later, ack},
			[]int{1, 2, 2, 3, 4, 5},
		},
		"spec 9 step": {
			invokeInput(worlds.WorkflowInvokePayload{RunID: runA, StepID: "step_a", RunSpecVersion: worlds.SpecVersion}, worlds.QueueOptions{}),
			[]outcome{failed, failed, later, failed, handoff, later, ack},
			[]int{1, 2, 3, 1, 2, 2, 2},
		},
		"spec 9 wait hop": {
			invokeInput(worlds.WorkflowInvokePayload{RunID: runA, RunSpecVersion: worlds.SpecVersion, WaitContinuation: &worlds.WaitContinuation{CorrelationID: "wait", ResumeAt: &resumeAt, HopAt: &hopAt}}, worlds.QueueOptions{}),
			[]outcome{failed, later, ack},
			[]int{1, 2, 1},
		},
		"spec 8 flow": {
			invokeInput(worlds.WorkflowInvokePayload{RunID: runA, RunSpecVersion: 8}, worlds.QueueOptions{}),
			[]outcome{failed, handoff, failed, later, ack},
			[]int{1, 2, 1, 2, 1},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			world := newTestWorld(t)
			queued, err := world.Queue(context.Background(), test.input)
			if err != nil {
				t.Fatal(err)
			}
			for index, result := range test.results {
				seen, ok := deliverDue(t, world, queued.MessageID, result)
				if !ok {
					t.Fatalf("delivery %d: nothing claimed", index)
				}
				if seen.MessageID != queued.MessageID || seen.DeliveryCount != index+1 || seen.Attempt != test.attempts[index] {
					t.Fatalf("delivery %d: message %s count %d attempt %d, want %s %d %d", index, seen.MessageID, seen.DeliveryCount, seen.Attempt, queued.MessageID, index+1, test.attempts[index])
				}
			}
			if rows := queueRows(t, world); rows != 0 {
				t.Fatalf("rows after success = %d", rows)
			}
		})
	}
}

// TestFailedDeliveryIsDroppedAfterTheJobsAttempts checks a message whose job
// failed maxJobAttempts deliveries is deleted, that a crashed delivery
// counts, and that a Redelivery starts a new job with its own attempts.
func TestFailedDeliveryIsDroppedAfterTheJobsAttempts(t *testing.T) {
	t.Parallel()
	failed := outcome{err: errors.New("failed")}
	t.Run("failure", func(t *testing.T) {
		t.Parallel()
		world := newTestWorld(t)
		queued, err := world.Queue(context.Background(), flowInput(runA, worlds.QueueOptions{}))
		if err != nil {
			t.Fatal(err)
		}
		// The job has failed all but its last two attempts.
		if _, err := world.pool.Exec(context.Background(), `UPDATE workflow_queue SET deliveries = $1`, maxJobAttempts-2); err != nil {
			t.Fatal(err)
		}
		if _, ok := deliverDue(t, world, queued.MessageID, failed); !ok || queueRows(t, world) != 1 {
			t.Fatalf("message dropped before its job's last attempt")
		}
		if _, ok := deliverDue(t, world, queued.MessageID, failed); !ok || queueRows(t, world) != 0 {
			t.Fatalf("message kept after its job's last attempt failed: rows %d", queueRows(t, world))
		}
	})
	t.Run("crash", func(t *testing.T) {
		t.Parallel()
		world := newTestWorld(t)
		queued, err := world.Queue(context.Background(), flowInput(runA, worlds.QueueOptions{}))
		if err != nil {
			t.Fatal(err)
		}
		// A worker crashed during the job's last attempt.
		if _, err := world.pool.Exec(context.Background(), `UPDATE workflow_queue SET deliveries = $1, lease_until = now() - interval '1 second'`, maxJobAttempts); err != nil {
			t.Fatal(err)
		}
		if seen, ok := deliverDue(t, world, queued.MessageID, outcome{}); ok || queueRows(t, world) != 0 {
			t.Fatalf("exhausted message delivered = %#v, rows %d", seen, queueRows(t, world))
		}
	})
	t.Run("redelivery", func(t *testing.T) {
		t.Parallel()
		world := newTestWorld(t)
		queued, err := world.Queue(context.Background(), flowInput(runA, worlds.QueueOptions{SpecVersion: worlds.SpecVersion}))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := world.pool.Exec(context.Background(), `UPDATE workflow_queue SET deliveries = $1`, maxJobAttempts-1); err != nil {
			t.Fatal(err)
		}
		// The job's last attempt redelivers, so the next job has every
		// attempt.
		if _, ok := deliverDue(t, world, queued.MessageID, redeliver(time.Millisecond)); !ok {
			t.Fatal("nothing claimed")
		}
		for range 2 {
			if _, ok := deliverDue(t, world, queued.MessageID, failed); !ok || queueRows(t, world) != 1 {
				t.Fatalf("redelivered message dropped: rows %d", queueRows(t, world))
			}
		}
	})
}

// runA is a run ID minted when the tests start, as a World requires
// of a new run.
var runA = worlds.NewRunID()

// deliverWith executes the claimed item with execute in place of the World's
// executor.
func deliverWith(ctx context.Context, world *World, execute executorFunc, item delivery) {
	world.execute = execute
	world.deliver(ctx, item)
}

// SDK: packages/world-postgres/src/job-lease.test.ts > createJobLeases > renews a running delivery every quarter of the stale window and stops when it finishes
func TestSDKDeliveryRenewsItsLeaseWhileItRuns(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	world := testWorld(t, testPool(t, url, schema), Config{LeaseDuration: 300 * time.Millisecond})
	ctx := context.Background()
	queued, err := world.Queue(ctx, flowInput(runA, worlds.QueueOptions{}))
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := world.claim(ctx, 10)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claimed = %#v err=%v", claimed, err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		deliverWith(ctx, world, executorFunc(func(context.Context, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
			time.Sleep(1200 * time.Millisecond)
			return worlds.QueueHandlerResult{}, nil
		}), claimed[0])
	}()
	// The delivery outlives its lease four times over, and no other worker
	// claims it meanwhile.
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if again, err := world.claim(ctx, 10); err != nil || len(again) != 0 {
			t.Fatalf("claimed while the delivery runs = %#v err=%v", again, err)
		}
	}
	<-done
	if rows := queueRows(t, world); rows != 0 {
		t.Fatalf("message %s left %d rows after its delivery succeeded", queued.MessageID, rows)
	}
}

// SDK: packages/world-postgres/src/job-lease.test.ts > createJobLeases > refuses to acknowledge a delivery whose lock was taken away
func TestSDKDeliveryThatLostItsLeaseIsNotAcknowledged(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	world := testWorld(t, testPool(t, url, schema), Config{LeaseDuration: 300 * time.Millisecond})
	ctx := context.Background()
	queued, err := world.Queue(ctx, flowInput(runA, worlds.QueueOptions{}))
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := world.claim(ctx, 10)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claimed = %#v err=%v", claimed, err)
	}
	cancelled := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		deliverWith(ctx, world, executorFunc(func(ctx context.Context, _ worlds.QueuePayload, _ worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
			// Another worker takes the delivery over, as after this one
			// stalled past its lease.
			if _, err := world.pool.Exec(context.Background(), `UPDATE workflow_queue SET deliveries = deliveries + 1, lease_until = now() + interval '1 minute' WHERE id = $1`, queued.MessageID); err != nil {
				return worlds.QueueHandlerResult{}, err
			}
			select {
			case <-ctx.Done():
				close(cancelled)
			case <-time.After(5 * time.Second):
			}
			// Success, which must not acknowledge the other worker's
			// delivery.
			return worlds.QueueHandlerResult{}, nil
		}), claimed[0])
	}()
	select {
	case <-cancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("the delivery was not told it lost its lease")
	}
	<-done
	var deliveries int
	var leased bool
	if err := world.pool.QueryRow(ctx, `SELECT deliveries, lease_until > now() FROM workflow_queue WHERE id = $1`, queued.MessageID).Scan(&deliveries, &leased); err != nil {
		t.Fatalf("the other worker's delivery is gone: %v", err)
	}
	if deliveries != claimed[0].deliveries+1 || !leased {
		t.Fatalf("row = deliveries %d leased %v, want the other worker's", deliveries, leased)
	}
}

// SDK: packages/world-postgres/src/queue.test.ts > postgres queue http execution > leaves job attempts for redeliveries past core max deliveries
func TestSDKJobHasAttemptsPastTheCoresMaxDeliveries(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	queued, err := world.Queue(context.Background(), flowInput(runA, worlds.QueueOptions{}))
	if err != nil {
		t.Fatal(err)
	}
	// The core records MAX_DELIVERIES_EXCEEDED on delivery 49, and a
	// transient failure of that write must still be redelivered.
	if _, err := world.pool.Exec(context.Background(), `UPDATE workflow_queue SET deliveries = 48`); err != nil {
		t.Fatal(err)
	}
	if seen, ok := deliverDue(t, world, queued.MessageID, outcome{err: errors.New("terminal write failed")}); !ok || seen.Attempt != 49 {
		t.Fatalf("delivery = %#v claimed %v, want attempt 49", seen, ok)
	}
	if rows := queueRows(t, world); rows != 1 {
		t.Fatalf("rows after the failed terminal write = %d, want the message kept", rows)
	}
}
