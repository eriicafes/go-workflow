package postgresworld

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/postgres/internal/graphile"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestQueueRoundTripsEveryField(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	world := testWorld(t, testPool(t, url, schema), Config{DeploymentAffinity: true})
	ctx := context.Background()
	due := time.Now().Add(-time.Second).UTC().Round(time.Millisecond)
	resumeAt, hopAt := due.Add(time.Hour), due
	want := worlds.QueueInput{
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
	claimed, err := world.claimJobs(ctx, 10)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claimed = %#v err=%v", claimed, err)
	}
	if !strings.HasPrefix(queued.MessageID, "msg_") {
		t.Fatalf("message ID %q, want msg_<ULID>", queued.MessageID)
	}
	var message worlds.QueuePayload
	var meta worlds.QueueMeta
	deliverWith(ctx, world, func(_ context.Context, delivered worlds.QueuePayload, deliveredMeta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		message, meta = delivered, deliveredMeta
		return worlds.QueueHandlerResult{}, nil
	}, claimed[0])
	if !reflect.DeepEqual(message, want.Message) {
		t.Fatalf("delivered message = %#v\nwant %#v", message.WorkflowInvoke, want.Message.WorkflowInvoke)
	}
	if meta.CreatedAt.IsZero() || time.Since(meta.CreatedAt) > time.Minute || time.Since(meta.InvocationStartedAt) > time.Minute {
		t.Fatalf("CreatedAt = %s, InvocationStartedAt = %s", meta.CreatedAt, meta.InvocationStartedAt)
	}
	wantMeta := worlds.QueueMeta{QueueName: want.QueueName, MessageID: queued.MessageID, Attempt: 1, CreatedAt: meta.CreatedAt, DeliveryCount: 1, DeploymentID: "dpl_1", InvocationStartedAt: meta.InvocationStartedAt}
	if meta != wantMeta {
		t.Fatalf("meta = %#v, want %#v", meta, wantMeta)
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
	if claimed, err := world.claimJobs(ctx, 10); err != nil || len(claimed) != 0 {
		t.Fatalf("claimed before the delay = %#v err=%v", claimed, err)
	}
}

// TestQueueDeduplicatesByIdempotencyKey checks a keyed message is stored
// once while a job holds its key, executing included, and that a message of
// an earlier run instead replaces the one queued and keeps when it is due.
func TestQueueDeduplicatesByIdempotencyKey(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	keyed := func(specVersion int, delay time.Duration) worlds.QueueInput {
		return invokeInput(worlds.WorkflowInvokePayload{RunID: runA, RunSpecVersion: specVersion}, worlds.QueueOptions{IdempotencyKey: fmt.Sprint("key-", specVersion), Delay: delay})
	}
	first, err := world.Queue(ctx, keyed(9, 0))
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := world.claimJobs(ctx, 10)
	if err != nil || len(claimed) != 1 || claimed[0].data.MessageID != first.MessageID {
		t.Fatalf("claimed = %#v err=%v", claimed, err)
	}
	if again, err := world.Queue(ctx, keyed(9, 0)); err != nil || again.MessageID != first.MessageID || jobCount(t, world) != 1 {
		t.Fatalf("key while executing = %#v err=%v", again, err)
	}
	if _, err := world.jobs.Complete(ctx, claimed[0].Job); err != nil {
		t.Fatal(err)
	}
	if fresh, err := world.Queue(ctx, keyed(9, time.Hour)); err != nil || fresh.MessageID == first.MessageID {
		t.Fatalf("key after its job completed = %#v err=%v", fresh, err)
	}
	earlier, err := world.Queue(ctx, keyed(8, time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if replaced, err := world.Queue(ctx, keyed(8, 0)); err != nil || replaced.MessageID == earlier.MessageID || jobCount(t, world) != 2 {
		t.Fatalf("key of a spec 8 run = %#v err=%v", replaced, err)
	}
	if claimed, err := world.claimJobs(ctx, 10); err != nil || len(claimed) != 0 {
		t.Fatalf("claimed before the first message was due = %#v err=%v", claimed, err)
	}
}

// TestQueueKeepsAMessagePastItsRetention checks a message does not expire:
// past its Retention it is still claimed, and still holds its idempotency
// key.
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
	claimed, err := world.claimJobs(ctx, 10)
	if err != nil || len(claimed) != 1 || claimed[0].data.MessageID != queued.MessageID {
		t.Fatalf("claimed past the retention = %#v err=%v", claimed, err)
	}
}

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
func flowInput(runID worlds.RunID, opts worlds.QueueOptions) worlds.QueueInput {
	return invokeInput(worlds.WorkflowInvokePayload{RunID: runID, RunSpecVersion: worlds.SpecVersion}, opts)
}

// invokeInput returns the input of a run's message.
func invokeInput(message worlds.WorkflowInvokePayload, opts worlds.QueueOptions) worlds.QueueInput {
	return worlds.QueueInput{QueueName: worlds.WorkflowQueueName("wf"), Message: worlds.QueuePayload{WorkflowInvoke: &message}, Opts: opts}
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
	case <-time.After(30 * time.Second):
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
	if jobs := jobCount(t, world); jobs != 0 {
		t.Fatalf("jobs after success = %d", jobs)
	}
}

// TestQueueDeliversOneFlowOfARunAtATime runs workers in two Worlds and checks
// two flows of one run never execute at once, while step deliveries run beside
// them, and that every message is settled.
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
	runningFlows, runningSteps, maxFlows, maxSteps := 0, 0, 0, 0
	// A step runs until two have run at once.
	stepsTogether := make(chan struct{})
	execute := executorFunc(func(_ context.Context, message worlds.QueuePayload, _ worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		mu.Lock()
		if message.SerializedFlow() {
			runningFlows++
			maxFlows = max(maxFlows, runningFlows)
		} else {
			runningSteps++
			if maxSteps = max(maxSteps, runningSteps); runningSteps == 2 {
				select {
				case <-stepsTogether:
				default:
					close(stepsTogether)
				}
			}
		}
		mu.Unlock()
		if message.SerializedFlow() {
			time.Sleep(30 * time.Millisecond)
		} else {
			select {
			case <-stepsTogether:
			case <-time.After(15 * time.Second):
			}
		}
		mu.Lock()
		defer mu.Unlock()
		if message.SerializedFlow() {
			runningFlows--
		} else {
			runningSteps--
		}
		return worlds.QueueHandlerResult{}, nil
	})
	workerCtx, stop := context.WithCancel(ctx)
	stoppedA, stoppedB := runWork(workerCtx, a, execute, 4), runWork(workerCtx, b, execute, 4)
	for deadline := time.Now().Add(30 * time.Second); jobCount(t, a) > 0; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("deliveries did not finish")
		}
	}
	stop()
	<-stoppedA
	<-stoppedB
	if maxFlows != 1 || maxSteps < 2 {
		t.Fatalf("most flows at once = %d, steps = %d", maxFlows, maxSteps)
	}
}

// deliverDue makes the message's job due, claims it, and delivers it with
// result, returning the meta its delivery saw, or false when nothing was
// claimed.
func deliverDue(t *testing.T, world *World, messageID string, result outcome) (worlds.QueueMeta, bool) {
	t.Helper()
	ctx := context.Background()
	if _, err := world.pool.Exec(ctx, `UPDATE _private_jobs SET run_at = now() WHERE payload->>'messageId' = $1`, messageID); err != nil {
		t.Fatal(err)
	}
	claimed, err := world.claimJobs(ctx, 10)
	if err != nil || len(claimed) > 1 {
		t.Fatalf("claimed = %#v err=%v", claimed, err)
	}
	if len(claimed) == 0 {
		return worlds.QueueMeta{}, false
	}
	var seen worlds.QueueMeta
	deliverWith(ctx, world, func(_ context.Context, _ worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		seen = meta
		return result.result, result.err
	}, claimed[0])
	return seen, true
}

// jobCount counts the queue's jobs.
func jobCount(t *testing.T, world *World) int {
	t.Helper()
	return count(t, world, `SELECT count(*) FROM _private_jobs`)
}

// queuedFlows returns the flows queued, by run.
func queuedFlows(t *testing.T, world *World) map[worlds.RunID][]messageData {
	t.Helper()
	rows, err := world.pool.Query(context.Background(), `SELECT payload::text FROM _private_jobs`)
	if err != nil {
		t.Fatal(err)
	}
	payloads, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	flows := map[worlds.RunID][]messageData{}
	for _, payload := range payloads {
		var data messageData
		if err := json.Unmarshal([]byte(payload), &data); err != nil {
			t.Fatal(err)
		}
		message, err := data.message()
		if err != nil {
			t.Fatal(err)
		}
		if message.SerializedFlow() {
			flows[message.RunID()] = append(flows[message.RunID()], data)
		}
	}
	return flows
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
		input    worlds.QueueInput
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
			if jobs := jobCount(t, world); jobs != 0 {
				t.Fatalf("jobs after success = %d", jobs)
			}
		})
	}
}

// TestFailedDeliveryIsRetriedUpToTheJobsAttempts checks a failed delivery is
// retried after Graphile Worker's backoff, or later when its error asks for
// it, until the job is out of attempts, and that a redelivery starts a new job
// with its own attempts.
func TestFailedDeliveryIsRetriedUpToTheJobsAttempts(t *testing.T) {
	t.Parallel()
	failed := outcome{err: errors.New("failed")}
	// afterDelivery sets the job's attempts, delivers it, and returns how long
	// until it is due again.
	afterDelivery := func(t *testing.T, world *World, messageID string, attempts int, result outcome) time.Duration {
		t.Helper()
		ctx := context.Background()
		if _, err := world.pool.Exec(ctx, `UPDATE _private_jobs SET attempts = $1`, attempts); err != nil {
			t.Fatal(err)
		}
		if _, ok := deliverDue(t, world, messageID, result); !ok {
			t.Fatal("nothing claimed")
		}
		var seconds float64
		if err := world.pool.QueryRow(ctx, `SELECT extract(epoch FROM run_at - now()) FROM _private_jobs WHERE locked_at IS NULL`).Scan(&seconds); err != nil {
			t.Fatal(err)
		}
		return time.Duration(seconds * float64(time.Second))
	}
	t.Run("backoff", func(t *testing.T) {
		t.Parallel()
		world := newTestWorld(t)
		queued, err := world.Queue(context.Background(), flowInput(runA, worlds.QueueOptions{}))
		if err != nil {
			t.Fatal(err)
		}
		for attempt, seconds := range map[int]float64{1: math.E, 2: math.Exp(2), 10: math.Exp(10), 40: math.Exp(10)} {
			want := time.Duration(seconds * float64(time.Second))
			if got := afterDelivery(t, world, queued.MessageID, attempt-1, failed); got > want || got < want-time.Second {
				t.Errorf("retried in %s after attempt %d, want %s", got, attempt, want)
			}
		}
		throttled := outcome{err: &worlds.ThrottleError{After: time.Minute}}
		if got := afterDelivery(t, world, queued.MessageID, 0, throttled); got > time.Minute || got < 59*time.Second {
			t.Errorf("throttled delivery retried in %s", got)
		}
	})
	t.Run("last attempt", func(t *testing.T) {
		t.Parallel()
		world := newTestWorld(t)
		queued, err := world.Queue(context.Background(), flowInput(runA, worlds.QueueOptions{}))
		if err != nil {
			t.Fatal(err)
		}
		afterDelivery(t, world, queued.MessageID, maxJobAttempts-1, failed)
		if seen, ok := deliverDue(t, world, queued.MessageID, outcome{}); ok {
			t.Fatalf("delivered after the job's last attempt: %+v", seen)
		}
	})
	t.Run("redelivery", func(t *testing.T) {
		t.Parallel()
		world := newTestWorld(t)
		queued, err := world.Queue(context.Background(), flowInput(runA, worlds.QueueOptions{}))
		if err != nil {
			t.Fatal(err)
		}
		afterDelivery(t, world, queued.MessageID, maxJobAttempts-1, redeliver(time.Millisecond))
		if seen, ok := deliverDue(t, world, queued.MessageID, failed); !ok || seen.DeliveryCount != maxJobAttempts+1 {
			t.Fatalf("redelivery = %+v, delivered %v", seen, ok)
		}
	})
}

// TestRunLeaseHoldsAFlowsMessage checks what a flow leaves on its run's lease
// while another is delivered: a wake the holder runs again for, and a message
// with data of its own, which is queued once the lease is released.
func TestRunLeaseHoldsAFlowsMessage(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	input := invokeInput(worlds.WorkflowInvokePayload{RunID: runA, RunInput: &worlds.RunInput{Input: []byte(`"in"`), WorkflowName: "wf", SpecVersion: worlds.SpecVersion}}, worlds.QueueOptions{})
	if _, err := world.Queue(ctx, flowInput(runA, worlds.QueueOptions{})); err != nil {
		t.Fatal(err)
	}
	holder, err := world.claimJobs(ctx, 1)
	if err != nil || len(holder) != 1 {
		t.Fatalf("claimed = %#v err=%v", holder, err)
	}
	var counts []int
	execute := func(_ context.Context, message worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		counts = append(counts, meta.DeliveryCount)
		if len(counts) > 1 {
			return worlds.QueueHandlerResult{}, nil
		}
		// Two wakes and a start arrive while the first flow is delivered.
		for _, input := range []worlds.QueueInput{flowInput(runA, worlds.QueueOptions{}), flowInput(runA, worlds.QueueOptions{}), input} {
			if _, err := world.Queue(ctx, input); err != nil {
				t.Error(err)
			}
		}
		others, err := world.claimJobs(ctx, 10)
		if err != nil || len(others) != 3 {
			t.Errorf("claimed = %#v err=%v", others, err)
		}
		for _, other := range others {
			world.deliver(ctx, other)
		}
		if held := len(counts); held != 1 || jobCount(t, world) != 1 {
			t.Errorf("%d flows delivered beside the first, %d jobs", held-1, jobCount(t, world))
		}
		return worlds.QueueHandlerResult{}, nil
	}
	deliverWith(ctx, world, execute, holder[0])
	if !slices.Equal(counts, []int{1, 2}) {
		t.Fatalf("delivery counts = %v, want the holder's delivery and one re-run", counts)
	}
	left := queuedFlows(t, world)[runA]
	if len(left) != 1 || count(t, world, `SELECT count(*) FROM workflow_run_delivery_leases`) != 0 {
		t.Fatalf("queued after the lease's release = %+v", left)
	}
	if message, err := left[0].message(); err != nil || message.WorkflowInvoke.RunInput == nil {
		t.Fatalf("deferred message = %+v err=%v", message.WorkflowInvoke, err)
	}
	if seen, ok := deliverDue(t, world, left[0].MessageID, outcome{}); !ok || seen.Attempt != 1 || seen.DeliveryCount != 1 {
		t.Fatalf("deferred delivery = %+v, delivered %v", seen, ok)
	}
}

// TestRecoverOrphansQueuesWhatALeaseHeld checks a lease whose owner can't run
// anymore is deleted and what was left on it queued, and a live one kept.
func TestRecoverOrphansQueuesWhatALeaseHeld(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	for range 2 {
		if _, err := world.Queue(ctx, flowInput(runA, worlds.QueueOptions{})); err != nil {
			t.Fatal(err)
		}
	}
	claimed, err := world.claimJobs(ctx, 2)
	if err != nil || len(claimed) != 2 {
		t.Fatalf("claimed = %#v err=%v", claimed, err)
	}
	if claim, err := world.claimLease(ctx, runA, claimed[0], true); err != nil || claim != leaseOwned {
		t.Fatalf("first claim = %v err=%v", claim, err)
	}
	if claim, err := world.claimLease(ctx, runA, claimed[1], true); err != nil || claim != leaseLeft {
		t.Fatalf("second claim = %v err=%v", claim, err)
	}
	if _, err := world.jobs.Complete(ctx, claimed[1].Job); err != nil {
		t.Fatal(err)
	}
	if err := world.recoverOrphans(ctx); err != nil || count(t, world, `SELECT count(*) FROM workflow_run_delivery_leases`) != 1 {
		t.Fatalf("a live lease was recovered, err=%v", err)
	}
	if _, err := world.jobs.Complete(ctx, claimed[0].Job); err != nil {
		t.Fatal(err)
	}
	if err := world.recoverOrphans(ctx); err != nil {
		t.Fatal(err)
	}
	left := queuedFlows(t, world)[runA]
	if len(left) != 1 || left[0].MessageID != claimed[1].data.MessageID || count(t, world, `SELECT count(*) FROM workflow_run_delivery_leases`) != 0 {
		t.Fatalf("queued after recovery = %+v", left)
	}
}

// TestFlowWithoutASpecVersionTakesTheLease checks a flow whose sender did not
// know its run's spec version is delivered with the version the run records.
func TestFlowWithoutASpecVersionTakesTheLease(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	runID := startRun(t, world, "")
	if _, err := world.Queue(ctx, invokeInput(worlds.WorkflowInvokePayload{RunID: runID}, worlds.QueueOptions{})); err != nil {
		t.Fatal(err)
	}
	claimed, err := world.claimJobs(ctx, 1)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claimed = %#v err=%v", claimed, err)
	}
	version, leases := 0, 0
	deliverWith(ctx, world, func(_ context.Context, message worlds.QueuePayload, _ worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		version, leases = message.WorkflowInvoke.RunSpecVersion, count(t, world, `SELECT count(*) FROM workflow_run_delivery_leases`)
		return worlds.QueueHandlerResult{}, nil
	}, claimed[0])
	if version < worlds.SpecVersion || leases != 1 {
		t.Fatalf("delivered with spec version %d and %d leases", version, leases)
	}
}

// TestDeploymentsHaveTheirOwnTasks checks a World with a DeploymentID delivers
// only its deployment's messages, and any World sends a message to the task
// of the deployment it is addressed to.
func TestDeploymentsHaveTheirOwnTasks(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	open := func(deploymentID string) *World {
		return testWorld(t, testPool(t, url, schema), Config{DeploymentID: deploymentID})
	}
	unpinned, a, b := open(""), open("dpl_a"), open("dpl_b")
	if unpinned.Capabilities().DeploymentAffinity || !a.Capabilities().DeploymentAffinity {
		t.Fatal("only a World with a DeploymentID declares deployment affinity")
	}
	ctx := context.Background()
	for sender, deployments := range map[*World][]string{unpinned: {"", "dpl_a"}, a: {"", "dpl_b", DefaultDeploymentID}} {
		for _, deployment := range deployments {
			if _, err := sender.Queue(ctx, flowInput(worlds.NewRunID(), worlds.QueueOptions{DeploymentID: deployment})); err != nil {
				t.Fatal(err)
			}
		}
	}
	for world, want := range map[*World]int{unpinned: 2, a: 2, b: 1} {
		if claimed, err := world.claimJobs(ctx, 10); err != nil || len(claimed) != want {
			t.Errorf("%s claimed %d messages, want %d, err=%v", world.flowsTask, len(claimed), want, err)
		}
	}
	if _, err := Open(ctx, Config{Pool: unpinned.pool, DeploymentID: "a b"}); err == nil {
		t.Error("a deployment ID with a space was accepted")
	}
}

// TestReleasedJobsAreAnnounced checks an interrupted delivery's job is
// released with the notification that wakes the other processes. It is not
// parallel: every test's World notifies the database's one channel.
func TestReleasedJobsAreAnnounced(t *testing.T) {
	world := newTestWorld(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := world.Queue(ctx, flowInput(runA, worlds.QueueOptions{})); err != nil {
		t.Fatal(err)
	}
	claimed, err := world.claimJobs(ctx, 1)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claimed = %#v err=%v", claimed, err)
	}
	conn, err := world.pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, `LISTEN "`+graphile.Channel+`"`); err != nil {
		t.Fatal(err)
	}
	if held, err := world.jobs.Release(ctx, claimed[0].Job); err != nil || !held {
		t.Fatalf("released = %v err=%v", held, err)
	}
	if _, err := conn.Conn().WaitForNotification(ctx); err != nil {
		t.Fatal(err)
	}
	if held, err := world.jobs.Release(ctx, claimed[0].Job); err != nil || held {
		t.Fatalf("released again = %v err=%v", held, err)
	}
}

// TestStaleJobLocksAreReleased checks a delivery whose lock went unrenewed is
// delivered again, a step's as well as a flow's, and one still renewed isn't.
func TestStaleJobLocksAreReleased(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	step := invokeInput(worlds.WorkflowInvokePayload{RunID: runA, StepID: "step_1", RunSpecVersion: worlds.SpecVersion}, worlds.QueueOptions{IdempotencyKey: "step_1"})
	for _, input := range []worlds.QueueInput{step, flowInput(runA, worlds.QueueOptions{}), flowInput(worlds.NewRunID(), worlds.QueueOptions{})} {
		if _, err := world.Queue(ctx, input); err != nil {
			t.Fatal(err)
		}
	}
	claimed, err := world.claimJobs(ctx, 10)
	if err != nil || len(claimed) != 3 {
		t.Fatalf("claimed = %#v err=%v", claimed, err)
	}
	if _, err := world.pool.Exec(ctx, `UPDATE _private_jobs SET locked_at = now() - interval '6 minutes'`); err != nil {
		t.Fatal(err)
	}
	if held, err := world.jobs.Renew(ctx, claimed[2].Job); err != nil || !held {
		t.Fatalf("renewed = %v err=%v", held, err)
	}
	if err := world.releaseStaleJobs(ctx); err != nil {
		t.Fatal(err)
	}
	again, err := world.claimJobs(ctx, 10)
	if err != nil || len(again) != 2 {
		t.Fatalf("claimed after the release = %#v err=%v", again, err)
	}
	for _, job := range again {
		if job.data.MessageID == claimed[2].data.MessageID || job.attempt() != 2 {
			t.Errorf("claimed %s on attempt %d", job.data.MessageID, job.attempt())
		}
	}
}

// cut loses the connection of the first statements that contain sql.
type cut struct {
	sql string
	// runs is set when the server runs them, and only their answer is lost.
	runs  bool
	times int32
	left  atomic.Int32
}

// cutConn is a connection to Postgres that a cut may lose.
type cutConn struct {
	net.Conn
	cut *cut
}

func (c cutConn) Write(message []byte) (int, error) {
	if !bytes.Contains(message, []byte(c.cut.sql)) || c.cut.left.Add(-1) < 0 {
		return c.Conn.Write(message)
	}
	defer c.Conn.Close()
	if !c.cut.runs {
		return 0, net.ErrClosed
	}
	if n, err := c.Conn.Write(message); err != nil {
		return n, err
	}
	// The server ends its answer once the statement committed.
	answer := make([]byte, 1<<16)
	for {
		n, err := c.Conn.Read(answer)
		if err != nil || bytes.HasSuffix(answer[:n], []byte("Z\x00\x00\x00\x05I")) {
			return len(message), err
		}
	}
}

// TestJobsOfALostConnectionAreDelivered checks a job isn't left locked by a
// claim or a delivery whose connection was lost, well before its lock is
// stale.
func TestJobsOfALostConnectionAreDelivered(t *testing.T) {
	t.Parallel()
	const claim, complete, fail = "SKIP LOCKED", "DELETE FROM", "last_error ="
	for name, test := range map[string]struct {
		cut   *cut
		fails bool
		// deliveries is how often the message is delivered.
		deliveries int32
	}{
		"claim whose answer is lost":      {cut: &cut{sql: claim, runs: true, times: 1}, deliveries: 1},
		"claim that is lost":              {cut: &cut{sql: claim, times: 1}, deliveries: 1},
		"completion that is lost":         {cut: &cut{sql: complete, times: 1}, deliveries: 1},
		"completion whose answer is lost": {cut: &cut{sql: complete, runs: true, times: 1}, deliveries: 1},
		"completion that stays lost":      {cut: &cut{sql: complete, times: settleAttempts}, deliveries: 2},
		"failure that is lost":            {cut: &cut{sql: fail, times: 1}, fails: true, deliveries: 2},
		"failure that stays lost":         {cut: &cut{sql: fail, times: settleAttempts}, fails: true, deliveries: 2},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			url, schema := testSchema(t)
			world := testWorld(t, testPool(t, url, schema), Config{})
			ctx, stop := context.WithTimeout(context.Background(), 30*time.Second)
			defer stop()
			if _, err := world.Queue(ctx, flowInput(runA, worlds.QueueOptions{})); err != nil {
				t.Fatal(err)
			}
			// Only the queue's statements go over the connections cut, each
			// sent with its SQL.
			config := world.pool.Config()
			config.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeExec
			test.cut.left.Store(test.cut.times)
			config.ConnConfig.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
				conn, err := new(net.Dialer).DialContext(ctx, network, address)
				return cutConn{conn, test.cut}, err
			}
			pool, err := pgxpool.NewWithConfig(ctx, config)
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			world.jobs = graphile.New(pool, schema+"_jobs")
			var deliveries atomic.Int32
			workCtx, stopWork := context.WithCancel(ctx)
			stopped := runWork(workCtx, world, func(context.Context, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
				if deliveries.Add(1) == 1 && test.fails {
					return worlds.QueueHandlerResult{}, errors.New("failed")
				}
				return worlds.QueueHandlerResult{}, nil
			}, 2)
			for jobCount(t, world) > 0 && ctx.Err() == nil {
				time.Sleep(10 * time.Millisecond)
			}
			stopWork()
			<-stopped
			if ctx.Err() != nil {
				t.Fatalf("the job is stuck after %d deliveries", deliveries.Load())
			}
			if got := deliveries.Load(); got != test.deliveries {
				t.Errorf("%d deliveries, want %d", got, test.deliveries)
			}
			if left := test.cut.left.Load(); left > 0 {
				t.Errorf("%d statements were not cut", left)
			}
		})
	}
}

// TestWakePendingIsClearedByAFlow checks an event that wakes its run leaves
// wake_pending set until a flow of the run completes; a step's delivery
// doesn't clear it.
func TestWakePendingIsClearedByAFlow(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	runID := startRun(t, world, "")
	writeEvent(t, world, runID, worlds.EventTypeRunStarted, "", nil)
	pending := func() int {
		return count(t, world, `SELECT count(*) FROM workflow_runs WHERE id = $1 AND wake_pending`, runID)
	}
	if pending() != 1 {
		t.Fatal("a started run has no wake pending")
	}
	for _, step := range []worlds.StepID{"step_1", ""} {
		queued, err := world.Queue(ctx, invokeInput(worlds.WorkflowInvokePayload{RunID: runID, StepID: step, RunSpecVersion: worlds.SpecVersion}, worlds.QueueOptions{}))
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := deliverDue(t, world, queued.MessageID, outcome{}); !ok {
			t.Fatal("nothing claimed")
		}
		if cleared := pending() == 0; cleared != (step == "") {
			t.Errorf("wake cleared by the delivery of step %q = %v", step, cleared)
		}
	}
}

// runA is a run ID minted when the tests start, as a World requires
// of a new run.
var runA = worlds.NewRunID()

// deliverWith executes the claimed item with execute in place of the World's
// executor.
func deliverWith(ctx context.Context, world *World, execute executorFunc, item claimedJob) {
	world.execute = execute
	world.deliver(ctx, item)
}

// SDK: packages/world-postgres/src/job-lease.test.ts > createJobLeases > renews a running delivery every quarter of the stale window and stops when it finishes
func TestSDKDeliveryRenewsItsLeaseWhileItRuns(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	world := testWorld(t, testPool(t, url, schema), Config{JobLockStale: 2 * time.Second})
	ctx := context.Background()
	queued, err := world.Queue(ctx, flowInput(runA, worlds.QueueOptions{}))
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := world.claimJobs(ctx, 10)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claimed = %#v err=%v", claimed, err)
	}
	finish, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		deliverWith(ctx, world, executorFunc(func(context.Context, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
			<-finish
			return worlds.QueueHandlerResult{}, nil
		}), claimed[0])
	}()
	// The delivery outlives its lease twice over, and no other worker
	// claims it meanwhile.
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if err := world.releaseStaleJobs(ctx); err != nil {
			t.Fatal(err)
		}
		if again, err := world.claimJobs(ctx, 10); err != nil || len(again) != 0 {
			t.Fatalf("claimed while the delivery runs = %#v err=%v", again, err)
		}
	}
	close(finish)
	<-done
	if jobs := jobCount(t, world); jobs != 0 {
		t.Fatalf("message %s left %d jobs after its delivery succeeded", queued.MessageID, jobs)
	}
}

// SDK: packages/world-postgres/src/job-lease.test.ts > createJobLeases > refuses to acknowledge a delivery whose lock was taken away
func TestSDKDeliveryThatLostItsLeaseIsNotAcknowledged(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	world := testWorld(t, testPool(t, url, schema), Config{JobLockStale: 300 * time.Millisecond})
	ctx := context.Background()
	queued, err := world.Queue(ctx, flowInput(runA, worlds.QueueOptions{}))
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := world.claimJobs(ctx, 10)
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
			if _, err := world.pool.Exec(context.Background(), `UPDATE _private_jobs SET locked_by = 'worker-other' WHERE key = $1`, queued.MessageID); err != nil {
				return worlds.QueueHandlerResult{}, err
			}
			select {
			case <-ctx.Done():
				close(cancelled)
			case <-time.After(30 * time.Second):
			}
			// Success, which must not acknowledge the other worker's
			// delivery.
			return worlds.QueueHandlerResult{}, nil
		}), claimed[0])
	}()
	select {
	case <-cancelled:
	case <-time.After(30 * time.Second):
		t.Fatal("the delivery was not told it lost its lease")
	}
	<-done
	if held := count(t, world, `SELECT count(*) FROM _private_jobs WHERE key = $1 AND locked_by = 'worker-other'`, queued.MessageID); held != 1 {
		t.Fatal("the other worker's job is gone")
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
	if _, err := world.pool.Exec(context.Background(), `UPDATE _private_jobs SET attempts = 48`); err != nil {
		t.Fatal(err)
	}
	if seen, ok := deliverDue(t, world, queued.MessageID, outcome{err: errors.New("terminal write failed")}); !ok || seen.Attempt != 49 {
		t.Fatalf("delivery = %#v claimed %v, want attempt 49", seen, ok)
	}
	if jobs := jobCount(t, world); jobs != 1 {
		t.Fatalf("jobs after the failed terminal write = %d, want the message kept", jobs)
	}
}
