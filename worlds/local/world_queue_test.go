package localworld

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/eriicafes/go-workflow/internal/flowroute"
	"github.com/eriicafes/go-workflow/worlds"
)

// delivery is a message as the Executor receives it.
type delivery struct {
	worlds.QueueMeta
	Message worlds.QueuePayload
}

// invoke returns the delivered workflow invocation.
func (d delivery) invoke() *worlds.WorkflowInvokePayload {
	return d.Message.WorkflowInvoke
}

// testExecutor executes deliveries in place of the runtime.
type testExecutor func(context.Context, delivery) (worlds.QueueHandlerResult, error)

// testQueue is the queue of the tests' workflow.
var testQueue = worlds.WorkflowQueueName("wf")

// payload returns invoke as a queue message.
func payload(invoke worlds.WorkflowInvokePayload) worlds.QueuePayload {
	return worlds.QueuePayload{WorkflowInvoke: &invoke}
}

// flow returns the QueueInput of invoke on the tests' workflow queue.
func flow(invoke worlds.WorkflowInvokePayload) worlds.QueueInput {
	return worlds.QueueInput{QueueName: testQueue, Message: payload(invoke)}
}

// flowWith returns the QueueInput of invoke with opts.
func flowWith(invoke worlds.WorkflowInvokePayload, opts worlds.QueueOptions) worlds.QueueInput {
	input := flow(invoke)
	input.Opts = opts
	return input
}

// queueWorld returns a World that hands each delivery to execute
// instead of the runtime, and retries failed deliveries at once.
func queueWorld(t *testing.T, config Config, execute testExecutor) *World {
	t.Helper()
	if config.DataDir == "" {
		config.DataDir = t.TempDir()
	}
	config.RecoverActiveRuns = new(false)
	return openSDKWorld(t, config, execute)
}

func receive(t *testing.T, deliveries <-chan delivery) delivery {
	t.Helper()
	select {
	case d := <-deliveries:
		return d
	case <-time.After(30 * time.Second):
		t.Fatal("no delivery")
		return delivery{}
	}
}

func expectNone(t *testing.T, deliveries <-chan delivery) {
	t.Helper()
	select {
	case d := <-deliveries:
		t.Fatalf("unexpected delivery %+v", d)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestRetryDelay(t *testing.T) {
	for failed, want := range map[int]time.Duration{1: 5 * time.Second, 32: 5 * time.Second, 33: 10 * time.Second, 34: 20 * time.Second, 36: 60 * time.Second, 200: 60 * time.Second} {
		if got := retryDelay(failed); got != want {
			t.Fatalf("retryDelay(%d) = %s, want %s", failed, got, want)
		}
	}
}

func TestMessagePastItsRetentionIsStillDelivered(t *testing.T) {
	t.Parallel()
	deliveries := make(chan delivery, 10)
	// The redelivery is due after the message's retention has passed.
	world := queueWorld(t, Config{}, func(_ context.Context, input delivery) (worlds.QueueHandlerResult, error) {
		deliveries <- input
		if input.DeliveryCount == 1 {
			return worlds.RedeliverAfter(30 * time.Millisecond), nil
		}
		return worlds.QueueHandlerResult{}, nil
	})
	if _, err := world.Queue(context.Background(), flowWith(worlds.WorkflowInvokePayload{RunID: runA, StepID: "step_a"}, worlds.QueueOptions{Retention: time.Millisecond})); err != nil {
		t.Fatal(err)
	}
	receive(t, deliveries)
	if second := receive(t, deliveries); second.DeliveryCount != 2 {
		t.Fatalf("redelivery = %+v", second)
	}
}

func TestRedeliveryKeepsTheMessageAndCountsAttempts(t *testing.T) {
	t.Parallel()
	deliveries := make(chan delivery, 10)
	// The first delivery asks for a redelivery after a delay, the second
	// hands off, and the third succeeds.
	world := queueWorld(t, Config{}, func(_ context.Context, input delivery) (worlds.QueueHandlerResult, error) {
		deliveries <- input
		switch input.DeliveryCount {
		case 1:
			return worlds.RedeliverAfter(50 * time.Millisecond), nil
		case 2:
			return worlds.RedeliverAfter(0), nil
		}
		return worlds.QueueHandlerResult{}, nil
	})
	result, err := world.Queue(context.Background(), flow(worlds.WorkflowInvokePayload{RunID: runA}))
	if err != nil {
		t.Fatal(err)
	}
	first := receive(t, deliveries)
	start := time.Now()
	second := receive(t, deliveries)
	if time.Since(start) < 40*time.Millisecond {
		t.Fatal("redelivered before its delay")
	}
	third := receive(t, deliveries)
	for index, value := range []struct {
		input                  delivery
		deliveryCount, attempt int
	}{{first, 1, 1}, {second, 2, 2}, {third, 3, 2}} {
		if value.input.MessageID != result.MessageID || value.input.DeliveryCount != value.deliveryCount || value.input.Attempt != value.attempt {
			t.Fatalf("delivery %d = message %s count %d attempt %d, want %s %d %d", index+1, value.input.MessageID, value.input.DeliveryCount, value.input.Attempt, result.MessageID, value.deliveryCount, value.attempt)
		}
	}
	waitQueueEmpty(t, world)
}

func TestFailedDeliveryCountsAnAttempt(t *testing.T) {
	t.Parallel()
	deliveries := make(chan delivery, 10)
	world := queueWorld(t, Config{}, func(_ context.Context, input delivery) (worlds.QueueHandlerResult, error) {
		deliveries <- input
		if input.DeliveryCount == 1 {
			return worlds.QueueHandlerResult{}, context.DeadlineExceeded
		}
		return worlds.QueueHandlerResult{}, nil
	})
	if _, err := world.Queue(context.Background(), flow(worlds.WorkflowInvokePayload{RunID: runA})); err != nil {
		t.Fatal(err)
	}
	receive(t, deliveries)
	if second := receive(t, deliveries); second.DeliveryCount != 2 || second.Attempt != 2 {
		t.Fatalf("retry = count %d attempt %d", second.DeliveryCount, second.Attempt)
	}
}

// SDK: packages/world-local/src/queue.test.ts > queue delaySeconds > close() aborts a pending delayed message without delivering it
func TestQueueLosesMessagesOnClose(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		deliveries := make(chan delivery, 10)
		world := queueWorld(t, Config{DataDir: dir}, func(_ context.Context, input delivery) (worlds.QueueHandlerResult, error) {
			deliveries <- input
			return worlds.QueueHandlerResult{}, nil
		})
		delay := 200 * time.Millisecond
		later := time.Now().Add(delay)
		if _, err := world.Queue(context.Background(), flowWith(worlds.WorkflowInvokePayload{RunID: runA}, worlds.QueueOptions{Delay: delay})); err != nil {
			t.Fatal(err)
		}
		if err := world.Close(); err != nil {
			t.Fatal(err)
		}
		queueWorld(t, Config{DataDir: dir}, func(_ context.Context, input delivery) (worlds.QueueHandlerResult, error) {
			deliveries <- input
			return worlds.QueueHandlerResult{}, nil
		})
		time.Sleep(time.Until(later))
		expectNone(t, deliveries)
	})
}

func TestQueueDeduplicatesOnlyWhileTheMessageLives(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	deliveries := make(chan delivery, 10)
	world := queueWorld(t, Config{}, func(_ context.Context, input delivery) (worlds.QueueHandlerResult, error) {
		deliveries <- input
		<-release
		return worlds.QueueHandlerResult{}, nil
	})
	ctx := context.Background()
	first, err := world.Queue(ctx, flowWith(worlds.WorkflowInvokePayload{RunID: runA}, worlds.QueueOptions{IdempotencyKey: "k"}))
	if err != nil {
		t.Fatal(err)
	}
	receive(t, deliveries)
	// The message is executing but lives until it is acknowledged.
	again, err := world.Queue(ctx, flowWith(worlds.WorkflowInvokePayload{RunID: runB}, worlds.QueueOptions{IdempotencyKey: "k"}))
	if err != nil || again.MessageID != first.MessageID {
		t.Fatalf("queue while executing = %v err=%v, want %s", again, err, first.MessageID)
	}
	close(release)
	waitQueueEmpty(t, world)
	after, err := world.Queue(ctx, flowWith(worlds.WorkflowInvokePayload{RunID: runA}, worlds.QueueOptions{IdempotencyKey: "k"}))
	if err != nil || after.MessageID == first.MessageID {
		t.Fatalf("queue after acknowledgement = %v err=%v", after, err)
	}
	receive(t, deliveries)
}

func TestQueueDeliversOneFlowOfARunAtATime(t *testing.T) {
	t.Parallel()
	var running, overlap, steps atomic.Int32
	var stepsTogether atomic.Bool
	world := queueWorld(t, Config{}, func(_ context.Context, input delivery) (worlds.QueueHandlerResult, error) {
		if input.invoke().StepID != "" {
			// Both steps must be executing at once to finish.
			if steps.Add(1) == 2 {
				stepsTogether.Store(true)
			}
			deadline := time.Now().Add(30 * time.Second)
			for steps.Load() < 2 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			return worlds.QueueHandlerResult{}, nil
		}
		if running.Add(1) > 1 {
			overlap.Store(1)
		}
		time.Sleep(20 * time.Millisecond)
		running.Add(-1)
		if input.DeliveryCount == 1 && input.invoke().CompleteWaits != nil {
			return worlds.RedeliverAfter(0), nil
		}
		return worlds.QueueHandlerResult{}, nil
	})
	items := []worlds.QueueBatchItem{
		{Message: payload(worlds.WorkflowInvokePayload{RunID: runA})},
		{Message: payload(worlds.WorkflowInvokePayload{RunID: runA})},
		{Message: payload(worlds.WorkflowInvokePayload{RunID: runA, CompleteWaits: []string{"w"}})}, // hands off once
		{Message: payload(worlds.WorkflowInvokePayload{RunID: runA})},
		{Message: payload(worlds.WorkflowInvokePayload{RunID: runA, StepID: "step_a"})},
		{Message: payload(worlds.WorkflowInvokePayload{RunID: runA, StepID: "step_b"})},
	}
	results, err := world.QueueBatch(context.Background(), worlds.QueueBatchInput{QueueName: testQueue, Items: items})
	if err != nil {
		t.Fatal(err)
	}
	for _, result := range results {
		if result.Err != nil {
			t.Fatal(result.Err)
		}
	}
	waitQueueEmpty(t, world)
	if overlap.Load() != 0 {
		t.Fatal("two flows of one run executed at once")
	}
	if !stepsTogether.Load() {
		t.Fatal("step deliveries were held back")
	}
}

func TestQueueCoalescesFlowsWaitingBehindADelivery(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	deliveries := make(chan delivery, 20)
	world := queueWorld(t, Config{}, func(_ context.Context, input delivery) (worlds.QueueHandlerResult, error) {
		deliveries <- input
		if input.DeliveryCount == 1 && input.invoke().RunInput == nil && len(input.invoke().CompleteWaits) == 0 {
			<-release
		}
		return worlds.QueueHandlerResult{}, nil
	})
	ctx := context.Background()
	holder, err := world.Queue(ctx, flow(worlds.WorkflowInvokePayload{RunID: runA}))
	if err != nil {
		t.Fatal(err)
	}
	receive(t, deliveries)
	var coalesced []string
	for range 3 {
		result, err := world.Queue(ctx, flow(worlds.WorkflowInvokePayload{RunID: runA}))
		if err != nil {
			t.Fatal(err)
		}
		coalesced = append(coalesced, result.MessageID)
	}
	wake, err := world.Queue(ctx, flow(worlds.WorkflowInvokePayload{RunID: runA, CompleteWaits: []string{"w"}}))
	if err != nil {
		t.Fatal(err)
	}
	waitWaiters(t, world, runA, 4)
	close(release)
	// The holder re-runs once for the three flows it took, then the wake,
	// which names waits the log does not, is delivered on its own.
	rerun := receive(t, deliveries)
	if rerun.MessageID != holder.MessageID || rerun.DeliveryCount != 2 || rerun.Attempt != 1 {
		t.Fatalf("re-run = message %s count %d attempt %d, want %s 2 1", rerun.MessageID, rerun.DeliveryCount, rerun.Attempt, holder.MessageID)
	}
	if own := receive(t, deliveries); own.MessageID != wake.MessageID {
		t.Fatalf("delivered %s, want the wake %s", own.MessageID, wake.MessageID)
	}
	waitQueueEmpty(t, world)
	expectNone(t, deliveries)
	_ = coalesced
}

func TestQueueHandoffKeepsTheGateAndCoversWaitingFlows(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	deliveries := make(chan delivery, 20)
	world := queueWorld(t, Config{}, func(_ context.Context, input delivery) (worlds.QueueHandlerResult, error) {
		deliveries <- input
		if input.DeliveryCount == 1 && input.invoke().CompleteWaits != nil {
			<-release
			return worlds.RedeliverAfter(0), nil
		}
		return worlds.QueueHandlerResult{}, nil
	})
	ctx := context.Background()
	holder, err := world.Queue(ctx, flow(worlds.WorkflowInvokePayload{RunID: runA, CompleteWaits: []string{"w"}}))
	if err != nil {
		t.Fatal(err)
	}
	receive(t, deliveries)
	if _, err := world.Queue(ctx, flow(worlds.WorkflowInvokePayload{RunID: runA})); err != nil {
		t.Fatal(err)
	}
	waitWaiters(t, world, runA, 1)
	close(release)
	handoff := receive(t, deliveries)
	if handoff.MessageID != holder.MessageID || handoff.DeliveryCount != 2 || handoff.Attempt != 1 {
		t.Fatalf("handoff = message %s count %d attempt %d, want %s 2 1", handoff.MessageID, handoff.DeliveryCount, handoff.Attempt, holder.MessageID)
	}
	waitQueueEmpty(t, world)
	expectNone(t, deliveries)
}

func TestQueueSleepsDelaysWithoutASlot(t *testing.T) {
	t.Parallel()
	deliveries := make(chan delivery, 10)
	world := queueWorld(t, Config{QueueConcurrency: 1}, func(_ context.Context, input delivery) (worlds.QueueHandlerResult, error) {
		deliveries <- input
		return worlds.QueueHandlerResult{}, nil
	})
	ctx := context.Background()
	if _, err := world.Queue(ctx, flowWith(worlds.WorkflowInvokePayload{RunID: runA}, worlds.QueueOptions{Delay: time.Hour})); err != nil {
		t.Fatal(err)
	}
	if _, err := world.Queue(ctx, flow(worlds.WorkflowInvokePayload{RunID: runB})); err != nil {
		t.Fatal(err)
	}
	if got := receive(t, deliveries); got.Message.RunID() != runB {
		t.Fatalf("delivered %s, want wrun_b", got.Message.RunID())
	}
}

func TestQueueIntermediateHopIsNotHeld(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	deliveries := make(chan delivery, 10)
	world := queueWorld(t, Config{}, func(_ context.Context, input delivery) (worlds.QueueHandlerResult, error) {
		deliveries <- input
		if input.invoke().WaitContinuation == nil {
			<-release
		}
		return worlds.QueueHandlerResult{}, nil
	})
	defer close(release)
	ctx := context.Background()
	if _, err := world.Queue(ctx, flow(worlds.WorkflowInvokePayload{RunID: runA})); err != nil {
		t.Fatal(err)
	}
	receive(t, deliveries)
	resumeAt, hopAt := time.Now().Add(time.Hour), time.Now()
	if _, err := world.Queue(ctx, flow(worlds.WorkflowInvokePayload{RunID: runA, WaitContinuation: &worlds.WaitContinuation{CorrelationID: "w", ResumeAt: &resumeAt, HopAt: &hopAt}})); err != nil {
		t.Fatal(err)
	}
	if hop := receive(t, deliveries); hop.invoke().WaitContinuation == nil {
		t.Fatalf("got %+v, want the hop", hop)
	}
}

func TestQueueRoundTripsEveryField(t *testing.T) {
	t.Parallel()
	deliveries := make(chan delivery, 1)
	world := queueWorld(t, Config{}, func(_ context.Context, input delivery) (worlds.QueueHandlerResult, error) {
		deliveries <- input
		return worlds.QueueHandlerResult{}, nil
	})
	createdAt := time.Now().Add(-time.Second).UTC().Truncate(time.Millisecond)
	resumeAt := createdAt.Add(time.Hour)
	hopAt := createdAt.Add(time.Minute)
	input := flowWith(worlds.WorkflowInvokePayload{
		RunID: runA, RunSpecVersion: 9, Recovery: true, TraceCarrier: map[string]string{"traceparent": "t"},
		ReplayDivergence: &worlds.ReplayDivergence{EventID: "evnt_a", Count: 3}, DeploymentMismatchRetryCount: 2,
		WaitContinuation: &worlds.WaitContinuation{CorrelationID: "w", Attempt: 5, ResumeAt: &resumeAt, HopAt: &hopAt},
		CompleteWaits:    []string{"w1", "w2"},
		StepID:           "step_a", StepName: "step", StepAttempt: 4, StepResent: true, StepCreatedEventID: "evnt_b", StepCreatedAt: createdAt,
	}, worlds.QueueOptions{DeploymentID: "dpl", IdempotencyKey: "key", Retention: time.Hour, SpecVersion: 9})
	result, err := world.Queue(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(result.MessageID, "msg_") {
		t.Fatalf("message ID %q, want msg_<ULID>", result.MessageID)
	}
	got := receive(t, deliveries)
	// The World stamps when the message was queued.
	if got.CreatedAt.IsZero() || time.Since(got.CreatedAt) > time.Minute {
		t.Fatalf("CreatedAt = %s", got.CreatedAt)
	}
	want := delivery{
		QueueMeta: worlds.QueueMeta{QueueName: testQueue, MessageID: result.MessageID, Attempt: 1, CreatedAt: got.CreatedAt, DeliveryCount: 1, DeploymentID: "dpl"},
		Message:   input.Message,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("delivered %+v\nwant %+v", got, want)
	}
}

// The queue takes a message due any time ahead, so it declares no limit and
// long waits hop as the Workflow SDK's do.
func TestFeaturesReportTheQueueContract(t *testing.T) {
	t.Parallel()
	capabilities := (&World{}).Features()
	if capabilities.MaxQueueDelayMs != 0 {
		t.Fatalf("capabilities = %+v", capabilities)
	}
}

// waitWaiters waits until count deliveries of the run wait behind its gate.
func waitWaiters(t *testing.T, world *World, runID worlds.RunID, count int) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		world.queue.gate.mu.Lock()
		waiting := len(world.queue.gate.runs[runID])
		world.queue.gate.mu.Unlock()
		if waiting == count {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d waiters, want %d", waiting, count)
		}
		time.Sleep(time.Millisecond)
	}
}

func waitQueueEmpty(t *testing.T, world *World) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for world.queue.live.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("messages left: %d", world.queue.live.Load())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// runA is a run ID minted when the tests start, as a World requires
// of a new run.
var runA = worlds.NewRunID()

// runB is a run ID minted when the tests start, as a World requires
// of a new run.
var runB = worlds.NewRunID()

// recordingQueue records every delivery of a World's queue. Its first
// delivery waits until the test releases it, and answer decides what each
// delivery returns.
type recordingQueue struct {
	mu      sync.Mutex
	seen    []delivery
	release chan struct{}
	world   *World
}

func newRecordingQueue(t *testing.T, answer func(seen []delivery, input delivery) (worlds.QueueHandlerResult, error)) *recordingQueue {
	t.Helper()
	recorder := &recordingQueue{release: make(chan struct{})}
	recorder.world = queueWorld(t, Config{}, func(_ context.Context, input delivery) (worlds.QueueHandlerResult, error) {
		recorder.mu.Lock()
		recorder.seen = append(recorder.seen, input)
		seen := append([]delivery(nil), recorder.seen...)
		recorder.mu.Unlock()
		if len(seen) == 1 {
			<-recorder.release
		}
		if answer == nil {
			return worlds.QueueHandlerResult{}, nil
		}
		return answer(seen, input)
	})
	return recorder
}

func (r *recordingQueue) deliveries() []delivery {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]delivery(nil), r.seen...)
}

// waitFor waits until count deliveries were made.
func (r *recordingQueue) waitFor(t *testing.T, count int) []delivery {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for len(r.deliveries()) < count {
		if time.Now().After(deadline) {
			t.Fatalf("%d deliveries, want %d", len(r.deliveries()), count)
		}
		time.Sleep(time.Millisecond)
	}
	return r.deliveries()
}

func (r *recordingQueue) queue(t *testing.T, invoke worlds.WorkflowInvokePayload) string {
	t.Helper()
	result, err := r.world.Queue(context.Background(), flowWith(invoke, worlds.QueueOptions{SpecVersion: invoke.RunSpecVersion}))
	if err != nil {
		t.Fatal(err)
	}
	return result.MessageID
}

func spec9(runID worlds.RunID) worlds.WorkflowInvokePayload {
	return worlds.WorkflowInvokePayload{RunID: runID, RunSpecVersion: worlds.SpecVersion}
}

// SDK: packages/world-local/src/queue.test.ts > coalescing a spec 9 run’s orchestrator messages > covers the wakes queued behind a delivery with one re-run of it
func TestSDKQueueCoversWakesWithOneRerun(t *testing.T) {
	t.Parallel()
	recorder := newRecordingQueue(t, nil)
	first := recorder.queue(t, spec9(runA))
	recorder.waitFor(t, 1)
	coalesced := map[string]bool{}
	for range 3 {
		coalesced[recorder.queue(t, spec9(runA))] = true
	}
	waitWaiters(t, recorder.world, runA, 3)
	// Another run's wake is not this run's to cover.
	recorder.queue(t, spec9(runB))
	if seen := recorder.waitFor(t, 2); seen[1].Message.RunID() != runB {
		t.Fatalf("second delivery = %+v, want the other run's", seen[1])
	}
	close(recorder.release)
	recorder.waitFor(t, 3)
	waitQueueEmpty(t, recorder.world)
	var runADeliveries []delivery
	for _, input := range recorder.deliveries() {
		if input.Message.RunID() == runA {
			runADeliveries = append(runADeliveries, input)
		}
		if coalesced[input.MessageID] {
			t.Fatalf("coalesced wake %s was delivered", input.MessageID)
		}
	}
	// The re-run is the same message: the next delivery count and the same
	// attempt.
	if len(runADeliveries) != 2 {
		t.Fatalf("run deliveries = %+v, want 2", runADeliveries)
	}
	for index, input := range runADeliveries {
		if input.MessageID != first || input.Attempt != 1 || input.DeliveryCount != index+1 {
			t.Fatalf("run delivery %d = message %s attempt %d count %d", index+1, input.MessageID, input.Attempt, input.DeliveryCount)
		}
	}
}

// A run's first delivery, a hook resume and a wake-up naming its waits are
// the flows that carry what the log does not.
//
// SDK: packages/world-local/src/queue.test.ts > coalescing a spec 9 run’s orchestrator messages > leaves a start message, a legacy hook resume, a wake-up and an invocation to their own deliveries
func TestSDKQueueLeavesStartAndWakeUpToTheirOwnDeliveries(t *testing.T) {
	t.Parallel()
	recorder := newRecordingQueue(t, nil)
	recorder.queue(t, spec9(runA))
	recorder.waitFor(t, 1)
	start := spec9(runA)
	start.RunInput = &worlds.RunInput{Input: []byte("input"), WorkflowName: "wf", DeploymentID: "dpl"}
	startID := recorder.queue(t, start)
	// A message waits behind the run's delivery once its sender's goroutine
	// reaches the run's gate, so the next is sent after that.
	waitWaiters(t, recorder.world, runA, 1)
	// A hook resume carries a payload the log does not hold.
	resume := spec9(runA)
	resume.HookInput = &worlds.HookResumeInput{ResumeID: "res_1", HookID: "hook_1", Token: "tok", Payload: []byte("x"), PayloadDigest: "digest"}
	resumeID := recorder.queue(t, resume)
	waitWaiters(t, recorder.world, runA, 2)
	// A wake-up names waits the log does not hold, which coalescing loses.
	wakeUp := spec9(runA)
	wakeUp.CompleteWaits = []string{"wait_1"}
	wakeUpID := recorder.queue(t, wakeUp)
	waitWaiters(t, recorder.world, runA, 3)
	close(recorder.release)
	recorder.waitFor(t, 4)
	waitQueueEmpty(t, recorder.world)
	seen := recorder.deliveries()
	if len(seen) != 4 || seen[1].MessageID != startID || seen[2].MessageID != resumeID || seen[3].MessageID != wakeUpID {
		t.Fatalf("deliveries = %+v, want the start, the hook resume and the wake-up after the first", seen)
	}
	for _, input := range seen[1:] {
		if input.DeliveryCount != 1 {
			t.Fatalf("delivery %s count %d, want 1", input.MessageID, input.DeliveryCount)
		}
	}
	if waits := seen[3].invoke().CompleteWaits; len(waits) != 1 || waits[0] != "wait_1" {
		t.Fatalf("wake-up = %+v", seen[3])
	}
}

// SDK: packages/world-local/src/queue.test.ts > coalescing a spec 9 run’s orchestrator messages > re-runs at most ${MAX_LOCAL_COALESCED_RERUNS} times per hold, then delivers what still waits
func TestSDKQueueRerunsAtMostTheCapPerHold(t *testing.T) {
	t.Parallel()
	var first string
	var recorder *recordingQueue
	ready := make(chan struct{})
	// Every delivery of the first message queues one more wake of its run.
	recorder = newRecordingQueue(t, func(seen []delivery, input delivery) (worlds.QueueHandlerResult, error) {
		<-ready
		if input.MessageID == first && len(seen) <= maxCoalescedReruns+1 {
			recorder.queue(t, spec9(runA))
			waitWaiters(t, recorder.world, runA, 1)
		}
		return worlds.QueueHandlerResult{}, nil
	})
	first = recorder.queue(t, spec9(runA))
	close(ready)
	recorder.waitFor(t, 1)
	close(recorder.release)
	seen := recorder.waitFor(t, maxCoalescedReruns+2)
	var ofFirst []delivery
	for _, input := range seen[:maxCoalescedReruns+1] {
		if input.MessageID == first {
			ofFirst = append(ofFirst, input)
		}
	}
	if len(ofFirst) != maxCoalescedReruns+1 || ofFirst[len(ofFirst)-1].DeliveryCount != maxCoalescedReruns+1 {
		t.Fatalf("first message delivered %d times", len(ofFirst))
	}
	for _, input := range ofFirst {
		if input.Attempt != 1 {
			t.Fatalf("re-run attempt = %d, want 1", input.Attempt)
		}
	}
	// The wake queued by its last re-run is delivered as its own message.
	if next := seen[maxCoalescedReruns+1]; next.MessageID == first || next.DeliveryCount != 1 {
		t.Fatalf("delivery after the cap = message %s count %d", next.MessageID, next.DeliveryCount)
	}
}

// SDK: packages/world-local/src/queue.test.ts > coalescing a spec 9 run’s orchestrator messages > delivers a handoff before the messages queued behind it, as a new invocation
func TestSDKQueueDeliversAHandoffBeforeWhatQueuedBehindIt(t *testing.T) {
	t.Parallel()
	handedOff := false
	var first string
	ready := make(chan struct{})
	recorder := newRecordingQueue(t, func(_ []delivery, input delivery) (worlds.QueueHandlerResult, error) {
		<-ready
		if !handedOff && input.MessageID == first {
			handedOff = true
			return worlds.RedeliverAfter(0), nil
		}
		return worlds.QueueHandlerResult{}, nil
	})
	first = recorder.queue(t, spec9(runA))
	close(ready)
	recorder.waitFor(t, 1)
	// Not coalescible, so only the handoff's place decides which goes next.
	start := spec9(runA)
	start.RunInput = &worlds.RunInput{Input: []byte("input"), WorkflowName: "wf", DeploymentID: "dpl"}
	startID := recorder.queue(t, start)
	waitWaiters(t, recorder.world, runA, 1)
	close(recorder.release)
	seen := recorder.waitFor(t, 3)
	if seen[0].MessageID != first || seen[1].MessageID != first || seen[2].MessageID != startID {
		t.Fatalf("deliveries = %s %s %s, want %s %s %s", seen[0].MessageID, seen[1].MessageID, seen[2].MessageID, first, first, startID)
	}
	if seen[1].Attempt != 1 || seen[1].DeliveryCount != 2 {
		t.Fatalf("handoff = attempt %d count %d, want 1 2", seen[1].Attempt, seen[1].DeliveryCount)
	}
}

// The Go message carries no hook resume timing to carry over.
//
// SDK: packages/world-local/src/queue.test.ts > coalescing a spec 9 run’s orchestrator messages > covers the wakes waiting behind a handoff with its redelivery, carrying a hook wake's timing
func TestSDKQueueHandoffCoversTheWakesWaitingBehindIt(t *testing.T) {
	t.Parallel()
	handedOff := false
	var first string
	ready := make(chan struct{})
	recorder := newRecordingQueue(t, func(_ []delivery, input delivery) (worlds.QueueHandlerResult, error) {
		<-ready
		if !handedOff && input.MessageID == first {
			handedOff = true
			return worlds.RedeliverAfter(0), nil
		}
		return worlds.QueueHandlerResult{}, nil
	})
	first = recorder.queue(t, spec9(runA))
	close(ready)
	recorder.waitFor(t, 1)
	wakes := map[string]bool{recorder.queue(t, spec9(runA)): true, recorder.queue(t, spec9(runA)): true}
	waitWaiters(t, recorder.world, runA, 2)
	close(recorder.release)
	recorder.waitFor(t, 2)
	waitQueueEmpty(t, recorder.world)
	time.Sleep(50 * time.Millisecond)
	// The redelivery covered both wakes: no re-run after it, and neither
	// wake was delivered.
	seen := recorder.deliveries()
	if len(seen) != 2 || seen[0].MessageID != first || seen[1].MessageID != first {
		t.Fatalf("deliveries = %+v, want the first message twice", seen)
	}
	for _, input := range seen {
		if wakes[input.MessageID] {
			t.Fatalf("wake %s was delivered", input.MessageID)
		}
	}
}

// SDK: packages/world-local/src/queue.test.ts > queue transport timeouts > aborts an in-flight delivery when the queue closes
func TestSDKCloseAbortsAnInFlightDelivery(t *testing.T) {
	t.Parallel()
	started := make(chan struct{})
	aborted := make(chan struct{})
	world := queueWorld(t, Config{}, func(ctx context.Context, _ delivery) (worlds.QueueHandlerResult, error) {
		close(started)
		<-ctx.Done()
		close(aborted)
		return worlds.QueueHandlerResult{}, ctx.Err()
	})
	if _, err := world.Queue(context.Background(), flow(spec9(runA))); err != nil {
		t.Fatal(err)
	}
	<-started
	closed := make(chan error, 1)
	go func() { closed <- world.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Close did not return while a delivery was in flight")
	}
	select {
	case <-aborted:
	default:
		t.Fatal("the in-flight delivery was not aborted")
	}
}

// SDK: packages/world-local/src/queue.test.ts > localRetryDelayMs > keeps retrying a failing message for longer than a step message's stall window
func TestSDKRetryDelayOutlastsAStepMessagesStallWindow(t *testing.T) {
	// The shortest span over which a queue redelivers a step's message,
	// the SDK's QUEUE_MIN_STEP_REDELIVERY_SPAN_MS.
	const minStepRedeliverySpan = time.Hour
	var span, previous time.Duration
	for failed := 1; failed < maxDeliveries; failed++ {
		delay := retryDelay(failed)
		if delay < previous {
			t.Fatalf("retryDelay(%d) = %s, below the delay before it, %s", failed, delay, previous)
		}
		previous = delay
		span += delay
	}
	if span <= minStepRedeliverySpan {
		t.Fatalf("retries span %s, want more than %s", span, minStepRedeliverySpan)
	}
}

// TestADeliveryWithoutAResponseIsNotAnAttempt checks a message whose app
// isn't serving yet is delivered on its first attempt once it is.
func TestADeliveryWithoutAResponseIsNotAnAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		attempts := make(chan int, 10)
		calls := 0
		world := queueWorld(t, Config{DataDir: t.TempDir()}, func(_ context.Context, d delivery) (worlds.QueueHandlerResult, error) {
			attempts <- d.Attempt
			if calls++; calls < 3 {
				return worlds.QueueHandlerResult{}, fmt.Errorf("%w: connection refused", flowroute.ErrNoResponse)
			}
			return worlds.QueueHandlerResult{}, nil
		})
		defer world.Close()
		started := time.Now()
		if _, err := world.Queue(t.Context(), flow(worlds.WorkflowInvokePayload{RunID: runA})); err != nil {
			t.Fatal(err)
		}
		for range 3 {
			if attempt := <-attempts; attempt != 1 {
				t.Fatalf("attempt = %d", attempt)
			}
		}
		if waited := time.Since(started); waited != 10*time.Second {
			t.Fatalf("waited %s, want 5s between deliveries", waited)
		}
	})
}
