package localworld

import (
	"context"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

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

// bind returns e as the World's execute.
func (e testExecutor) bind() func(context.Context, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
	return func(ctx context.Context, message worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		return e(ctx, delivery{QueueMeta: meta, Message: message})
	}
}

// testQueue is the queue of the tests' workflow.
var testQueue = worlds.WorkflowQueueName("wf")

// payload returns invoke as a queue message.
func payload(invoke worlds.WorkflowInvokePayload) worlds.QueuePayload {
	return worlds.QueuePayload{WorkflowInvoke: &invoke}
}

// flow returns the QueueParams of invoke on the tests' workflow queue.
func flow(invoke worlds.WorkflowInvokePayload) worlds.QueueParams {
	return worlds.QueueParams{QueueName: testQueue, Message: payload(invoke)}
}

// flowWith returns the QueueParams of invoke with opts.
func flowWith(invoke worlds.WorkflowInvokePayload, opts worlds.QueueOptions) worlds.QueueParams {
	input := flow(invoke)
	input.Opts = opts
	return input
}

// queueWorld returns a prepared World that hands each delivery to execute
// instead of the runtime, and retries failed deliveries at once.
func queueWorld(t *testing.T, config Config, execute testExecutor) *World {
	t.Helper()
	if config.Dir == "" {
		config.Dir = t.TempDir()
	}
	config.SkipRecovery = true
	world, err := Open(config, nil)
	if err != nil {
		t.Fatal(err)
	}
	world.execute = execute.bind()
	world.queue.retry = func(int) time.Duration { return 10 * time.Millisecond }
	if err := world.Prepare(context.Background()); err != nil {
		_ = world.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = world.Close() })
	return world
}

func receive(t *testing.T, deliveries <-chan delivery) delivery {
	t.Helper()
	select {
	case d := <-deliveries:
		return d
	case <-time.After(5 * time.Second):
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
	dir := t.TempDir()
	deliveries := make(chan delivery, 10)
	world := queueWorld(t, Config{Dir: dir}, func(_ context.Context, input delivery) (worlds.QueueHandlerResult, error) {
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
	queueWorld(t, Config{Dir: dir}, func(_ context.Context, input delivery) (worlds.QueueHandlerResult, error) {
		deliveries <- input
		return worlds.QueueHandlerResult{}, nil
	})
	time.Sleep(time.Until(later))
	expectNone(t, deliveries)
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
			deadline := time.Now().Add(2 * time.Second)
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
	results, err := world.QueueBatch(context.Background(), worlds.QueueBatchParams{QueueName: testQueue, Items: items})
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
	world := queueWorld(t, Config{Concurrency: 1}, func(_ context.Context, input delivery) (worlds.QueueHandlerResult, error) {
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

// The queue takes a message due any time ahead, and declares the Workflow
// SDK's limit so long waits hop as the SDK's do on every World.
func TestFeaturesReportTheQueueContract(t *testing.T) {
	t.Parallel()
	capabilities := (&World{}).Features()
	if capabilities.MaxQueueDelay != worlds.WaitContinuationMaxDelay {
		t.Fatalf("capabilities = %+v", capabilities)
	}
}

// waitWaiters waits until count deliveries of the run wait behind its gate.
func waitWaiters(t *testing.T, world *World, runID worlds.RunID, count int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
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
	deadline := time.Now().Add(5 * time.Second)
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
