package testingworld

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

func conformQueue(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "queue")
	later := worlds.QueueOptions{Delay: time.Hour}
	keyed := func(key string) worlds.QueueOptions {
		return worlds.QueueOptions{Delay: time.Hour, IdempotencyKey: key}
	}
	flow := worlds.WorkflowInvokePayload{RunID: runID}
	result, err := world.Queue(ctx, sdkMessage(flow, keyed("conformance")))
	if err != nil || result.MessageID == "" {
		t.Fatalf("queue = %#v err=%v", result, err)
	}
	// A second message with the key is absorbed while the first lives, alone
	// or in a batch, and the World answers with the first one's ID.
	again, err := world.Queue(ctx, sdkMessage(flow, keyed("conformance")))
	if err != nil || again.MessageID != result.MessageID {
		t.Fatalf("queue with a repeated key = %#v err=%v, want message %s", again, err, result.MessageID)
	}
	keyedBatch, err := world.QueueBatch(ctx, sdkBatch(sdkMessage(flow, keyed("conformance")), sdkMessage(flow, keyed("conformance-other"))))
	if err != nil || len(keyedBatch) != 2 || keyedBatch[0].MessageID != result.MessageID || keyedBatch[1].MessageID == "" || keyedBatch[1].MessageID == result.MessageID {
		t.Fatalf("batch with a repeated key = %#v err=%v, want message %s first", keyedBatch, err, result.MessageID)
	}
	// Without a key, every message is new.
	a, errA := world.Queue(ctx, sdkMessage(flow, later))
	b, errB := world.Queue(ctx, sdkMessage(flow, later))
	if errA != nil || errB != nil || a.MessageID == "" || a.MessageID == b.MessageID {
		t.Fatalf("unkeyed = %q, %q err=%v %v, want two messages", a.MessageID, b.MessageID, errA, errB)
	}
	batch, err := world.QueueBatch(ctx, sdkBatch(sdkMessage(flow, later), sdkMessage(worlds.WorkflowInvokePayload{RunID: runID, StepID: "step_queue"}, later)))
	if err != nil || len(batch) != 2 || batch[0].MessageID == "" || batch[0].MessageID == batch[1].MessageID {
		t.Fatalf("queue batch = %#v err=%v", batch, err)
	}
}

// sdkBatch returns a batch of messages for one queue.
func sdkBatch(inputs ...worlds.QueueParams) worlds.QueueBatchParams {
	batch := worlds.QueueBatchParams{QueueName: inputs[0].QueueName}
	for _, input := range inputs {
		batch.Items = append(batch.Items, worlds.QueueBatchItem{Message: input.Message, Opts: input.Opts})
	}
	return batch
}

// SDK: packages/world-local/src/queue.test.ts > queue timeout re-enqueue > dedupes simultaneous sends under the same idempotency key
func conformSDKQueueDedupesSimultaneousSends(t *testing.T, world worlds.World) {
	runID := conformCreateRun(t, world, "sdk_queue_simultaneous")
	results := make([]worlds.QueueResult, 2)
	errs := make([]error, 2)
	var group sync.WaitGroup
	for i := range results {
		group.Go(func() {
			results[i], errs[i] = world.Queue(context.Background(), sdkMessage(worlds.WorkflowInvokePayload{RunID: runID, StepID: "step_01ABC"}, worlds.QueueOptions{Delay: time.Hour, IdempotencyKey: "same-step"}))
		})
	}
	group.Wait()
	if errs[0] != nil || errs[1] != nil || results[0].MessageID == "" || results[1].MessageID != results[0].MessageID {
		t.Fatalf("simultaneous sends = %#v err=%v", results, errs)
	}
}

// conformSDKQueueDedupesKeyedMessages queues each kind of message the
// runtime keys twice: a step's message, sent again without its delay, a
// wait's last timer, and an intermediate hop of a long wait's timer. Each is
// stored once, and a wake, which has no key, every time.
//
// SDK: packages/world-postgres/src/queue.test.ts > postgres queue http execution > deduplicates an earlier run's step message against any job holding its key
// SDK: packages/world-postgres/src/queue.test.ts > postgres queue http execution > deduplicates a spec 9 run's keyed message against any job holding its key
func conformSDKQueueDedupesKeyedMessages(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "sdk_queue_keyed")
	later := time.Now().Add(time.Hour)
	resumeAt, hopAt := later.Add(time.Hour), later
	queue := func(invoke worlds.WorkflowInvokePayload, opts worlds.QueueOptions) string {
		t.Helper()
		invoke.RunID = runID
		input := sdkMessage(invoke, opts)
		result, err := world.Queue(ctx, input)
		if err != nil || result.MessageID == "" {
			t.Fatalf("Queue(%+v) = %#v err=%v", input, result, err)
		}
		return result.MessageID
	}
	step := queue(worlds.WorkflowInvokePayload{StepID: "step_01ABC", StepName: "retrying-step"}, worlds.QueueOptions{Delay: time.Hour, IdempotencyKey: "step_01ABC"})
	// Sent again after a send that failed, without its delay.
	if again := queue(worlds.WorkflowInvokePayload{StepID: "step_01ABC", StepName: "retrying-step"}, worlds.QueueOptions{IdempotencyKey: "step_01ABC"}); again != step {
		t.Fatalf("step message sent again = %s, want %s", again, step)
	}
	timer := worlds.WorkflowInvokePayload{WaitContinuation: &worlds.WaitContinuation{CorrelationID: "wait_01ABC"}}
	timerOpts := worlds.QueueOptions{Delay: time.Hour, IdempotencyKey: "wait:wait_01ABC:2000:2000"}
	if first, again := queue(timer, timerOpts), queue(timer, timerOpts); first != again {
		t.Fatalf("wait timer sent twice = %s, %s", first, again)
	}
	hop := worlds.WorkflowInvokePayload{WaitContinuation: &worlds.WaitContinuation{CorrelationID: "wait_01ABC", ResumeAt: &resumeAt, HopAt: &hopAt}}
	hopOpts := worlds.QueueOptions{Delay: time.Hour, IdempotencyKey: "wait:wait_01ABC:2000:1000"}
	if first, again := queue(hop, hopOpts), queue(hop, hopOpts); first != again {
		t.Fatalf("wait hop sent twice = %s, %s", first, again)
	}
	wake := worlds.QueueOptions{Delay: time.Hour}
	if first, again := queue(worlds.WorkflowInvokePayload{}, wake), queue(worlds.WorkflowInvokePayload{}, wake); first == again {
		t.Fatalf("two wakes were stored as one message %s", first)
	}
}

// sdkDelivery is one delivery a World made: its message and meta.
type sdkDelivery struct {
	Message worlds.QueuePayload
	worlds.QueueMeta
}

// sdkExecutor executes each delivery with a function, the way a test
// watches a World's deliveries.
type sdkExecutor func(context.Context, sdkDelivery) (worlds.QueueHandlerResult, error)

func (f sdkExecutor) Execute(ctx context.Context, _ worlds.Runtime, message worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
	return f(ctx, sdkDelivery{Message: message, QueueMeta: meta})
}

// sdkOpen returns a World that delivers its messages to execute.
type sdkOpen func(execute func(context.Context, sdkDelivery) (worlds.QueueHandlerResult, error)) worlds.World

// sdkReceive waits for the next delivery.
func sdkReceive(t *testing.T, deliveries <-chan sdkDelivery, within time.Duration) sdkDelivery {
	t.Helper()
	select {
	case input := <-deliveries:
		return input
	case <-time.After(within):
		t.Fatalf("no delivery within %s", within)
		return sdkDelivery{}
	}
}

// sdkExpectNoDelivery checks no delivery arrives within d.
func sdkExpectNoDelivery(t *testing.T, deliveries <-chan sdkDelivery, d time.Duration) {
	t.Helper()
	select {
	case input := <-deliveries:
		t.Fatalf("unexpected delivery %+v", input)
	case <-time.After(d):
	}
}

// sdkQueue queues input and returns its message ID.
func sdkQueue(t *testing.T, world worlds.World, input worlds.QueueParams) string {
	t.Helper()
	result, err := world.Queue(context.Background(), input)
	if err != nil {
		t.Fatalf("Queue(%+v): %v", input, err)
	}
	return result.MessageID
}

// sdkFlow returns a flow of a spec 9 run, which a World delivers one at a
// time.
func sdkFlow(runID worlds.RunID) worlds.QueueParams {
	return sdkMessage(worlds.WorkflowInvokePayload{RunID: runID}, worlds.QueueOptions{})
}

// sdkMessage returns a message of the conformance workflow's queue, of the
// current spec version unless invoke names one.
func sdkMessage(invoke worlds.WorkflowInvokePayload, opts worlds.QueueOptions) worlds.QueueParams {
	if invoke.RunSpecVersion == 0 {
		invoke.RunSpecVersion = worlds.SpecVersion
	}
	opts.SpecVersion = invoke.RunSpecVersion
	return worlds.QueueParams{QueueName: worlds.WorkflowQueueName("conformance"), Message: worlds.QueuePayload{WorkflowInvoke: &invoke}, Opts: opts}
}

// SDK: packages/world-local/src/queue.test.ts > queue timeout re-enqueue > queue retries when handler returns timeoutSeconds > 0
// SDK: packages/world-local/src/queue.test.ts > queue timeout re-enqueue > redelivers the SAME message on timeoutSeconds: one id, one createdAt, increasing deliveryCount
func conformSDKDeliveryRedelivers(t *testing.T, open sdkOpen) {
	deliveries := make(chan sdkDelivery, 10)
	world := open(func(_ context.Context, input sdkDelivery) (worlds.QueueHandlerResult, error) {
		deliveries <- input
		if input.DeliveryCount < 3 {
			return worlds.RedeliverAfter(time.Second), nil
		}
		return worlds.QueueHandlerResult{}, nil
	})
	flow := sdkFlow(worlds.NewRunID())
	flow.Opts.IdempotencyKey, flow.Opts.Retention = "step_01ABC", time.Hour
	id := sdkQueue(t, world, flow)
	var seen []sdkDelivery
	for range 3 {
		seen = append(seen, sdkReceive(t, deliveries, 20*time.Second))
	}
	for index, input := range seen {
		if input.MessageID != id || input.DeliveryCount != index+1 || input.Attempt != index+1 {
			t.Fatalf("delivery %d = message %s count %d attempt %d, want %s %d %d", index+1, input.MessageID, input.DeliveryCount, input.Attempt, id, index+1, index+1)
		}
		if !input.CreatedAt.Equal(seen[0].CreatedAt) {
			t.Fatalf("delivery %d was created at %s, the first at %s", index+1, input.CreatedAt, seen[0].CreatedAt)
		}
	}
	if seen[0].CreatedAt.IsZero() {
		t.Fatal("the delivery does not say when its message was created")
	}
}

// SDK: packages/world-local/src/queue.test.ts > queue timeout re-enqueue > dedupes a second send under the same idempotency key while the first message is retrying
func conformSDKDeliveryDedupesWhileRetrying(t *testing.T, open sdkOpen) {
	release := make(chan struct{})
	deliveries := make(chan sdkDelivery, 10)
	var calls atomic.Int32
	world := open(func(_ context.Context, input sdkDelivery) (worlds.QueueHandlerResult, error) {
		deliveries <- input
		if calls.Add(1) == 1 {
			<-release
			return worlds.RedeliverAfter(time.Second), nil
		}
		return worlds.QueueHandlerResult{}, nil
	})
	runID := worlds.NewRunID()
	stepID := worlds.StepID("step_01ABC")
	message := sdkMessage(worlds.WorkflowInvokePayload{RunID: runID, StepID: stepID, StepName: "test-step"}, worlds.QueueOptions{IdempotencyKey: "step_01ABC"})
	first := sdkQueue(t, world, message)
	sdkReceive(t, deliveries, 10*time.Second)
	if second := sdkQueue(t, world, message); second != first {
		t.Fatalf("second send = %s, want %s", second, first)
	}
	close(release)
	if again := sdkReceive(t, deliveries, 20*time.Second); again.MessageID != first {
		t.Fatalf("redelivery = %s, want %s", again.MessageID, first)
	}
	sdkExpectNoDelivery(t, deliveries, 1500*time.Millisecond)
}

// SDK: packages/world-local/src/queue.test.ts > queue timeout re-enqueue > delivers a wake sent without an idempotency key every time
// SDK: packages/world-postgres/src/queue.test.ts > postgres queue http execution > stamps createdAt on a new message and keeps an idempotency key off a wake
func conformSDKDeliveryUnkeyedWakes(t *testing.T, open sdkOpen) {
	deliveries := make(chan sdkDelivery, 10)
	world := open(func(_ context.Context, input sdkDelivery) (worlds.QueueHandlerResult, error) {
		deliveries <- input
		return worlds.QueueHandlerResult{}, nil
	})
	runID := worlds.NewRunID()
	queued := time.Now()
	a, b := sdkQueue(t, world, sdkFlow(runID)), sdkQueue(t, world, sdkFlow(runID))
	if a == b {
		t.Fatalf("two wakes were stored as one message %s", a)
	}
	// Both are executed, though one may be covered by a re-run of the other.
	for range 2 {
		input := sdkReceive(t, deliveries, 10*time.Second)
		if input.Message.RunID() != runID || input.CreatedAt.Before(queued.Add(-time.Second)) || time.Since(input.CreatedAt) > time.Minute {
			t.Fatalf("wake = run %q created %s", input.Message.RunID(), input.CreatedAt)
		}
	}
}

// SDK: packages/world-local/src/queue.test.ts > queue timeout re-enqueue > queue retries when the handler rejects
func conformSDKDeliveryRetriesFailures(t *testing.T, open sdkOpen) {
	deliveries := make(chan sdkDelivery, 10)
	world := open(func(_ context.Context, input sdkDelivery) (worlds.QueueHandlerResult, error) {
		deliveries <- input
		if input.DeliveryCount < 3 {
			return worlds.QueueHandlerResult{}, context.DeadlineExceeded
		}
		return worlds.QueueHandlerResult{}, nil
	})
	id := sdkQueue(t, world, sdkFlow(worlds.NewRunID()))
	for count := 1; count <= 3; count++ {
		if input := sdkReceive(t, deliveries, 30*time.Second); input.MessageID != id || input.DeliveryCount != count {
			t.Fatalf("delivery %d = message %s count %d", count, input.MessageID, input.DeliveryCount)
		}
	}
	sdkExpectNoDelivery(t, deliveries, 200*time.Millisecond)
}

// SDK: packages/world-local/src/queue.test.ts > queue timeout re-enqueue > queue retries immediately when handler returns timeoutSeconds: 0
// SDK: packages/world-local/src/queue.test.ts > handoff > redelivers a spec 9 message at once without counting the handed-off deliveries as attempts
// SDK: packages/world-postgres/src/queue.test.ts > keeps attempt across a { timeoutSeconds: 0 } handoff of a spec 9 orchestrator message
func conformSDKDeliveryHandoff(t *testing.T, open sdkOpen) {
	deliveries := make(chan sdkDelivery, 10)
	world := open(func(_ context.Context, input sdkDelivery) (worlds.QueueHandlerResult, error) {
		deliveries <- input
		if input.DeliveryCount < 3 {
			return worlds.RedeliverAfter(0), nil
		}
		return worlds.QueueHandlerResult{}, nil
	})
	id := sdkQueue(t, world, sdkFlow(worlds.NewRunID()))
	first := sdkReceive(t, deliveries, 10*time.Second)
	started := time.Now()
	seen := []sdkDelivery{first, sdkReceive(t, deliveries, 10*time.Second), sdkReceive(t, deliveries, 10*time.Second)}
	if elapsed := time.Since(started); elapsed > 3*time.Second {
		t.Fatalf("handoffs took %s", elapsed)
	}
	for index, input := range seen {
		if input.MessageID != id || input.DeliveryCount != index+1 || input.Attempt != 1 {
			t.Fatalf("delivery %d = message %s count %d attempt %d, want %s %d 1", index+1, input.MessageID, input.DeliveryCount, input.Attempt, id, index+1)
		}
	}
}

// SDK: packages/world-local/src/queue.test.ts > queue delaySeconds > honors delaySeconds before delivering the message
func conformSDKDeliveryHonorsDelay(t *testing.T, open sdkOpen) {
	deliveries := make(chan sdkDelivery, 10)
	world := open(func(_ context.Context, input sdkDelivery) (worlds.QueueHandlerResult, error) {
		deliveries <- input
		return worlds.QueueHandlerResult{}, nil
	})
	flow := sdkFlow(worlds.NewRunID())
	due := time.Now().Add(2 * time.Second)
	flow.Opts.Delay = 2 * time.Second
	sdkQueue(t, world, flow)
	sdkReceive(t, deliveries, 20*time.Second)
	if early := time.Until(due); early > 50*time.Millisecond {
		t.Fatalf("delivered %s before it was due", early)
	}
	sdkExpectNoDelivery(t, deliveries, 200*time.Millisecond)
}

// SDK: packages/world-local/src/queue.test.ts > queue delaySeconds > does not call setTimeout for delaySeconds: 0
// SDK: packages/world-local/src/queue.test.ts > queue delaySeconds > does not call setTimeout when delaySeconds is omitted
func conformSDKDeliveryWithoutDelay(t *testing.T, open sdkOpen) {
	deliveries := make(chan sdkDelivery, 10)
	world := open(func(_ context.Context, input sdkDelivery) (worlds.QueueHandlerResult, error) {
		deliveries <- input
		return worlds.QueueHandlerResult{}, nil
	})
	zero := sdkFlow(worlds.NewRunID())
	zero.Opts.Delay = 0
	for _, flow := range []worlds.QueueParams{zero, sdkFlow(worlds.NewRunID())} {
		started := time.Now()
		sdkQueue(t, world, flow)
		sdkReceive(t, deliveries, 10*time.Second)
		if elapsed := time.Since(started); elapsed > 2*time.Second {
			t.Fatalf("a message without a delay was delivered after %s", elapsed)
		}
	}
}

// sdkHolder executes deliveries, holding each until the test releases it,
// and tracks how many deliveries of each run's flows and of each step
// overlap.
type sdkHolder struct {
	mu        sync.Mutex
	started   []sdkDelivery
	releases  []chan struct{}
	active    map[string]int
	maxActive map[string]int
}

func newSDKHolder() *sdkHolder {
	return &sdkHolder{active: map[string]int{}, maxActive: map[string]int{}}
}

func (h *sdkHolder) execute(ctx context.Context, input sdkDelivery) (worlds.QueueHandlerResult, error) {
	key := string(input.Message.RunID())
	if invoke := input.Message.WorkflowInvoke; invoke != nil && invoke.StepID != "" {
		key += "/" + string(invoke.StepID)
	}
	release := make(chan struct{})
	h.mu.Lock()
	h.active[key]++
	h.maxActive[key] = max(h.maxActive[key], h.active[key])
	h.started = append(h.started, input)
	h.releases = append(h.releases, release)
	h.mu.Unlock()
	select {
	case <-release:
	case <-ctx.Done():
	}
	h.mu.Lock()
	h.active[key]--
	h.mu.Unlock()
	return worlds.QueueHandlerResult{}, nil
}

func (h *sdkHolder) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.started)
}

// waitFor waits until count deliveries started.
func (h *sdkHolder) waitFor(t *testing.T, count int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for h.count() < count {
		if time.Now().After(deadline) {
			t.Fatalf("%d deliveries started, want %d", h.count(), count)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// release lets the index-th delivery finish.
func (h *sdkHolder) release(index int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	close(h.releases[index])
}

func (h *sdkHolder) releaseAll() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, release := range h.releases {
		select {
		case <-release:
		default:
			close(release)
		}
	}
}

// SDK: packages/world-local/src/queue.test.ts > per-run orchestrator serialization > holds a second orchestrator delivery of a spec 9 run until the first finishes
func conformSDKDeliverySerializesFlows(t *testing.T, open sdkOpen) {
	holder := newSDKHolder()
	world := open(holder.execute)
	defer holder.releaseAll()
	runID := worlds.NewRunID()
	sdkQueue(t, world, sdkFlow(runID))
	sdkQueue(t, world, sdkFlow(runID))
	holder.waitFor(t, 1)
	// The second delivery has every chance to start.
	time.Sleep(200 * time.Millisecond)
	if count := holder.count(); count != 1 {
		t.Fatalf("%d deliveries of the run's flows started at once", count)
	}
	holder.release(0)
	holder.waitFor(t, 2)
	holder.release(1)
	holder.mu.Lock()
	defer holder.mu.Unlock()
	if most := holder.maxActive[string(runID)]; most != 1 {
		t.Fatalf("%d flows of the run executed at once", most)
	}
}

// SDK: packages/world-local/src/queue.test.ts > per-run orchestrator serialization > keeps different runs, and a run’s steps, in parallel with its orchestrator
func conformSDKDeliveryRunsAndStepsInParallel(t *testing.T, open sdkOpen) {
	holder := newSDKHolder()
	world := open(holder.execute)
	defer holder.releaseAll()
	runA, runB := worlds.NewRunID(), worlds.NewRunID()
	stepA, stepB := worlds.StepID("step_1"), worlds.StepID("step_2")
	sdkQueue(t, world, sdkFlow(runA))
	sdkQueue(t, world, sdkFlow(runB))
	sdkQueue(t, world, sdkMessage(worlds.WorkflowInvokePayload{RunID: runA, StepID: stepA, StepName: "add"}, worlds.QueueOptions{}))
	sdkQueue(t, world, sdkMessage(worlds.WorkflowInvokePayload{RunID: runA, StepID: stepB, StepName: "add"}, worlds.QueueOptions{}))
	holder.waitFor(t, 4)
}

// SDK: packages/world-local/src/queue.test.ts > per-run orchestrator serialization > frees the run while a delivery waits out its timeoutSeconds
func conformSDKDeliveryFreesTheRunDuringARedeliveryDelay(t *testing.T, open sdkOpen) {
	var mu sync.Mutex
	var order []string
	firstID := make(chan string, 1)
	var first string
	world := open(func(_ context.Context, input sdkDelivery) (worlds.QueueHandlerResult, error) {
		mu.Lock()
		if first == "" {
			first = <-firstID
		}
		tag := "second"
		if input.MessageID == first {
			tag = "first"
		}
		order = append(order, tag)
		redeliver := tag == "first" && input.DeliveryCount == 1
		mu.Unlock()
		if redeliver {
			return worlds.RedeliverAfter(2 * time.Second), nil
		}
		return worlds.QueueHandlerResult{}, nil
	})
	runID := worlds.NewRunID()
	firstID <- sdkQueue(t, world, sdkFlow(runID))
	got := func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), order...)
	}
	waitOrder := func(want ...string) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for len(got()) < len(want) {
			if time.Now().After(deadline) {
				t.Fatalf("order = %q, want %q", got(), want)
			}
			time.Sleep(5 * time.Millisecond)
		}
		sdkExpectTexts(t, "order", got(), want...)
	}
	waitOrder("first")
	// The first message is between deliveries, so the second one runs.
	time.Sleep(300 * time.Millisecond)
	sdkQueue(t, world, sdkFlow(runID))
	waitOrder("first", "second")
	waitOrder("first", "second", "first")
}

// SDK: packages/world-postgres/src/queue.test.ts > postgres queue http execution > preserves the first schedule when an earlier run's other keyed message is published again
func conformSDKDeliveryKeepsTheFirstSchedule(t *testing.T, open sdkOpen) {
	deliveries := make(chan sdkDelivery, 10)
	world := open(func(_ context.Context, input sdkDelivery) (worlds.QueueHandlerResult, error) {
		deliveries <- input
		return worlds.QueueHandlerResult{}, nil
	})
	due := time.Now().Add(2 * time.Second)
	timer := sdkMessage(worlds.WorkflowInvokePayload{RunID: worlds.NewRunID(), WaitContinuation: &worlds.WaitContinuation{CorrelationID: "wait_01ABC"}}, worlds.QueueOptions{IdempotencyKey: "wait_01ABC:1704067205", Delay: 2 * time.Second})
	first := sdkQueue(t, world, timer)
	timer.Opts.Delay = 0
	if again := sdkQueue(t, world, timer); again != first {
		t.Fatalf("timer sent again = %s, want %s", again, first)
	}
	input := sdkReceive(t, deliveries, 20*time.Second)
	if early := time.Until(due); early > 50*time.Millisecond || input.MessageID != first {
		t.Fatalf("delivered message %s %s before it was due", input.MessageID, early)
	}
	sdkExpectNoDelivery(t, deliveries, 500*time.Millisecond)
}
