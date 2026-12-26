package testsupport

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// queue holds the World's messages, or delivers each in its own goroutine
// until a delivery of it succeeds or the test ends. One delivery of a run's
// serialized flows runs at a time.
type queue struct {
	mu sync.Mutex
	// inflight names the message of each idempotency key until it ends.
	inflight map[string]string
	// gates serializes the deliveries that take one gate: a delivery holds
	// a gate while its channel holds a value. A channel, not a mutex, so a
	// delivery waiting for its gate is durably blocked in a synctest
	// bubble.
	gates map[string]chan struct{}
	held  []HeldMessage
	next  atomic.Uint64
}

// HeldMessage is a delivery a World with HoldQueue holds. A test that
// executes it acknowledges it by passing ID to Acknowledge.
type HeldMessage struct {
	ID      string
	Message worlds.QueuePayload
	Meta    worlds.QueueMeta
	// Input is what the delivery was queued with.
	Input worlds.QueueParams
}

// ErrMessageNotFound is returned for a delivery the World doesn't hold.
var ErrMessageNotFound = errors.New("testsupport: queue message not found")

// maxDeliveries is the most deliveries of one message, handoffs aside: a
// guard against a message that fails forever.
const maxDeliveries = 256

// retryDelay is the delay before delivering a message again after its
// failed-th failed delivery.
func retryDelay(failed int) time.Duration {
	return min(time.Second, time.Duration(failed)*20*time.Millisecond)
}

// Queue holds or delivers the message. While a message with the same
// IdempotencyKey lives, it returns that message's ID instead.
func (w *AppendOnlyWorld) Queue(ctx context.Context, input worlds.QueueParams) (worlds.QueueResult, error) {
	if err := ctx.Err(); err != nil {
		return worlds.QueueResult{}, err
	}
	q := &w.queue
	q.mu.Lock()
	defer q.mu.Unlock()
	if key := input.Opts.IdempotencyKey; key != "" {
		if id, ok := q.inflight[key]; ok {
			return worlds.QueueResult{MessageID: id}, nil
		}
	}
	id := fmt.Sprintf("msg_%08d", q.next.Add(1))
	message := HeldMessage{
		ID:      id,
		Message: input.Message,
		Meta:    worlds.QueueMeta{QueueName: input.QueueName, MessageID: id, CreatedAt: time.Now().UTC().Truncate(time.Millisecond), DeploymentID: input.Opts.DeploymentID, Attempt: 1, DeliveryCount: 1},
		Input:   input,
	}
	if key := input.Opts.IdempotencyKey; key != "" {
		q.inflight[key] = id
	}
	if w.options.hold {
		q.held = append(q.held, message)
		return worlds.QueueResult{MessageID: id}, nil
	}
	if w.ctx.Err() != nil {
		return worlds.QueueResult{}, errors.New("testsupport: the World stopped")
	}
	w.group.Go(func() { w.deliver(message) })
	return worlds.QueueResult{MessageID: id}, nil
}

// QueueBatch queues the items one after another, and reports an item that
// failed in its result.
func (w *AppendOnlyWorld) QueueBatch(ctx context.Context, input worlds.QueueBatchParams) ([]worlds.QueueBatchResult, error) {
	return worlds.QueueEach(ctx, w.Queue, input), nil
}

// Held returns the deliveries the World holds, in the order they were
// queued.
func (w *AppendOnlyWorld) Held() []HeldMessage {
	w.queue.mu.Lock()
	defer w.queue.mu.Unlock()
	return slices.Clone(w.queue.held)
}

// Queued returns the inputs of the deliveries the World holds, in the order
// they were queued.
func (w *AppendOnlyWorld) Queued() []worlds.QueueParams {
	held := w.Held()
	values := make([]worlds.QueueParams, len(held))
	for index, message := range held {
		values[index] = message.Input
	}
	return values
}

// Acknowledge removes the held delivery identified by id, once the test has
// executed it.
func (w *AppendOnlyWorld) Acknowledge(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	q := &w.queue
	q.mu.Lock()
	defer q.mu.Unlock()
	index := slices.IndexFunc(q.held, func(message HeldMessage) bool { return message.ID == id })
	if index < 0 {
		return ErrMessageNotFound
	}
	q.forget(q.held[index])
	q.held = slices.Delete(q.held, index, index+1)
	return nil
}

// Redeliver puts back the held delivery identified by id, which executing
// it returned a result with a Timeout for: it moves to the back of the
// queue with its DeliveryCount raised, and its Attempt raised unless
// timeout is zero, a handoff.
func (w *AppendOnlyWorld) Redeliver(ctx context.Context, id string, timeout time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	q := &w.queue
	q.mu.Lock()
	defer q.mu.Unlock()
	index := slices.IndexFunc(q.held, func(message HeldMessage) bool { return message.ID == id })
	if index < 0 {
		return ErrMessageNotFound
	}
	message := q.held[index]
	q.held = slices.Delete(q.held, index, index+1)
	message.Meta.DeliveryCount++
	if timeout > 0 {
		message.Meta.Attempt++
	}
	q.held = append(q.held, message)
	return nil
}

// deliver executes the message until a delivery succeeds, the guard ends
// it, or the test ends.
func (w *AppendOnlyWorld) deliver(message HeldMessage) {
	defer func() {
		w.queue.mu.Lock()
		w.queue.forget(message)
		w.queue.mu.Unlock()
	}()
	if !sleep(w.ctx, message.Input.Opts.Delay) {
		return
	}
	route, _ := worlds.RouteMessage(message.Input.Message, message.Input.Opts)
	meta := message.Meta
	failed := 0
	for meta.Attempt <= maxDeliveries {
		result, err := w.execute(route.GateKey, message.Message, meta)
		if w.ctx.Err() != nil {
			return
		}
		meta.DeliveryCount++
		switch {
		case err != nil:
			failed++
			meta.Attempt++
			if !sleep(w.ctx, worlds.DeliveryRetryDelay(err, retryDelay(failed))) {
				return
			}
		case result.Timeout == nil:
			return
		case *result.Timeout == 0:
			// A handoff is delivered again at once and is not an attempt.
		default:
			meta.Attempt++
			if !sleep(w.ctx, *result.Timeout) {
				return
			}
		}
	}
}

// execute runs one delivery on the World's runtime, holding gate, when
// the message takes one.
func (w *AppendOnlyWorld) execute(gate string, message worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
	if gate != "" {
		w.queue.mu.Lock()
		lock := w.queue.gates[gate]
		if lock == nil {
			lock = make(chan struct{}, 1)
			w.queue.gates[gate] = lock
		}
		w.queue.mu.Unlock()
		select {
		case lock <- struct{}{}:
		case <-w.ctx.Done():
			return worlds.QueueHandlerResult{}, w.ctx.Err()
		}
		defer func() { <-lock }()
	}
	return worlds.BoundExecutor{Executor: w.executor, Runtime: w.runtime}.Execute(w.ctx, message, meta)
}

// forget frees a message's idempotency key once it ends. The caller holds
// q.mu.
func (q *queue) forget(message HeldMessage) {
	if key := message.Input.Opts.IdempotencyKey; key != "" && q.inflight[key] == message.ID {
		delete(q.inflight, key)
	}
}

// sleep waits for d or ctx, and reports whether d passed.
func sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
