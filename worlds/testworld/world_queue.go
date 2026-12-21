package testworld

import (
	"context"
	"errors"
	"time"

	"github.com/oklog/ulid/v2"

	"github.com/eriicafes/go-workflow/worlds"
)

type queuedMessage struct {
	id        string
	input     worlds.QueueParams
	meta      worlds.QueueMeta
	notBefore time.Time
}

// QueueMessage is a delivery that has not been acknowledged. A test that
// executes it acknowledges it by passing ID to Acknowledge.
type QueueMessage struct {
	ID      string
	Message worlds.QueuePayload
	Meta    worlds.QueueMeta
}

func (w *World) Queue(ctx context.Context, input worlds.QueueParams) (worlds.QueueResult, error) {
	if err := ctx.Err(); err != nil {
		return worlds.QueueResult{}, err
	}
	w.mu.Lock()
	if key := input.Opts.IdempotencyKey; key != "" {
		// A message with a key is stored once while it lives.
		for _, message := range w.queued {
			if message.input.Opts.IdempotencyKey == key {
				w.mu.Unlock()
				return worlds.QueueResult{MessageID: message.id}, nil
			}
		}
	}
	now := time.Now().UTC()
	message := queuedMessage{
		id:        ulid.Make().String(),
		input:     input,
		meta:      worlds.QueueMeta{QueueName: input.QueueName, CreatedAt: now, DeploymentID: input.Opts.DeploymentID},
		notBefore: now.Add(input.Opts.Delay),
	}
	message.meta.MessageID = message.id
	w.queued = append(w.queued, message)
	w.mu.Unlock()
	w.notify()
	if w.autoRun {
		go w.deliver(message)
	}
	return worlds.QueueResult{MessageID: message.id}, nil
}

func (w *World) deliver(message queuedMessage) {
	wait := func(until time.Time) bool {
		timer := time.NewTimer(time.Until(until))
		defer timer.Stop()
		select {
		case <-w.ctx.Done():
			return false
		case <-timer.C:
			return true
		}
	}
	if !wait(message.notBefore) {
		return
	}
	// A failed delivery is retried a few times, as a real queue redelivers
	// it, and a delivery that asks for its message again gets it.
	failures := 0
	meta := message.meta
	for count := 1; count <= maxDeliveries; count++ {
		meta.DeliveryCount = count
		meta.Attempt = count - w.handoffs(message.id)
		result, err := w.execute(message.input.Message, meta)
		if err == nil && result.Timeout == nil {
			_ = w.Acknowledge(w.ctx, message.id)
			return
		}
		if err == nil {
			if *result.Timeout == 0 {
				w.addHandoff(message.id)
			}
			if !wait(time.Now().Add(*result.Timeout)) {
				return
			}
			continue
		}
		if failures++; failures >= deliveryAttempts {
			return
		}
		if !wait(time.Now().Add(time.Duration(failures) * 10 * time.Millisecond)) {
			return
		}
	}
}

// execute executes message, one flow of a run at a time: a flow message
// waits for the run's flow that is executing to finish. A lock tick's
// message waits likewise for the tick's delivery that is executing, as
// worlds.LockTickConcurrencyKey asks of a queue. Other messages do not wait.
func (w *World) execute(message worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
	var gate chan struct{}
	switch {
	case message.SerializedFlow():
		gate = w.flowGate(message.RunID())
	case message.LockTick != nil:
		gate = w.tickGate(message.LockTick.ID)
	}
	if gate != nil {
		select {
		case gate <- struct{}{}:
		case <-w.ctx.Done():
			return worlds.QueueHandlerResult{}, w.ctx.Err()
		}
		defer func() { <-gate }()
	}
	return w.executor.Execute(w.ctx, message, meta)
}

// flowGate returns the gate that lets one flow of runID execute at a time.
func (w *World) flowGate(runID worlds.RunID) chan struct{} {
	w.mu.Lock()
	defer w.mu.Unlock()
	gate, ok := w.flowGates[runID]
	if !ok {
		gate = make(chan struct{}, 1)
		w.flowGates[runID] = gate
	}
	return gate
}

// tickGate returns the gate that lets one delivery of the lock tick id
// execute at a time.
func (w *World) tickGate(id string) chan struct{} {
	w.mu.Lock()
	defer w.mu.Unlock()
	gate, ok := w.tickGates[id]
	if !ok {
		gate = make(chan struct{}, 1)
		w.tickGates[id] = gate
	}
	return gate
}

const (
	// maxDeliveries caps how often an automatic World delivers one message.
	maxDeliveries = 200
	// deliveryAttempts is how often an automatic World executes a delivery
	// that fails.
	deliveryAttempts = 3
)

func (w *World) handoffs(id string) int {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.handedOff[id]
}

func (w *World) addHandoff(id string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.handedOff[id]++
}

// Redeliver puts back the delivery identified by id, which a test using a
// NewManual World calls when executing it returned a result with a Timeout:
// the message moves to the back of the queue, due after timeout, with its
// DeliveryCount raised, and its Attempt raised unless timeout is zero, a
// handoff. It returns ErrMessageNotFound when no such delivery is queued.
func (w *World) Redeliver(ctx context.Context, id string, timeout time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	defer w.notify()
	w.mu.Lock()
	defer w.mu.Unlock()
	for index, message := range w.queued {
		if message.id != id {
			continue
		}
		w.queued = append(w.queued[:index], w.queued[index+1:]...)
		message.meta.DeliveryCount = max(message.meta.DeliveryCount, 1) + 1
		message.meta.Attempt = max(message.meta.Attempt, 1)
		if timeout > 0 {
			message.meta.Attempt++
			message.notBefore = time.Now().Add(timeout)
		}
		w.queued = append(w.queued, message)
		return nil
	}
	return ErrMessageNotFound
}

// ErrMessageNotFound is returned by Acknowledge for a message the World does
// not hold.
var ErrMessageNotFound = errors.New("testworld: queue message not found")

// Acknowledge removes the delivery identified by id, which a test using a
// NewManual World calls once it has executed the delivery. It returns
// ErrMessageNotFound when no such delivery is queued.
func (w *World) Acknowledge(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	defer w.notify()
	w.mu.Lock()
	defer w.mu.Unlock()
	for index, message := range w.queued {
		if message.id == id {
			w.queued = append(w.queued[:index], w.queued[index+1:]...)
			return nil
		}
	}
	return ErrMessageNotFound
}

// QueueBatch queues the items one after another, and reports an item that
// failed in its result.
func (w *World) QueueBatch(ctx context.Context, input worlds.QueueBatchParams) ([]worlds.QueueBatchResult, error) {
	return worlds.QueueEach(ctx, w.Queue, input), nil
}

// Queued returns the inputs of the deliveries not yet acknowledged, in the
// order they were queued.
func (w *World) Queued() []worlds.QueueParams {
	w.mu.RLock()
	defer w.mu.RUnlock()
	values := make([]worlds.QueueParams, len(w.queued))
	for index, message := range w.queued {
		values[index] = message.input
	}
	return values
}

// QueuedMessages returns the deliveries not yet acknowledged, in the order they
// were queued, so a test using a NewManual World can execute and acknowledge
// them itself.
func (w *World) QueuedMessages() []QueueMessage {
	w.mu.RLock()
	defer w.mu.RUnlock()
	values := make([]QueueMessage, len(w.queued))
	for index, message := range w.queued {
		meta := message.meta
		meta.DeliveryCount = max(meta.DeliveryCount, 1)
		meta.Attempt = max(meta.Attempt, 1)
		values[index] = QueueMessage{ID: message.id, Message: message.input.Message, Meta: meta}
	}
	return values
}
