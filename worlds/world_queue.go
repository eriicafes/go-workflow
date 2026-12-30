package worlds

import (
	"cmp"
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
)

// Queue stores messages for the runtime, as the Workflow SDK's queue does.
// Each delivery of a message makes the World's Executor execute it.
type Queue interface {
	// Queue stores the message of input on the queue it names and returns
	// the message's ID. Delivery is at least once, and not before the
	// options' Delay.
	//
	// A message with an IdempotencyKey is stored once: a Queue with the key
	// of a message that lives, sent within MinDeduplicationWindow of its
	// first, stores nothing more and returns the first message's ID.
	//
	// A delivery whose handler result has a Timeout is delivered again,
	// with the same message ID and the next DeliveryCount. A World delivers
	// one serialized flow of a run at a time: the fence keeps overlapping
	// flows safe, and this makes them rare.
	Queue(context.Context, QueueInput) (QueueResult, error)
	// QueueBatch stores the messages of input, each as Queue would store it,
	// and returns one result per item, in the order of the items. An item
	// the queue did not store has its Err set, and its Retryable when
	// sending the batch again may store it. A stored item has no Err, and
	// may have no MessageID when the queue did not name its message.
	//
	// QueueBatch returns an error only for a failure that leaves no item's
	// outcome known, never for an item it refused. After either, a caller
	// sends the batch again, so it gives every item an IdempotencyKey, which
	// keeps the items already stored from being stored twice. QueueAll sends
	// a batch that must be stored whole.
	QueueBatch(context.Context, QueueBatchInput) ([]QueueBatchResult, error)
}

type (
	// QueueInput holds the arguments to Queue: the queue, the message and
	// what the queue keeps outside it.
	QueueInput struct {
		// QueueName is the queue: a workflow's, as WorkflowQueueName names
		// it, or the lock tick queue.
		QueueName string
		Message   QueuePayload
		Opts      QueueOptions
	}
	// QueueBatchInput holds the arguments to QueueBatch: messages for one
	// queue.
	QueueBatchInput struct {
		QueueName string
		Items     []QueueBatchItem
	}
	// QueueBatchItem is one message of a QueueBatchInput.
	QueueBatchItem struct {
		Message QueuePayload
		Opts    QueueOptions
	}
	// QueueOptions is what the queue keeps outside a message.
	QueueOptions struct {
		// DeploymentID addresses the message to a deployment, normally the
		// one its run is pinned to. Worlds with deployment affinity deliver
		// it there, and other Worlds ignore it. Empty uses the World's own
		// deployment.
		DeploymentID string
		// IdempotencyKey makes sends with one key, while the first message
		// with it lives, store one message.
		IdempotencyKey string
		// Delay is how long the queue waits before it delivers the message.
		Delay time.Duration
		// Retention is how long the message may live, redeliveries
		// included. A World caps it at what its queue supports, and zero
		// uses its default.
		Retention time.Duration
		// SpecVersion is the spec version of the message's run.
		SpecVersion int
	}
	// QueueResult is the result of Queue.
	QueueResult struct {
		// MessageID is the stored message's ID, when the queue named it.
		MessageID string
	}
	// QueueBatchResult is the result of QueueBatch for one of its items.
	QueueBatchResult struct {
		MessageID string
		// Err is why QueueBatch did not store the item, and nil for an item
		// it stored.
		Err error
		// Retryable reports, for an item with an Err, that sending the
		// batch again may store it.
		Retryable bool
	}
	// QueueMeta is what a World tells the Executor of the message it
	// delivers.
	QueueMeta struct {
		// QueueName is the queue the message was sent to.
		QueueName string
		// MessageID is the message's ID, the same on every delivery of it.
		MessageID string
		// Attempt is the 1-based number of this delivery of the message. A
		// handoff, a Timeout of zero, does not count. Zero means the World
		// does not count deliveries. Past 48 deliveries of a step that hasn't
		// started, the Runtime fails the step instead of executing it.
		Attempt int
		// CreatedAt is when the message was queued, and zero when the queue
		// does not report it.
		CreatedAt time.Time
		// DeliveryCount is the 1-based number of this delivery of the
		// message, which rises on every redelivery, handoffs included. Zero
		// means the World does not count deliveries, which the Runtime
		// treats as a possible redelivery.
		DeliveryCount int
		// DeploymentID is the deployment the message was addressed to, when
		// its sender named one.
		DeploymentID string
		// RequestID is the platform's ID of the request delivering the
		// message, when it has one. The Runtime's logs carry it.
		RequestID string
		// InvocationStartedAt is when the function invocation that handles
		// the message began, and zero when the World does not know it. The
		// re-runs a World coalesces into one invocation share it, and the
		// Runtime counts their time for inline steps from it.
		InvocationStartedAt time.Time
	}
	// QueueHandlerResult is how an Executor answers a delivery.
	QueueHandlerResult struct {
		// Timeout, when set, asks for the message again after it, with the
		// same message ID and a higher DeliveryCount, instead of
		// acknowledging it. A Timeout of zero is a handoff: the message is
		// delivered again at once, and the redelivery does not count as an
		// Attempt. Any other Timeout counts as one, except where a World
		// restarts the count for a delayed retry.
		Timeout *time.Duration
	}
)

// RedeliverAfter returns a QueueHandlerResult that asks for the message
// again after timeout, zero or more.
func RedeliverAfter(timeout time.Duration) QueueHandlerResult {
	timeout = max(timeout, 0)
	return QueueHandlerResult{Timeout: &timeout}
}

// QueueBatchError is the error of a batch of messages that was not stored
// whole: QueueBatch refused Failed of its Total items, or answered with a
// number of results other than Total, which says nothing about the items it
// left out. Some of the items may be stored.
type QueueBatchError struct {
	Failed, Total int
	// Retryable reports that sending the batch again may store it whole.
	Retryable bool
	// Err is the first refused item's error, or what was wrong with the
	// answer.
	Err error
}

func (e *QueueBatchError) Error() string {
	return fmt.Sprintf("workflow: %d of %d queue messages were not stored: %v", e.Failed, e.Total, e.Err)
}

func (e *QueueBatchError) Unwrap() error { return e.Err }

// QueueAll stores the items of input with one QueueBatch, in a
// queue.publish producer span, and returns its results, with an error
// unless every item was stored: QueueBatch's own, or a *QueueBatchError. The
// items already stored stay stored, so a caller that sends the items again
// after an error gives each an IdempotencyKey.
func QueueAll(ctx context.Context, queue Queue, input QueueBatchInput) (_ []QueueBatchResult, err error) {
	if len(input.Items) == 0 {
		return nil, nil
	}
	input.Items = withTraceCarriers(ctx, input.Items)
	ctx, span := startPublishSpan(ctx, input.QueueName, attribute.Int("messaging.batch.message_count", len(input.Items)))
	defer func() { EndSpan(span, err) }()
	results, err := queue.QueueBatch(ctx, input)
	if err != nil {
		return results, err
	}
	if len(results) != len(input.Items) {
		return results, &QueueBatchError{Failed: len(input.Items), Total: len(input.Items), Retryable: true, Err: fmt.Errorf("the queue returned %d results", len(results))}
	}
	var failed *QueueBatchError
	for _, result := range results {
		if result.Err == nil {
			continue
		}
		if failed == nil {
			failed = &QueueBatchError{Total: len(input.Items), Err: result.Err}
		}
		failed.Failed++
		failed.Retryable = failed.Retryable || result.Retryable
	}
	if failed != nil {
		return results, failed
	}
	return results, nil
}

// QueueEach is a QueueBatch for a queue without a batch send: it stores the
// items of input one after another with queue, a World's Queue, and reports
// each item's failure in its result, Retryable when IsRetryableWorldError
// says the failure is transient.
func QueueEach(ctx context.Context, queue func(context.Context, QueueInput) (QueueResult, error), input QueueBatchInput) []QueueBatchResult {
	results := make([]QueueBatchResult, len(input.Items))
	for index, item := range input.Items {
		result, err := queue(ctx, QueueInput{QueueName: input.QueueName, Message: item.Message, Opts: item.Opts})
		if err != nil {
			results[index] = QueueBatchResult{Err: err, Retryable: IsRetryableWorldError(err)}
			continue
		}
		results[index] = QueueBatchResult{MessageID: result.MessageID}
	}
	return results
}

// LockTickQueueID is the workflow part of the lock tick queue's name.
const LockTickQueueID = "$lock-ticks"

// QueueNamespace returns the queue namespace namespace names, or the one
// WORKFLOW_QUEUE_NAMESPACE does when it is empty.
func QueueNamespace(namespace string) string {
	return cmp.Or(namespace, os.Getenv("WORKFLOW_QUEUE_NAMESPACE"))
}

// CheckQueueNamespace returns an error for a queue namespace that is not
// lowercase alphanumeric starting with a letter. Empty is none.
func CheckQueueNamespace(namespace string) error {
	if namespace != "" && !validQueueNamespace(namespace) {
		return fmt.Errorf("workflow: queue namespace %.64q is not lowercase alphanumeric starting with a letter", namespace)
	}
	return nil
}

func validQueueNamespace(namespace string) bool {
	for index, c := range namespace {
		if (c < 'a' || c > 'z') && (index == 0 || c < '0' || c > '9') {
			return false
		}
	}
	return namespace != ""
}

// RunQueueNamespace returns the queue namespace a run's messages travel on,
// which its executionContext records, or "" when it records none or an
// invalid one.
func RunQueueNamespace(executionContext map[string]any) string {
	namespace, _ := executionContext[ExecutionContextQueueNamespace].(string)
	if !validQueueNamespace(namespace) {
		return ""
	}
	return namespace
}

// WorkflowQueuePrefix returns what the name of every workflow's queue under
// QueueNamespace(namespace) starts with: __<namespace>_wkf_workflow_, or
// __wkf_workflow_ without a namespace.
func WorkflowQueuePrefix(namespace string) string {
	if namespace = QueueNamespace(namespace); namespace != "" {
		return "__" + namespace + "_wkf_workflow_"
	}
	return "__wkf_workflow_"
}

// WorkflowQueueName returns the queue of a workflow's messages, its flows'
// and its steps', under the namespace WORKFLOW_QUEUE_NAMESPACE names, as the
// Workflow SDK names it.
func WorkflowQueueName(workflowName string) string {
	return WorkflowQueuePrefix("") + workflowName
}

// LockTickQueueName returns the lock tick queue beside the workflow queue
// queueName, under the same namespace.
func LockTickQueueName(queueName string) string {
	prefix, ok := queuePrefix(queueName)
	if !ok {
		prefix = WorkflowQueuePrefix("")
	}
	return prefix + LockTickQueueID
}

// QueueWorkflowName returns the workflow whose queue queueName is, and
// false for a name that is not a workflow's queue, such as the lock tick
// queue's.
func QueueWorkflowName(queueName string) (string, bool) {
	prefix, ok := queuePrefix(queueName)
	if !ok {
		return "", false
	}
	name := queueName[len(prefix):]
	return name, name != "" && name != LockTickQueueID
}

// queuePrefix returns the prefix of a workflow queue's name, through
// wkf_workflow_ and with any namespace, as the Workflow SDK writes
// __<namespace>_wkf_workflow_.
func queuePrefix(queueName string) (string, bool) {
	const kind = "wkf_workflow_"
	rest, ok := strings.CutPrefix(queueName, "__")
	if !ok {
		return "", false
	}
	if strings.HasPrefix(rest, kind) {
		return queueName[:2+len(kind)], true
	}
	namespace, after, ok := strings.Cut(rest, "_")
	if !ok || !validQueueNamespace(namespace) || !strings.HasPrefix(after, kind) {
		return "", false
	}
	return queueName[:2+len(namespace)+1+len(kind)], true
}

const (
	// StepRetention is how long the message of a step that may retry
	// lives, and StepRetentionOnce how long one of a step that does not.
	StepRetention     = 7 * 24 * time.Hour
	StepRetentionOnce = 24 * time.Hour
	// MinDeduplicationWindow is the shortest time a World deduplicates a
	// message's IdempotencyKey for, from the message's first send, while
	// the message lives.
	MinDeduplicationWindow = 24 * time.Hour
)
