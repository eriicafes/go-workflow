package vercelworld

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// requestIDKey holds, in a delivery's context, the Vercel request ID of its
// invocation from the x-vercel-id header.
type requestIDKey struct{}

// setRequestID records in an event's frame meta the Vercel request ID of the
// delivery writing it, so the dashboard links the event to the invocation's
// logs.
func setRequestID(ctx context.Context, meta map[string]any) {
	if id, ok := ctx.Value(requestIDKey{}).(string); ok {
		meta["vercelId"] = id
	}
}

// stepIDsHeader is the response header that names, as a JSON array, the steps
// a flow's invocation ran inline, by which Vercel links the invocation's logs
// to them. It names at most maxStepIDs.
const (
	stepIDsHeader = "X-Vercel-Internal-Workflow-Step-Ids"
	maxStepIDs    = 10
)

// stepRecorderKey holds, in a flow delivery's context, its *stepRecorder.
type stepRecorderKey struct{}

// stepRecorder collects the IDs of the steps whose functions a flow delivery
// runs.
type stepRecorder struct {
	mu  sync.Mutex
	off bool
	ids []string
}

// RecordStepExecution notes that the delivery of ctx is about to run the
// function of step stepID, when it is a flow's delivery, for the
// stepIDsHeader of the delivery's response.
func (w *World) RecordStepExecution(ctx context.Context, stepID worlds.StepID) {
	recorder, ok := ctx.Value(stepRecorderKey{}).(*stepRecorder)
	id := string(stepID)
	if !ok || id == "" {
		return
	}
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	if !recorder.off && len(recorder.ids) < maxStepIDs && !slices.Contains(recorder.ids, id) {
		recorder.ids = append(recorder.ids, id)
	}
}

// header returns the stepIDsHeader value, or "" when no step was recorded.
func (r *stepRecorder) header() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.ids) == 0 {
		return ""
	}
	encoded, _ := json.Marshal(r.ids)
	return string(encoded)
}

// specVersionSingleOrchestrator is the first spec version whose runs have
// one orchestrator at a time.
const specVersionSingleOrchestrator = 9

// Queue publishes the message to Vercel Queues in the envelope the Workflow
// SDK's CBOR transport writes, with input.Opts.IdempotencyKey as its
// idempotency key. The orchestrator message of a run with one orchestrator
// at a time, other than an intermediate hop of a wait's timer, carries its
// run ID as its concurrency key, so Vercel Queues delivers one of them at a
// time and coalesces the others into it, and a lock tick carries its lock's.
// The message lives for input.Opts.Retention, within the 1 minute to 7 days
// Vercel Queues accepts, or Vercel's default 24 hours, and its delay is
// capped an hour short of that. It publishes to input.Opts.DeploymentID, or
// to Config.DeploymentID when that is empty, and returns an error wrapping
// worlds.ErrDeploymentUnavailable when Vercel cannot find that deployment's
// consumer. Its result carries the message ID Vercel Queues gave the
// message, which is empty when Vercel Queues failed over to another region
// that cannot name it.
func (w *World) Queue(ctx context.Context, input worlds.QueueParams) (worlds.QueueResult, error) {
	if err := ctx.Err(); err != nil {
		return worlds.QueueResult{}, err
	}
	send, err := w.prepareSend(input.QueueName, input.Message, input.Opts)
	if err != nil {
		return worlds.QueueResult{}, err
	}
	id, err := w.publishVQS(ctx, send)
	if err != nil {
		return worlds.QueueResult{}, err
	}
	return worlds.QueueResult{MessageID: id}, nil
}

// prepareSend returns how a message is published.
func (w *World) prepareSend(queueName string, message worlds.QueuePayload, opts worlds.QueueOptions) (vqsSend, error) {
	deploymentID := cmp.Or(opts.DeploymentID, w.config.DeploymentID)
	body, err := queueEnvelope{Payload: message, QueueName: queueName, DeploymentID: deploymentID}.encode()
	if err != nil {
		return vqsSend{}, err
	}
	workflowName, _ := worlds.QueueWorkflowName(queueName)
	send := vqsSend{
		Body:           body,
		Topic:          w.config.Topics[w.config.Routes[workflowName]],
		QueueName:      queueName,
		DeploymentID:   deploymentID,
		RunID:          message.RunID(),
		IdempotencyKey: opts.IdempotencyKey,
		ConcurrencyKey: concurrencyKey(message, opts),
		Delay:          opts.Delay,
		Retention:      opts.Retention,
	}
	if invoke := message.WorkflowInvoke; invoke != nil {
		send.StepID = invoke.StepID
	}
	return send, nil
}

// QueueBatch publishes the messages with Vercel Queues' batch send: one
// request for up to 100 messages that share a topic, a region and a
// deployment, each message published as Queue would publish it. A request
// that fails transiently is sent again as a single send is. The results are
// in the order of the items, with an empty message ID for a message Vercel
// Queues accepted without naming it. A message Vercel Queues refused has its
// result's Err set, and Retryable as Vercel Queues says whether sending it
// again may succeed. When a request fails, the outcome of its messages is not
// known and QueueBatch returns the failure as its error.
func (w *World) QueueBatch(ctx context.Context, input worlds.QueueBatchParams) ([]worlds.QueueBatchResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	type destination struct {
		region              worlds.Region
		topic, deploymentID string
	}
	var order []destination
	groups := map[destination][]vqsBatchItem{}
	for index, item := range input.Items {
		send, err := w.prepareSend(input.QueueName, item.Message, item.Opts)
		if err != nil {
			return nil, err
		}
		to := destination{messageRegion(send.RunID), w.topicOf(send), send.DeploymentID}
		if _, ok := groups[to]; !ok {
			order = append(order, to)
		}
		groups[to] = append(groups[to], vqsBatchItem{index: index, body: send.Body, header: messageHeaders(send)})
	}
	results := make([]worlds.QueueBatchResult, len(input.Items))
	failures := make([]error, len(order))
	var sending sync.WaitGroup
	for group, to := range order {
		sending.Go(func() {
			items := groups[to]
			for start := 0; start < len(items) && failures[group] == nil; start += vqsBatchMax {
				chunk := items[start:min(start+vqsBatchMax, len(items))]
				var outcomes []vqsBatchOutcome
				err := retrySend(ctx, to.topic, func() error {
					var err error
					outcomes, err = w.sendBatchVQS(ctx, to.region, to.topic, to.deploymentID, chunk)
					return err
				})
				if err != nil {
					failures[group] = err
					return
				}
				for position, outcome := range outcomes {
					result := &results[chunk[position].index]
					switch {
					case outcome.Status == "failed":
						result.Err, result.Retryable = fmt.Errorf("workflow/vercel: publish queue message: %d: %s", outcome.StatusCode, outcome.Error), outcome.Retryable
					case outcome.MessageID != nil:
						result.MessageID = *outcome.MessageID
					}
				}
			}
		})
	}
	sending.Wait()
	return results, errors.Join(failures...)
}

type consumer struct {
	world *World
	// execute executes a delivery with the consumer's executor.
	execute func(context.Context, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error)
}

func (c *consumer) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodPost {
		writer.Header().Set("Allow", http.MethodPost)
		writer.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	defer request.Body.Close()
	ctx := request.Context()
	if id := strings.TrimSpace(request.Header.Get("x-vercel-id")); id != "" {
		ctx = context.WithValue(ctx, requestIDKey{}, id)
	}
	delivery, err := c.world.parseDelivery(request)
	if errors.Is(err, errDeliveryGone) {
		writer.WriteHeader(http.StatusOK)
		return
	}
	if err != nil {
		http.Error(writer, err.Error(), http.StatusBadRequest)
		return
	}
	steps := &stepRecorder{}
	status, err := c.handle(context.WithValue(ctx, stepRecorderKey{}, steps), delivery)
	if ids := steps.header(); ids != "" {
		writer.Header().Set(stepIDsHeader, ids)
	}
	if err != nil {
		log.Printf("workflow/vercel: queue message %s: %v", delivery.MessageID, err)
		http.Error(writer, "workflow queue delivery failed", status)
		return
	}
	writer.WriteHeader(status)
}

// handle executes a delivery and settles its message: acknowledged when it
// succeeds, hidden for a result's Timeout or handed off for a Timeout of
// zero, and hidden for a backoff when it fails. It answers 200 for an
// acknowledged message, 202 for one left for its next delivery, and 500 for a
// failure.
func (c *consumer) handle(ctx context.Context, delivery vqsDelivery) (int, error) {
	message, err := decodeQueueEnvelope(delivery.Body)
	if err != nil {
		// This is not a message of the Workflow SDK's transport, so drop it
		// rather than retry.
		log.Printf("workflow/vercel: dropping queue message %s: %v", delivery.MessageID, err)
		return http.StatusOK, c.world.acknowledge(ctx, delivery, 0)
	}
	if recorder, ok := ctx.Value(stepRecorderKey{}).(*stepRecorder); ok && message.Payload.WorkflowInvoke != nil && message.Payload.WorkflowInvoke.StepID != "" {
		// A step's own delivery is linked to its step by the message.
		recorder.mu.Lock()
		recorder.off = true
		recorder.mu.Unlock()
	}
	// The delivery carries Vercel Queues' message ID, which stays the same
	// across its redeliveries, and when the message was queued.
	meta := worlds.QueueMeta{
		QueueName:     message.QueueName,
		MessageID:     delivery.MessageID,
		CreatedAt:     delivery.CreatedAt,
		DeliveryCount: delivery.DeliveryCount,
		DeploymentID:  message.DeploymentID,
	}
	if delivery.DeliveryCount > 0 {
		// A handoff is not an attempt.
		meta.Attempt = max(delivery.DeliveryCount-delivery.HandoffCount, 1)
	}
	coalesced := 0
	for rerun := 0; ; rerun++ {
		stop := c.renewLease(ctx, delivery)
		result, err := c.execute(ctx, message.Payload, meta)
		stop()
		if errors.Is(err, worlds.ErrRunNotFound) {
			// Retrying cannot create the run, so drop the delivery.
			log.Printf("workflow/vercel: queue message %s: %v", delivery.MessageID, err)
			result, err = worlds.QueueHandlerResult{}, nil
		}
		if err != nil {
			return c.retry(ctx, delivery, err)
		}
		if timeout := result.Timeout; timeout != nil {
			if *timeout == 0 {
				// A handoff of an orchestrator message close to its expiry,
				// or to its handoff bound, continues on a new message
				// instead, and this one is acknowledged.
				rotated, err := c.rotate(ctx, delivery, message)
				if err != nil {
					return http.StatusInternalServerError, err
				}
				if rotated {
					if err := c.world.acknowledge(ctx, delivery, coalesced); err != nil && !errors.As(err, new(*errCoalescedPending)) {
						return http.StatusInternalServerError, err
					}
					return http.StatusOK, nil
				}
			}
			return c.redeliver(ctx, delivery, *timeout)
		}
		if rerun >= vqsMaxCoalescedReruns {
			// The last re-run Vercel Queues makes. If more messages are
			// coalesced into the delivery meanwhile, it refuses the
			// acknowledgment and the message is handed off, keeping its
			// expiry and handoff count. A message due for rotation is
			// continued on a new one first, and if the acknowledgment then
			// succeeds, the continuation is one extra wake.
			if _, err := c.rotate(ctx, delivery, message); err != nil {
				return http.StatusInternalServerError, err
			}
		}
		err = c.world.acknowledge(ctx, delivery, coalesced)
		var pending *errCoalescedPending
		if !errors.As(err, &pending) {
			if err != nil {
				return http.StatusInternalServerError, err
			}
			return http.StatusOK, nil
		}
		if rerun >= vqsMaxCoalescedReruns {
			// Messages keep being coalesced into this delivery: a busy run,
			// not a failing one. Its next delivery replays from the log what
			// they were sent for.
			if err := c.world.handOff(ctx, delivery); err != nil {
				return http.StatusInternalServerError, err
			}
			return http.StatusAccepted, nil
		}
		// Messages of the run were coalesced into this delivery while it
		// executed, so it executes again, as a redelivery would, before its
		// acknowledgment covers them.
		coalesced = pending.Count
		if meta.DeliveryCount > 0 {
			meta.DeliveryCount++
		}
		delivery.VisibilityDeadline = time.Time{}
	}
}

// redeliver leaves the delivery's message for its next delivery after
// timeout, cut to what Vercel Queues honors, or at once for a handoff, a
// timeout of zero.
func (c *consumer) redeliver(ctx context.Context, delivery vqsDelivery, timeout time.Duration) (int, error) {
	ctx = context.WithoutCancel(ctx)
	var err error
	if timeout == 0 {
		err = c.world.handOff(ctx, delivery)
	} else {
		err = c.world.setVisibility(ctx, delivery, timeout)
	}
	if err != nil {
		return http.StatusInternalServerError, err
	}
	return http.StatusAccepted, nil
}

// retry leaves the delivery's message for its next delivery after a backoff
// for the failure err.
func (c *consumer) retry(ctx context.Context, delivery vqsDelivery, err error) (int, error) {
	ctx = context.WithoutCancel(ctx)
	// The backoff is never shorter than the wait the failure itself asks for.
	delay := worlds.DeliveryRetryDelay(err, retryDelay(delivery.DeliveryCount))
	if api, ok := errors.AsType[*apiError](err); ok {
		delay = max(delay, api.RetryAfter)
	}
	if early, ok := errors.AsType[*worlds.TooEarlyError](err); ok {
		delay = max(delay, early.RetryAfter)
	}
	if visibilityErr := c.world.setVisibility(ctx, delivery, delay); visibilityErr != nil {
		err = errors.Join(err, visibilityErr)
	}
	return http.StatusInternalServerError, err
}

// renewLease keeps the delivery invisible while it executes.
func (c *consumer) renewLease(ctx context.Context, delivery vqsDelivery) func() {
	done := make(chan struct{})
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		next := vqsLeaseRenewal
		if !delivery.VisibilityDeadline.IsZero() {
			next = max(min(next, time.Until(delivery.VisibilityDeadline)/2), 0)
		}
		timer := time.NewTimer(next)
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-timer.C:
				if err := c.world.setVisibility(ctx, delivery, vqsLease); err != nil {
					log.Printf("workflow/vercel: renew queue lease %s: %v", delivery.MessageID, err)
				}
				timer.Reset(vqsLeaseRenewal)
			}
		}
	}()
	return func() {
		close(done)
		<-stopped
	}
}

// rotation returns why a message asked to hand off continues on a new
// message instead, or "" to hand it off: it expires within
// vqsRotationExpiryMargin, by Vercel Queues' expiry or else its first send
// and the default retention, or it is within vqsRotationHandoffMargin
// handoffs of vqsMaxHandoffs.
func rotation(delivery vqsDelivery, now time.Time) string {
	expiresAt := delivery.ExpiresAt
	if expiresAt.IsZero() && !delivery.CreatedAt.IsZero() {
		expiresAt = delivery.CreatedAt.Add(vqsDefaultRetention)
	}
	if !expiresAt.IsZero() && !now.Before(expiresAt.Add(-vqsRotationExpiryMargin)) {
		return "expiry"
	}
	if delivery.HandoffCount >= vqsMaxHandoffs-vqsRotationHandoffMargin {
		return "handoff bound"
	}
	return ""
}

// rotate continues the run of an orchestrator message due for rotation on a
// new message, due after this one is acknowledged, and reports whether it
// did. Only the orchestrator messages of a run with one orchestrator at a
// time rotate: a step message keeps its own, since its key would drop a copy.
func (c *consumer) rotate(ctx context.Context, delivery vqsDelivery, message queueEnvelope) (bool, error) {
	next, ok := continuation(message.Payload)
	if !ok {
		return false, nil
	}
	why := rotation(delivery, time.Now())
	if why == "" {
		return false, nil
	}
	opts := worlds.QueueOptions{DeploymentID: message.DeploymentID, Delay: vqsRotationDelay, SpecVersion: next.RunSpecVersion}
	if _, err := c.world.Queue(context.WithoutCancel(ctx), worlds.QueueParams{QueueName: message.QueueName, Message: worlds.QueuePayload{WorkflowInvoke: next}, Opts: opts}); err != nil {
		return false, err
	}
	log.Printf("workflow/vercel: continuing run %s on a new message instead of handing off queue message %s (%s; handoffs: %d)", next.RunID, delivery.MessageID, why, delivery.HandoffCount)
	return true, nil
}

// continuation returns the message that continues the orchestrator message
// of a run with one orchestrator at a time on a new one: what it is a wake
// for, without what marks a first or recovered delivery or counts its
// retries.
func continuation(message worlds.QueuePayload) (*worlds.WorkflowInvokePayload, bool) {
	invoke := message.WorkflowInvoke
	if !message.SerializedFlow() || runSpecVersion(invoke) < specVersionSingleOrchestrator {
		return nil, false
	}
	return &worlds.WorkflowInvokePayload{
		RunID:            invoke.RunID,
		RunContext:       invoke.RunContext,
		TraceCarrier:     invoke.TraceCarrier,
		WaitContinuation: invoke.WaitContinuation,
		CompleteWaits:    invoke.CompleteWaits,
		HookInput:        invoke.HookInput,
		RunSpecVersion:   runSpecVersion(invoke),
	}, true
}

// concurrencyKey returns the concurrency key of a message: the run ID of the
// orchestrator message of a run with one orchestrator at a time, other than
// an intermediate hop of a wait's timer, "lock-tick:<id>" for a lock tick,
// and "" for anything else.
func concurrencyKey(message worlds.QueuePayload, opts worlds.QueueOptions) string {
	switch {
	case message.LockTick != nil:
		return "lock-tick:" + message.LockTick.ID
	case message.SerializedFlow() && max(runSpecVersion(message.WorkflowInvoke), opts.SpecVersion) >= specVersionSingleOrchestrator:
		return string(message.WorkflowInvoke.RunID)
	}
	return ""
}

// runSpecVersion returns the spec version of a run's message: its run input's,
// else its run context's, else its RunSpecVersion.
func runSpecVersion(invoke *worlds.WorkflowInvokePayload) int {
	switch {
	case invoke.RunInput != nil:
		return invoke.RunInput.SpecVersion
	case invoke.RunContext != nil:
		return invoke.RunContext.SpecVersion
	}
	return invoke.RunSpecVersion
}
