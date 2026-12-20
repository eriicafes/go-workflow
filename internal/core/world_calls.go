package core

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"go.opentelemetry.io/otel/trace"
	"math"
	"reflect"
	"strings"
	"time"

	"github.com/eriicafes/go-workflow/worlds"

	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// call makes one World call the core asked for and returns its result.
func call(ctx context.Context, world worlds.World, request protocol.WorldCall) protocol.ResultWorldResultOrWorldError {
	result, err := dispatch(ctx, world, request)
	if err != nil {
		return protocol.ResultWorldResultOrWorldError{Err: worldError(err)}
	}
	return protocol.ResultWorldResultOrWorldError{Ok: &result}
}

func dispatch(ctx context.Context, world worlds.World, request protocol.WorldCall) (protocol.WorldResult, error) {
	switch {
	case request.RunsGet != nil:
		run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: worlds.RunID(request.RunsGet.Input.RunID), ResolveData: worlds.ResolveDataAll})
		if err != nil {
			return protocol.WorldResult{}, err
		}
		traceRun(ctx, run)
		converted := fromRun(run)
		return protocol.WorldResult{Run: &converted}, nil
	case request.EventsList != nil:
		input := request.EventsList.Input
		list := worlds.EventsListInput{RunID: worlds.RunID(input.RunID), ResolveData: worlds.EventsResolveDataAll}
		if pagination := input.Pagination; pagination != nil {
			if pagination.Cursor != nil {
				list.Pagination.Cursor = *pagination.Cursor
			}
			if pagination.Limit != nil {
				list.Pagination.Limit = int(*pagination.Limit)
			}
			if pagination.SortOrder != nil {
				list.Pagination.SortOrder = worlds.SortOrder(*pagination.SortOrder)
			}
		}
		page, err := world.EventsList(ctx, list)
		if err != nil {
			return protocol.WorldResult{}, err
		}
		result := protocol.EventsPage{Data: make([]protocol.Event, 0, len(page.Data)), HasMore: page.HasMore}
		for _, event := range page.Data {
			converted, err := fromEvent(event)
			if err != nil {
				return protocol.WorldResult{}, err
			}
			result.Data = append(result.Data, converted)
		}
		if page.Cursor != "" {
			result.Cursor = &page.Cursor
		}
		if page.MaxEvents > 0 {
			maxEvents := uint32(page.MaxEvents)
			result.MaxEvents = &maxEvents
		}
		result.Snapshot = &protocol.EventLogSnapshot{EventCount: uint64(page.Snapshot.EventCount), InBandCount: uint64(page.Snapshot.InBandCount)}
		return protocol.WorldResult{Events: &result}, nil
	case request.EventsGet != nil:
		input := request.EventsGet.Input
		event, err := world.EventsGet(ctx, worlds.EventsGetInput{RunID: worlds.RunID(input.RunID), EventID: worlds.EventID(input.EventID), ResolveData: worlds.EventsResolveDataAll})
		if err != nil {
			return protocol.WorldResult{}, err
		}
		converted, err := fromEvent(event)
		if err != nil {
			return protocol.WorldResult{}, err
		}
		return protocol.WorldResult{Event: &protocol.EventResult{Event: converted}}, nil
	case request.EventsCreate != nil:
		result, err := createEvent(ctx, world, request.EventsCreate.Input)
		if err != nil {
			return protocol.WorldResult{}, err
		}
		return protocol.WorldResult{Event: &result}, nil
	case request.EventsCreateBatch != nil:
		result, err := createEventBatch(ctx, world, request.EventsCreateBatch.Input)
		if err != nil {
			return protocol.WorldResult{}, err
		}
		return protocol.WorldResult{EventBatch: &result}, nil
	case request.EventsCreateRun != nil:
		result, err := createRun(ctx, world, request.EventsCreateRun.Input)
		if err != nil {
			return protocol.WorldResult{}, err
		}
		return protocol.WorldResult{Event: &result}, nil
	case request.QueueQueue != nil:
		input := request.QueueQueue.Input
		message, err := toQueuePayload(input.Message)
		if err != nil {
			return protocol.WorldResult{}, err
		}
		queued, err := queue(ctx, world, worlds.QueueInput{QueueName: input.QueueName, Message: message, Opts: toQueueOptions(input.Opts)})
		if err != nil {
			return protocol.WorldResult{}, err
		}
		return protocol.WorldResult{Queued: &protocol.QueueResult{MessageID: queued.MessageID}}, nil
	case request.QueueQueueBatch != nil:
		input := request.QueueQueueBatch.Input
		batch := worlds.QueueBatchInput{QueueName: input.QueueName, Items: make([]worlds.QueueBatchItem, len(input.Items))}
		for i, item := range input.Items {
			message, err := toQueuePayload(item.Message)
			if err != nil {
				return protocol.WorldResult{}, err
			}
			batch.Items[i] = worlds.QueueBatchItem{Message: message, Opts: toQueueOptions(item.Opts)}
		}
		queued, err := queueBatch(ctx, world, batch)
		if err != nil {
			return protocol.WorldResult{}, err
		}
		results := make([]protocol.ResultQueueResultOrWorldError, len(queued))
		for i, item := range queued {
			if item.Err != nil {
				results[i].Err = worldError(item.Err)
				continue
			}
			results[i].Ok = &protocol.QueueResult{MessageID: item.MessageID}
		}
		return protocol.WorldResult{QueuedBatch: &results}, nil
	case request.LocksTick != nil:
		result, err := lockTick(ctx, world, request.LocksTick.Input)
		if err != nil {
			return protocol.WorldResult{}, err
		}
		return protocol.WorldResult{LockTick: &result}, nil
	case request.StreamsWriteMulti != nil:
		input := request.StreamsWriteMulti.Input
		chunks := make([][]byte, len(input.Chunks))
		for i, chunk := range input.Chunks {
			chunks[i] = chunk
		}
		if err := world.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiInput{RunID: worlds.RunID(input.RunID), Name: input.Name, Chunks: chunks}); err != nil {
			return protocol.WorldResult{}, err
		}
		return protocol.WorldResult{Done: true}, nil
	case request.RunsEncryptionKey != nil:
		input := request.RunsEncryptionKey.Input
		var key []byte
		if keys, ok := world.(worlds.EncryptionKeys); ok {
			var err error
			if key, err = keys.EncryptionKeyForRun(ctx, worlds.RunID(input.RunID), input.DeploymentID); err != nil {
				return protocol.WorldResult{}, err
			}
		}
		if len(key) == 0 {
			key = nil
		}
		return protocol.WorldResult{EncryptionKey: key, EncryptionKeySet: true}, nil
	}
	return protocol.WorldResult{}, fmt.Errorf("%w: the host does not make this World call", errors.ErrUnsupported)
}

func createEvent(ctx context.Context, world worlds.World, input protocol.EventsCreateInput) (protocol.EventResult, error) {
	event, err := toNewEvent(input.Event)
	if err != nil {
		return protocol.EventResult{}, err
	}
	options := worlds.EventsCreateOptions{ResolveData: worlds.EventsResolveDataAll}
	if given := input.Options; given != nil {
		options.EventCount = optionalInt(given.EventCount)
		options.InBandCount = optionalInt(given.InBandCount)
		options.AfterStepBody = given.AfterStepBody
		if given.ResumeID != nil {
			options.ResumeID = *given.ResumeID
		}
		if given.ResumePayloadDigest != nil {
			options.ResumePayloadDigest = *given.ResumePayloadDigest
		}
		if given.StepCreatedAt != nil {
			options.StepCreatedAt = time.UnixMilli(int64(*given.StepCreatedAt)).UTC()
		}
	}
	runID := worlds.RunID(input.RunID)
	created, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: event, Options: options})
	if err != nil {
		return protocol.EventResult{}, err
	}
	return fromEventResult(runID, event, created)
}

// createEventBatch makes an events.createBatch call: each event's result or
// refusal, in order.
func createEventBatch(ctx context.Context, world worlds.World, input protocol.EventsCreateBatchInput) (protocol.EventBatchResult, error) {
	runID := worlds.RunID(input.RunID)
	batch := worlds.EventsCreateBatchInput{RunID: runID, InBandCount: optionalInt(input.InBandCount), EventCount: optionalInt(input.EventCount)}
	for _, given := range input.Events {
		event, err := toNewEvent(given)
		if err != nil {
			return protocol.EventBatchResult{}, err
		}
		batch.Events = append(batch.Events, event)
	}
	created, err := world.EventsCreateBatch(ctx, batch)
	if err != nil {
		return protocol.EventBatchResult{}, err
	}
	result := protocol.EventBatchResult{Results: make([]protocol.ResultEventResultOrWorldError, len(created.Results)), MoreEvents: created.MoreEvents}
	for i, item := range created.Results {
		if item.Err != nil {
			result.Results[i].Err = worldError(item.Err)
			continue
		}
		var event worlds.EventsCreateEvent
		if i < len(batch.Events) {
			event = batch.Events[i]
		}
		converted, err := fromEventResult(runID, event, item.EventResult)
		if err != nil {
			return protocol.EventBatchResult{}, err
		}
		result.Results[i].Ok = &converted
	}
	for _, event := range created.Events {
		converted, err := fromEvent(event)
		if err != nil {
			return protocol.EventBatchResult{}, err
		}
		result.Events = append(result.Events, converted)
	}
	return result, nil
}

// toNewEvent returns the World's form of an event to append.
func toNewEvent(given protocol.NewEvent) (worlds.EventsCreateEvent, error) {
	data, err := toEventData("NewEvent", given.EventType, given.Data)
	if err != nil {
		return worlds.EventsCreateEvent{}, err
	}
	event := worlds.EventsCreateEvent{
		EventType:     worlds.EventType(given.EventType),
		CorrelationID: given.CorrelationID,
		Data:          data,
		SpecVersion:   int(given.SpecVersion),
	}
	if given.ConsumedThrough != nil {
		through := *given.ConsumedThrough
		event.ConsumedThrough = &through
	}
	if given.OccurredAt != nil {
		event.OccurredAt = time.UnixMilli(int64(*given.OccurredAt)).UTC()
	}
	return event, nil
}

// fromEventResult returns the protocol's form of the result of appending
// event to run runID.
func fromEventResult(runID worlds.RunID, event worlds.EventsCreateEvent, created worlds.EventResult) (protocol.EventResult, error) {
	written := worlds.Event{RunID: runID, EventID: created.EventID, EventType: created.EventType, CorrelationID: event.CorrelationID, Data: created.Data, CreatedAt: created.CreatedAt, SpecVersion: event.SpecVersion}
	if created.Event != nil {
		written = *created.Event
	}
	result := protocol.EventResult{MoreEvents: created.MoreEvents, StepCreated: created.StepCreated, InBandCount: uint64(created.InBandCount), LockHandoffs: fromLockHandoffs(created.LockHandoffs)}
	if tick := created.LockTick; tick != nil {
		result.LockTick = &protocol.LockTickRef{ID: tick.ID, At: timestamp(tick.At)}
	}
	var err error
	if result.Event, err = fromEvent(written); err != nil {
		return protocol.EventResult{}, err
	}
	for _, event := range created.Events {
		converted, err := fromEvent(event)
		if err != nil {
			return protocol.EventResult{}, err
		}
		result.Events = append(result.Events, converted)
	}
	if created.Run != nil {
		run := fromRun(*created.Run)
		result.Run = &run
	}
	if created.Step != nil {
		step := fromStep(*created.Step)
		result.Step = &step
	}
	return result, nil
}

// worldError returns the protocol's form of a World error.
func worldError(err error) *protocol.WorldError {
	failure := &protocol.WorldError{Code: "internal", Message: err.Error()}
	var throttle *worlds.ThrottleError
	var early *worlds.TooEarlyError
	var expired *worlds.RunExpiredError
	var superseded *worlds.InBandSupersededError
	var hookConflict *worlds.HookConflictError
	var lockRefused *worlds.LockRefusedError
	switch {
	case errors.As(err, &throttle):
		failure.Code, failure.Sentinel, failure.RetryAfter = "resource_exhausted", "throttled", millis(throttle.After)
	case errors.As(err, &early):
		failure.Code, failure.Sentinel, failure.RetryAfter = "too_early", "too_early", millis(early.RetryAfter)
		failure.RetryAt = optionalTimestamp(early.RetryAt)
		failure.LockHandoffs = fromLockHandoffs(early.LockHandoffs)
		if tick := early.LockTick; tick != nil {
			failure.LockTick = &protocol.LockTickRef{ID: tick.ID, At: timestamp(tick.At)}
		}
	case errors.As(err, &superseded):
		failure.Code, failure.Sentinel = "conflict", "in_band_superseded"
	case errors.As(err, &expired):
		failure.Code, failure.Sentinel = "conflict", "run_expired"
	case errors.As(err, &hookConflict):
		runID := protocol.RunID(hookConflict.RunID)
		failure.Code, failure.Sentinel, failure.ConflictingRunID = "conflict", "hook_conflict", &runID
	case errors.Is(err, worlds.ErrStartHookRejected):
		failure.Code, failure.Sentinel = "invalid_argument", "START_HOOK_ADMISSION_REJECTED"
	case errors.Is(err, worlds.ErrRunNotFound):
		failure.Code, failure.Sentinel = "not_found", "run_not_found"
	case errors.Is(err, worlds.ErrStepNotFound):
		failure.Code, failure.Sentinel = "not_found", "step_not_found"
	case errors.As(err, &lockRefused):
		// The SDK's refusal code is the sentinel the core branches on.
		failure.Code, failure.Sentinel = "invalid_argument", lockRefused.Code
	case errors.Is(err, worlds.ErrEventInvalid):
		failure.Code, failure.Sentinel = "invalid_argument", "event_invalid"
	case errors.Is(err, worlds.ErrAttributeInvalid):
		// A write past the run's attribute limits, which only the World can
		// check and no replay can fix.
		name := "AttributeValidationError"
		failure.Code, failure.Name = "invalid_argument", &name
	case errors.Is(err, worlds.ErrEntityConflict):
		failure.Code, failure.Sentinel = "conflict", "entity_conflict"
	case errors.Is(err, worlds.ErrStepNotStartable):
		failure.Code, failure.Sentinel = "conflict", "step_not_startable"
	case errors.Is(err, worlds.ErrRunCancelled):
		// A write to a run that ended, as the Workflow SDK's Worlds refuse it.
		failure.Code, failure.Sentinel = "conflict", "entity_conflict"
	case errors.Is(err, errors.ErrUnsupported):
		failure.Code, failure.Sentinel = "unimplemented", "unsupported"
	case errors.Is(err, context.Canceled):
		failure.Code, failure.Sentinel = "cancelled", "cancelled"
	case errors.Is(err, context.DeadlineExceeded):
		failure.Code, failure.Sentinel = "deadline_exceeded", "deadline_exceeded"
	}
	return failure
}

func fromRun(run worlds.Run) protocol.Run {
	return protocol.Run{
		RunID: protocol.RunID(run.RunID), WorkflowName: run.WorkflowName, Status: protocol.Status(run.Status),
		Input: run.Input, Output: run.Output, Error: run.Error, ErrorCode: run.ErrorCode,
		Attributes: run.Attributes, DeploymentID: run.DeploymentID, EncryptionPublicKey: run.EncryptionPublicKey,
		InBandCount: uint64(run.InBandCount), SpecVersion: uint32(run.SpecVersion),
		CreatedAt: timestamp(run.CreatedAt), UpdatedAt: timestamp(run.UpdatedAt),
		StartedAt: optionalTimestamp(run.StartedAt), CompletedAt: optionalTimestamp(run.CompletedAt),
		ExecutionContext: run.ExecutionContext, ExpiredAt: optionalTimestamp(run.ExpiredAt),
	}
}

func fromStep(step worlds.Step) protocol.Step {
	return protocol.Step{
		RunID: protocol.RunID(step.RunID), StepID: protocol.StepID(step.StepID), StepName: step.StepName, Status: protocol.Status(step.Status),
		Input: step.Input, Output: step.Output, Error: step.Error, Attempt: uint32(step.Attempt), SpecVersion: uint32(step.SpecVersion),
		CreatedAt: timestamp(step.CreatedAt), UpdatedAt: timestamp(step.UpdatedAt),
		StartedAt: optionalTimestamp(step.StartedAt), CompletedAt: optionalTimestamp(step.CompletedAt), RetryAfter: optionalTimestamp(step.RetryAfter),
	}
}

func fromEvent(event worlds.Event) (protocol.Event, error) {
	data, err := fromEventData("Event", string(event.EventType), event.Data)
	if err != nil {
		return protocol.Event{}, fmt.Errorf("event %s: %w", event.EventID, err)
	}
	converted := protocol.Event{
		RunID: protocol.RunID(event.RunID), EventID: protocol.EventID(event.EventID), EventType: string(event.EventType),
		Data: data, CorrelationID: event.CorrelationID, CreatedAt: timestamp(event.CreatedAt),
		OccurredAt: optionalTimestamp(event.OccurredAt), SpecVersion: uint32(event.SpecVersion),
	}
	if event.ConsumedThrough != nil {
		through := *event.ConsumedThrough
		converted.ConsumedThrough = &through
	}
	if event.ResumeID != "" {
		converted.ResumeID = &event.ResumeID
	}
	return converted, nil
}

// queue queues input in a queue.publish span. In continuous trace mode the
// message carries the trace context of the delivery that sends it, so the
// run's deliveries chain into one trace, as the Workflow SDK sends them.
func queue(ctx context.Context, world worlds.World, input worlds.QueueInput) (worlds.QueueResult, error) {
	if invoke := input.Message.WorkflowInvoke; invoke != nil && continuousTrace(ctx) {
		invoke.TraceCarrier = nil
	}
	return worlds.QueueMessage(ctx, world, input)
}

// queueBatch queues input with one QueueBatch in a queue.publish span, with
// each message's trace context as queue sets it.
func queueBatch(ctx context.Context, world worlds.World, input worlds.QueueBatchInput) ([]worlds.QueueBatchResult, error) {
	for _, item := range input.Items {
		if invoke := item.Message.WorkflowInvoke; invoke != nil && continuousTrace(ctx) {
			invoke.TraceCarrier = nil
		}
	}
	results, err := worlds.QueueAll(ctx, world, input)
	var batch *worlds.QueueBatchError
	if errors.As(err, &batch) && len(results) == len(input.Items) {
		// Each refused item answers with its own error.
		err = nil
	}
	return results, err
}

func continuousTrace(ctx context.Context) bool {
	return worlds.TraceModeFromEnv() == worlds.TraceContinuous && trace.SpanContextFromContext(ctx).IsValid()
}

// toQueuePayload returns the World's form of a message the core sent, which
// it holds in CBOR as the RPC does, with times in Unix milliseconds.
func toQueuePayload(message protocol.QueuePayload) (worlds.QueuePayload, error) {
	encoded, err := protocol.Marshal(message)
	if err != nil {
		return worlds.QueuePayload{}, err
	}
	var payload worlds.QueuePayload
	if err := payload.UnmarshalCBOR(encoded); err != nil {
		return worlds.QueuePayload{}, err
	}
	return payload, nil
}

func toQueueOptions(opts *protocol.QueueOptions) worlds.QueueOptions {
	if opts == nil {
		return worlds.QueueOptions{}
	}
	options := worlds.QueueOptions{DeploymentID: opts.DeploymentID, IdempotencyKey: opts.IdempotencyKey}
	if opts.DelaySeconds != nil {
		options.Delay = seconds(*opts.DelaySeconds)
	}
	if opts.RetentionSeconds != nil {
		options.Retention = seconds(*opts.RetentionSeconds)
	}
	if opts.SpecVersion != nil {
		options.SpecVersion = int(*opts.SpecVersion)
	}
	return options
}

// seconds returns a duration of s seconds, rounded to the millisecond.
func seconds(s float64) time.Duration {
	return time.Duration(math.Round(s*1000)) * time.Millisecond
}

// fromQueuePayload returns the protocol's form of a delivered message.
func fromQueuePayload(message worlds.QueuePayload) (protocol.QueuePayload, error) {
	switch {
	case message.HealthCheck != nil:
		check := protocol.HealthCheckPayload{HealthCheck: true, CorrelationID: message.HealthCheck.CorrelationID}
		if message.HealthCheck.ProbeRunID != "" {
			probe := string(message.HealthCheck.ProbeRunID)
			check.ProbeRunID = &probe
		}
		return check, nil
	case message.LockTick != nil:
		return protocol.LockTickPayload{LockTick: true, ID: message.LockTick.ID, DeploymentID: message.LockTick.DeploymentID}, nil
	case message.WorkflowInvoke == nil:
		return nil, errors.New("workflow: the queue message has no variant set")
	}
	invoke := message.WorkflowInvoke
	payload := protocol.WorkflowInvokePayload{
		RunID: protocol.RunID(invoke.RunID), RunSpecVersion: uint32(invoke.RunSpecVersion), Recovery: invoke.Recovery,
		TraceCarrier: invoke.TraceCarrier, DeploymentMismatchRetryCount: uint32(invoke.DeploymentMismatchRetryCount),
		CompleteWaits: invoke.CompleteWaits, StepName: invoke.StepName, StepResent: invoke.StepResent,
	}
	if invoke.ReplayDivergence != nil {
		payload.ReplayDivergence = &protocol.ReplayDivergence{EventID: string(invoke.ReplayDivergence.EventID), Count: uint32(invoke.ReplayDivergence.Count)}
	}
	if wait := invoke.WaitContinuation; wait != nil {
		payload.WaitContinuation = &protocol.WaitContinuation{CorrelationID: wait.CorrelationID, Attempt: uint32(wait.Attempt), ResumeAtMs: optionalTimestamp(wait.ResumeAt), HopAtMs: optionalTimestamp(wait.HopAt)}
	}
	if invoke.StepID != "" {
		stepID := protocol.StepID(invoke.StepID)
		payload.StepID = &stepID
	}
	if invoke.StepAttempt != 0 {
		attempt := uint32(invoke.StepAttempt)
		payload.StepAttempt = &attempt
	}
	if invoke.StepCreatedEventID != "" {
		eventID := protocol.EventID(invoke.StepCreatedEventID)
		payload.StepCreatedEventID = &eventID
	}
	if !invoke.StepCreatedAt.IsZero() {
		payload.StepCreatedAt = optionalTimestamp(&invoke.StepCreatedAt)
	}
	if run := invoke.RunInput; run != nil {
		executionContext, err := fromExecutionContext(run.ExecutionContext)
		if err != nil {
			return nil, err
		}
		payload.RunInput = &protocol.RunInput{
			Input: run.Input, WorkflowName: run.WorkflowName, SpecVersion: uint32(cmp.Or(run.SpecVersion, worlds.SpecVersion)),
			AllowReservedAttributes: run.AllowReservedAttributes, Attributes: run.Attributes, DeploymentID: run.DeploymentID,
			EncryptionPublicKey: run.EncryptionPublicKey, Environment: run.Environment, ExecutionContext: executionContext,
		}
		if hook := run.StartHook; hook != nil {
			payload.RunInput.StartHook = fromStartHook(hook)
		}
	}
	if hook := invoke.HookInput; hook != nil {
		payload.HookInput = &protocol.HookResumeInput{ResumeID: hook.ResumeID, HookID: protocol.HookID(hook.HookID), Token: hook.Token, Payload: hook.Payload, PayloadDigest: hook.PayloadDigest}
		if hook.DeploymentID != "" {
			payload.HookInput.DeploymentID = &hook.DeploymentID
		}
	}
	if step := invoke.StepInput; step != nil {
		payload.StepInput = &protocol.StepDispatchInput{Input: step.Input}
	}
	if run := invoke.RunContext; run != nil {
		payload.RunContext = &protocol.RunDispatchContext{DeploymentID: run.DeploymentID, SpecVersion: uint32(run.SpecVersion), RootRunID: string(run.RootRunID)}
		if !run.StartedAt.IsZero() {
			payload.RunContext.StartedAt = optionalTimestamp(&run.StartedAt)
		}
	}
	return payload, nil
}

// fromQueueMeta returns the protocol's form of a delivery's meta.
func fromQueueMeta(meta worlds.QueueMeta) protocol.QueueMeta {
	converted := protocol.QueueMeta{
		QueueName: meta.QueueName, MessageID: meta.MessageID, Attempt: uint32(meta.Attempt),
		DeliveryCount: uint32(meta.DeliveryCount), DeploymentID: meta.DeploymentID,
	}
	if !meta.CreatedAt.IsZero() {
		converted.CreatedAt = optionalTimestamp(&meta.CreatedAt)
	}
	return converted
}

func fromStartHook(hook *worlds.StartHook) *protocol.StartHook {
	converted := &protocol.StartHook{Token: hook.Token, Metadata: hook.Metadata, TokenRetentionUntil: optionalTimestamp(hook.TokenRetentionUntil)}
	if hook.HookID != "" {
		hookID := protocol.HookID(hook.HookID)
		converted.HookID = &hookID
	}
	return converted
}

// fromExecutionContext returns a run's execution context as the protocol
// holds it.
func fromExecutionContext(executionContext map[string]any) (map[string]protocol.Value, error) {
	if executionContext == nil {
		return nil, nil
	}
	encoded, err := protocol.Marshal(executionContext)
	if err != nil {
		return nil, err
	}
	var converted map[string]protocol.Value
	if err := protocol.Unmarshal(encoded, &converted); err != nil {
		return nil, fmt.Errorf("workflow: execution context: %w", err)
	}
	return converted, nil
}

// createRun makes an events.createRun call.
func createRun(ctx context.Context, world worlds.World, input protocol.EventsCreateRunInput) (protocol.EventResult, error) {
	run := worlds.EventsCreateRunInput{
		RunID: worlds.RunID(input.RunID), WorkflowName: input.WorkflowName, Input: input.Input, Attributes: input.Attributes,
		DeploymentID: input.DeploymentID, EncryptionPublicKey: input.EncryptionPublicKey,
		AllowReservedAttributes: input.AllowReservedAttributes, FromRunStarted: input.FromRunStarted,
	}
	if input.ExecutionContext != nil {
		encoded, err := protocol.Marshal(input.ExecutionContext)
		if err != nil {
			return protocol.EventResult{}, err
		}
		if err := protocol.Unmarshal(encoded, &run.ExecutionContext); err != nil {
			return protocol.EventResult{}, err
		}
	}
	if hook := input.StartHook; hook != nil {
		run.StartHook = &worlds.StartHook{Token: hook.Token, Metadata: hook.Metadata, TokenRetentionUntil: optionalTime(hook.TokenRetentionUntil)}
		if hook.HookID != nil {
			run.StartHook.HookID = worlds.HookID(*hook.HookID)
		}
	}
	created, err := world.EventsCreateRun(ctx, run)
	if err != nil {
		return protocol.EventResult{}, err
	}
	return fromEventResult(run.RunID, worlds.EventsCreateEvent{EventType: worlds.EventTypeRunCreated}, created)
}

// lockTick makes a locks.tick call on a World that runs lock ticks.
func lockTick(ctx context.Context, world worlds.World, input protocol.LockTickParams) (protocol.LockTickResult, error) {
	locks, ok := world.(worlds.Locks)
	if !ok {
		return protocol.LockTickResult{}, fmt.Errorf("%w: the World does not run lock ticks", errors.ErrUnsupported)
	}
	tick, err := locks.LocksTick(ctx, worlds.LocksTickInput{ID: input.ID, DeploymentID: input.DeploymentID})
	if err != nil {
		return protocol.LockTickResult{}, err
	}
	result := protocol.LockTickResult{LockHandoffs: fromLockHandoffs(tick.LockHandoffs)}
	if next := tick.Next; next != nil {
		result.Next = &protocol.LockTickRef{ID: next.ID, At: timestamp(next.At)}
	}
	return result, nil
}

func fromLockHandoffs(handoffs []worlds.LockHandoff) []protocol.LockHandoff {
	var converted []protocol.LockHandoff
	for _, handoff := range handoffs {
		item := protocol.LockHandoff{RunID: protocol.RunID(handoff.RunID), CorrelationID: handoff.CorrelationID, FencingToken: handoff.FencingToken}
		if handoff.DeploymentID != "" {
			item.DeploymentID = &handoff.DeploymentID
		}
		if handoff.WorkflowName != "" {
			item.WorkflowName = &handoff.WorkflowName
		}
		converted = append(converted, item)
	}
	return converted
}

// Event data crosses as the World stores it in JSON, with payloads in
// base64 and times in RFC 3339, and as the protocol has it in CBOR, with
// payloads as byte strings and times in Unix milliseconds. The schema's
// field kinds say which fields are which.

// fromEventData returns an event's JSON Data in the protocol's form.
func fromEventData(union, eventType string, data []byte) (any, error) {
	if len(data) == 0 {
		return nil, nil
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	return fromJSON(value, dataKind(union, eventType))
}

func fromJSON(value any, kind string) (any, error) {
	switch value := value.(type) {
	case json.Number:
		if integer, err := value.Int64(); err == nil {
			return integer, nil
		}
		return value.Float64()
	case string:
		switch kind {
		case "bytes":
			return base64.StdEncoding.DecodeString(value)
		case "time":
			parsed, err := time.Parse(time.RFC3339Nano, value)
			if err != nil {
				return nil, err
			}
			return parsed.UnixMilli(), nil
		}
		return value, nil
	case []any:
		item := strings.TrimPrefix(kind, "array:")
		if item == kind {
			item = ""
		}
		for index, element := range value {
			converted, err := fromJSON(element, item)
			if err != nil {
				return nil, err
			}
			value[index] = converted
		}
		return value, nil
	case map[string]any:
		for name, element := range value {
			converted, err := fromJSON(element, memberKind(kind, name))
			if err != nil {
				return nil, fmt.Errorf("%s: %w", name, err)
			}
			value[name] = converted
		}
		return value, nil
	}
	return value, nil
}

// toEventData returns the protocol's event data as the JSON Data a World
// stores.
func toEventData(union, eventType string, data any) ([]byte, error) {
	if data == nil {
		return nil, nil
	}
	return json.Marshal(toJSON(data, dataKind(union, eventType)))
}

func toJSON(value any, kind string) any {
	switch value := value.(type) {
	case uint64:
		if kind == "time" {
			return isoTime(int64(value))
		}
	case int64:
		if kind == "time" {
			return isoTime(value)
		}
	case []any:
		item := strings.TrimPrefix(kind, "array:")
		if item == kind {
			item = ""
		}
		for index, element := range value {
			value[index] = toJSON(element, item)
		}
	case map[string]any:
		for name, element := range value {
			value[name] = toJSON(element, memberKind(kind, name))
		}
	}
	return value
}

// dataKind returns the kind of a union variant's data.
func dataKind(union, variant string) string {
	if name := protocol.ContentTypes[union][variant]; name != "" {
		return "object:" + name
	}
	return ""
}

// memberKind returns the kind of a member of a value of kind.
func memberKind(kind, name string) string {
	if object, ok := strings.CutPrefix(kind, "object:"); ok {
		return protocol.FieldKinds[object][name]
	}
	if value, ok := strings.CutPrefix(kind, "map:"); ok {
		return value
	}
	return ""
}

var mapType = reflect.TypeFor[map[string]any]()

func millis(duration time.Duration) *protocol.Millis {
	value := protocol.Millis(duration.Milliseconds())
	return &value
}

func timestamp(t time.Time) protocol.Timestamp {
	return protocol.Timestamp(t.UnixMilli())
}

func optionalTimestamp(t *time.Time) *protocol.Timestamp {
	if t == nil {
		return nil
	}
	value := timestamp(*t)
	return &value
}

func optionalTime(ms *protocol.Timestamp) *time.Time {
	if ms == nil {
		return nil
	}
	value := time.UnixMilli(int64(*ms)).UTC()
	return &value
}

func optionalInt(value *uint64) *int {
	if value == nil {
		return nil
	}
	converted := int(*value)
	return &converted
}

// isoTime formats Unix milliseconds as JavaScript's Date.toISOString does:
// UTC, always with milliseconds.
func isoTime(ms int64) string {
	return time.UnixMilli(ms).UTC().Format("2006-01-02T15:04:05.000Z")
}
