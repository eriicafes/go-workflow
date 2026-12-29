package runtime

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/eriicafes/go-workflow/worlds"

	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// CallWorld makes one World call and returns its result.
func CallWorld(ctx context.Context, world worlds.World, request protocol.WorldCall) protocol.ResultWorldResultOrWorldError {
	result, _ := callWorld(ctx, world, request)
	return result
}

// callWorld makes request on world, and returns its result with the error
// the World returned when the call failed.
func callWorld(ctx context.Context, world worlds.World, request protocol.WorldCall) (protocol.ResultWorldResultOrWorldError, error) {
	result, err := dispatch(ctx, world, request)
	if err != nil {
		failure := worldError(err)
		switch failure.Code {
		case "internal", "invalid_argument", "conflict":
			if failure.Name != nil || request.EventsCreate == nil {
				break
			}
			// The SDK's Worlds refuse a write they have no class for, such
			// as one of a step that does not exist or an invalid event,
			// with a WorkflowWorldError.
			name := "WorkflowWorldError"
			failure.Name = &name
		}
		return protocol.ResultWorldResultOrWorldError{Err: failure}, err
	}
	return protocol.ResultWorldResultOrWorldError{Ok: &result}, nil
}

func dispatch(ctx context.Context, world worlds.World, request protocol.WorldCall) (protocol.WorldResult, error) {
	switch {
	case request.RunsGet != nil:
		run, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: worlds.RunID(request.RunsGet.Input.RunID), ResolveData: worlds.ResolveData(request.RunsGet.Input.ResolveData)})
		if err != nil {
			return protocol.WorldResult{}, err
		}
		traceRun(ctx, run)
		converted := FromRun(run)
		return protocol.WorldResult{Run: &converted}, nil
	case request.EventsList != nil:
		input := request.EventsList.Input
		list := worlds.EventsListParams{RunID: worlds.RunID(input.RunID), ResolveData: worlds.EventsResolveData(input.ResolveData)}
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
			converted, err := FromEvent(event)
			if err != nil {
				return protocol.WorldResult{}, err
			}
			result.Data = append(result.Data, converted)
		}
		if page.Cursor != "" {
			result.Cursor = &page.Cursor
		}
		result.MaxEvents = fromMaxEvents(page.MaxEvents)
		result.Snapshot = &protocol.EventLogSnapshot{Seq: uint64(page.Snapshot.Seq), SeqInBand: uint64(page.Snapshot.SeqInBand)}
		return protocol.WorldResult{Events: &result}, nil
	case request.EventsGet != nil:
		input := request.EventsGet.Input
		event, err := world.EventsGet(ctx, worlds.EventsGetParams{RunID: worlds.RunID(input.RunID), EventID: worlds.EventID(input.EventID), ResolveData: worlds.EventsResolveDataAll})
		if err != nil {
			return protocol.WorldResult{}, err
		}
		converted, err := FromEvent(event)
		if err != nil {
			return protocol.WorldResult{}, err
		}
		return protocol.WorldResult{Event: &protocol.EventResult{Event: &converted}}, nil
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
	case request.QueueQueue != nil:
		input := request.QueueQueue.Input
		message, err := toQueuePayload(input.Message)
		if err != nil {
			return protocol.WorldResult{}, err
		}
		queued, err := queue(ctx, world, worlds.QueueParams{QueueName: input.QueueName, Message: message, Opts: toQueueOptions(input.Opts)})
		if err != nil {
			return protocol.WorldResult{}, err
		}
		return protocol.WorldResult{Queued: &protocol.QueueResult{MessageID: queued.MessageID}}, nil
	case request.QueueQueueBatch != nil:
		input := request.QueueQueueBatch.Input
		batch := worlds.QueueBatchParams{QueueName: input.QueueName, Items: make([]worlds.QueueBatchItem, len(input.Items))}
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
		if err := world.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiParams{RunID: worlds.RunID(input.RunID), Name: input.Name, Chunks: chunks}); err != nil {
			return protocol.WorldResult{}, err
		}
		return protocol.WorldResult{Done: true}, nil
	case request.StreamsClose != nil:
		input := request.StreamsClose.Input
		if err := world.StreamsClose(ctx, worlds.StreamsCloseParams{RunID: worlds.RunID(input.RunID), Name: input.Name}); err != nil {
			return protocol.WorldResult{}, err
		}
		return protocol.WorldResult{Done: true}, nil
	case request.HooksGetByToken != nil:
		input := request.HooksGetByToken.Input
		hook, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenParams{Token: input.Token, ResolveData: worlds.ResolveData(input.ResolveData)})
		if err != nil {
			return protocol.WorldResult{}, err
		}
		converted := FromHook(hook)
		return protocol.WorldResult{Hook: &converted}, nil
	case request.RunsGetEncryptionKey != nil:
		input := request.RunsGetEncryptionKey.Input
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
	if event.EventType == worlds.EventTypeRunCreated {
		return createRunEvent(ctx, world, worlds.RunID(input.RunID), event)
	}
	runID := worlds.RunID(input.RunID)
	params := worlds.EventsCreateParams{RunID: runID, Event: event, ResolveData: worlds.EventsResolveDataAll}
	if given := input.Options; given != nil {
		params.EventCount = optionalInt(given.EventCount)
		params.InBand = given.InBand
		if given.ExpectedSeqInBand != nil {
			params.ExpectedSeqInBand = int(*given.ExpectedSeqInBand)
		}
		params.AfterStepBody = given.AfterStepBody
		params.SkipPreload = given.SkipPreload
		if given.ResumeID != nil {
			params.ResumeID = *given.ResumeID
		}
		if given.ResumePayloadDigest != nil {
			params.ResumePayloadDigest = *given.ResumePayloadDigest
		}
		if given.StepCreatedAt != nil {
			params.StepCreatedAt = time.UnixMilli(int64(*given.StepCreatedAt)).UTC()
		}
		if given.ReplayDivergenceCount != nil {
			params.ReplayDivergenceCount = int(*given.ReplayDivergenceCount)
			for _, id := range given.ReplayDivergenceEventIDs {
				params.ReplayDivergenceEventIDs = append(params.ReplayDivergenceEventIDs, worlds.EventID(id))
			}
		}
	}
	created, err := world.EventsCreate(ctx, params)
	if err != nil {
		return protocol.EventResult{}, err
	}
	if event.EventType == worlds.EventTypeRunStarted && created.Run != nil {
		// The core takes the run a run_started answers with in place of
		// reading it, so the delivery's span records it here.
		traceRun(ctx, *created.Run)
	}
	return fromEventResult(runID, event, created)
}

// createRunEvent creates run runID from a run_created event.
func createRunEvent(ctx context.Context, world worlds.World, runID worlds.RunID, event worlds.EventsCreateRequest) (protocol.EventResult, error) {
	run, err := worlds.NewEventRunCreatedRequest(runID, event)
	if err != nil {
		return protocol.EventResult{}, err
	}
	created, err := world.EventsCreateRun(ctx, run)
	if err != nil {
		return protocol.EventResult{}, err
	}
	if created.Event == nil && len(created.Data) == 0 {
		// The World answered with the event's ID, and records the run's
		// creation as RunCreatedData.
		if created.Data, err = worlds.RunCreatedData(run); err != nil {
			return protocol.EventResult{}, err
		}
	}
	event.SpecVersion = worlds.EventSpecVersion(event.SpecVersion)
	return fromEventResult(runID, event, created)
}

// ReadEventEntity sets the entity an event changed on result when the World
// answered without it, reading it as a caller of such a World does: the run
// of a run event or a hook_conflict, the step of a step event, and the hook
// of a hook_received. An answer without an event, as a run_started of a
// started run's, has none.
func ReadEventEntity(ctx context.Context, world worlds.World, result *protocol.EventResult) error {
	event := result.Event
	if event == nil {
		return nil
	}
	switch worlds.EventType(event.EventType) {
	case worlds.EventTypeRunCreated, worlds.EventTypeRunStarted, worlds.EventTypeRunCompleted, worlds.EventTypeRunFailed, worlds.EventTypeRunCancelled, worlds.EventTypeAttrSet, worlds.EventTypeHookConflict:
		if result.Run != nil {
			return nil
		}
		run, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: worlds.RunID(event.RunID), ResolveData: worlds.ResolveDataAll})
		if err != nil {
			return err
		}
		converted := FromRun(run)
		result.Run = &converted
	case worlds.EventTypeStepCreated, worlds.EventTypeStepStarted, worlds.EventTypeStepCompleted, worlds.EventTypeStepFailed, worlds.EventTypeStepRetrying:
		if result.Step != nil {
			return nil
		}
		step, err := world.StepsGet(ctx, worlds.StepsGetParams{RunID: worlds.RunID(event.RunID), StepID: worlds.StepID(event.CorrelationID), ResolveData: worlds.ResolveDataAll})
		if err != nil {
			return err
		}
		converted := FromStep(step)
		result.Step = &converted
	case worlds.EventTypeHookReceived:
		if result.Hook != nil {
			return nil
		}
		hook, err := world.HooksGet(ctx, worlds.HooksGetParams{HookID: worlds.HookID(event.CorrelationID), ResolveData: worlds.ResolveDataAll})
		if err != nil {
			return err
		}
		converted := FromHook(hook)
		result.Hook = &converted
	}
	return nil
}

// createEventBatch makes an events.createBatch call: each event's result or
// refusal, in order.
func createEventBatch(ctx context.Context, world worlds.World, input protocol.EventsCreateBatchInput) (protocol.EventBatchResult, error) {
	runID := worlds.RunID(input.RunID)
	batch := worlds.EventsCreateBatchParams{RunID: runID, EventCount: optionalInt(input.EventCount)}
	batch.InBand = input.InBand
	if input.ExpectedSeqInBand != nil {
		batch.ExpectedSeqInBand = int(*input.ExpectedSeqInBand)
	}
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
	result := protocol.EventBatchResult{Results: make([]protocol.ResultEventResultOrWorldError, len(created.Results)), HasMore: created.HasMore, Allocated: new(uint64(created.Allocated))}
	for i, item := range created.Results {
		if item.Err != nil {
			result.Results[i].Err = worldError(item.Err)
			continue
		}
		var event worlds.EventsCreateRequest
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
		converted, err := FromEvent(event)
		if err != nil {
			return protocol.EventBatchResult{}, err
		}
		result.Events = append(result.Events, converted)
	}
	return result, nil
}

// toNewEvent returns the World's form of an event to append.
func toNewEvent(given protocol.NewEvent) (worlds.EventsCreateRequest, error) {
	event := worlds.EventsCreateRequest{
		EventType:     worlds.EventType(given.EventType),
		CorrelationID: given.CorrelationID,
		Data:          worldEventData(given.Data),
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
func fromEventResult(runID worlds.RunID, event worlds.EventsCreateRequest, created worlds.EventResult) (protocol.EventResult, error) {
	written := worlds.Event{RunID: runID, EventID: created.EventID, EventType: created.EventType, CorrelationID: event.CorrelationID, Data: created.Data, CreatedAt: created.CreatedAt, SpecVersion: event.SpecVersion}
	if created.Event != nil {
		written = *created.Event
	}
	// The SDK reports a step created by the step_started that starts it,
	// which a World does only for an inline step's creating step_started
	// or refuses.
	stepCreated := event.EventType == worlds.EventTypeStepStarted && worlds.StartCreatesStep(event.Data)
	result := protocol.EventResult{HasMore: created.HasMore, StepCreated: stepCreated, Allocated: new(uint64(created.Allocated)), LockHandoffs: fromLockHandoffs(created.LockHandoffs), MaxEvents: fromMaxEvents(created.MaxEvents)}
	if tick := created.LockTick; tick != nil {
		result.LockTick = &protocol.LockTickRef{ID: tick.ID, At: timestamp(tick.At)}
	}
	// A run_started of a run that started appends no event, and the result
	// holds the run alone, as the SDK's Worlds answer it.
	if written.EventID != "" {
		appended, err := FromEvent(written)
		if err != nil {
			return protocol.EventResult{}, err
		}
		result.Event = &appended
	}
	for _, event := range created.Events {
		converted, err := FromEvent(event)
		if err != nil {
			return protocol.EventResult{}, err
		}
		result.Events = append(result.Events, converted)
	}
	if created.Run != nil {
		run := FromRun(*created.Run)
		result.Run = &run
	}
	if created.Step != nil {
		step := FromStep(*created.Step)
		result.Step = &step
	}
	if created.Hook != nil {
		hook := FromHook(*created.Hook)
		result.Hook = &hook
	}
	if created.Wait != nil {
		wait := FromWait(*created.Wait)
		result.Wait = &wait
	}
	return result, nil
}

// worldError returns the protocol's form of a World error.
func worldError(err error) *protocol.WorldError {
	var refusal *rulesError
	if errors.As(err, &refusal) {
		// The World rules' own refusal.
		failure := refusal.failure
		return &failure
	}
	failure := &protocol.WorldError{Code: "internal", Message: err.Error()}
	var throttle *worlds.ThrottleError
	var early *worlds.TooEarlyError
	var expired *worlds.RunExpiredError
	var superseded *worlds.InBandSupersededError
	var hookConflict *worlds.HookConflictError
	var hookForceClaimed *worlds.HookForceClaimedError
	var lockRefused *worlds.LockRefusedError
	var hookNotFound *worlds.HookNotFoundError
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
	case errors.Is(err, worlds.ErrEntityConflict), errors.Is(err, worlds.ErrRunAlreadyExists):
		// A refusal on a finished run that also says why as a
		// *RunExpiredError is a conflict, as the SDK's Worlds refuse it.
		failure.Code, failure.Sentinel = "conflict", "entity_conflict"
	case errors.As(err, &expired):
		failure.Code, failure.Sentinel = "conflict", "run_expired"
	case errors.As(err, &hookConflict):
		runID := protocol.RunID(hookConflict.RunID)
		failure.Code, failure.Sentinel, failure.ConflictingRunID = "conflict", "hook_conflict", &runID
		failure.Token = &hookConflict.Token
	case errors.As(err, &hookForceClaimed):
		runID, hookID := protocol.RunID(hookForceClaimed.RunID), protocol.HookID(hookForceClaimed.HookID)
		failure.Code, failure.Sentinel, failure.ConflictingRunID = "conflict", "hook_force_claimed", &runID
		failure.Token, failure.ClaimedByHookID = &hookForceClaimed.Token, &hookID
	case errors.Is(err, worlds.ErrStartHookRejected):
		failure.Code, failure.Sentinel = "invalid_argument", "START_HOOK_ADMISSION_REJECTED"
	case errors.Is(err, worlds.ErrRunNotFound):
		failure.Code, failure.Sentinel = "not_found", "run_not_found"
	case errors.As(err, &hookNotFound):
		failure.Code, failure.Sentinel = "not_found", "hook_not_found"
	case errors.As(err, &lockRefused):
		// The SDK's refusal code is the sentinel the core branches on.
		failure.Code, failure.Sentinel = "invalid_argument", lockRefused.Code
	case errors.Is(err, worlds.ErrEventInvalid):
		failure.Code = "invalid_argument"
	case errors.Is(err, worlds.ErrQueueDelayUnsupported):
		// A message due beyond the World's queue, which the core fails the
		// run for, since no retry brings it closer.
		failure.Code, failure.Sentinel = "invalid_argument", "queue_delay_unsupported"
	case errors.Is(err, worlds.ErrWorldContract):
		failure.Code, failure.Sentinel, failure.Name = "invalid_argument", "world_contract", new("WorkflowWorldError")
	case errors.Is(err, worlds.ErrAttributeInvalid):
		// A write past the run's attribute limits, which only the World can
		// check and no replay can fix.
		name := "AttributeValidationError"
		failure.Code, failure.Name = "invalid_argument", &name
	case errors.Is(err, worlds.ErrStepNotStartable):
		failure.Code, failure.Sentinel = "conflict", "step_not_startable"
	case errors.Is(err, worlds.ErrWaitCompletionOutOfBand):
		failure.Code, failure.Sentinel = "conflict", "wait-completion-in-band-only"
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
	var status interface{ HTTPStatus() int }
	if errors.As(err, &status) {
		answered := uint32(status.HTTPStatus())
		failure.Status = &answered
		if failure.Sentinel == "" && failure.Code == "internal" {
			failure.Code = codeOfStatus(answered)
		}
	}
	var code interface{ ErrorCode() string }
	if failure.Sentinel == "" && errors.As(err, &code) {
		// The backend's code, which the core knows by the SDK's name.
		failure.Sentinel = code.ErrorCode()
	}
	if failure.Name == nil {
		if name := sdkErrorNames[failure.Sentinel]; name != "" {
			failure.Name = &name
		}
	}
	if failure.Name == nil && failure.Sentinel != "throttled" && worlds.IsRetryableWorldError(err) {
		// A failure that says nothing of the call, after which the core sends
		// a write again.
		failure.Name = new("WorkflowWorldError")
	}
	return failure
}

// codeOfStatus returns the class of an error the World answered with an HTTP
// status, as the SDK classifies it.
func codeOfStatus(status uint32) protocol.WorldErrorCode {
	switch status {
	case http.StatusBadRequest, http.StatusUnprocessableEntity:
		return "invalid_argument"
	case http.StatusNotFound:
		return "not_found"
	case http.StatusConflict, http.StatusGone, http.StatusPreconditionFailed:
		return "conflict"
	case http.StatusTooEarly:
		return "too_early"
	case http.StatusTooManyRequests:
		return "resource_exhausted"
	default:
		return "internal"
	}
}

// sdkErrorNames names the SDK's class of the World errors it has one for,
// by sentinel.
var sdkErrorNames = map[string]string{
	"entity_conflict":     "EntityConflictError",
	"run_already_started": "EntityConflictError",
	"run_expired":         "RunExpiredError",
	"too_early":           "TooEarlyError",
	"hook_conflict":       "HookConflictError",
	"hook_force_claimed":  "HookForceClaimedError",
	"hook_not_found":      "HookNotFoundError",
	"run_not_found":       "WorkflowRunNotFoundError",
	"in_band_superseded":  "InBandSupersededError",
}

// FromRun returns the protocol's form of a run.
func FromRun(run worlds.Run) protocol.Run {
	converted := protocol.Run{
		RunID: protocol.RunID(run.RunID), WorkflowName: run.WorkflowName, Status: protocol.Status(run.Status),
		Input: run.Input, Output: run.Output, Error: run.Error, ErrorCode: run.ErrorCode,
		Attributes: run.Attributes, DeploymentID: run.DeploymentID, EncryptionPublicKey: run.EncryptionPublicKey,
		SpecVersion: uint32(run.SpecVersion),
		CreatedAt:   timestamp(run.CreatedAt), UpdatedAt: timestamp(run.UpdatedAt),
		StartedAt: optionalTimestamp(run.StartedAt), CompletedAt: optionalTimestamp(run.CompletedAt),
		ExecutionContext: run.ExecutionContext, ExpiredAt: optionalTimestamp(run.ExpiredAt),
	}
	if run.StartHook != nil {
		converted.StartHook = fromStartHook(run.StartHook)
	}
	return converted
}

// FromStep returns the protocol's form of a step.
func FromStep(step worlds.Step) protocol.Step {
	return protocol.Step{
		RunID: protocol.RunID(step.RunID), StepID: protocol.StepID(step.StepID), StepName: step.StepName, Status: protocol.Status(step.Status),
		Input: step.Input, Output: step.Output, Error: step.Error, Attempt: uint32(step.Attempt), SpecVersion: uint32(step.SpecVersion),
		CreatedAt: timestamp(step.CreatedAt), UpdatedAt: timestamp(step.UpdatedAt),
		StartedAt: optionalTimestamp(step.StartedAt), CompletedAt: optionalTimestamp(step.CompletedAt), RetryAfter: optionalTimestamp(step.RetryAfter),
	}
}

// FromHook returns the protocol's form of a hook. A hook stored without a
// resume context, which always names its workflow, has none, and the core
// reads its run instead.
func FromHook(hook worlds.Hook) protocol.Hook {
	converted := protocol.Hook{
		RunID: protocol.RunID(hook.RunID), HookID: protocol.HookID(hook.HookID), Token: hook.Token,
		IsWebhook: hook.IsWebhook, IsSystem: hook.IsSystem, Metadata: hook.Metadata, SpecVersion: uint32(hook.SpecVersion),
		CreatedAt: timestamp(hook.CreatedAt), TokenRetentionUntil: optionalTimestamp(hook.TokenRetentionUntil),
	}
	if resume := hook.ResumeContext; resume.WorkflowName != "" {
		converted.ResumeContext = &protocol.HookResumeContext{
			WorkflowName: resume.WorkflowName, RunSpecVersion: uint32(resume.RunSpecVersion),
			DeploymentID: resume.DeploymentID, EncryptionPublicKey: resume.EncryptionPublicKey,
			WorkflowCoreVersion: resume.WorkflowCoreVersion, NodeVersion: resume.NodeVersion,
			TraceCarrier: resume.TraceCarrier,
		}
	}
	if claim := hook.ClaimedFrom; claim != nil {
		converted.ClaimedFrom = &protocol.HookForceClaim{RunID: protocol.RunID(claim.RunID), HookID: protocol.HookID(claim.HookID), DeploymentID: claim.DeploymentID, WorkflowName: claim.WorkflowName}
		if claim.RunSpecVersion != 0 {
			version := uint32(claim.RunSpecVersion)
			converted.ClaimedFrom.RunSpecVersion = &version
		}
	}
	return converted
}

// FromWait returns the protocol's form of a wait.
func FromWait(wait worlds.Wait) protocol.Wait {
	return protocol.Wait{
		WaitID: wait.WaitID, RunID: protocol.RunID(wait.RunID), Status: protocol.WaitStatus(wait.Status),
		CreatedAt: timestamp(wait.CreatedAt), UpdatedAt: timestamp(wait.UpdatedAt), SpecVersion: uint32(wait.SpecVersion),
		CompletedAt: optionalTimestamp(wait.CompletedAt), ResumeAt: optionalTimestamp(wait.ResumeAt),
	}
}

// FromEvent returns the protocol's form of an event.
func FromEvent(event worlds.Event) (protocol.Event, error) {
	converted := protocol.Event{
		RunID: protocol.RunID(event.RunID), EventID: protocol.EventID(event.EventID), EventType: string(event.EventType),
		Data: coreEventData(event.EventType, event.Data), CorrelationID: event.CorrelationID, CreatedAt: timestamp(event.CreatedAt),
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
func queue(ctx context.Context, world worlds.World, input worlds.QueueParams) (worlds.QueueResult, error) {
	if invoke := input.Message.WorkflowInvoke; invoke != nil && continuousTrace(ctx) {
		invoke.TraceCarrier = nil
	}
	return worlds.QueueMessage(ctx, world, input)
}

// queueBatch queues input with one QueueBatch in a queue.publish span, with
// each message's trace context as queue sets it.
func queueBatch(ctx context.Context, world worlds.World, input worlds.QueueBatchParams) ([]worlds.QueueBatchResult, error) {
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
	return TraceModeFromEnv() == TraceContinuous && trace.SpanContextFromContext(ctx).IsValid()
}

// QueueParams returns the World's form of input, a message the core made
// outside a delivery, such as a health check's probe.
func QueueParams(input protocol.QueueInput) (worlds.QueueParams, error) {
	message, err := toQueuePayload(input.Message)
	if err != nil {
		return worlds.QueueParams{}, err
	}
	return worlds.QueueParams{QueueName: input.QueueName, Message: message, Opts: toQueueOptions(input.Opts)}, nil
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
		return nil, fmt.Errorf("%w: queue message has no variant", worlds.ErrInternal)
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
	if meta.RequestID != "" {
		converted.RequestID = &meta.RequestID
	}
	if !meta.CreatedAt.IsZero() {
		converted.CreatedAt = optionalTimestamp(&meta.CreatedAt)
	}
	if !meta.InvocationStartedAt.IsZero() {
		converted.InvocationStartedAt = optionalTimestamp(&meta.InvocationStartedAt)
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

// lockTick makes a locks.tick call on a World that runs lock ticks.
func lockTick(ctx context.Context, world worlds.World, input protocol.LockTickParams) (protocol.LockTickResult, error) {
	locks, ok := world.(worlds.Locks)
	if !ok {
		return protocol.LockTickResult{}, fmt.Errorf("%w: the World does not run lock ticks", errors.ErrUnsupported)
	}
	tick, err := locks.LocksTick(ctx, worlds.LocksTickParams{ID: input.ID, DeploymentID: input.DeploymentID})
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

// fromMaxEvents returns a World's event ceiling as the core takes it: nil
// when the World sets none, and at most the largest count it can hold.
func fromMaxEvents(maxEvents *int) *uint32 {
	if maxEvents == nil || *maxEvents <= 0 {
		return nil
	}
	limit := uint32(min(*maxEvents, math.MaxUint32))
	return &limit
}

// methods returns the dotted names of the Workflow SDK World methods world
// has, by its features, from which the native core takes the members it
// uses.
func methods(world worlds.World) []string {
	declared := world.Features()
	var methods []string
	for _, method := range featureMethods {
		if method.has(declared) {
			methods = append(methods, method.name)
		}
	}
	return methods
}

// featureMethods names the Workflow SDK World method each feature stands
// for.
var featureMethods = []struct {
	name string
	has  func(worlds.Features) bool
}{
	{"analytics.*", func(f worlds.Features) bool { return f.Analytics }},
	{"runs.experimentalSetAttributes", func(f worlds.Features) bool { return f.SetAttributes }},
	{"runs.deleteDataMany", func(f worlds.Features) bool { return f.DeleteData }},
	{"regionForRunId", func(f worlds.Features) bool { return f.RegionalRunIDs }},
	{"events.createBatch", func(f worlds.Features) bool { return f.CreateBatch }},
	{"runs.getMany", func(f worlds.Features) bool { return f.GetMany }},
	{"runs.cancelMany", func(f worlds.Features) bool { return f.CancelMany }},
	{"events.subscribe", func(f worlds.Features) bool { return f.EventsFeed }},
}
