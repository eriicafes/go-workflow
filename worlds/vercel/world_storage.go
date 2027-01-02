package vercelworld

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	"github.com/fxamacker/cbor/v2"
	"github.com/klauspost/compress/zstd"
)

// tagUint8Array is the RFC 8746 CBOR tag of a typed array of uint8, under
// which the backend's encoder writes a Uint8Array payload.
const tagUint8Array = 64

// runWaitHeadroom is kept between the wait the backend is asked to hold a
// status request for and the request's own deadline, so the hold ends as an
// answer rather than as a timeout.
var runWaitHeadroom = 10 * time.Second

// runReadConcurrency is how many runs RunsGetMany reads at once.
const runReadConcurrency = 20

// maxPartialReads is how often a read of a whole log continues an answer
// that was cut off before its end frame.
const maxPartialReads = 2

// skipStepInputsReprobe is how long a backend's refusal to leave step inputs
// out of a log is remembered.
const skipStepInputsReprobe = 10 * time.Minute

// skipStepInputs asks the backend for a log without the inputs of its
// step_created and step_started events.
const skipStepInputs = "skip-step-inputs"

func (w *World) RunsGet(ctx context.Context, input worlds.RunsGetInput) (worlds.Run, error) {
	return w.getRun(ctx, input.RunID, input.ResolveData, "", 0)
}

// RunsGetMany reads each distinct run once, a few at a time, as the backend
// has no batch read.
func (w *World) RunsGetMany(ctx context.Context, input worlds.RunsGetManyInput) ([]*worlds.Run, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	found := make(map[worlds.RunID]*worlds.Run, len(input.RunIDs))
	for _, id := range input.RunIDs {
		found[id] = nil
	}
	ids := slices.Collect(maps.Keys(found))
	var mu sync.Mutex
	var group sync.WaitGroup
	limit := make(chan struct{}, runReadConcurrency)
	for _, id := range ids {
		limit <- struct{}{}
		group.Go(func() {
			defer func() { <-limit }()
			run, err := w.getRun(ctx, id, input.ResolveData, "", 0)
			if errors.Is(err, worlds.ErrRunNotFound) {
				return
			}
			if err != nil {
				cancel(err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			found[id] = &run
		})
	}
	group.Wait()
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	runs := make([]*worlds.Run, len(input.RunIDs))
	for index, id := range input.RunIDs {
		// A run asked for twice gets its own copy each time.
		if run := found[id]; run != nil {
			runs[index] = new(*run)
		}
	}
	return runs, nil
}

func (w *World) RunsList(ctx context.Context, input worlds.RunsListInput) (worlds.PaginatedResponse[worlds.Run], error) {
	// An empty status filter matches no runs. A nil one matches every
	// status.
	if input.Status != nil && len(input.Status) == 0 {
		return worlds.PaginatedResponse[worlds.Run]{Data: []worlds.Run{}}, nil
	}
	if len(input.Status) > 1 {
		// The backend filters by one status, so more are refused.
		return worlds.PaginatedResponse[worlds.Run]{}, fmt.Errorf("%w: more than one status", worlds.ErrInvalidArgument)
	}
	var status worlds.Status
	if len(input.Status) == 1 {
		status = input.Status[0]
	}
	page, err := w.runsPage(ctx, input, status, input.Pagination)
	if err != nil {
		return worlds.PaginatedResponse[worlds.Run]{}, err
	}
	result := worlds.PaginatedResponse[worlds.Run]{Cursor: page.cursor(), HasMore: page.HasMore}
	for _, values := range page.Data {
		run, err := toRun(values, input.ResolveData)
		if err != nil {
			return worlds.PaginatedResponse[worlds.Run]{}, err
		}
		result.Data = append(result.Data, run)
	}
	return result, nil
}

func (w *World) RunsWaitForTerminalStatus(ctx context.Context, input worlds.RunsWaitForTerminalStatusInput) (worlds.Run, error) {
	deadline := time.Now().Add(input.Timeout)
	delay := 50 * time.Millisecond
	// The backend holds a status request until the run finishes or the wait
	// it was asked for passes. With a request deadline too short to hold one,
	// plain reads are polled instead.
	slice := requestTimeout() - runWaitHeadroom
	longPoll := slice > 0
	for {
		remaining := time.Until(deadline)
		var run worlds.Run
		var err error
		if longPoll && remaining > 0 {
			run, err = w.getRun(ctx, input.RunID, input.ResolveData, "/status", min(remaining, slice))
			if err != nil && ctx.Err() == nil && longPollUnusable(err) {
				// Poll plain reads instead, which also tell a missing run
				// apart.
				longPoll = false
				run, err = w.getRun(ctx, input.RunID, input.ResolveData, "", 0)
			}
		} else {
			run, err = w.getRun(ctx, input.RunID, input.ResolveData, "", 0)
		}
		if err != nil || run.Status.Terminal() || time.Until(deadline) <= 0 {
			return run, err
		}
		if longPoll {
			continue
		}
		timer := time.NewTimer(min(delay, time.Until(deadline)))
		select {
		case <-ctx.Done():
			timer.Stop()
			return worlds.Run{}, ctx.Err()
		case <-timer.C:
		}
		delay = min(2*delay, time.Second)
	}
}

// RunsSetAttributes changes the run's attributes through the backend's
// attributes route, as the Workflow SDK's Vercel World does.
func (w *World) RunsSetAttributes(ctx context.Context, input worlds.RunsSetAttributesInput) (worlds.RunsSetAttributesResult, error) {
	body := map[string]any{"changes": wireChanges(input.Changes)}
	if input.AllowReservedAttributes {
		body["allowReservedAttributes"] = true
	}
	var response struct {
		Attributes map[string]string `cbor:"attributes"`
	}
	if err := w.api.do(ctx, http.MethodPost, "/v2/runs/"+pathEscape(string(input.RunID))+"/attributes", nil, body, &response); err != nil {
		if statusOf(err) == http.StatusBadRequest {
			return worlds.RunsSetAttributesResult{}, fmt.Errorf("%w: %v", worlds.ErrAttributeInvalid, err)
		}
		return worlds.RunsSetAttributesResult{}, notFound(err, worlds.ErrRunNotFound)
	}
	return worlds.RunsSetAttributesResult{Attributes: response.Attributes}, nil
}

// wireChanges returns changes as the backend takes them, with a null value
// for a removal.
func wireChanges(changes []worlds.AttributeChange) []map[string]any {
	wire := make([]map[string]any, len(changes))
	for index, change := range changes {
		var value any
		if change.Value != nil {
			value = *change.Value
		}
		wire[index] = map[string]any{"key": change.Key, "value": value}
	}
	return wire
}

// errNoInBandPosition refuses an in-band write that no position fences.
var errNoInBandPosition = fmt.Errorf("%w: an in-band write must carry ExpectedSeqInBand", worlds.ErrEventInvalid)

// RunsDeleteDataMany deletes the data of finished runs through the backend,
// which keeps their metadata.
func (w *World) RunsDeleteDataMany(ctx context.Context, input worlds.RunsDeleteDataManyInput) (worlds.RunsDeleteDataManyResult, error) {
	if err := worlds.CheckDeleteDataInput(input); err != nil {
		return worlds.RunsDeleteDataManyResult{}, err
	}
	ids := make([]string, len(input.RunIDs))
	for index, id := range input.RunIDs {
		ids[index] = string(id)
	}
	var response purgeResult
	if err := w.api.do(ctx, http.MethodPost, "/v4/runs/purge", nil, map[string]any{"runIds": ids}, &response); err != nil {
		return worlds.RunsDeleteDataManyResult{}, err
	}
	byID := make(map[string]worlds.RunsDeleteDataResult, len(response.Results))
	for _, wire := range response.Results {
		outcome := worlds.DeleteDataOutcome(wire.Outcome)
		switch wire.Outcome {
		case "purged":
			outcome = worlds.DeleteDataDeleted
		case "already_purged":
			outcome = worlds.DeleteDataAlreadyDeleted
		}
		byID[wire.RunID] = worlds.RunsDeleteDataResult{RunID: worlds.RunID(wire.RunID), Outcome: outcome, Reason: wire.Reason, Status: worlds.Status(wire.Status), Code: wire.Code, Retryable: wire.Retryable}
	}
	// Exactly one result per requested run, reordered to the request.
	results := make([]worlds.RunsDeleteDataResult, len(input.RunIDs))
	for index, id := range input.RunIDs {
		result, ok := byID[string(id)]
		if !ok || len(byID) != len(input.RunIDs) {
			return worlds.RunsDeleteDataManyResult{}, fmt.Errorf("workflow/vercel: delete data returned %d results for %d runs", len(response.Results), len(input.RunIDs))
		}
		results[index] = result
	}
	return worlds.NewDeleteDataResult(results), nil
}

// RunsCancelMany cancels runs through the backend in one request.
func (w *World) RunsCancelMany(ctx context.Context, input worlds.RunsCancelManyInput) (worlds.RunsCancelManyResult, error) {
	if err := worlds.CheckCancelInput(input); err != nil {
		return worlds.RunsCancelManyResult{}, err
	}
	ids := make([]string, len(input.RunIDs))
	for index, id := range input.RunIDs {
		ids[index] = string(id)
	}
	body := map[string]any{"runIds": ids}
	if input.CancelReason != "" {
		body["cancelReason"] = input.CancelReason
	}
	var response struct {
		Results []struct {
			RunID     string `cbor:"runId" json:"runId"`
			Outcome   string `cbor:"outcome" json:"outcome"`
			Status    string `cbor:"status,omitempty" json:"status,omitempty"`
			Code      string `cbor:"code,omitempty" json:"code,omitempty"`
			Retryable bool   `cbor:"retryable,omitempty" json:"retryable,omitempty"`
		} `cbor:"results" json:"results"`
	}
	if err := w.api.do(ctx, http.MethodPost, "/v4/runs/cancel", nil, body, &response); err != nil {
		return worlds.RunsCancelManyResult{}, err
	}
	byID := make(map[string]worlds.RunsCancelResult, len(response.Results))
	for _, wire := range response.Results {
		byID[wire.RunID] = worlds.RunsCancelResult{RunID: worlds.RunID(wire.RunID), Outcome: worlds.CancelOutcome(wire.Outcome), Status: worlds.Status(wire.Status), Code: wire.Code, Retryable: wire.Retryable}
	}
	// Exactly one result per requested run, reordered to the request.
	results := make([]worlds.RunsCancelResult, len(input.RunIDs))
	for index, id := range input.RunIDs {
		result, ok := byID[string(id)]
		if !ok || len(byID) != len(response.Results) || len(response.Results) != len(input.RunIDs) {
			return worlds.RunsCancelManyResult{}, fmt.Errorf("workflow/vercel: cancel returned %d results for %d runs", len(response.Results), len(input.RunIDs))
		}
		results[index] = result
	}
	return worlds.NewCancelResult(results), nil
}

func (w *World) StepsGet(ctx context.Context, input worlds.StepsGetInput) (worlds.Step, error) {
	query := url.Values{"remoteRefBehavior": {entityRefs(input.ResolveData)}}
	var values map[string]any
	if err := w.api.do(ctx, http.MethodGet, "/v2/runs/"+pathEscape(string(input.RunID))+"/steps/"+pathEscape(string(input.StepID)), query, nil, &values); err != nil {
		return worlds.Step{}, notFound(err, worlds.ErrStepNotFound)
	}
	return toStep(values, input.ResolveData)
}

func (w *World) StepsList(ctx context.Context, input worlds.StepsListInput) (worlds.PaginatedResponse[worlds.Step], error) {
	var page listResponse
	// A 404 is returned as it is.
	if err := w.api.do(ctx, http.MethodGet, "/v2/runs/"+pathEscape(string(input.RunID))+"/steps", entityQuery(input.Pagination, input.ResolveData), nil, &page); err != nil {
		return worlds.PaginatedResponse[worlds.Step]{}, err
	}
	result := worlds.PaginatedResponse[worlds.Step]{Cursor: page.cursor(), HasMore: page.HasMore}
	for _, values := range page.Data {
		step, err := toStep(values, input.ResolveData)
		if err != nil {
			return worlds.PaginatedResponse[worlds.Step]{}, err
		}
		result.Data = append(result.Data, step)
	}
	return result, nil
}

func (w *World) EventsCreateRun(ctx context.Context, input worlds.EventsCreateRunInput) (worlds.EventResult, error) {
	// A start hook without a token is refused before it is sent.
	if input.StartHook != nil && input.StartHook.Token == "" {
		return worlds.EventResult{}, fmt.Errorf("%w: start hook without a token", worlds.ErrEventInvalid)
	}
	meta := w.runCreationMeta(input, worlds.EventTypeRunCreated)
	response, err := retryEventWrite(ctx, true, false, func() (createResponse, error) {
		return w.postEvent(ctx, input.RunID, worlds.EventTypeRunCreated, meta, input.Input)
	})
	if err != nil {
		return worlds.EventResult{}, classify(err, worlds.EventTypeRunCreated)
	}
	event, err := toEvent(input.RunID, wireEventFromMap(response.Event), worlds.EventsResolveDataAll)
	if err != nil {
		return worlds.EventResult{}, err
	}
	run, err := responseRun(response)
	if err != nil {
		return worlds.EventResult{}, err
	}
	return worlds.EventResult{EventID: event.EventID, EventType: worlds.EventTypeRunCreated, CreatedAt: event.CreatedAt, Data: event.Data, Event: &event, Run: run, MaxEvents: response.MaxEvents}, nil
}

func (w *World) EventsCreate(ctx context.Context, input worlds.EventsCreateInput) (worlds.EventResult, error) {
	if err := ctx.Err(); err != nil {
		return worlds.EventResult{}, err
	}
	if !input.Event.EventType.Creatable() {
		return worlds.EventResult{}, fmt.Errorf("%w: %s cannot be appended", worlds.ErrEventInvalid, input.Event.EventType)
	}
	// An attr_set whose data is over the backend's limit is refused before
	// it is sent.
	if size := worlds.AttrSetDataSize(input.Event.Data); input.Event.EventType == worlds.EventTypeAttrSet && size > worlds.MaxAttrSetDataBytes {
		return worlds.EventResult{}, &matchedError{err: fmt.Errorf("workflow/vercel: attr_set data is %d bytes, over %d", size, worlds.MaxAttrSetDataBytes), matches: []error{worlds.ErrAttributeInvalid, worlds.ErrEventInvalid}}
	}
	meta, payload, err := encodeEvent(input.Event)
	if err != nil {
		return worlds.EventResult{}, err
	}
	if input.Event.EventType == worlds.EventTypeRunStarted {
		// A first delivery's run_started carries the run's creation, which the
		// backend creates the run from when run_created never landed.
		created, err := worlds.NewEventsCreateRunInput(input.RunID, input.Event)
		if err == nil && created.WorkflowName != "" {
			meta = w.runCreationMeta(created, worlds.EventTypeRunStarted)
			meta["specVersion"], meta["executorSpecVersion"] = worlds.EventSpecVersion(input.Event.SpecVersion), worlds.SpecVersionMaxSupported
			payload = created.Input
		}
	}
	setRequestID(ctx, meta)
	if input.ResumeID != "" && input.Event.EventType == worlds.EventTypeHookReceived {
		meta["resumeId"], meta["resumePayloadDigest"] = input.ResumeID, input.ResumePayloadDigest
	}
	meta["occurredAt"] = occurredAt(input.Event)
	meta["remoteRefBehavior"] = "resolve"
	if input.Event.EventType == worlds.EventTypeRunStarted {
		meta["skipPreload"] = true
	}
	held, hasHeld := heldCount(input)
	if hasHeld {
		meta["maxSlot"] = held
	}
	// inBand is required on every write, false included.
	meta["inBand"] = input.InBand
	if input.InBand {
		if input.ExpectedSeqInBand == nil {
			return worlds.EventResult{}, errNoInBandPosition
		}
		meta["expectedSeqInBand"] = *input.ExpectedSeqInBand
		if !hasHeld {
			// The backend refuses an in-band write without maxSlot. A writer
			// that holds no count of the log is given its in-band position,
			// which no current log is shorter than, and is not told what
			// the backend reports.
			meta["maxSlot"] = *input.ExpectedSeqInBand
		}
	}
	if created := input.StepCreatedAt; !created.IsZero() && input.Event.EventType == worlds.EventTypeStepStarted && meta["attempt"] == uint32(1) && payload == nil {
		// The backend reads the step's creation time, in milliseconds, only
		// on the first attempt's start of a step created before it.
		meta["stepCreatedAt"] = created.UnixMilli()
	}
	if input.ReplayDivergenceCount > 0 {
		meta["replayDivergenceCount"] = input.ReplayDivergenceCount
		if len(input.ReplayDivergenceEventIDs) > 0 {
			meta["replayDivergenceEventIds"] = input.ReplayDivergenceEventIDs
		}
	}
	eligible := retriesTransient(input.Event.EventType, input.InBand, input.ResumeID != "")
	response, err := retryEventWrite(ctx, eligible, recordsStepOutcome(input.Event.EventType, input), func() (createResponse, error) {
		return w.postEvent(ctx, input.RunID, input.Event.EventType, meta, payload)
	})
	var api *apiError
	if input.Event.EventType == worlds.EventTypeRunStarted && errors.As(err, &api) && api.Status == http.StatusConflict && api.Code == "run-already-started" {
		// The run started before. It is not started again, and the answer
		// holds no event.
		var result worlds.EventResult
		if err := w.catchUp(ctx, input, &result, held, hasHeld, true); err != nil {
			return worlds.EventResult{}, err
		}
		return result, nil
	}
	if err != nil {
		err = classify(err, input.Event.EventType)
		if claimed, ok := errors.AsType[*worlds.HookForceClaimedError](err); ok {
			// The backend does not name the token, which the delivery does.
			claimed.Token, _ = meta["hookToken"].(string)
		}
		return worlds.EventResult{}, err
	}
	wire := wireEventFromMap(response.Event)
	event, err := toEvent(input.RunID, wire, worlds.EventsResolveDataAll)
	if err != nil {
		return worlds.EventResult{}, err
	}
	// Only an in-band write reports what it allocated; one that reports
	// none appended its event.
	allocated, repeat := 0, false
	if response.Allocated != nil {
		allocated, repeat = *response.Allocated, *response.Allocated == 0
	}
	result := worlds.EventResult{EventID: event.EventID, EventType: event.EventType, CreatedAt: event.CreatedAt, Data: event.Data, Event: &event, Allocated: allocated}
	result.LockHandoffs, result.LockTick = decodeLockHandoffs(response.LockHandoffs), decodeLockTick(response.LockTick)
	result.MaxEvents = response.MaxEvents
	if result.Run, err = responseRun(response); err != nil {
		return worlds.EventResult{}, err
	}
	if response.Step != nil {
		step, err := toStep(response.Step, worlds.ResolveDataAll)
		if err != nil {
			return worlds.EventResult{}, err
		}
		result.Step = &step
		result.StepCreated = input.Event.EventType == worlds.EventTypeStepCreated && !repeat
	}
	if response.Wait != nil {
		result.Wait = toWait(response.Wait)
	}
	if response.Hook != nil && event.EventType == worlds.EventTypeHookCreated {
		hook, err := toHook(response.Hook)
		if err == nil {
			result.Hook = &hook
		}
	}
	if input.InBand && hasHeld && (response.Events != nil || response.ReportIncomplete) {
		// The skipped-slot report of an in-band write, which an incomplete
		// one leaves for the writer to read from the log.
		result.Events, result.HasMore = make([]worlds.Event, 0, len(response.Events)), response.HasMore || response.ReportIncomplete
		for _, wire := range response.Events {
			event, err := toEvent(input.RunID, wireEventFromMap(wire), input.ResolveData)
			if err != nil {
				return worlds.EventResult{}, err
			}
			result.Events = append(result.Events, event)
		}
		return result, nil
	}
	if err := w.catchUp(ctx, input, &result, held, hasHeld, repeat); err != nil {
		return worlds.EventResult{}, err
	}
	return result, nil
}

// EventsCreateBatch appends the events in one request, as one fenced
// allocation when InBand is set. The backend reports an outcome per
// event and keeps the ones it admitted, refusing an event behind a refused
// one of the same correlation ID.
func (w *World) EventsCreateBatch(ctx context.Context, input worlds.EventsCreateBatchInput) (worlds.EventBatchResult, error) {
	if len(input.Events) == 0 {
		return worlds.EventBatchResult{Results: []worlds.EventBatchItemResult{}}, nil
	}
	if input.InBand && input.ExpectedSeqInBand == nil {
		return worlds.EventBatchResult{}, errNoInBandPosition
	}
	var body []byte
	// A batch is sent again after a transient failure only when every event
	// in it may be.
	eligible := true
	for _, event := range input.Events {
		eligible = eligible && retriesTransient(event.EventType, input.InBand, false)
		// A batch decides rate limit events but not lock events, which go
		// one at a time.
		if !event.EventType.Creatable() || event.EventType == worlds.EventTypeHookReceived || event.EventType == worlds.EventTypeHookCreated || lockEvent(event.EventType) {
			return worlds.EventBatchResult{}, fmt.Errorf("%w: %s cannot be batched", worlds.ErrEventInvalid, event.EventType)
		}
		meta, payload, err := encodeEvent(event)
		if err != nil {
			return worlds.EventBatchResult{}, err
		}
		setRequestID(ctx, meta)
		meta["occurredAt"] = occurredAt(event)
		meta["remoteRefBehavior"] = "resolve"
		meta["inBand"] = input.InBand
		if input.InBand {
			meta["expectedSeqInBand"] = *input.ExpectedSeqInBand
			// The backend refuses an in-band write without maxSlot, which is
			// the writer's in-band position when it holds no count of the log.
			meta["maxSlot"] = *input.ExpectedSeqInBand
			if input.EventCount != nil {
				meta["maxSlot"] = *input.EventCount
			}
		}
		if body, err = encodeFrame(body, meta, payload); err != nil {
			return worlds.EventBatchResult{}, err
		}
	}
	header := http.Header{}
	header.Set("Content-Type", "application/octet-stream")
	decoded, err := retryEventWrite(ctx, eligible, false, func() (batchResponse, error) {
		response, err := w.api.request(ctx, eventsRequest, http.MethodPost, eventsRoute+"/runs/"+pathEscape(string(input.RunID))+"/events/batch", nil, body, header)
		if err != nil {
			return batchResponse{}, err
		}
		defer response.Body.Close()
		data, err := readAll(response.Body)
		if err != nil {
			return batchResponse{}, err
		}
		var decoded batchResponse
		if err := cborDecode.Unmarshal(data, &decoded); err != nil {
			return batchResponse{}, &transientError{err: &contractError{err: fmt.Errorf("workflow/vercel: decode batch answer: %w", err)}}
		}
		return decoded, nil
	})
	if err != nil {
		return worlds.EventBatchResult{}, classify(err, input.Events[0].EventType)
	}
	if len(decoded.Results) != len(input.Events) {
		return worlds.EventBatchResult{}, &contractError{err: fmt.Errorf("workflow/vercel: batch answer has %d results for %d events", len(decoded.Results), len(input.Events))}
	}
	result := worlds.EventBatchResult{Results: make([]worlds.EventBatchItemResult, len(input.Events))}
	for index, item := range decoded.Results {
		event := input.Events[index]
		if item.Status != 0 && item.Status != http.StatusOK {
			err := classify(&apiError{Status: item.Status, Code: item.Error, Message: item.Message}, event.EventType)
			if _, ok := errors.AsType[*worlds.InBandSupersededError](err); ok {
				return worlds.EventBatchResult{}, err
			}
			result.Results[index].Err = err
			continue
		}
		if item.Allocated != nil && *item.Allocated == 0 {
			result.Results[index].Err = fmt.Errorf("%w: batch repeats %s %s", worlds.ErrEntityConflict, event.EventType, event.CorrelationID)
			continue
		}
		appended, err := toEvent(input.RunID, wireEventFromMap(item.Event), worlds.EventsResolveDataAll)
		if err != nil {
			return worlds.EventBatchResult{}, err
		}
		one := worlds.EventResult{EventID: appended.EventID, EventType: appended.EventType, CreatedAt: appended.CreatedAt, Data: appended.Data, Event: &appended}
		if item.Allocated != nil {
			one.Allocated = *item.Allocated
		}
		one.LockHandoffs, one.LockTick = decodeLockHandoffs(item.LockHandoffs), decodeLockTick(item.LockTick)
		if one.Run, err = responseRun(item.createResponse); err != nil {
			return worlds.EventBatchResult{}, err
		}
		result.Allocated += one.Allocated
		if item.Step != nil {
			step, err := toStep(item.Step, worlds.ResolveDataAll)
			if err != nil {
				return worlds.EventBatchResult{}, err
			}
			one.Step, one.StepCreated = &step, event.EventType == worlds.EventTypeStepCreated
		}
		if item.Wait != nil {
			one.Wait = toWait(item.Wait)
		}
		result.Results[index].EventResult = one
	}
	if decoded.Allocated != nil {
		result.Allocated = *decoded.Allocated
	}
	if input.InBand {
		if input.EventCount != nil && (decoded.Events != nil || decoded.ReportIncomplete) {
			result.Events, result.HasMore = make([]worlds.Event, 0, len(decoded.Events)), decoded.HasMore || decoded.ReportIncomplete
			for _, wire := range decoded.Events {
				event, err := toEvent(input.RunID, wireEventFromMap(wire), worlds.EventsResolveDataAll)
				if err != nil {
					return worlds.EventBatchResult{}, err
				}
				result.Events = append(result.Events, event)
			}
		}
	}
	return result, nil
}

func (w *World) EventsGet(ctx context.Context, input worlds.EventsGetInput) (worlds.Event, error) {
	query := url.Values{"remoteRefBehavior": {"resolve"}}
	response, err := w.api.request(ctx, eventsRequest, http.MethodGet, eventsRoute+"/runs/"+pathEscape(string(input.RunID))+"/events/"+pathEscape(string(input.EventID)), query, nil, nil)
	if statusOf(err) == http.StatusNotFound {
		if _, runErr := w.getRun(ctx, input.RunID, worlds.ResolveDataNone, "", 0); runErr != nil {
			return worlds.Event{}, runErr
		}
		return worlds.Event{}, fmt.Errorf("%w: %v", worlds.ErrEventNotFound, err)
	}
	if err != nil {
		return worlds.Event{}, err
	}
	defer response.Body.Close()
	wire, err := readEventFrame(response.Body)
	if err != nil {
		return worlds.Event{}, err
	}
	return toEvent(input.RunID, wire, input.ResolveData)
}

func (w *World) EventsList(ctx context.Context, input worlds.EventsListInput) (worlds.EventsListResponse, error) {
	query := listQuery(input.Pagination)
	if input.Pagination.Limit <= 0 {
		// No limit reads the whole log.
		query.Set("returnAll", "true")
	}
	query.Set("remoteRefBehavior", refBehavior(input.ResolveData))
	var list worlds.EventsListResponse
	page, err := w.eventsPage(ctx, input.RunID, eventsRoute+"/runs/"+pathEscape(string(input.RunID))+"/events", query, input.ResolveData, "", &list)
	list.PaginatedResponse = page
	return list, err
}

func (w *World) EventsListByCorrelationID(ctx context.Context, input worlds.EventsListByCorrelationIDInput) (worlds.PaginatedResponse[worlds.Event], error) {
	// The correlation route takes a cursor, a limit and an order, and no
	// returnAll.
	query := listQuery(input.Pagination)
	query.Set("remoteRefBehavior", refBehavior(input.ResolveData))
	query.Set("correlationId", input.CorrelationID)
	query.Set("runId", string(input.RunID))
	return w.eventsPage(ctx, input.RunID, "/v4/events", query, input.ResolveData, input.CorrelationID, nil)
}

func (w *World) HooksGet(ctx context.Context, input worlds.HooksGetInput) (worlds.Hook, error) {
	var values map[string]any
	if err := w.api.do(ctx, http.MethodGet, "/v2/hooks/"+pathEscape(string(input.HookID)), nil, nil, &values); err != nil {
		return worlds.Hook{}, notFound(err, &worlds.HookNotFoundError{Token: string(input.HookID)})
	}
	return w.hookView(ctx, values, input.ResolveData)
}

func (w *World) HooksGetByToken(ctx context.Context, input worlds.HooksGetByTokenInput) (worlds.Hook, error) {
	var values map[string]any
	if err := w.api.do(ctx, http.MethodGet, "/v2/hooks/by-token", url.Values{"token": {input.Token}}, nil, &values); err != nil {
		return worlds.Hook{}, notFound(err, &worlds.HookNotFoundError{Token: input.Token})
	}
	return w.hookView(ctx, values, input.ResolveData)
}

func (w *World) HooksList(ctx context.Context, input worlds.HooksListInput) (worlds.PaginatedResponse[worlds.Hook], error) {
	query := entityQuery(input.Pagination, input.ResolveData)
	if input.RunID != "" {
		query.Set("runId", string(input.RunID))
	}
	var page listResponse
	if err := w.api.do(ctx, http.MethodGet, "/v2/hooks", query, nil, &page); err != nil {
		return worlds.PaginatedResponse[worlds.Hook]{}, err
	}
	result := worlds.PaginatedResponse[worlds.Hook]{Cursor: page.cursor(), HasMore: page.HasMore}
	for _, values := range page.Data {
		// The page holds each hook whole, as the Workflow SDK reads it, so its
		// events are not read.
		hook, err := toHook(values)
		if err != nil {
			return worlds.PaginatedResponse[worlds.Hook]{}, err
		}
		if input.ResolveData == worlds.ResolveDataNone {
			hook.Metadata = nil
		}
		result.Data = append(result.Data, hook)
	}
	return result, nil
}

// getRun reads a run, from the long-poll status route when wait is set.
func (w *World) getRun(ctx context.Context, runID worlds.RunID, resolve worlds.ResolveData, suffix string, wait time.Duration) (worlds.Run, error) {
	query := url.Values{"remoteRefBehavior": {entityRefs(resolve)}}
	if wait > 0 {
		query.Set("waitMs", itoa(int(wait/time.Millisecond)))
	}
	var values map[string]any
	if err := w.api.do(ctx, http.MethodGet, "/v2/runs/"+pathEscape(string(runID))+suffix, query, nil, &values); err != nil {
		return worlds.Run{}, notFound(err, worlds.ErrRunNotFound)
	}
	return toRun(values, resolve)
}

func (w *World) runsPage(ctx context.Context, input worlds.RunsListInput, status worlds.Status, pagination worlds.PaginationOptions) (listResponse, error) {
	query := entityQuery(pagination, input.ResolveData)
	if input.WorkflowName != "" {
		query.Set("workflowName", input.WorkflowName)
	}
	if status != "" {
		query.Set("status", string(status))
	}
	var page listResponse
	err := w.api.do(ctx, http.MethodGet, "/v2/runs", query, nil, &page)
	return page, err
}

// hookView completes a backend hook with what its events record: when it
// received a payload and whether it is a webhook. The backend deletes a
// disposed hook.
func (w *World) hookView(ctx context.Context, values map[string]any, resolve worlds.ResolveData) (worlds.Hook, error) {
	hook, err := toHook(values)
	if err != nil {
		return worlds.Hook{}, err
	}
	// The hook's first event is its hook_created.
	events, err := w.EventsListByCorrelationID(ctx, worlds.EventsListByCorrelationIDInput{RunID: hook.RunID, CorrelationID: string(hook.HookID), Pagination: worlds.PaginationOptions{Limit: 1, SortOrder: worlds.SortOrderAscending}})
	if err != nil {
		return worlds.Hook{}, err
	}
	for _, event := range events.Data {
		switch event.EventType {
		case worlds.EventTypeHookCreated:
			var created protocol.HookCreatedData
			if protocol.Unmarshal(event.Data, &created) == nil {
				hook.IsWebhook = hook.IsWebhook || created.IsWebhook
				hook.IsSystem = hook.IsSystem || created.IsSystem
				if hook.Metadata == nil {
					hook.Metadata = created.Metadata
				}
				if hook.ClaimedFrom == nil && created.ForceClaimedFrom != nil {
					hook.ClaimedFrom = runtime.ToHookClaim(*created.ForceClaimedFrom)
				}
			}
		}
	}
	if resolve == worlds.ResolveDataNone {
		hook.Metadata = nil
	}
	return hook, nil
}

// runCreationMeta returns the frame meta of a run's creation, which
// run_created carries, and a first delivery's run_started too.
func (w *World) runCreationMeta(input worlds.EventsCreateRunInput, eventType worlds.EventType) map[string]any {
	meta := map[string]any{
		"eventType":   string(eventType),
		"specVersion": cmp.Or(input.SpecVersion, worlds.MintedSpecVersion(w.Capabilities())),
		// inBand is required on every write. A creation is out-of-band, and
		// EventsCreate overwrites it for a first delivery's run_started.
		"inBand":       false,
		"workflowName": input.WorkflowName,
		"deploymentId": input.DeploymentID,
		"occurredAt":   time.Now().UTC(),
		// The answer holds the run with its input, which a caller reads at
		// once, as the Workflow SDK's Vercel World asks for it.
		"remoteRefBehavior": "resolve",
	}
	if input.EncryptionPublicKey != "" {
		meta["encryptionPublicKey"] = input.EncryptionPublicKey
	}
	if len(input.ExecutionContext) > 0 {
		meta["executionContext"] = input.ExecutionContext
	}
	if start := input.StartHook; start != nil {
		hook := map[string]any{"token": start.Token}
		if start.TokenRetentionUntil != nil {
			hook["tokenRetentionUntil"] = start.TokenRetentionUntil.UTC()
		}
		if len(start.Metadata) > 0 {
			hook["metadata"] = start.Metadata
		}
		meta["startHook"] = hook
	}
	attributes, allowReserved := input.Attributes, input.AllowReservedAttributes
	if len(attributes) > 0 {
		meta["attributes"] = attributes
		if allowReserved {
			meta["allowReservedAttributes"] = true
		}
	}
	return meta
}

// catchUp sets result.Events to the events after the ones the writer holds
// that were in the log before the appended event, which the backend reports
// only for an in-band write. For run_started it also reads the run's event
// ceiling when the write did not name it. repeat says the write appended
// nothing.
func (w *World) catchUp(ctx context.Context, input worlds.EventsCreateInput, result *worlds.EventResult, held int, hasHeld, repeat bool) error {
	if !hasHeld && input.Event.EventType != worlds.EventTypeRunStarted {
		return nil
	}
	appended, _ := worlds.EventSlot(result.EventID)
	page, err := w.listEvents(ctx, input.RunID, held, 0, input.ResolveData)
	if err != nil {
		return err
	}
	if result.MaxEvents == nil {
		// The listing names the run's event ceiling when the write did not.
		result.MaxEvents = page.MaxEvents
	}
	if !hasHeld || held < 1 {
		// A writer that holds no event is sent none, as the Workflow SDK's
		// Worlds send.
		return nil
	}
	for _, event := range page.Events {
		// An appended event and the ones after it were not in the log before
		// the call. A repeat appended nothing, and the event it returns was.
		slot, err := worlds.EventSlot(event.EventID)
		if err != nil || (!repeat && appended > 0 && slot >= appended) {
			continue
		}
		result.Events = append(result.Events, event)
	}
	return nil
}

// postEvent writes one event frame and decodes the materialized answer.
func (w *World) postEvent(ctx context.Context, runID worlds.RunID, eventType worlds.EventType, meta map[string]any, payload []byte) (createResponse, error) {
	body, err := encodeFrame(nil, meta, payload)
	if err != nil {
		return createResponse{}, err
	}
	header := http.Header{}
	header.Set("Content-Type", "application/octet-stream")
	response, err := w.api.request(ctx, eventsRequest, http.MethodPost, eventsRoute+"/runs/"+pathEscape(string(runID))+"/events/"+pathEscape(string(eventType)), nil, body, header)
	if err != nil {
		return createResponse{}, err
	}
	defer response.Body.Close()
	data, err := readAll(response.Body)
	if err != nil {
		return createResponse{}, err
	}
	var decoded createResponse
	if err := cborDecode.Unmarshal(data, &decoded); err != nil {
		return createResponse{}, &transientError{err: &contractError{err: fmt.Errorf("workflow/vercel: decode %s answer: %w", eventType, err)}}
	}
	if decoded.Event == nil {
		return createResponse{}, &contractError{err: fmt.Errorf("workflow/vercel: %s answer has no event", eventType)}
	}
	decoded.MaxEvents = maxEventsHeader(response.Header)
	return decoded, nil
}

// eventsPage reads one list answer, and its counters and the run's event
// limit into list when it is not nil. A correlation listing keeps only the
// run's events, since correlation IDs are unique only within a run.
func (w *World) eventsPage(ctx context.Context, runID worlds.RunID, path string, query url.Values, resolve worlds.EventsResolveData, correlationID string, list *worlds.EventsListResponse) (worlds.PaginatedResponse[worlds.Event], error) {
	page, err := w.readEventLog(ctx, path, query, correlationID == "")
	if statusOf(err) == http.StatusNotFound {
		// The run is missing, or it has no such events.
		if _, runErr := w.getRun(ctx, runID, worlds.ResolveDataNone, "", 0); runErr != nil {
			return worlds.PaginatedResponse[worlds.Event]{}, runErr
		}
		return worlds.PaginatedResponse[worlds.Event]{}, nil
	}
	if err != nil {
		return worlds.PaginatedResponse[worlds.Event]{}, err
	}
	if list != nil {
		list.MaxEvents = page.MaxEvents
		if page.Seq != nil && page.SeqInBand != nil {
			list.Snapshot = worlds.EventLogSnapshot{Seq: *page.Seq, SeqInBand: *page.SeqInBand}
		}
	}
	result := worlds.PaginatedResponse[worlds.Event]{Cursor: page.Cursor, HasMore: page.HasMore}
	for _, wire := range page.Events {
		if correlationID != "" && wire.RunID != "" && wire.RunID != string(runID) {
			continue
		}
		event, err := toEvent(runID, wire, resolve)
		if err != nil {
			return worlds.PaginatedResponse[worlds.Event]{}, err
		}
		result.Data = append(result.Data, event)
	}
	// The backend's cursor is kept on the last page too: it is where an
	// incremental read resumes.
	return result, nil
}

// readEventLog reads one list answer of path. A read of a run's whole log,
// one whose query has returnAll, keeps what it has read: a rate limit is
// waited out and the same page asked for again, and an answer cut off before
// its end frame is continued after its last whole event, up to
// maxPartialReads times. A read with a limit returns either as its error, as
// does a correlation listing, runScoped false. A run's answer that returns
// events or says there are more without moving the cursor is an error.
func (w *World) readEventLog(ctx context.Context, path string, query url.Values, runScoped bool) (eventPage, error) {
	fullLog := runScoped && query.Get("returnAll") == "true"
	asked := maps.Clone(query)
	var events []wireEvent
	var throttle throttleWaiter
	for partial := 0; ; {
		page, err := w.readEvents(ctx, path, asked)
		if err != nil {
			if throttled, ok := errors.AsType[*worlds.ThrottleError](err); ok && fullLog && throttle.wait(ctx, throttled.After) {
				continue
			}
			if _, truncated := errors.AsType[*truncatedError](err); !truncated || !fullLog || len(page.Events) == 0 || partial == maxPartialReads || ctx.Err() != nil {
				return eventPage{}, err
			}
			partial++
			events = append(events, page.Events...)
			asked.Set("cursor", "eid:"+page.Events[len(page.Events)-1].EventID)
			continue
		}
		if runScoped && (page.Cursor == "" || page.Cursor == asked.Get("cursor")) && (len(page.Events) > 0 || page.HasMore) {
			return eventPage{}, errors.New("workflow/vercel: event list answer did not advance its cursor")
		}
		if page.Cursor == "" && partial > 0 {
			page.Cursor = asked.Get("cursor")
		}
		page.Events = append(events, page.Events...)
		return page, nil
	}
}

// readEvents reads one list answer of path. A backend that doesn't know
// skip-step-inputs refuses the read, which then asks for the inputs too.
func (w *World) readEvents(ctx context.Context, path string, query url.Values) (eventPage, error) {
	if query.Get("remoteRefBehavior") != skipStepInputs {
		return w.requestEvents(ctx, path, query)
	}
	if time.Now().UnixMilli() >= w.stepInputsUntil.Load() {
		page, err := w.requestEvents(ctx, path, query)
		if statusOf(err) != http.StatusBadRequest || codeOf(err) != "validation-error" {
			return page, err
		}
		page, err = w.requestEvents(ctx, path, resolvingQuery(query))
		if err == nil {
			w.stepInputsUntil.Store(time.Now().Add(skipStepInputsReprobe).UnixMilli())
		}
		return page, err
	}
	return w.requestEvents(ctx, path, resolvingQuery(query))
}

func (w *World) requestEvents(ctx context.Context, path string, query url.Values) (eventPage, error) {
	header := http.Header{}
	header.Set("Accept", frameContentType)
	response, err := w.api.request(ctx, eventsRequest, http.MethodGet, path, query, nil, header)
	if err != nil {
		return eventPage{}, err
	}
	defer response.Body.Close()
	return readEventPage(response.Body, response.Header)
}

// listEvents reads the run's events after slot after, at most limit when it
// is positive, following cursors to the end.
func (w *World) listEvents(ctx context.Context, runID worlds.RunID, after, limit int, resolve worlds.EventsResolveData) (loadedEvents, error) {
	query := url.Values{"remoteRefBehavior": {refBehavior(resolve)}}
	if limit > 0 {
		query.Set("limit", itoa(limit))
	} else {
		query.Set("returnAll", "true")
	}
	if after > 0 {
		query.Set("cursor", "eid:"+string(worlds.EventIDForSlot(uint64(after))))
	}
	var loaded loadedEvents
	for {
		page, err := w.readEventLog(ctx, eventsRoute+"/runs/"+pathEscape(string(runID))+"/events", query, true)
		if err != nil {
			return loadedEvents{}, notFound(err, worlds.ErrRunNotFound)
		}
		if loaded.MaxEvents == nil {
			loaded.MaxEvents = page.MaxEvents
		}
		if loaded.SeqInBand == nil {
			loaded.SeqInBand = page.SeqInBand
		}
		for _, wire := range page.Events {
			event, err := toEvent(runID, wire, resolve)
			if err != nil {
				return loadedEvents{}, err
			}
			loaded.Events = append(loaded.Events, event)
		}
		if !page.HasMore || page.Cursor == "" || limit > 0 {
			return loaded, nil
		}
		query.Set("cursor", page.Cursor)
	}
}

// listResponse is a page of a run, step, or hook listing.
type listResponse struct {
	Data    []map[string]any `cbor:"data" json:"data"`
	Cursor  *string          `cbor:"cursor" json:"cursor"`
	HasMore bool             `cbor:"hasMore" json:"hasMore"`
}

// cursor returns the backend's cursor, passed on even on the last page, or
// "" when it sent none.
func (page listResponse) cursor() string {
	if page.Cursor == nil {
		return ""
	}
	return *page.Cursor
}

// purgeResult is the backend's run data deletion result, which names the
// deleted and already_deleted outcomes purged and already_purged.
type purgeResult struct {
	Summary struct {
		Requested     int `cbor:"requested" json:"requested"`
		Purged        int `cbor:"purged" json:"purged"`
		AlreadyPurged int `cbor:"alreadyPurged" json:"alreadyPurged"`
		Skipped       int `cbor:"skipped" json:"skipped"`
		NotCreated    int `cbor:"notCreated" json:"notCreated"`
		NotFound      int `cbor:"notFound" json:"notFound"`
		Failed        int `cbor:"failed" json:"failed"`
	} `cbor:"summary" json:"summary"`
	Results []struct {
		RunID     string `cbor:"runId" json:"runId"`
		Outcome   string `cbor:"outcome" json:"outcome"`
		Reason    string `cbor:"reason,omitempty" json:"reason,omitempty"`
		Status    string `cbor:"status,omitempty" json:"status,omitempty"`
		Code      string `cbor:"code,omitempty" json:"code,omitempty"`
		Retryable bool   `cbor:"retryable,omitempty" json:"retryable,omitempty"`
	} `cbor:"results" json:"results"`
}

// createResponse is the materialized answer to an event write.
type createResponse struct {
	Event       map[string]any `cbor:"event"`
	Run         map[string]any `cbor:"run"`
	Step        map[string]any `cbor:"step"`
	Hook        map[string]any `cbor:"hook"`
	Wait        map[string]any `cbor:"wait"`
	StepCreated bool           `cbor:"stepCreated"`
	Allocated   *int           `cbor:"allocated"`
	// Events is the skipped-slot report of an in-band write.
	Events []map[string]any `cbor:"events"`
	// HasMore reports that Events is incomplete.
	HasMore bool `cbor:"hasMore"`
	// ReportIncomplete reports that the backend could not complete Events,
	// which the writer reads as HasMore.
	ReportIncomplete bool `cbor:"reportIncomplete"`
	// LockHandoffs are the waiting lock calls the write handed a slot to.
	// They are read leniently.
	LockHandoffs any `cbor:"lockHandoffs"`
	// LockTick is the tick serving a lock write's queue. It is read
	// leniently.
	LockTick any `cbor:"lockTick"`
	// MaxEvents is the run's event ceiling from the x-wf-max-events header.
	MaxEvents *int `cbor:"-"`
}

// batchResponse is the answer to a batch write: one outcome per event.
type batchResponse struct {
	Results []struct {
		Status  int    `cbor:"status"`
		Error   string `cbor:"error"`
		Message string `cbor:"message"`
		createResponse
	} `cbor:"results"`
	Allocated *int `cbor:"allocated"`
	// Events is the skipped-slot report of an in-band batch.
	Events []map[string]any `cbor:"events"`
	// HasMore reports that Events is incomplete.
	HasMore bool `cbor:"hasMore"`
	// ReportIncomplete reports that the backend could not complete Events.
	ReportIncomplete bool `cbor:"reportIncomplete"`
}

// loadedEvents is every event of a run after a slot, with the in-band count
// the backend read before listing them.
type loadedEvents struct {
	Events    []worlds.Event
	SeqInBand *int
	MaxEvents *int
}

// entityQuery maps PaginationOptions and ResolveData to entity list parameters.
// An unset limit or order is left to the backend's defaults.
func entityQuery(pagination worlds.PaginationOptions, resolve worlds.ResolveData) url.Values {
	query := url.Values{}
	if pagination.Limit > 0 {
		query.Set("limit", itoa(pagination.Limit))
	}
	if pagination.Cursor != "" {
		query.Set("cursor", pagination.Cursor)
	}
	if pagination.SortOrder != "" {
		query.Set("sortOrder", string(pagination.SortOrder))
	}
	query.Set("remoteRefBehavior", entityRefs(resolve))
	return query
}

// entityRefs is how the backend returns entity payloads.
func entityRefs(resolve worlds.ResolveData) string {
	if resolve == worlds.ResolveDataNone {
		return "lazy"
	}
	return "resolve"
}

// payloadBytes returns the bytes of a payload the backend sent, plain or
// tagged as a Uint8Array, or nil when it sent none. Any other value is an
// error, so a payload is never read as absent.
func payloadBytes(value any) ([]byte, error) {
	switch value := value.(type) {
	case nil:
		return nil, nil
	case []byte:
		if len(value) == 0 {
			return nil, nil
		}
		return value, nil
	case cbor.Tag:
		if data, ok := value.Content.([]byte); ok && value.Number == tagUint8Array {
			if len(data) == 0 {
				return nil, nil
			}
			return data, nil
		}
		return nil, fmt.Errorf("workflow/vercel: payload is CBOR tag %d, not bytes", value.Number)
	}
	return nil, fmt.Errorf("workflow/vercel: payload is %T, not bytes", value)
}

// entityPayload is the payload of a run, step, or hook view, without the
// compression it was stored under: a payload prefixed gzip or zstd is
// returned as the payload inside it. An encrypted payload, whose compression
// is inside the encryption, and one that does not decompress, are returned
// as stored.
func entityPayload(values map[string]any, field string) ([]byte, error) {
	data, err := payloadBytes(values[field])
	if err != nil {
		return nil, fmt.Errorf("%w: %s", err, field)
	}
	return decompressPayload(data), nil
}

// decompressPayload returns data without the compression it was stored
// under.
func decompressPayload(data []byte) []byte {
	if len(data) < 4 {
		return data
	}
	prefix, body := string(data[:4]), data[4:]
	var inner []byte
	switch prefix {
	case "gzip":
		reader, err := gzip.NewReader(bytes.NewReader(body))
		if err != nil {
			return data
		}
		if inner, err = io.ReadAll(io.LimitReader(reader, maxResponseBytes)); err != nil {
			return data
		}
	case "zstd":
		decoder, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(maxResponseBytes))
		if err != nil {
			return data
		}
		defer decoder.Close()
		if inner, err = decoder.DecodeAll(body, nil); err != nil {
			return data
		}
	default:
		return data
	}
	return inner
}

func timeField(values map[string]any, key string) *time.Time {
	value, ok := asTime(values[key])
	if !ok || value.IsZero() {
		return nil
	}
	return &value
}

func requiredTime(values map[string]any, key string) time.Time {
	value, _ := asTime(values[key])
	return value
}

// toRun returns the go-workflow view of a backend run.
func toRun(values map[string]any, resolve worlds.ResolveData) (worlds.Run, error) {
	runError, err := entityPayload(values, "error")
	if err != nil {
		return worlds.Run{}, err
	}
	run := worlds.Run{
		RunID:               worlds.RunID(str(values, "runId")),
		WorkflowName:        str(values, "workflowName"),
		Status:              worlds.Status(str(values, "status")),
		Error:               runError,
		ErrorCode:           str(values, "errorCode"),
		Attributes:          stringMap(values["attributes"]),
		DeploymentID:        str(values, "deploymentId"),
		EncryptionPublicKey: str(values, "encryptionPublicKey"),
		CreatedAt:           requiredTime(values, "createdAt"),
		UpdatedAt:           requiredTime(values, "updatedAt"),
		StartedAt:           timeField(values, "startedAt"),
		CompletedAt:         timeField(values, "completedAt"),
		ExpiredAt:           timeField(values, "expiredAt"),
	}
	run.ExecutionContext, _ = values["executionContext"].(map[string]any)
	run.SpecVersion, _ = asInt(values["specVersion"])
	if hook, ok := values["startHook"].(map[string]any); ok {
		run.StartHook = &worlds.StartHook{Token: str(hook, "token"), HookID: worlds.HookID(str(hook, "hookId")), TokenRetentionUntil: timeField(hook, "tokenRetentionUntil")}
	}
	if resolve != worlds.ResolveDataNone {
		if run.Input, err = entityPayload(values, "input"); err != nil {
			return worlds.Run{}, err
		}
		if run.Output, err = entityPayload(values, "output"); err != nil {
			return worlds.Run{}, err
		}
	}
	return run, nil
}

// toStep returns the go-workflow view of a backend step. Its input is the
// step_created Data the World stores as the step's payload.
func toStep(values map[string]any, resolve worlds.ResolveData) (worlds.Step, error) {
	attempt, _ := asInt(values["attempt"])
	stepError, err := entityPayload(values, "error")
	if err != nil {
		return worlds.Step{}, err
	}
	step := worlds.Step{
		RunID:       worlds.RunID(str(values, "runId")),
		StepID:      worlds.StepID(str(values, "stepId")),
		StepName:    str(values, "stepName"),
		Status:      worlds.Status(str(values, "status")),
		Error:       stepError,
		Attempt:     attempt,
		CreatedAt:   requiredTime(values, "createdAt"),
		UpdatedAt:   requiredTime(values, "updatedAt"),
		StartedAt:   timeField(values, "startedAt"),
		CompletedAt: timeField(values, "completedAt"),
		RetryAfter:  timeField(values, "retryAfter"),
	}
	step.SpecVersion, _ = asInt(values["specVersion"])
	if resolve != worlds.ResolveDataNone {
		if step.Input, err = entityPayload(values, "input"); err != nil {
			return worlds.Step{}, err
		}
		if step.Output, err = entityPayload(values, "output"); err != nil {
			return worlds.Step{}, err
		}
	}
	return step, nil
}

// toWait returns the go-workflow view of a backend wait.
func toWait(values map[string]any) *worlds.Wait {
	wait := &worlds.Wait{
		WaitID:      str(values, "waitId"),
		RunID:       worlds.RunID(str(values, "runId")),
		Status:      worlds.WaitStatus(str(values, "status")),
		ResumeAt:    timeField(values, "resumeAt"),
		CompletedAt: timeField(values, "completedAt"),
		CreatedAt:   requiredTime(values, "createdAt"),
		UpdatedAt:   requiredTime(values, "updatedAt"),
	}
	wait.SpecVersion, _ = asInt(values["specVersion"])
	return wait
}

// toHook returns the go-workflow view of a backend hook.
func toHook(values map[string]any) (worlds.Hook, error) {
	hook := worlds.Hook{
		RunID:               worlds.RunID(str(values, "runId")),
		HookID:              worlds.HookID(str(values, "hookId")),
		Token:               str(values, "token"),
		TokenRetentionUntil: timeField(values, "tokenRetentionUntil"),
		CreatedAt:           requiredTime(values, "createdAt"),
	}
	if claim := hookClaim(values["claimedFrom"]); claim != nil {
		hook.ClaimedFrom = runtime.ToHookClaim(*claim)
	}
	if resume, ok := values["resumeContext"].(map[string]any); ok {
		hook.ResumeContext = worlds.HookResumeContext{DeploymentID: str(resume, "deploymentId"), WorkflowName: str(resume, "workflowName"), EncryptionPublicKey: str(resume, "encryptionPublicKey"), WorkflowCoreVersion: str(resume, "workflowCoreVersion"), NodeVersion: str(resume, "nodeVersion")}
		hook.ResumeContext.RunSpecVersion, _ = asInt(resume["runSpecVersion"])
		// The resume context holds traceCarrier under the key an
		// ExecutionContext does.
		hook.ResumeContext.TraceCarrier = worlds.ExecutionTraceCarrier(resume)
	}
	hook.SpecVersion, _ = asInt(values["specVersion"])
	if capabilities, ok := values["resumeCapabilities"].(map[string]any); ok {
		version, _ := asInt(capabilities["hookResumeDedupVersion"])
		hook.ResumeCapabilities = &worlds.HookResumeCapabilities{HookResumeDedupVersion: version}
	}
	metadata, err := entityPayload(values, "metadata")
	if err != nil {
		return worlds.Hook{}, err
	}
	hook.Metadata = metadata
	hook.IsWebhook, _ = values["isWebhook"].(bool)
	hook.IsSystem, _ = values["isSystem"].(bool)
	return hook, nil
}

func compareStrings(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// longPollUnusable reports whether err says the status route cannot be held
// open, rather than that the backend is unwell: the route is missing, an
// intermediary gave up on the hold, or the request timed out or lost its
// connection.
func longPollUnusable(err error) bool {
	if errors.Is(err, worlds.ErrRunNotFound) {
		return true
	}
	switch statusOf(err) {
	case http.StatusMethodNotAllowed, http.StatusNotImplemented, http.StatusGatewayTimeout:
		return true
	case 0:
		_, failed := errors.AsType[*transientError](err)
		return failed
	}
	return false
}

// occurredAt is when event occurred: its OccurredAt, or now.
func occurredAt(event worlds.EventsCreateRequest) time.Time {
	if !event.OccurredAt.IsZero() {
		return event.OccurredAt.UTC()
	}
	return time.Now().UTC()
}

// heldCount returns the number of events the writer holds, from
// Options.EventCount or the slot of Options.SinceCursor.
func heldCount(params worlds.EventsCreateInput) (int, bool) {
	if params.EventCount != nil {
		return *params.EventCount, true
	}
	if params.SinceCursor != "" {
		if slot, err := worlds.EventSlot(worlds.EventID(params.SinceCursor)); err == nil {
			return int(slot), true
		}
	}
	return 0, false
}

// resolvingQuery is query asking for every payload.
func resolvingQuery(query url.Values) url.Values {
	query = maps.Clone(query)
	query.Set("remoteRefBehavior", "resolve")
	return query
}

// listQuery maps PaginationOptions to list parameters.
func listQuery(pagination worlds.PaginationOptions) url.Values {
	query := url.Values{}
	if pagination.Limit > 0 {
		query.Set("limit", itoa(pagination.Limit))
	}
	if pagination.Cursor != "" {
		query.Set("cursor", pagination.Cursor)
	}
	if pagination.SortOrder != "" {
		query.Set("sortOrder", string(pagination.SortOrder))
	}
	return query
}

// refBehavior is how the backend returns event payloads. Events always
// carry them, because the payload of step_created and hook_created also holds
// their metadata, except the step inputs a replay leaves out.
// ResolveEventData strips them afterwards.
func refBehavior(resolve worlds.EventsResolveData) string {
	if resolve == worlds.EventsResolveDataSkipStepInputs {
		return skipStepInputs
	}
	return "resolve"
}

// responseRun returns the run a write's answer holds, or nil when it holds
// none.
func responseRun(response createResponse) (*worlds.Run, error) {
	if response.Run == nil {
		return nil, nil
	}
	run, err := toRun(response.Run, worlds.ResolveDataAll)
	if err != nil {
		return nil, err
	}
	return &run, nil
}
