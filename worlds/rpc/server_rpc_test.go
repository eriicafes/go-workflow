package rpc_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds/rpc"

	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/fxamacker/cbor/v2"
)

func TestRPCRejectsUnsupportedContentAndReportsEnvelopeErrors(t *testing.T) {
	handler := rpc.Handler(testsupport.New(t, nil), "")
	request := httptest.NewRequest(http.MethodPost, httpPrefix+"/rpc", bytes.NewBufferString("not cbor"))
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("unsupported content status = %d", response.Code)
	}

	request = httptest.NewRequest(http.MethodPost, httpPrefix+"/rpc", bytes.NewBufferString("not cbor"))
	request.Header.Set("Content-Type", rpc.RPCContentType)
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	assertRPCError(t, response, "invalid_argument")

	body, err := cbor.Marshal(rpcRequest{Method: "unknown.method"})
	if err != nil {
		t.Fatal(err)
	}
	request = httptest.NewRequest(http.MethodPost, httpPrefix+"/rpc", bytes.NewReader(body))
	request.Header.Set("Content-Type", rpc.RPCContentType)
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	assertRPCError(t, response, "invalid_argument")
}

func TestRPCClassifiesMissingWorldRecordsAsNotFound(t *testing.T) {
	input, err := cbor.Marshal(worlds.RunsGetParams{RunID: "wrun_missing"})
	if err != nil {
		t.Fatal(err)
	}
	body, err := cbor.Marshal(rpcRequest{Method: "runs.get", Input: input})
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, httpPrefix+"/rpc", bytes.NewReader(body))
	request.Header.Set("Content-Type", rpc.RPCContentType)
	response := httptest.NewRecorder()
	rpc.Handler(testsupport.New(t, nil), "").ServeHTTP(response, request)
	assertRPCError(t, response, "not_found")
}

func TestRPCRejectsMismatchedRPCVersion(t *testing.T) {
	version := worlds.RPCVersion + 1
	body, err := cbor.Marshal(rpcRequest{Method: "world.spec", RPCVersion: &version})
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, httpPrefix+"/rpc", bytes.NewReader(body))
	request.Header.Set("Content-Type", rpc.RPCContentType)
	response := httptest.NewRecorder()
	rpc.Handler(testsupport.New(t, nil), "").ServeHTTP(response, request)
	assertRPCError(t, response, "invalid_argument")
}

func TestRPCUsesEventsGetAndAnalyticsWaitInterfaces(t *testing.T) {
	world := testsupport.New(t, nil)
	defer world.Close()
	ctx := context.Background()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runRpcInterfaces, WorkflowName: "test"}); err != nil {
		t.Fatal(err)
	}
	dueAt := time.Now().Add(time.Minute).UTC()
	payload, err := worlds.MarshalEventData(worlds.EventTypeWaitCreated, worlds.DataWaitCreated{ResumeAt: dueAt})
	if err != nil {
		t.Fatal(err)
	}
	created, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runRpcInterfaces, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_rpc", Data: payload}})
	if err != nil {
		t.Fatal(err)
	}
	handler := rpc.Handler(world, "")

	call := func(method string, input any, output any) {
		t.Helper()
		encoded, err := cbor.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		body, err := cbor.Marshal(rpcRequest{Method: method, Input: encoded})
		if err != nil {
			t.Fatal(err)
		}
		request := httptest.NewRequest(http.MethodPost, httpPrefix+"/rpc", bytes.NewReader(body))
		request.Header.Set("Content-Type", rpc.RPCContentType)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != http.StatusOK {
			t.Fatalf("%s status = %d", method, response.Code)
		}
		var envelope rpcResponse
		if err := cbor.Unmarshal(response.Body.Bytes(), &envelope); err != nil {
			t.Fatal(err)
		}
		if envelope.Error != nil {
			t.Fatal(envelope.Error)
		}
		if err := cbor.Unmarshal(envelope.Output, output); err != nil {
			t.Fatal(err)
		}
	}

	var event worlds.Event
	call("events.get", worlds.EventsGetParams{RunID: runRpcInterfaces, EventID: created.EventID}, &event)
	if event.EventID != created.EventID {
		t.Fatalf("event = %#v", event)
	}
	var waits worlds.PaginatedResponse[worlds.AnalyticsWait]
	call("analytics.waits.list", worlds.AnalyticsWaitsListParams{RunID: runRpcInterfaces}, &waits)
	if len(waits.Data) != 1 || waits.Data[0].WaitID != "wait_rpc" {
		t.Fatalf("waits = %#v", waits)
	}
}

func assertRPCError(t *testing.T, response *httptest.ResponseRecorder, code string) {
	t.Helper()
	if response.Code != http.StatusOK {
		t.Fatalf("RPC status = %d: %s", response.Code, response.Body.String())
	}
	var envelope rpcResponse
	if err := cbor.Unmarshal(response.Body.Bytes(), &envelope); err != nil {
		t.Fatal(err)
	}
	if envelope.Error == nil || envelope.Error.Code != code {
		t.Fatalf("RPC error = %#v, want code %q", envelope.Error, code)
	}
}

func TestRPCEncodesTimesAsTaggedRFC3339(t *testing.T) {
	ctx := context.Background()
	world := testsupport.New(t, nil)
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runTime, WorkflowName: "time"}); err != nil {
		t.Fatal(err)
	}
	want, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: runTime})
	if err != nil {
		t.Fatal(err)
	}

	input, err := cbor.Marshal(worlds.RunsGetParams{RunID: runTime})
	if err != nil {
		t.Fatal(err)
	}
	body, err := cbor.Marshal(rpcRequest{Method: "runs.get", Input: input})
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, httpPrefix+"/rpc", bytes.NewReader(body))
	request.Header.Set("Content-Type", rpc.RPCContentType)
	response := httptest.NewRecorder()
	rpc.Handler(world, "").ServeHTTP(response, request)
	var envelope rpcResponse
	if err := cbor.Unmarshal(response.Body.Bytes(), &envelope); err != nil {
		t.Fatal(err)
	}
	if envelope.Error != nil {
		t.Fatal(envelope.Error)
	}

	// JavaScript clients decode tag 0 as a Date, unlike untagged unix seconds.
	var fields map[string]cbor.RawMessage
	if err := cbor.Unmarshal(envelope.Output, &fields); err != nil {
		t.Fatal(err)
	}
	if createdAt := fields["createdAt"]; len(createdAt) == 0 || createdAt[0] != 0xc0 {
		t.Fatalf("createdAt = %x, want tag 0", createdAt)
	}
	var got worlds.Run
	if err := cbor.Unmarshal(envelope.Output, &got); err != nil {
		t.Fatal(err)
	}
	if !got.CreatedAt.Equal(want.CreatedAt) {
		t.Fatalf("CreatedAt = %v, want %v", got.CreatedAt, want.CreatedAt)
	}
}

// callRPC sends one RPC request to handler and decodes its output into a map

// keyed as the wire carries it.

func callRPC(t *testing.T, handler http.Handler, method string, input any) map[string]cbor.RawMessage {
	t.Helper()
	encoded, err := cbor.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	body, err := cbor.Marshal(rpcRequest{Method: method, Input: encoded})
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, httpPrefix+"/rpc", bytes.NewReader(body))
	request.Header.Set("Content-Type", rpc.RPCContentType)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	var envelope rpcResponse
	if err := cbor.Unmarshal(response.Body.Bytes(), &envelope); err != nil {
		t.Fatal(err)
	}
	if envelope.Error != nil {
		t.Fatalf("%s: %s %s", method, envelope.Error.Code, envelope.Error.Message)
	}
	var output map[string]cbor.RawMessage
	if err := cbor.Unmarshal(envelope.Output, &output); err != nil {
		t.Fatal(err)
	}
	return output
}

// createRunRPC creates the run input describes with an events.create RPC

// call of its run_created.

func createRunRPC(t *testing.T, handler http.Handler, input worlds.EventRunCreatedRequest) map[string]cbor.RawMessage {
	t.Helper()
	data, err := runCreatedJSON(input)
	if err != nil {
		t.Fatal(err)
	}
	event := worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCreated, Data: data}
	return callRPC(t, handler, "events.create", map[string]any{"runId": input.RunID, "event": event})
}

func TestRPCEventWritesReturnWorkflowSDKResults(t *testing.T) {
	handler := rpc.Handler(testsupport.New(t, nil), "")

	// A run created without an ID gets one, and the result carries the run.
	created := createRunRPC(t, handler, worlds.EventRunCreatedRequest{WorkflowName: "rpc", Input: []byte(`"in"`)})
	var run worlds.Run
	if err := cbor.Unmarshal(created["run"], &run); err != nil || run.RunID == "" || run.WorkflowName != "rpc" {
		t.Fatalf("run_created run = %#v err=%v", run, err)
	}
	var event worlds.Event
	if err := cbor.Unmarshal(created["event"], &event); err != nil || event.EventType != worlds.EventTypeRunCreated || event.RunID != run.RunID {
		t.Fatalf("run_created event = %#v err=%v", event, err)
	}

	// A step event carries the step it changed, and no run.
	stepData, _ := json.Marshal(worlds.DataStepCreated{StepName: "pkg.step", Input: json.RawMessage(`1`)})
	step := callRPC(t, handler, "events.create", worlds.EventsCreateParams{RunID: run.RunID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_rpc", Data: stepData}})
	if _, ok := step["run"]; ok {
		t.Fatalf("step event result has a run: %v", step)
	}
	var value worlds.Step
	if err := cbor.Unmarshal(step["step"], &value); err != nil || value.StepID != "step_rpc" || value.StepName != "pkg.step" {
		t.Fatalf("step event step = %#v err=%v", value, err)
	}
	// An out-of-band write allocates no in-band position.
	var allocated int
	if err := cbor.Unmarshal(step["allocated"], &allocated); err != nil || allocated != 0 {
		t.Fatalf("step event allocated = %d err=%v", allocated, err)
	}

	// A batch reports each event's own outcome: a repeated run_started is
	// refused, while the wait is committed.
	waitData, _ := json.Marshal(worlds.DataWaitCreated{ResumeAt: time.Date(2030, time.January, 1, 0, 0, 0, 0, time.UTC)})
	batch := callRPC(t, handler, "events.createBatch", worlds.EventsCreateBatchParams{RunID: run.RunID, Events: []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeRunStarted},
		{EventType: worlds.EventTypeRunStarted},
		{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_rpc", Data: waitData},
	}})
	var results []struct {
		Status int
		Error  string
		Event  *worlds.Event
	}
	if err := cbor.Unmarshal(batch["results"], &results); err != nil || len(results) != 3 {
		t.Fatalf("batch results = %#v err=%v", results, err)
	}
	if results[0].Status != http.StatusOK || results[1].Status != http.StatusConflict || results[1].Error != "conflict" || results[1].Event != nil {
		t.Fatalf("run_started results = %#v, %#v", results[0], results[1])
	}
	if results[2].Status != http.StatusOK || results[2].Event == nil || results[2].Event.CorrelationID != "wait_rpc" {
		t.Fatalf("wait result = %#v", results[2])
	}
	var allocated2 int
	if err := cbor.Unmarshal(batch["allocated"], &allocated2); err != nil || allocated2 != 0 {
		t.Fatalf("batch allocated = %d err=%v", allocated2, err)
	}
}

// failingBatchWorld commits a batch and then reports an internal error, as a

// World whose connection drops after the commit would.

type failingBatchWorld struct{ *testsupport.AppendOnlyWorld }

func (w failingBatchWorld) EventsCreateBatch(ctx context.Context, input worlds.EventsCreateBatchParams) (worlds.EventBatchResult, error) {
	if _, err := w.AppendOnlyWorld.EventsCreateBatch(ctx, input); err != nil {
		return worlds.EventBatchResult{}, err
	}
	return worlds.EventBatchResult{}, errors.New("connection reset")
}

func TestRPCBatchDoesNotReappendAfterAnInternalError(t *testing.T) {
	world := testsupport.New(t, nil)
	defer world.Close()
	ctx := context.Background()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runBatch, WorkflowName: "rpc"}); err != nil {
		t.Fatal(err)
	}
	handler := rpc.Handler(failingBatchWorld{world}, "")
	encoded, _ := cbor.Marshal(worlds.EventsCreateBatchParams{RunID: runBatch, Events: []worlds.EventsCreateRequest{{EventType: worlds.EventTypeAttrSet, Data: []byte(`{"changes":[],"writer":{"type":"workflow"}}`)}}})
	body, _ := cbor.Marshal(rpcRequest{Method: "events.createBatch", Input: encoded})
	request := httptest.NewRequest(http.MethodPost, httpPrefix+"/rpc", bytes.NewReader(body))
	request.Header.Set("Content-Type", rpc.RPCContentType)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	assertRPCError(t, response, "internal")
	page, err := world.EventsList(ctx, worlds.EventsListParams{RunID: runBatch})
	if err != nil || len(page.Data) != 2 {
		t.Fatalf("events = %d, err = %v, want run_created and one attr_set", len(page.Data), err)
	}
}

func TestRPCCreatedEventKeepsItsDataWithoutResolveData(t *testing.T) {
	handler := rpc.Handler(testsupport.New(t, nil), "")
	created := createRunRPC(t, handler, worlds.EventRunCreatedRequest{WorkflowName: "rpc"})
	var run worlds.Run
	if err := cbor.Unmarshal(created["run"], &run); err != nil {
		t.Fatal(err)
	}
	stepData, _ := json.Marshal(worlds.DataStepCreated{StepName: "pkg.step", Input: json.RawMessage(`"in"`)})
	step := callRPC(t, handler, "events.create", worlds.EventsCreateParams{RunID: run.RunID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_rpc", Data: stepData}, ResolveData: worlds.EventsResolveDataNone})
	var event worlds.Event
	var data worlds.DataStepCreated
	if err := cbor.Unmarshal(step["event"], &event); err != nil || json.Unmarshal(event.Data, &data) != nil || data.StepName != "pkg.step" || string(data.Input) != `"in"` {
		t.Fatalf("created event data = %s, err = %v, want %s", event.Data, err, stepData)
	}
}

// recordingWaitWorld records the waits it is asked for.

type recordingWaitWorld struct {
	*testsupport.AppendOnlyWorld
	timeout, wait time.Duration
}

func (w *recordingWaitWorld) RunsWaitForTerminalStatus(ctx context.Context, input worlds.RunsWaitForTerminalStatusParams) (worlds.Run, error) {
	w.timeout = input.Timeout
	return w.AppendOnlyWorld.RunsGet(ctx, worlds.RunsGetParams{RunID: input.RunID})
}

func (w *recordingWaitWorld) StreamsGetChunks(ctx context.Context, input worlds.StreamsGetChunksOptions) (worlds.StreamChunksResponse, error) {
	w.wait = input.Wait
	input.Wait = 0
	return w.AppendOnlyWorld.StreamsGetChunks(ctx, input)
}

func TestRPCCapsWaits(t *testing.T) {
	world := &recordingWaitWorld{AppendOnlyWorld: testsupport.New(t, nil)}
	defer world.Close()
	if _, err := world.EventsCreateRun(context.Background(), worlds.EventRunCreatedRequest{RunID: runWait, WorkflowName: "rpc"}); err != nil {
		t.Fatal(err)
	}
	handler := rpc.Handler(world, "")
	callRPC(t, handler, "runs.waitForTerminalStatus", worlds.RunsWaitForTerminalStatusParams{RunID: runWait, Timeout: time.Hour})
	callRPC(t, handler, "streams.getChunks", worlds.StreamsGetChunksOptions{RunID: runWait, Name: "s", Wait: time.Hour})
	if world.timeout != 30*time.Second || world.wait != 30*time.Second {
		t.Fatalf("timeout = %s, wait = %s, want 30s each", world.timeout, world.wait)
	}
}

func TestHTTPHandlerWithClientTokenProtectsClientEndpoints(t *testing.T) {
	body, err := cbor.Marshal(rpcRequest{Method: "world.spec"})
	if err != nil {
		t.Fatal(err)
	}
	call := func(handler http.Handler, authorization string) int {
		request := httptest.NewRequest(http.MethodPost, httpPrefix+"/rpc", bytes.NewReader(body))
		request.Header.Set("Content-Type", rpc.RPCContentType)
		if authorization != "" {
			request.Header.Set("Authorization", authorization)
		}
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		return response.Code
	}

	handler := rpc.Handler(testsupport.New(t, nil), "", rpc.WithClientToken("secret"))
	for authorization, want := range map[string]int{
		"":              http.StatusUnauthorized,
		"Bearer wrong":  http.StatusUnauthorized,
		"secret":        http.StatusUnauthorized,
		"Bearer secret": http.StatusOK,
	} {
		if got := call(handler, authorization); got != want {
			t.Errorf("Authorization %q: status = %d, want %d", authorization, got, want)
		}
	}
	if got := call(rpc.Handler(testsupport.New(t, nil), "", rpc.WithClientToken("")), "Bearer "); got != http.StatusUnauthorized {
		t.Errorf("empty token: status = %d, want 401", got)
	}
}

func TestHTTPHandlerWithClientMiddlewareWrapsInOrder(t *testing.T) {
	var order []string
	mark := func(name string) func(http.Handler) http.Handler {
		return func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				order = append(order, name)
				next.ServeHTTP(w, r)
			})
		}
	}
	handler := rpc.Handler(testsupport.New(t, nil), "", rpc.WithClientMiddleware(mark("outer")), rpc.WithClientMiddleware(mark("inner")))
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, httpPrefix+"/rpc", nil))
	if len(order) != 2 || order[0] != "outer" || order[1] != "inner" {
		t.Fatalf("order = %v", order)
	}
}

// noDeleteWorld is a World that does not delete run data.

type noDeleteWorld struct{ *testsupport.AppendOnlyWorld }

func (noDeleteWorld) RunsDeleteDataMany(context.Context, worlds.RunsDeleteDataManyRequest) (worlds.RunsDeleteDataManyResult, error) {
	return worlds.RunsDeleteDataManyResult{}, errors.ErrUnsupported
}

func TestRPCDeletesRunData(t *testing.T) {
	ctx := context.Background()
	world := testsupport.New(t, nil, testsupport.HoldQueue())
	client := rpc.NewClient("http://world/v1/workflow", newInMemoryHTTPClient(rpc.Handler(world, "")))
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runDelete, WorkflowName: "wf", Input: []byte(`"input"`)}); err != nil {
		t.Fatal(err)
	}
	for _, eventType := range []worlds.EventType{worlds.EventTypeRunStarted, worlds.EventTypeRunCancelled} {
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runDelete, Event: worlds.EventsCreateRequest{EventType: eventType}}); err != nil {
			t.Fatal(err)
		}
	}
	result, err := client.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyRequest{RunIDs: []worlds.RunID{runDelete, "wrun_missing"}})
	want := worlds.RunsDeleteDataManyResult{
		Summary: worlds.DeleteDataSummary{Requested: 2, Deleted: 1, NotFound: 1},
		Results: []worlds.RunsDeleteDataResult{{RunID: runDelete, Outcome: worlds.DeleteDataDeleted}, {RunID: "wrun_missing", Outcome: worlds.DeleteDataNotFound}},
	}
	if err != nil || result.Summary != want.Summary || len(result.Results) != 2 || result.Results[0] != want.Results[0] || result.Results[1] != want.Results[1] {
		t.Fatalf("delete = %+v, %v", result, err)
	}
	run, err := client.RunsGet(ctx, worlds.RunsGetParams{RunID: runDelete})
	if err != nil || run.ExpiredAt == nil || run.Input != nil {
		t.Fatalf("deleted run = %+v, %v", run, err)
	}
	if _, err := client.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyRequest{}); !errors.Is(err, worlds.ErrDeleteDataInvalid) {
		t.Fatalf("empty delete error = %v", err)
	}
	unsupported := rpc.NewClient("http://world/v1/workflow", newInMemoryHTTPClient(rpc.Handler(noDeleteWorld{world}, "")))
	if _, err := unsupported.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyRequest{RunIDs: []worlds.RunID{runDelete}}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("unsupported delete error = %v", err)
	}
}

// throttledWorld is a World that refuses deletions for its rate limit.

type throttledWorld struct{ *testsupport.AppendOnlyWorld }

func (throttledWorld) RunsDeleteDataMany(context.Context, worlds.RunsDeleteDataManyRequest) (worlds.RunsDeleteDataManyResult, error) {
	return worlds.RunsDeleteDataManyResult{}, &worlds.ThrottleError{Cause: errors.New("busy"), After: 3 * time.Second}
}

func TestRPCCarriesThrottling(t *testing.T) {
	client := rpc.NewClient("http://world/v1/workflow", newInMemoryHTTPClient(rpc.Handler(throttledWorld{testsupport.New(t, nil, testsupport.HoldQueue())}, "")))
	_, err := client.RunsDeleteDataMany(context.Background(), worlds.RunsDeleteDataManyRequest{RunIDs: []worlds.RunID{"wrun_1"}})
	var throttle *worlds.ThrottleError
	if !errors.As(err, &throttle) || throttle.After != 3*time.Second {
		t.Fatalf("throttled error = %v", err)
	}
}

// runBatch is a run ID minted when the tests start, as a World requires

// of a new run.

var runBatch = worlds.NewRunID()

// runDelete is a run ID minted when the tests start, as a World requires

// of a new run.

var runDelete = worlds.NewRunID()

// runRpcInterfaces is a run ID minted when the tests start, as a World requires

// of a new run.

var runRpcInterfaces = worlds.NewRunID()

// runTime is a run ID minted when the tests start, as a World requires

// of a new run.

var runTime = worlds.NewRunID()

// runWait is a run ID minted when the tests start, as a World requires

// of a new run.

var runWait = worlds.NewRunID()

func TestRPCQueueBatchCarriesEachItemsOutcome(t *testing.T) {
	manual := testsupport.New(t, nil, testsupport.HoldQueue())
	defer manual.Close()
	handler := rpc.Handler(refusingQueue{AppendOnlyWorld: manual, refuse: "wrun_b", cause: &worlds.ThrottleError{}}, httpPrefix)
	encoded, err := cbor.Marshal(worlds.QueueBatchParams{QueueName: worlds.WorkflowQueueName("w"), Items: []worlds.QueueBatchItem{
		{Message: worlds.QueuePayload{WorkflowInvoke: &worlds.WorkflowInvokePayload{RunID: "wrun_a"}}},
		{Message: worlds.QueuePayload{WorkflowInvoke: &worlds.WorkflowInvokePayload{RunID: "wrun_b"}}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	body, _ := cbor.Marshal(rpcRequest{Method: "queue.queueBatch", Input: encoded})
	request := httptest.NewRequest(http.MethodPost, httpPrefix+"/rpc", bytes.NewReader(body))
	request.Header.Set("Content-Type", rpc.RPCContentType)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	var envelope rpcResponse
	if err := cbor.Unmarshal(response.Body.Bytes(), &envelope); err != nil || envelope.Error != nil {
		t.Fatalf("queue.queueBatch = %v, %+v", err, envelope.Error)
	}
	// A refused item is part of the answer, not a failure of the request.
	var results []map[string]any
	if err := cbor.Unmarshal(envelope.Output, &results); err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 || results[0]["messageId"] == "" || results[0]["error"] != nil || results[1]["messageId"] != "" || results[1]["error"] != "workflow: rate limited" || results[1]["retryable"] != true {
		t.Fatalf("results = %+v, want the first stored and the second refused retryably", results)
	}
}

// undecidedStartWorld is a World whose start hook admission is switched off.

type undecidedStartWorld struct{ *testsupport.AppendOnlyWorld }

func (undecidedStartWorld) EventsCreateRun(context.Context, worlds.EventRunCreatedRequest) (worlds.EventResult, error) {
	return worlds.EventResult{}, fmt.Errorf("%w: off", worlds.ErrStartHookDisabled)
}

func TestRPCCarriesAnUnconfirmedStart(t *testing.T) {
	t.Parallel()
	manual := testsupport.New(t, nil, testsupport.HoldQueue())
	defer manual.Close()
	client := rpc.NewClient("http://world/v1/workflow", newInMemoryHTTPClient(rpc.Handler(undecidedStartWorld{manual}, "")))
	runID := worlds.NewRunID()
	_, err := client.RunsCreate(context.Background(), worlds.ClientRunsCreateParams{EventRunCreatedRequest: worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "flow", StartHook: &worlds.StartHook{Token: "token"}}})
	var unconfirmed *worlds.StartError
	if !errors.As(err, &unconfirmed) || unconfirmed.RunID != runID || unconfirmed.Stage != worlds.StartStageAdmission {
		t.Fatalf("start error = %v, want a *StartError for the run's admission", err)
	}
}

// refusingWorld refuses every event with err.

type refusingWorld struct {
	worlds.World
	err error
}

func (w refusingWorld) EventsCreate(context.Context, worlds.EventsCreateParams) (worlds.EventResult, error) {
	return worlds.EventResult{}, w.err
}

func TestRPCFailuresCarryEveryErrorOfTheirChain(t *testing.T) {
	world := testsupport.New(t, nil)
	defer world.Close()
	cancel := func(refusal error) error {
		handler := rpc.Handler(refusingWorld{World: world, err: refusal}, "")
		client := rpc.NewClient("http://world/v1/workflow", newInMemoryHTTPClient(handler))
		return client.RunsCancel(context.Background(), worlds.ClientRunsCancelParams{RunID: "wrun_x"})
	}

	// A finished run's refusal, as the World rules make it.
	finished := fmt.Errorf("%w: cannot transition a run: %w", worlds.ErrEntityConflict, &worlds.RunExpiredError{RunStatus: worlds.StatusCompleted})
	err := cancel(finished)
	if expired, ok := errors.AsType[*worlds.RunExpiredError](err); !ok || expired.RunStatus != worlds.StatusCompleted || !errors.Is(err, worlds.ErrEntityConflict) {
		t.Fatalf("finished run refusal = %v, want ErrEntityConflict and a *RunExpiredError", err)
	}

	err = cancel(&worlds.StartError{RunID: "wrun_x", Stage: worlds.StartStageAdmission, Cause: worlds.ErrStartHookDisabled})
	start, ok := errors.AsType[*worlds.StartError](err)
	if !ok || start.Stage != worlds.StartStageAdmission || !errors.Is(start.Cause, worlds.ErrStartHookDisabled) {
		t.Fatalf("start refusal = %v, want a *StartError wrapping ErrStartHookDisabled", err)
	}
}

type refusingQueue struct {
	*testsupport.AppendOnlyWorld
	refuse worlds.RunID
	cause  error
}

func (q refusingQueue) Queue(ctx context.Context, input worlds.QueueParams) (worlds.QueueResult, error) {
	if input.Message.RunID() == q.refuse {
		return worlds.QueueResult{}, q.cause
	}
	return q.AppendOnlyWorld.Queue(ctx, input)
}

func (q refusingQueue) QueueBatch(ctx context.Context, input worlds.QueueBatchParams) ([]worlds.QueueBatchResult, error) {
	return worlds.QueueEach(ctx, q.Queue, input), nil
}
