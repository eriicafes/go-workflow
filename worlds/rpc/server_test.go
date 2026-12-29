package rpc

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/internal/nativecore/nativecoretest"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	"github.com/fxamacker/cbor/v2"
)

// The method is what follows the last /rpc/, so a server works under any
// base path, and one a mux strips nothing from.
func TestTheServerServesUnderAnyBasePath(t *testing.T) {
	world := testsupport.New(t, nil)
	defer world.Close()
	for _, base := range []string{"", httpPrefix, "/internal/rpc/nested"} {
		server := httptest.NewServer(NewServer(world))
		spec, err := NewClient(server.URL + base + "/").Spec(context.Background())
		server.Close()
		if err != nil || spec.DeploymentID != world.DeploymentID() {
			t.Errorf("base %q: spec = %#v, %v", base, spec, err)
		}
	}
}

func TestTheServerRefusesOtherRequests(t *testing.T) {
	handler := NewServer(testsupport.New(t, nil))
	for _, test := range []struct {
		method, target string
		want           int
	}{
		{http.MethodPost, httpPrefix + "/rpc", http.StatusNotFound},
		{http.MethodPost, httpPrefix + "/other/world.spec", http.StatusNotFound},
		{http.MethodGet, httpPrefix + "/rpc/streams.read?name=out", http.StatusBadRequest},
	} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(test.method, test.target, nil))
		if response.Code != test.want {
			t.Errorf("%s %s = %d, want %d", test.method, test.target, response.Code, test.want)
		}
	}
	for _, method := range []string{http.MethodGet, http.MethodDelete} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(method, httpPrefix+"/rpc/world.spec", nil))
		assertRPCError(t, response, "invalid_argument")
	}
	assertRPCError(t, rpcResponseOf(t, handler, "", nil), "invalid_argument")
}

func TestACallWritesAnEvent(t *testing.T) {
	handler := NewServer(testsupport.New(t, nil))
	data, err := worlds.RunCreatedData(worlds.EventsCreateRunInput{RunID: runRpc, WorkflowName: "rpc"})
	if err != nil {
		t.Fatal(err)
	}
	input := map[string]any{"runId": runRpc, "event": worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCreated, Data: data}}
	var result struct {
		Event *worlds.Event
		Run   *worlds.Run
	}
	if err := cbor.Unmarshal(rpcOutput(t, handler, "events.create", input), &result); err != nil {
		t.Fatal(err)
	}
	if result.Event == nil || result.Event.EventID != worlds.EventIDForSlot(1) || result.Run == nil || result.Run.RunID != runRpc {
		t.Fatalf("result=%#v", result)
	}
	assertRPCError(t, rpcResponseOf(t, handler, "events.create", input), "conflict")
}

func TestRPCRejectsUnsupportedContentAndReportsEnvelopeErrors(t *testing.T) {
	handler := NewServer(testsupport.New(t, nil))
	call := func(method, contentType string, body []byte) *httptest.ResponseRecorder {
		request := httptest.NewRequest(http.MethodPost, httpPrefix+"/rpc/"+method, bytes.NewReader(body))
		request.Header.Set("Content-Type", contentType)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		return response
	}
	if response := call("runs.get", "application/json", []byte("{}")); response.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("unsupported content status = %d", response.Code)
	}
	if response := call("runs.get", "application/cbor", make([]byte, 8<<20+1)); response.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status over the limit = %d", response.Code)
	}
	assertRPCError(t, call("runs.get", "application/cbor", []byte("not cbor")), "invalid_argument")
	assertRPCError(t, call("unknown.method", "application/cbor", nil), "invalid_argument")
}

func TestRPCRejectsMismatchedRPCVersion(t *testing.T) {
	handler := NewServer(testsupport.New(t, nil))
	call := func(version string) *httptest.ResponseRecorder {
		request := newRPCRequest(t, "world.getDeploymentId", nil)
		if version != "" {
			request.Header.Set("X-Workflow-RPC-Version", version)
		}
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		return response
	}
	assertRPCError(t, call(strconv.Itoa(worlds.RPCVersion+1)), "invalid_argument")
	for _, version := range []string{"", strconv.Itoa(worlds.RPCVersion)} {
		var envelope rpcResponse
		if err := cbor.Unmarshal(call(version).Body.Bytes(), &envelope); err != nil || envelope.Error != nil {
			t.Fatalf("version %q: %v, %+v", version, err, envelope.Error)
		}
	}
}

func TestSpecDescribesTheWorld(t *testing.T) {
	world := testsupport.New(t, nil)
	defer world.Close()
	handler := NewServer(world)

	var spec worlds.Spec
	if err := cbor.Unmarshal(rpcOutput(t, handler, "world.spec", nil), &spec); err != nil {
		t.Fatal(err)
	}
	capabilities := world.Capabilities()
	if spec.RPCVersion != worlds.RPCVersion || spec.SpecVersion != worlds.SpecVersionLocks || spec.DeploymentID != world.DeploymentID() {
		t.Fatalf("spec = %#v", spec)
	}
	if !spec.Features.Analytics || !spec.Features.GetMany {
		t.Fatalf("features = %#v", spec.Features)
	}
	if !reflect.DeepEqual(spec.Capabilities, capabilities) {
		t.Fatalf("capabilities = %#v, want %#v", spec.Capabilities, capabilities)
	}

	// The capabilities travel in the Workflow SDK's names and shapes.
	var wire struct {
		Capabilities map[string]any `cbor:"capabilities"`
	}
	if err := cbor.Unmarshal(rpcOutput(t, handler, "world.spec", nil), &wire); err != nil {
		t.Fatal(err)
	}
	if retention, ok := wire.Capabilities["hookRetention"].(map[any]any); !ok || retention["active"] != true {
		t.Fatalf("capabilities = %#v", wire.Capabilities)
	}
	if wire.Capabilities["inBandFence"] != true || wire.Capabilities["hookForceClaim"] != true {
		t.Fatalf("capabilities = %#v", wire.Capabilities)
	}
}

func TestTheServerNamesRunsForItsWorld(t *testing.T) {
	ctx := context.Background()
	client := newInMemoryClient(regionalWorld{testsupport.New(t, nil)})
	want := worlds.NewRunID()
	got, err := client.CreateRunID(ctx, want, "syd1")
	if err != nil || got != "syd1_"+want {
		t.Fatalf("CreateRunID = %q, %v, want the World's ID", got, err)
	}
	// A World without regions keeps the ID it is given.
	plain := newInMemoryClient(testsupport.New(t, nil))
	if got, err := plain.CreateRunID(ctx, want, ""); err != nil || got != want {
		t.Fatalf("CreateRunID = %q, %v, want %q", got, err, want)
	}
}

func TestMethodsTheWorldLacksAreUnsupported(t *testing.T) {
	handler := NewServer(bareWorld{testsupport.New(t, nil)})
	for method, input := range map[string]any{
		"runs.getMany":        map[string]any{"runIds": []string{"wrun_1"}},
		"runs.cancelMany":     map[string]any{"runIds": []string{"wrun_1"}},
		"events.createBatch":  map[string]any{"runId": "wrun_1", "events": []any{}},
		"analytics.runs.list": map[string]any{},
		"locks.tick":          map[string]any{},
	} {
		t.Run(method, func(t *testing.T) {
			assertRPCError(t, rpcResponseOf(t, handler, method, input), "unimplemented")
		})
	}
	assertRPCError(t, rpcResponseOf(t, handler, "runs.unknown", map[string]any{}), "invalid_argument")
}

func TestRPCCapsWaits(t *testing.T) {
	world := &recordingWaitWorld{AppendOnlyWorld: testsupport.New(t, nil)}
	defer world.Close()
	if _, err := world.EventsCreateRun(context.Background(), worlds.EventsCreateRunInput{RunID: runWait, WorkflowName: "rpc"}); err != nil {
		t.Fatal(err)
	}
	handler := NewServer(world)
	callRPC(t, handler, "runs.waitForTerminalStatus", worlds.RunsWaitForTerminalStatusInput{RunID: runWait, Timeout: time.Hour})
	callRPC(t, handler, "streams.getChunks", worlds.StreamsGetChunksInput{RunID: runWait, Name: "s", Wait: time.Hour})
	if world.timeout != 30*time.Second || world.wait != 30*time.Second {
		t.Fatalf("timeout = %s, wait = %s, want 30s each", world.timeout, world.wait)
	}
}

func TestRPCDeletesRunData(t *testing.T) {
	ctx := context.Background()
	world := testsupport.New(t, nil, testsupport.HoldQueue())
	client := newInMemoryClient(world)
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runDelete, WorkflowName: "wf", Input: []byte(`"input"`)}); err != nil {
		t.Fatal(err)
	}
	for _, eventType := range []worlds.EventType{worlds.EventTypeRunStarted, worlds.EventTypeRunCancelled} {
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runDelete, Event: worlds.EventsCreateRequest{EventType: eventType}}); err != nil {
			t.Fatal(err)
		}
	}
	result, err := client.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyInput{RunIDs: []worlds.RunID{runDelete, "wrun_missing"}})
	want := worlds.RunsDeleteDataManyResult{
		Summary: worlds.DeleteDataSummary{Requested: 2, Deleted: 1, NotFound: 1},
		Results: []worlds.RunsDeleteDataResult{{RunID: runDelete, Outcome: worlds.DeleteDataDeleted}, {RunID: "wrun_missing", Outcome: worlds.DeleteDataNotFound}},
	}
	if err != nil || result.Summary != want.Summary || len(result.Results) != 2 || result.Results[0] != want.Results[0] || result.Results[1] != want.Results[1] {
		t.Fatalf("delete = %+v, %v", result, err)
	}
	run, err := client.RunsGet(ctx, worlds.RunsGetInput{RunID: runDelete})
	if err != nil || run.ExpiredAt == nil || run.Input != nil {
		t.Fatalf("deleted run = %+v, %v", run, err)
	}
	if _, err := client.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyInput{}); !errors.Is(err, worlds.ErrDeleteDataInvalid) {
		t.Fatalf("empty delete error = %v", err)
	}
	unsupported := newInMemoryClient(noDeleteWorld{world})
	if _, err := unsupported.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyInput{RunIDs: []worlds.RunID{runDelete}}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("unsupported delete error = %v", err)
	}
}

func TestRPCQueueBatchCarriesEachItemsOutcome(t *testing.T) {
	manual := testsupport.New(t, nil, testsupport.HoldQueue())
	defer manual.Close()
	handler := NewServer(refusingQueue{AppendOnlyWorld: manual, refuse: "wrun_b", cause: &worlds.ThrottleError{}})
	output := rpcOutput(t, handler, "queue.queueBatch", worlds.QueueBatchInput{QueueName: worlds.WorkflowQueueName("w"), Items: []worlds.QueueBatchItem{
		{Message: worlds.QueuePayload{WorkflowInvoke: &worlds.WorkflowInvokePayload{RunID: "wrun_a"}}},
		{Message: worlds.QueuePayload{WorkflowInvoke: &worlds.WorkflowInvokePayload{RunID: "wrun_b"}}},
	}})
	// A refused item is part of the answer, not a failure of the request.
	var results []map[string]any
	if err := cbor.Unmarshal(output, &results); err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 || results[0]["messageId"] == "" || results[0]["error"] != nil || results[1]["messageId"] != "" || results[1]["error"] != "workflow: rate limited" || results[1]["retryable"] != true {
		t.Fatalf("results = %+v, want the first stored and the second refused retryably", results)
	}
}

func TestRPCUsesEventsGetAndAnalyticsWaitInterfaces(t *testing.T) {
	world := testsupport.New(t, nil)
	defer world.Close()
	ctx := context.Background()
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runRpcInterfaces, WorkflowName: "test"}); err != nil {
		t.Fatal(err)
	}
	dueAt := time.Now().Add(time.Minute).UTC()
	payload, err := protocol.Marshal(protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(dueAt.UnixMilli())})
	if err != nil {
		t.Fatal(err)
	}
	created, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runRpcInterfaces, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_rpc", Data: payload}})
	if err != nil {
		t.Fatal(err)
	}
	handler := NewServer(world)

	call := func(method string, input any, output any) {
		t.Helper()
		if err := cbor.Unmarshal(rpcOutput(t, handler, method, input), output); err != nil {
			t.Fatal(err)
		}
	}

	var event worlds.Event
	call("events.get", worlds.EventsGetInput{RunID: runRpcInterfaces, EventID: created.EventID}, &event)
	if event.EventID != created.EventID {
		t.Fatalf("event = %#v", event)
	}
	var waits worlds.PaginatedResponse[worlds.AnalyticsWait]
	call("analytics.waits.list", worlds.AnalyticsWaitsListInput{RunID: runRpcInterfaces}, &waits)
	if len(waits.Data) != 1 || waits.Data[0].WaitID != "wait_rpc" {
		t.Fatalf("waits = %#v", waits)
	}
}

func TestRunUsageCountsEventsByTypeStepAndHook(t *testing.T) {
	ctx := context.Background()
	world := testsupport.New(t, nil)
	defer world.Close()
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "usage", Input: []byte(`"AQID"`)}); err != nil {
		t.Fatal(err)
	}
	for _, event := range []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeRunStarted},
		{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_a", Data: marshalData(protocol.StepCreatedData{StepName: "fetch", Input: []byte{1, 2, 3, 4}})},
		{EventType: worlds.EventTypeStepStarted, CorrelationID: "step_a", Data: marshalData(protocol.StepStartedData{})},
		{EventType: worlds.EventTypeStepRetrying, CorrelationID: "step_a", Data: marshalData(protocol.StepResultData{Error: []byte{1}})},
		{EventType: worlds.EventTypeStepStarted, CorrelationID: "step_a", Data: marshalData(protocol.StepStartedData{})},
		{EventType: worlds.EventTypeStepCompleted, CorrelationID: "step_a", Data: marshalData(protocol.StepResultData{Result: []byte{1, 2}})},
		{EventType: worlds.EventTypeHookCreated, CorrelationID: "hook_a", Data: marshalData(protocol.HookCreatedData{Token: "tok", IsWebhook: true})},
		{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_a", Data: marshalData(protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(time.Date(2030, time.January, 1, 0, 0, 0, 0, time.UTC).UnixMilli())})},
	} {
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: event}); err != nil {
			t.Fatalf("%s: %v", event.EventType, err)
		}
	}
	if err := world.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiInput{RunID: runID, Name: "out", Chunks: [][]byte{[]byte("abc"), []byte("de")}}); err != nil {
		t.Fatal(err)
	}

	var usage worlds.RunUsageAggregates
	if err := cbor.Unmarshal(rpcOutput(t, NewServer(world), "analytics.usage.getRun", worlds.AnalyticsRunsGetInput{RunID: runID}), &usage); err != nil {
		t.Fatal(err)
	}
	if usage.RunID != runID || usage.WorkflowName != "usage" || usage.StreamBytes != 5 || usage.Calls.Wait != 1 {
		t.Fatalf("usage = %#v", usage)
	}
	if len(usage.StepGroups) != 1 {
		t.Fatalf("step groups = %#v", usage.StepGroups)
	}
	step := usage.StepGroups[0]
	if step.StepName == nil || *step.StepName != "fetch" || step.Steps != 1 || step.Events != 5 || step.Started != 2 ||
		step.Retries != 1 || step.Restarts != 1 || step.Bytes != 4+1+2 {
		t.Fatalf("step group = %#v", step)
	}
	if len(usage.HookGroups) != 1 || usage.HookGroups[0].Token == nil || *usage.HookGroups[0].Token != "tok" || usage.HookGroups[0].Events != 1 {
		t.Fatalf("hook groups = %#v", usage.HookGroups)
	}
	created := usage.EventGroups[0]
	if created.EventType != worlds.EventTypeRunCreated || created.Events != 1 || created.Bytes != int64(len(`"AQID"`)) {
		t.Fatalf("event groups = %#v", usage.EventGroups)
	}
}

func TestRunUsageOfAMissingRunIsNotFound(t *testing.T) {
	response := rpcResponseOf(t, NewServer(testsupport.New(t, nil)), "analytics.usage.getRun", worlds.AnalyticsRunsGetInput{RunID: worlds.NewRunID()})
	assertRPCError(t, response, "not_found")
}

func TestRemoteVectorScripts(t *testing.T) {
	for file, vector := range remoteVectors(t, "remoteScript") {
		t.Run(file, func(t *testing.T) {
			world := testsupport.New(t, nil, testsupport.HoldQueue())
			defer world.Close()
			handler := NewServer(world)
			vars := map[string]any{}
			for index, step := range vector["script"].([]any) {
				step := step.(map[string]any)
				call := step["call"].(map[string]any)
				var input any
				if value, ok := call["input"]; ok {
					input = vectorValue(substitute(value, vars))
				}
				request := newRPCRequest(t, call["method"].(string), input)
				if version, ok := call["rpcVersion"]; ok {
					request.Header.Set("X-Workflow-RPC-Version", fmt.Sprint(version))
				}
				response := httptest.NewRecorder()
				handler.ServeHTTP(response, request)
				var envelope map[string]any
				if err := cbor.Unmarshal(response.Body.Bytes(), &envelope); err != nil {
					t.Fatalf("step %d: %v", index, err)
				}
				where := fmt.Sprintf("step %d %s", index, call["method"])
				if want, ok := step["error"]; ok {
					if envelope["error"] == nil {
						t.Fatalf("%s: answered %v, want error %v", where, envelope["output"], want)
					}
					matchVector(t, where+" error", want, envelope["error"], vars)
					continue
				}
				if envelope["error"] != nil {
					t.Fatalf("%s: error %v", where, envelope["error"])
				}
				matchVector(t, where, step["output"], envelope["output"], vars)
			}
		})
	}
}

// TestMain compiles the native core before any test's deadline starts.
func TestMain(m *testing.M) { nativecoretest.Main(m) }

const httpPrefix = "/v1/workflow"

type rpcResponse struct {
	Output cbor.RawMessage `cbor:"output,omitempty"`
	Error  *struct {
		Code    string `cbor:"code"`
		Message string `cbor:"message"`
	} `cbor:"error,omitempty"`
}

// scriptedStartWorld answers a start's EventsCreateRun and Queue calls with
// the errors scripted for them, in order, and then as the World would.

var runRpc = worlds.NewRunID()

// newRPCRequest returns a call of method with input as its CBOR body, or with
// no body when input is nil.
func newRPCRequest(t *testing.T, method string, input any) *http.Request {
	t.Helper()
	var body []byte
	if input != nil {
		var err error
		if body, err = cbor.Marshal(input); err != nil {
			t.Fatal(err)
		}
	}
	request := httptest.NewRequest(http.MethodPost, httpPrefix+"/rpc/"+method, bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/cbor")
	return request
}

func rpcResponseOf(t *testing.T, handler http.Handler, method string, input any) *httptest.ResponseRecorder {
	t.Helper()
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, newRPCRequest(t, method, input))
	return response
}

func rpcOutput(t *testing.T, handler http.Handler, method string, input any) cbor.RawMessage {
	t.Helper()
	var envelope rpcResponse
	if err := cbor.Unmarshal(rpcResponseOf(t, handler, method, input).Body.Bytes(), &envelope); err != nil {
		t.Fatal(err)
	}
	if envelope.Error != nil {
		t.Fatalf("%s: %s %s", method, envelope.Error.Code, envelope.Error.Message)
	}
	return envelope.Output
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

// callRPC sends one RPC request to handler and decodes its output into a map
// keyed as the wire carries it.
func callRPC(t *testing.T, handler http.Handler, method string, input any) map[string]cbor.RawMessage {
	t.Helper()
	var output map[string]cbor.RawMessage
	if err := cbor.Unmarshal(rpcOutput(t, handler, method, input), &output); err != nil {
		t.Fatal(err)
	}
	return output
}

// createRunRPC creates the run input describes with an events.create RPC
// call of its run_created.
func createRunRPC(t *testing.T, handler http.Handler, input worlds.EventsCreateRunInput) map[string]cbor.RawMessage {
	t.Helper()
	data, err := worlds.RunCreatedData(input)
	if err != nil {
		t.Fatal(err)
	}
	event := worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCreated, Data: data}
	return callRPC(t, handler, "events.create", map[string]any{"runId": input.RunID, "event": event})
}

// marshalData returns value, an event's data as its protocol type, as a World
// holds it. Data already encoded, or none, is returned as it is.
func marshalData(value any) []byte {
	switch value := value.(type) {
	case nil:
		return nil
	case []byte:
		return value
	}
	data, err := protocol.Marshal(value)
	if err != nil {
		panic(err)
	}
	return data
}

// remoteVectors returns the World Remote vectors of kind, read from
// WORLD_REMOTE_VECTORS or the workflow-sdk-native checkout beside this
// module.
func remoteVectors(t *testing.T, kind string) map[string]map[string]any {
	t.Helper()
	directory := os.Getenv("WORLD_REMOTE_VECTORS")
	if directory == "" {
		directory = filepath.Join("..", "..", "..", "workflow-sdk-native", "spec", "vectors", "world-remote")
	}
	files, err := filepath.Glob(filepath.Join(directory, "*.json"))
	if err != nil || len(files) == 0 {
		t.Skipf("no World Remote vectors in %s", directory)
	}
	vectors := map[string]map[string]any{}
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		var vector map[string]any
		if err := json.Unmarshal(data, &vector); err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		if vector["kind"] == kind {
			vectors[filepath.Base(file)] = vector
		}
	}
	return vectors
}

// vectorValue returns the CBOR value a marked JSON vector value stands for.
func vectorValue(value any) any {
	switch value := value.(type) {
	case []any:
		items := make([]any, len(value))
		for i, item := range value {
			items[i] = vectorValue(item)
		}
		return items
	case map[string]any:
		if encoded, ok := value["$bytes"].(string); ok {
			data, _ := base64.StdEncoding.DecodeString(encoded)
			return data
		}
		if inner, ok := value["$data"]; ok {
			data, _ := protocol.Marshal(dataValue(inner))
			return data
		}
		if text, ok := value["$time"].(string); ok {
			at, _ := time.Parse(time.RFC3339Nano, text)
			return at
		}
		result := make(map[string]any, len(value))
		for key, item := range value {
			result[key] = vectorValue(item)
		}
		return result
	case float64:
		if value == float64(int64(value)) {
			return int64(value)
		}
		return value
	default:
		return value
	}
}

// dataValue returns a marked JSON vector value as event data holds it: its
// times are tag 1 times.
func dataValue(value any) any {
	switch value := vectorValue(value).(type) {
	case time.Time:
		return protocol.Timestamp(value.UnixMilli())
	case map[string]any:
		for key, item := range value {
			value[key] = dataValue(item)
		}
		return value
	case []any:
		for i, item := range value {
			value[i] = dataValue(item)
		}
		return value
	default:
		return value
	}
}

func substitute(value any, vars map[string]any) any {
	switch value := value.(type) {
	case []any:
		items := make([]any, len(value))
		for i, item := range value {
			items[i] = substitute(item, vars)
		}
		return items
	case map[string]any:
		if name, ok := value["$var"].(string); ok {
			return vars[name]
		}
		result := make(map[string]any, len(value))
		for key, item := range value {
			result[key] = substitute(item, vars)
		}
		return result
	default:
		return value
	}
}

// matchVector checks got against the expected vector value want: every key
// want names must match, and the markers match as the vectors describe.
func matchVector(t *testing.T, where string, want, got any, vars map[string]any) {
	t.Helper()
	switch want := want.(type) {
	case map[string]any:
		if _, ok := want["$any"]; ok {
			return
		}
		if name, ok := want["$capture"].(string); ok {
			vars[name] = got
			return
		}
		if name, ok := want["$var"].(string); ok {
			if !reflect.DeepEqual(got, vars[name]) {
				t.Errorf("%s: %v, want %s = %v", where, got, name, vars[name])
			}
			return
		}
		if _, ok := want["$bytes"]; ok {
			if !bytes.Equal(asBytes(got), vectorValue(want).([]byte)) {
				t.Errorf("%s: %q, want %q", where, asBytes(got), vectorValue(want))
			}
			return
		}
		if inner, ok := want["$data"]; ok {
			var decoded any
			if err := cbor.Unmarshal(asBytes(got), &decoded); err != nil {
				t.Errorf("%s: %q is not CBOR", where, asBytes(got))
				return
			}
			matchVector(t, where, inner, decoded, vars)
			return
		}
		if text, ok := want["$time"].(string); ok {
			at, _ := time.Parse(time.RFC3339Nano, text)
			if gotTime, ok := got.(time.Time); !ok || !gotTime.Round(time.Millisecond).Equal(at) {
				t.Errorf("%s: %v, want %s", where, got, text)
			}
			return
		}
		fields := asMap(got)
		if fields == nil {
			t.Errorf("%s: %#v, want a map", where, got)
			return
		}
		for key, item := range want {
			matchVector(t, where+"."+key, item, fields[key], vars)
		}
	case []any:
		items, _ := got.([]any)
		if len(items) != len(want) {
			t.Errorf("%s: %d items %v, want %d", where, len(items), got, len(want))
			return
		}
		for i, item := range want {
			matchVector(t, fmt.Sprintf("%s[%d]", where, i), item, items[i], vars)
		}
	case float64:
		if number, ok := asNumber(got); !ok || number != want {
			t.Errorf("%s: %v, want %v", where, got, want)
		}
	case nil:
		if got != nil {
			t.Errorf("%s: %v, want null", where, got)
		}
	default:
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: %#v, want %#v", where, got, want)
		}
	}
}

func asMap(value any) map[string]any {
	switch value := value.(type) {
	case map[string]any:
		return value
	case map[any]any:
		result := make(map[string]any, len(value))
		for key, item := range value {
			result[fmt.Sprint(key)] = item
		}
		return result
	}
	return nil
}

func asBytes(value any) []byte {
	switch value := value.(type) {
	case []byte:
		return value
	case string:
		return []byte(value)
	}
	return nil
}

func asNumber(value any) (float64, bool) {
	switch value := value.(type) {
	case uint64:
		return float64(value), true
	case int64:
		return float64(value), true
	case float64:
		return value, true
	case float32:
		return float64(value), true
	}
	return 0, false
}

var runRpcInterfaces = worlds.NewRunID()

var runWait = worlds.NewRunID()

var runDelete = worlds.NewRunID()

// recordingWaitWorld records the waits it is asked for.

type recordingWaitWorld struct {
	*testsupport.AppendOnlyWorld
	timeout, wait time.Duration
}

func (w *recordingWaitWorld) RunsWaitForTerminalStatus(ctx context.Context, input worlds.RunsWaitForTerminalStatusInput) (worlds.Run, error) {
	w.timeout = input.Timeout
	return w.AppendOnlyWorld.RunsGet(ctx, worlds.RunsGetInput{RunID: input.RunID})
}

func (w *recordingWaitWorld) StreamsGetChunks(ctx context.Context, input worlds.StreamsGetChunksInput) (worlds.StreamChunksResponse, error) {
	w.wait = input.Wait
	input.Wait = 0
	return w.AppendOnlyWorld.StreamsGetChunks(ctx, input)
}

// regionalWorld prefixes run IDs with their region.
type regionalWorld struct{ *testsupport.AppendOnlyWorld }

func (regionalWorld) CreateRunID(_ context.Context, id worlds.RunID, region worlds.Region) (worlds.RunID, error) {
	return worlds.RunID(region) + "_" + id, nil
}

func (w regionalWorld) Features() worlds.Features {
	features := w.AppendOnlyWorld.Features()
	features.RegionalRunIDs = true
	return features
}

// bareWorld is a World without optional members.
type bareWorld struct{ worlds.World }

func (bareWorld) Features() worlds.Features   { return worlds.Features{} }
func (bareWorld) Analytics() worlds.Analytics { return nil }

// noDeleteWorld is a World that does not delete run data.

type noDeleteWorld struct{ *testsupport.AppendOnlyWorld }

func (noDeleteWorld) RunsDeleteDataMany(context.Context, worlds.RunsDeleteDataManyInput) (worlds.RunsDeleteDataManyResult, error) {
	return worlds.RunsDeleteDataManyResult{}, errors.ErrUnsupported
}

type refusingQueue struct {
	*testsupport.AppendOnlyWorld
	refuse worlds.RunID
	cause  error
}

func (q refusingQueue) Queue(ctx context.Context, input worlds.QueueInput) (worlds.QueueResult, error) {
	if input.Message.RunID() == q.refuse {
		return worlds.QueueResult{}, q.cause
	}
	return q.AppendOnlyWorld.Queue(ctx, input)
}

func (q refusingQueue) QueueBatch(ctx context.Context, input worlds.QueueBatchInput) ([]worlds.QueueBatchResult, error) {
	return worlds.QueueEach(ctx, q.Queue, input), nil
}
