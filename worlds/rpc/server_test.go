package rpc_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/rpc"
	"github.com/fxamacker/cbor/v2"
)

func TestRootPrefixServesTheClientRoutesAtTheRoot(t *testing.T) {
	world := testsupport.New(t, nil)
	defer world.Close()
	response := httptest.NewRecorder()
	rpc.Handler(world, "/").ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/rpc", nil))
	if response.Code == http.StatusNotFound {
		t.Fatalf("POST /rpc = %d, want the RPC", response.Code)
	}
}

func TestCBORRPCAndDefaultPrefix(t *testing.T) {
	world := testsupport.New(t, nil)
	handler := rpc.Handler(world, "")
	data, err := runCreatedJSON(worlds.EventRunCreatedRequest{RunID: runRpc, WorkflowName: "rpc"})
	if err != nil {
		t.Fatal(err)
	}
	input, err := cbor.Marshal(map[string]any{"runId": runRpc, "event": worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCreated, Data: data}})
	if err != nil {
		t.Fatal(err)
	}
	body, err := cbor.Marshal(rpcRequest{Method: "events.create", Input: input})
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, httpPrefix+"/rpc", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/cbor")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	var envelope rpcResponse
	if err := cbor.Unmarshal(response.Body.Bytes(), &envelope); err != nil {
		t.Fatal(err)
	}
	if envelope.Error != nil {
		t.Fatal(envelope.Error)
	}
	var result struct {
		Event *worlds.Event
		Run   *worlds.Run
	}
	if err := cbor.Unmarshal(envelope.Output, &result); err != nil {
		t.Fatal(err)
	}
	if result.Event == nil || result.Event.EventID != worlds.EventIDForSlot(1) || result.Run == nil || result.Run.RunID != runRpc {
		t.Fatalf("result=%#v", result)
	}

	request = httptest.NewRequest(http.MethodPost, httpPrefix+"/rpc", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/cbor")
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	assertRPCError(t, response, "conflict")

	body, err = cbor.Marshal(rpcRequest{Method: "world.spec"})
	if err != nil {
		t.Fatal(err)
	}
	request = httptest.NewRequest(http.MethodPost, httpPrefix+"/rpc", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/cbor")
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("spec status=%d body=%s", response.Code, response.Body.String())
	}
	if err := cbor.Unmarshal(response.Body.Bytes(), &envelope); err != nil {
		t.Fatal(err)
	}
	if envelope.Error != nil {
		t.Fatal(envelope.Error)
	}
	var spec worlds.Spec
	if err := cbor.Unmarshal(envelope.Output, &spec); err != nil {
		t.Fatal(err)
	}
	if spec.RPCVersion != worlds.RPCVersion || spec.SpecVersion != worlds.SpecVersionLocks || !spec.Features.Analytics || !spec.Features.SetAttributes ||
		!spec.Features.Usage || !spec.Features.StreamRead || spec.Features.Manifest || spec.Capabilities.HookRetention == nil {
		t.Fatalf("spec=%#v", spec)
	}
}

const httpPrefix = "/v1/workflow"

type rpcRequest struct {
	Method     string          `cbor:"method"`
	Input      cbor.RawMessage `cbor:"input"`
	RPCVersion *int            `cbor:"rpcVersion,omitempty"`
}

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

// runStepCancel is a run ID minted when the tests start, as a World requires

// of a new run.

// remoteVectors returns the World Remote vectors of kind, read from
// WORLD_REMOTE_VECTORS or the workflow-sdk-native checkout beside this
// module.
func remoteVectors(t *testing.T, kind string) map[string]map[string]any {
	t.Helper()
	directory := os.Getenv("WORLD_REMOTE_VECTORS")
	if directory == "" {
		directory = filepath.Join("..", "..", "workflow-sdk-native", "spec", "vectors", "world-remote")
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

func TestRemoteVectorScripts(t *testing.T) {
	for file, vector := range remoteVectors(t, "remoteScript") {
		t.Run(file, func(t *testing.T) {
			world := testsupport.New(t, nil, testsupport.HoldQueue())
			defer world.Close()
			handler := rpc.Handler(world, "")
			vars := map[string]any{}
			for index, step := range vector["script"].([]any) {
				step := step.(map[string]any)
				call := step["call"].(map[string]any)
				request := map[string]any{"method": call["method"]}
				if input, ok := call["input"]; ok {
					request["input"] = vectorValue(substitute(input, vars))
				}
				if version, ok := call["rpcVersion"]; ok {
					request["rpcVersion"] = int(version.(float64))
				}
				body, err := cbor.Marshal(request)
				if err != nil {
					t.Fatal(err)
				}
				httpRequest := httptest.NewRequest(http.MethodPost, httpPrefix+"/rpc", bytes.NewReader(body))
				httpRequest.Header.Set("Content-Type", rpc.RPCContentType)
				response := httptest.NewRecorder()
				handler.ServeHTTP(response, httpRequest)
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

func TestRemoteVectorWireDecodes(t *testing.T) {
	for file, vector := range remoteVectors(t, "remoteWire") {
		t.Run(file, func(t *testing.T) {
			encoded, err := hex.DecodeString(vector["cbor"].(string))
			if err != nil {
				t.Fatal(err)
			}
			var decoded any
			if err := cbor.Unmarshal(encoded, &decoded); err != nil {
				t.Fatal(err)
			}
			matchVector(t, "value", vector["value"], decoded, map[string]any{})
		})
	}
}

func TestRemoteVectorEventsFeed(t *testing.T) {
	vectors := remoteVectors(t, "remoteEventsFeed")
	if len(vectors) != 3 {
		t.Fatalf("%d event feed vectors", len(vectors))
	}
	for file, vector := range vectors {
		t.Run(file, func(t *testing.T) {
			var reads []io.Reader
			for _, read := range vector["reads"].([]any) {
				data, err := hex.DecodeString(read.(string))
				if err != nil {
					t.Fatal(err)
				}
				reads = append(reads, bytes.NewReader(data))
			}
			var got []map[string]any
			err := rpc.ReadFeedFrames(io.MultiReader(reads...), func(event worlds.Event) {
				got = append(got, map[string]any{"eventId": string(event.EventID), "eventType": string(event.EventType)})
			})
			expect := asMap(vector["expect"])
			var want []map[string]any
			for _, event := range expect["events"].([]any) {
				want = append(want, asMap(event))
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("events = %v, want %v", got, want)
			}
			switch expect["end"] {
			case "end":
				if !errors.Is(err, rpc.ErrFeedEnded) {
					t.Fatalf("err = %v", err)
				}
			case "cutOff":
				if !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("err = %v", err)
				}
			case "error":
				if asMap(expect["error"])["sentinel"] != "run_not_found" || !errors.Is(err, worlds.ErrRunNotFound) {
					t.Fatalf("err = %v, want %v", err, expect["error"])
				}
			default:
				t.Fatalf("end %v", expect["end"])
			}
		})
	}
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
		if inner, ok := value["$json"]; ok {
			data, _ := json.Marshal(inner)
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
		if inner, ok := want["$json"]; ok {
			var decoded any
			if err := json.Unmarshal(asBytes(got), &decoded); err != nil {
				t.Errorf("%s: %q is not JSON", where, asBytes(got))
				return
			}
			matchVector(t, where, inner, decoded, vars)
			return
		}
		if text, ok := want["$time"].(string); ok {
			at, _ := time.Parse(time.RFC3339Nano, text)
			if gotTime, ok := got.(time.Time); !ok || !gotTime.Equal(at) {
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

func TestSpecDescribesTheWorldAndTheServer(t *testing.T) {
	world := testsupport.New(t, nil)
	defer world.Close()
	manifest := worlds.Functions{Workflows: map[string]worlds.WorkflowFunction{"workflow//example.com/app//Order": {}}}.Manifest()
	handler := rpc.Handler(world, "", rpc.WithManifest(manifest))

	var spec worlds.Spec
	if err := cbor.Unmarshal(rpcOutput(t, handler, "world.spec", nil), &spec); err != nil {
		t.Fatal(err)
	}
	capabilities := world.Capabilities()
	if spec.RPCVersion != worlds.RPCVersion || spec.SpecVersion != worlds.SpecVersionLocks || spec.DeploymentID != world.DeploymentID() {
		t.Fatalf("spec = %#v", spec)
	}
	if !spec.Features.Manifest || !spec.Features.StreamRead || !spec.Features.Usage {
		t.Fatalf("features = %#v", spec.Features)
	}
	if !reflect.DeepEqual(spec.Capabilities, capabilities) {
		t.Fatalf("capabilities = %#v, want %#v", spec.Capabilities, capabilities)
	}

	var served worlds.Manifest
	if err := cbor.Unmarshal(rpcOutput(t, handler, "client.manifest", nil), &served); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(served, manifest) {
		t.Fatalf("manifest = %#v, want %#v", served, manifest)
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

func TestClientManifestIsUnsupportedWithoutAManifest(t *testing.T) {
	assertRPCError(t, rpcResponseOf(t, rpc.Handler(testsupport.New(t, nil), ""), "client.manifest", nil), "unimplemented")
}

func TestManifestListsFunctionsByPackage(t *testing.T) {
	manifest := worlds.Functions{
		Workflows: map[string]worlds.WorkflowFunction{
			"workflow//example.com/app/flows//Order": {},
			"custom":                                 {},
		},
		Steps: map[string]worlds.StepFunction{
			"step//example.com/app/flows//Publish.func1": {},
		},
	}.Manifest()
	order := manifest.Workflows["example.com/app/flows"]["Order"]
	if order.WorkflowID != "workflow//example.com/app/flows//Order" || order.Graph.Nodes == nil || order.Graph.Edges == nil {
		t.Fatalf("Order = %#v", order)
	}
	if step := manifest.Steps["example.com/app/flows"]["Publish.func1"]; step.StepID != "step//example.com/app/flows//Publish.func1" {
		t.Fatalf("steps = %#v", manifest.Steps)
	}
	if custom := manifest.Workflows["custom"]["custom"]; custom.WorkflowID != "custom" {
		t.Fatalf("workflows = %#v", manifest.Workflows)
	}
}

func TestRunUsageCountsEventsByTypeStepAndHook(t *testing.T) {
	ctx := context.Background()
	world := testsupport.New(t, nil)
	defer world.Close()
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "usage", Input: []byte(`"AQID"`)}); err != nil {
		t.Fatal(err)
	}
	for _, event := range []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeRunStarted},
		{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_a", Data: jsonData(worlds.EventTypeStepCreated, `{"stepName":"fetch","input":"AQIDBA=="}`)},
		{EventType: worlds.EventTypeStepStarted, CorrelationID: "step_a", Data: jsonData(worlds.EventTypeStepStarted, `{}`)},
		{EventType: worlds.EventTypeStepRetrying, CorrelationID: "step_a", Data: jsonData(worlds.EventTypeStepRetrying, `{"error":"AQ=="}`)},
		{EventType: worlds.EventTypeStepStarted, CorrelationID: "step_a", Data: jsonData(worlds.EventTypeStepStarted, `{}`)},
		{EventType: worlds.EventTypeStepCompleted, CorrelationID: "step_a", Data: jsonData(worlds.EventTypeStepCompleted, `{"result":"AQI="}`)},
		{EventType: worlds.EventTypeHookCreated, CorrelationID: "hook_a", Data: jsonData(worlds.EventTypeHookCreated, `{"token":"tok"}`)},
		{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_a", Data: jsonData(worlds.EventTypeWaitCreated, `{"resumeAt":"2030-01-01T00:00:00Z"}`)},
	} {
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: event}); err != nil {
			t.Fatalf("%s: %v", event.EventType, err)
		}
	}
	if err := world.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiParams{RunID: runID, Name: "out", Chunks: [][]byte{[]byte("abc"), []byte("de")}}); err != nil {
		t.Fatal(err)
	}

	var usage worlds.RunUsageAggregates
	if err := cbor.Unmarshal(rpcOutput(t, rpc.Handler(world, ""), "analytics.usage.getRun", worlds.AnalyticsRunsGetParams{RunID: runID}), &usage); err != nil {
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
	response := rpcResponseOf(t, rpc.Handler(testsupport.New(t, nil), ""), "analytics.usage.getRun", worlds.AnalyticsRunsGetParams{RunID: worlds.NewRunID()})
	assertRPCError(t, response, "not_found")
}

func TestStreamReadSendsChunksAsTheyArriveAndEnds(t *testing.T) {
	ctx := context.Background()
	world := testsupport.New(t, nil)
	defer world.Close()
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "stream"}); err != nil {
		t.Fatal(err)
	}
	if err := world.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiParams{RunID: runID, Name: "out", Chunks: [][]byte{[]byte("a"), []byte("b")}}); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(rpc.Handler(world, ""))
	defer server.Close()

	response, err := http.Get(server.URL + httpPrefix + "/runs/" + string(runID) + "/streams/out?startIndex=1")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	frames := make(chan streamFrame)
	go readStreamFrames(t, response.Body, frames)

	if frame := <-frames; frame.meta["type"] != "chunks" || frame.meta["index"] != uint64(1) || !reflect.DeepEqual(frame.chunks, [][]byte{[]byte("b")}) {
		t.Fatalf("first frame = %#v", frame)
	}
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: runID, Name: "out", Chunk: []byte("c")}); err != nil {
		t.Fatal(err)
	}
	if frame := <-frames; frame.meta["type"] != "chunks" || frame.meta["index"] != uint64(2) || !reflect.DeepEqual(frame.chunks, [][]byte{[]byte("c")}) {
		t.Fatalf("live frame = %#v", frame)
	}
	if err := world.StreamsClose(ctx, worlds.StreamsCloseParams{RunID: runID, Name: "out"}); err != nil {
		t.Fatal(err)
	}
	select {
	case frame := <-frames:
		if frame.meta["type"] != "end" {
			t.Fatalf("last frame = %#v", frame)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no end frame")
	}
}

func TestTheEventFeedSendsARunsEvents(t *testing.T) {
	world := testsupport.New(t, nil, testsupport.WithEventsFeed())
	ctx := context.Background()
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "feed"}); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(rpc.Handler(world, ""))
	defer server.Close()
	response, err := http.Get(server.URL + "/v1/workflow/runs/" + string(runID) + "/events?afterSlot=1")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}}); err != nil {
		t.Fatal(err)
	}
	meta, err := readFramePart(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	body, err := readFramePart(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	var header struct{ Type string }
	if err := cbor.Unmarshal(meta, &header); err != nil || header.Type != "events" {
		t.Fatalf("meta = %v, err = %v", header, err)
	}
	var events []map[string]any
	if err := cbor.Unmarshal(body, &events); err != nil || len(events) != 1 || events[0]["eventId"] != string(worlds.EventIDForSlot(2)) || events[0]["eventType"] != "run_started" {
		t.Fatalf("events = %v, err = %v", events, err)
	}
}

func TestTheEventFeedOfAWorldWithoutOneAnswersAnError(t *testing.T) {
	server := httptest.NewServer(rpc.Handler(testsupport.New(t, nil), ""))
	defer server.Close()
	response, err := http.Get(server.URL + "/v1/workflow/runs/wrun_1/events")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	err = rpc.ReadFeedFrames(response.Body, func(worlds.Event) { t.Error("an event") })
	if !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("err = %v", err)
	}
}

func TestTheFeedIsListedOnlyBesideTheStreamRead(t *testing.T) {
	world := testsupport.New(t, nil, testsupport.WithEventsFeed())
	var spec worlds.Spec
	if err := cbor.Unmarshal(rpcOutput(t, rpc.Handler(world, ""), "world.spec", nil), &spec); err != nil || !spec.Features.EventsFeed {
		t.Fatalf("features = %#v, err = %v", spec.Features, err)
	}
	if err := cbor.Unmarshal(rpcOutput(t, rpc.RPCOnlyHandler(world), "world.spec", nil), &spec); err != nil || spec.Features.EventsFeed {
		t.Fatalf("features = %#v, err = %v", spec.Features, err)
	}
}

func TestUnlistedBatchesAreUnknownMethods(t *testing.T) {
	handler := rpc.Handler(testsupport.New(t, nil), "")
	response := rpcResponseOf(t, handler, "runs.cancelMany", map[string]any{"runIds": []string{"wrun_1"}})
	assertRPCError(t, response, "invalid_argument")
}

func TestStreamReadNeedsTheClientToken(t *testing.T) {
	handler := rpc.Handler(testsupport.New(t, nil), "", rpc.WithClientToken("secret"))
	request := httptest.NewRequest(http.MethodGet, httpPrefix+"/runs/wrun_x/streams/out", nil)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d", response.Code)
	}
}

type streamFrame struct {
	meta   map[string]any
	chunks [][]byte
}

func readStreamFrames(t *testing.T, body io.Reader, frames chan<- streamFrame) {
	defer close(frames)
	for {
		meta, err := readFramePart(body)
		if err != nil {
			return
		}
		data, err := readFramePart(body)
		if err != nil {
			return
		}
		var frame streamFrame
		if err := cbor.Unmarshal(meta, &frame.meta); err != nil {
			t.Error(err)
			return
		}
		for len(data) >= 4 {
			size := binary.BigEndian.Uint32(data)
			frame.chunks = append(frame.chunks, data[4:4+size])
			data = data[4+size:]
		}
		if frame.meta["type"] != "ping" {
			frames <- frame
		}
	}
}

func readFramePart(body io.Reader) ([]byte, error) {
	var size [4]byte
	if _, err := io.ReadFull(body, size[:]); err != nil {
		return nil, err
	}
	part := make([]byte, binary.BigEndian.Uint32(size[:]))
	_, err := io.ReadFull(body, part)
	return part, err
}

func rpcResponseOf(t *testing.T, handler http.Handler, method string, input any) *httptest.ResponseRecorder {
	t.Helper()
	var encoded []byte
	if input != nil {
		var err error
		if encoded, err = cbor.Marshal(input); err != nil {
			t.Fatal(err)
		}
	}
	body, err := cbor.Marshal(rpcRequest{Method: method, Input: encoded})
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, httpPrefix+"/rpc", bytes.NewReader(body))
	request.Header.Set("Content-Type", rpc.RPCContentType)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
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
