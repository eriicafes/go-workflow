package rpc_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds/rpc"

	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/fxamacker/cbor/v2"
)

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
