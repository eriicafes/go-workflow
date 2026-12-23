package rpc_test

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/eriicafes/go-workflow/internal/localtest"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/rpc"
	"github.com/fxamacker/cbor/v2"
)

func TestRootPrefixServesTheClientRoutesAtTheRoot(t *testing.T) {
	world := localtest.New(t, nil)
	defer world.Close()
	response := httptest.NewRecorder()
	rpc.Handler(world, "/").ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/rpc", nil))
	if response.Code == http.StatusNotFound {
		t.Fatalf("POST /rpc = %d, want the RPC", response.Code)
	}
}

func TestCBORRPCAndDefaultPrefix(t *testing.T) {
	world := localtest.New(t, nil)
	handler := rpc.Handler(world, "")
	data, err := worlds.RunCreatedData(worlds.EventRunCreatedRequest{RunID: runRpc, WorkflowName: "rpc"})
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
