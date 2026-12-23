package rpc_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/eriicafes/go-workflow/internal/localtest"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/rpc"
	"github.com/fxamacker/cbor/v2"
)

func TestWebhookURLIsTheSDKRoute(t *testing.T) {
	if got := rpc.WebhookURL("https://app.example.com/base/", "a b"); got != "https://app.example.com/base/.well-known/workflow/v1/webhook/a%20b" {
		t.Fatalf("WebhookURL = %q", got)
	}
}

func TestWebhookHandlerOnlyResumesWebhooks(t *testing.T) {
	world := localtest.NewManual(t)
	defer world.Close()
	ctx := context.Background()
	_, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runWebhook, WorkflowName: "webhook"})
	if err != nil {
		t.Fatal(err)
	}
	createHook := func(id, token string, webhook bool, metadata any) {
		var encoded []byte
		if metadata != nil {
			if encoded, err = worlds.EncodePayload(metadata, worlds.PayloadOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		data, err := json.Marshal(worlds.DataHookCreated{Token: token, IsWebhook: webhook, Metadata: encoded})
		if err != nil {
			t.Fatal(err)
		}
		_, err = world.EventsCreate(ctx, worlds.EventsCreateParams{
			RunID: runWebhook,
			Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: id, Data: data},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	createHook("hook_public", "public", true, nil)
	createHook("hook_internal", "internal", false, nil)
	createHook("hook_static", "static", true, rpc.WebhookMetadata{Response: &rpc.WebhookResponse{Status: http.StatusCreated, Header: http.Header{"X-Webhook": {"static"}}, Body: &rpc.StreamRef{BodyInit: []byte("ack")}}})

	handler := rpc.HTTPHandler(world, "")
	serve := func(method, token string, body []byte) *httptest.ResponseRecorder {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(method, rpc.WebhookPath+token, bytes.NewReader(body)))
		return response
	}
	for range 2 {
		if response := serve(http.MethodPatch, "public", []byte("payload")); response.Code != http.StatusAccepted {
			t.Fatalf("public webhook response = %d %s", response.Code, response.Body)
		}
		if response := serve(http.MethodPost, "static", nil); response.Code != http.StatusCreated || response.Header().Get("X-Webhook") != "static" || response.Body.String() != "ack" {
			t.Fatalf("static webhook response = %d, header=%q, body=%q", response.Code, response.Header().Get("X-Webhook"), response.Body.String())
		}
	}
	if response := serve(http.MethodGet, "internal", nil); response.Code != http.StatusNotFound {
		t.Fatalf("regular hook response = %d", response.Code)
	}
	// Mounted without a {token} wildcard, the handler reads the token after
	// WebhookPath under any prefix, and refuses any other path.
	for path, code := range map[string]int{
		rpc.WebhookPath + "static":           http.StatusCreated,
		"/prod" + rpc.WebhookPath + "static": http.StatusCreated,
		rpc.WebhookPath + "static/":          http.StatusNotFound,
		rpc.WebhookPath + "static/extra":     http.StatusNotFound,
		"/hooks/static":                      http.StatusNotFound,
		"/static":                            http.StatusNotFound,
	} {
		response := httptest.NewRecorder()
		rpc.WebhookHandler(world).ServeHTTP(response, httptest.NewRequest(http.MethodPost, path, nil))
		if response.Code != code {
			t.Fatalf("POST %s = %d, want %d", path, response.Code, code)
		}
	}

	// Each request resumed the hook with a Request, its body written to a
	// byte stream of the run.
	events, err := world.EventsListByCorrelationID(ctx, worlds.EventsListByCorrelationIDParams{RunID: runWebhook, CorrelationID: "hook_public"})
	if err != nil {
		t.Fatal(err)
	}
	requests := 0
	for _, event := range events.Data {
		if event.EventType != worlds.EventTypeHookReceived {
			continue
		}
		var request rpc.WebhookRequest
		// The URL is absolute, as a Request's is.
		if err := worlds.DecodePayload(worlds.DecodeHookReceived(event.Data), nil, &request); err != nil || request.Method != http.MethodPatch || request.Body == nil || request.URL != "http://example.com"+rpc.WebhookPath+"public" {
			t.Fatalf("request = %+v err=%v", request, err)
		}
		body, err := rpc.ReadByteStream(ctx, world, runWebhook, *request.Body)
		if err != nil || string(body) != "payload" {
			t.Fatalf("body = %q err=%v", body, err)
		}
		requests++
	}
	if requests != 2 {
		t.Fatalf("requests = %d", requests)
	}
}

func TestRootPrefixServesTheClientRoutesAtTheRoot(t *testing.T) {
	if got := rpc.HTTPPrefixPath("/"); got != "" {
		t.Fatalf("HTTPPrefixPath(/) = %q, want the root", got)
	}
	world := localtest.New(t, nil)
	defer world.Close()
	response := httptest.NewRecorder()
	rpc.HTTPHandler(world, "/").ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/rpc", nil))
	if response.Code == http.StatusNotFound {
		t.Fatalf("POST /rpc = %d, want the RPC", response.Code)
	}
}

func TestCBORRPCAndDefaultPrefix(t *testing.T) {
	world := localtest.New(t, nil)
	handler := rpc.HTTPHandler(world, "")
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

var runWebhook = worlds.NewRunID()

// scriptedStartWorld answers a start's EventsCreateRun and Queue calls with

// the errors scripted for them, in order, and then as the World would.

var runRpc = worlds.NewRunID()

// runStepCancel is a run ID minted when the tests start, as a World requires

// of a new run.
