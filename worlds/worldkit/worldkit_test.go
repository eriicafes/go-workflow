package worldkit_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/eriicafes/go-workflow/internal/devalue"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/internal/webhook"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/worldkit"
)

func TestWithHealthCheckAnswersTheHealthQuery(t *testing.T) {
	handler := worldkit.WithHealthCheck(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTeapot)
	}))
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/.well-known/workflow/v1/flow?__health", nil))
	var body map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if recorder.Code != http.StatusOK || recorder.Header().Get("Content-Type") != "application/json" || recorder.Header().Get("Access-Control-Allow-Origin") != "*" ||
		len(body) != 3 || body["healthy"] != true || body["endpoint"] != "/.well-known/workflow/v1/flow" || body["specVersion"] != float64(worlds.SpecVersion) {
		t.Fatalf("health = %d %v %s", recorder.Code, recorder.Header(), recorder.Body)
	}
	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodOptions, "/.well-known/workflow/v1/flow?__health", nil))
	if recorder.Code != http.StatusNoContent {
		t.Fatalf("preflight = %d", recorder.Code)
	}
	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/.well-known/workflow/v1/flow", nil))
	if recorder.Code != http.StatusTeapot {
		t.Fatalf("flow request = %d, want the wrapped handler's", recorder.Code)
	}
}

func TestWebhookURLIsTheSDKRoute(t *testing.T) {
	if got := webhook.URL("https://app.example.com/base/", "a b"); got != "https://app.example.com/base/.well-known/workflow/v1/webhook/a%20b" {
		t.Fatalf("WebhookURL = %q", got)
	}
}

func TestWebhookOnlyResumesWebhooks(t *testing.T) {
	world := testsupport.New(t, nil, testsupport.HoldQueue())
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
		data, err := worlds.MarshalEventData(worlds.EventTypeHookCreated, worlds.DataHookCreated{Token: token, IsWebhook: webhook, Metadata: encoded})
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
	createHook("hook_static", "static", true, webhook.Metadata{Response: &webhook.Response{Status: http.StatusCreated, Header: http.Header{"X-Webhook": {"static"}}, Body: &devalue.StreamRef{BodyInit: []byte("ack")}}})

	handler := http.NewServeMux()
	handler.Handle(worldkit.WebhookPath+"{token}", worldkit.Webhook(world))
	serve := func(method, token string, body []byte) *httptest.ResponseRecorder {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(method, worldkit.WebhookPath+token, bytes.NewReader(body)))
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
		worldkit.WebhookPath + "static":           http.StatusCreated,
		"/prod" + worldkit.WebhookPath + "static": http.StatusCreated,
		worldkit.WebhookPath + "static/":          http.StatusNotFound,
		worldkit.WebhookPath + "static/extra":     http.StatusNotFound,
		"/hooks/static":                           http.StatusNotFound,
		"/static":                                 http.StatusNotFound,
	} {
		response := httptest.NewRecorder()
		worldkit.Webhook(world).ServeHTTP(response, httptest.NewRequest(http.MethodPost, path, nil))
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
		var request webhook.Request
		// The URL is absolute, as a Request's is.
		if err := worlds.DecodePayload(worlds.DecodeHookReceived(event.Data), nil, &request); err != nil || request.Method != http.MethodPatch || request.Body == nil || request.URL != "http://example.com"+worldkit.WebhookPath+"public" {
			t.Fatalf("request = %+v err=%v", request, err)
		}
		body, err := webhook.ReadByteStream(ctx, world, runWebhook, *request.Body)
		if err != nil || string(body) != "payload" {
			t.Fatalf("body = %q err=%v", body, err)
		}
		requests++
	}
	if requests != 2 {
		t.Fatalf("requests = %d", requests)
	}
}

// runWebhook is a run ID minted when the tests start, as a World requires
// of a new run.
var runWebhook = worlds.NewRunID()
