package remoteworld_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	remoteworld "github.com/eriicafes/go-workflow/worlds/remote"

	"github.com/eriicafes/go-workflow/worlds"
)

// remoteRequest is a request an Executor sent, as the app received it.
type remoteRequest struct {
	path   string
	header http.Header
	body   string
}

// remoteApp serves a flow route that records each request and answers with
// status and body.
func remoteApp(t *testing.T, status int, body string) (*httptest.Server, *[]remoteRequest) {
	t.Helper()
	var requests []remoteRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		requests = append(requests, remoteRequest{path: r.URL.Path, header: r.Header.Clone(), body: string(data)})
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(server.Close)
	return server, &requests
}

func TestExecutorSendsTheMessageAsAFlowRouteReadsIt(t *testing.T) {
	server, requests := remoteApp(t, http.StatusOK, `{"ok":true}`)
	message := `{"runId":"wrun_1","traceCarrier":{"traceparent":"00-x"},"stepId":"step_1","stepName":"step//./w//s","stepInput":{"input":{"__type":"Uint8Array","data":"AQID"}}}`
	var payload worlds.QueuePayload
	if err := json.Unmarshal([]byte(message), &payload); err != nil {
		t.Fatal(err)
	}
	created := time.Date(2026, 1, 2, 3, 4, 5, 6_000_000, time.UTC)
	meta := worlds.QueueMeta{QueueName: "__wkf_workflow_workflow//./workflows/a//a", MessageID: "msg_1", Attempt: 2, DeliveryCount: 3, CreatedAt: created}
	if _, err := (remoteworld.Executor{FlowURL: remoteworld.FlowURLString(server.URL), Token: "secret"}).Execute(context.Background(), nil, payload, meta); err != nil {
		t.Fatal(err)
	}
	got := (*requests)[0]
	if got.body != message {
		t.Fatalf("body = %s, want %s", got.body, message)
	}
	want := map[string]string{
		"Authorization":                "Bearer secret",
		"Content-Type":                 "application/json",
		"x-vqs-queue-name":             "__wkf_workflow_workflow//./workflows/a//a",
		"x-vqs-message-id":             "msg_1",
		"x-vqs-message-attempt":        "2",
		"x-vqs-message-delivery-count": "3",
		"x-vqs-message-created-at":     "2026-01-02T03:04:05.006Z",
	}
	for name, value := range want {
		if got.header.Get(name) != value {
			t.Errorf("%s = %q, want %q", name, got.header.Get(name), value)
		}
	}
	if got := (*requests)[0]; got.header.Get("Authorization") == "" {
		t.Fatal("sent no Authorization header with a token")
	}
}

func TestExecutorSendsNoTokenItDoesNotHave(t *testing.T) {
	server, requests := remoteApp(t, http.StatusOK, `{"ok":true}`)
	if _, err := (remoteworld.Executor{FlowURL: remoteworld.FlowURLString(server.URL)}).Execute(context.Background(), nil, remoteFlow(), worlds.QueueMeta{MessageID: "msg_1"}); err != nil {
		t.Fatal(err)
	}
	got := (*requests)[0]
	if got.header.Get("Authorization") != "" || got.header.Get("x-vqs-message-attempt") != "1" {
		t.Fatalf("headers = %v", got.header)
	}
}

func TestExecutorSendsItsHeader(t *testing.T) {
	server, requests := remoteApp(t, http.StatusOK, `{"ok":true}`)
	header := http.Header{"x-proxy-key": {"key"}, "X-Vqs-Message-Id": {"overridden"}}
	if _, err := (remoteworld.Executor{FlowURL: remoteworld.FlowURLString(server.URL), Header: header}).Execute(context.Background(), nil, remoteFlow(), worlds.QueueMeta{MessageID: "msg_1"}); err != nil {
		t.Fatal(err)
	}
	got := (*requests)[0].header
	if got.Get("x-proxy-key") != "key" {
		t.Fatalf("x-proxy-key = %q, want key", got.Get("x-proxy-key"))
	}
	if got.Get("x-vqs-message-id") != "msg_1" {
		t.Fatalf("x-vqs-message-id = %q, want the delivery's own", got.Get("x-vqs-message-id"))
	}
}

func TestExecutorMapsTheHandlerResult(t *testing.T) {
	tests := []struct {
		name string
		body string
		want *time.Duration
	}{
		{"ok acknowledges", `{"ok":true}`, nil},
		{"null acknowledges", `null`, nil},
		{"nothing acknowledges", ``, nil},
		{"timeoutSeconds redelivers", `{"timeoutSeconds":5}`, new(5 * time.Second)},
		{"fractional timeoutSeconds", `{"timeoutSeconds":1.5}`, new(1500 * time.Millisecond)},
		{"zero is a handoff", `{"timeoutSeconds":0}`, new(time.Duration(0))},
		{"a long delay is capped", `{"timeoutSeconds":86400}`, new(remoteworld.MaxRedelivery)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server, _ := remoteApp(t, http.StatusOK, test.body)
			result, err := (remoteworld.Executor{FlowURL: remoteworld.FlowURLString(server.URL)}).Execute(context.Background(), nil, remoteFlow(), worlds.QueueMeta{MessageID: "msg_1"})
			switch {
			case err != nil:
				t.Fatal(err)
			case test.want == nil && result.Timeout != nil:
				t.Fatalf("timeout = %s, want an acknowledgement", *result.Timeout)
			case test.want != nil && (result.Timeout == nil || *result.Timeout != *test.want):
				t.Fatalf("result = %+v, want a redelivery after %s", result, *test.want)
			}
		})
	}
}

func TestExecutorFailsOnRefusals(t *testing.T) {
	server, _ := remoteApp(t, http.StatusUnauthorized, `{"error":"no"}`)
	if _, err := (remoteworld.Executor{FlowURL: remoteworld.FlowURLString(server.URL)}).Execute(context.Background(), nil, remoteFlow(), worlds.QueueMeta{MessageID: "msg_1"}); !errors.Is(err, remoteworld.ErrUnauthorized) {
		t.Fatalf("401: err = %v, want ErrUnauthorized", err)
	}
	server, _ = remoteApp(t, http.StatusInternalServerError, `"Error: boom"`)
	if _, err := (remoteworld.Executor{FlowURL: remoteworld.FlowURLString(server.URL)}).Execute(context.Background(), nil, remoteFlow(), worlds.QueueMeta{MessageID: "msg_1"}); err == nil {
		t.Fatalf("500: err = %v, want an error the World retries", err)
	}
}

func TestExecutorDeliversToTheDeploymentsFlowURL(t *testing.T) {
	server, requests := remoteApp(t, http.StatusOK, `{}`)
	var asked []string
	flowURL := remoteworld.FlowURLFunc(func(_ context.Context, deploymentID string) (string, error) {
		asked = append(asked, deploymentID)
		return server.URL + "/" + deploymentID, nil
	})
	paths := []string{}
	executor := remoteworld.Executor{FlowURL: flowURL}
	for _, deployment := range []string{"dpl_1", ""} {
		if _, err := executor.Execute(context.Background(), nil, remoteFlow(), worlds.QueueMeta{MessageID: "msg_1", DeploymentID: deployment}); err != nil {
			t.Fatal(err)
		}
	}
	for _, request := range *requests {
		paths = append(paths, request.path)
	}
	if len(asked) != 2 || asked[0] != "dpl_1" || asked[1] != "" {
		t.Fatalf("FlowURL asked for %q, want dpl_1 then the empty deployment", asked)
	}
	if len(paths) != 2 || paths[0] != "/dpl_1" || paths[1] != "/" {
		t.Fatalf("paths = %q, want /dpl_1 and /", paths)
	}
}

func TestExecutorFailsWithoutAFlowURL(t *testing.T) {
	failing := remoteworld.FlowURLFunc(func(context.Context, string) (string, error) { return "", errors.New("unknown deployment") })
	if _, err := (remoteworld.Executor{FlowURL: failing}).Execute(context.Background(), nil, remoteFlow(), worlds.QueueMeta{MessageID: "msg_1", DeploymentID: "dpl_gone"}); err == nil || !strings.Contains(err.Error(), "unknown deployment") {
		t.Fatalf("err = %v, want the FlowURL error", err)
	}
	if _, err := (remoteworld.Executor{}).Execute(context.Background(), nil, remoteFlow(), worlds.QueueMeta{MessageID: "msg_1"}); err == nil {
		t.Fatal("an Executor without a FlowURL delivered")
	}
}

// remoteFlow returns a flow message of run wrun_1.
func remoteFlow() worlds.QueuePayload {
	return worlds.QueuePayload{WorkflowInvoke: &worlds.WorkflowInvokePayload{RunID: "wrun_1"}}
}
