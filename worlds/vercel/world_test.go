package vercelworld

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/nativecore/nativecoretest"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	testingworld "github.com/eriicafes/go-workflow/worlds/testing"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// fakeVQS plays the Vercel Queues API: it stores published messages, one per
// idempotency key, and serves their leases, so deliverAll can push them to a
// consumer. A message with a concurrency key that becomes visible while
// another message of the key is being delivered is coalesced into that
// delivery, whose acknowledgment must then cover it. status, when set, is the
// answer to every request instead.
type fakeVQS struct {
	mu       sync.Mutex
	requests []*http.Request
	bodies   [][]byte
	status   int
	messages []*fakeMessage
	sequence int
}

// fakeMessage is a message fakeVQS stores.
type fakeMessage struct {
	id, topic, idempotencyKey, concurrencyKey string
	body                                      []byte
	visibleAt                                 time.Time
	deliveries, handoffs                      int
	receipt                                   string
	// createdAt is when the message was published.
	createdAt time.Time
	// coalesced counts the messages coalesced into this one.
	coalesced int
	// pushing is set while a delivery of the message is being pushed.
	pushing, done bool
}

func (f *fakeVQS) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	body, _ := io.ReadAll(request.Body)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = append(f.requests, request)
	f.bodies = append(f.bodies, body)
	if f.status != 0 {
		writer.WriteHeader(f.status)
		_, _ = writer.Write([]byte(`{"messageId":"msg_test"}`))
		return
	}
	path := request.URL.Path
	// publish stores a message, one per idempotency key, and returns its ID.
	publish := func(topic string, header http.Header, body []byte) string {
		key := header.Get("Vqs-Idempotency-Key")
		if key != "" {
			for _, message := range f.messages {
				if message.idempotencyKey == key {
					return message.id
				}
			}
		}
		f.sequence++
		message := &fakeMessage{id: fmt.Sprintf("msg_%d", f.sequence), topic: topic, idempotencyKey: key, concurrencyKey: header.Get("Vqs-Experimental-Concurrency-Key"), body: body, visibleAt: time.Now(), createdAt: time.Now().UTC()}
		if seconds, err := strconv.Atoi(header.Get("Vqs-Delay-Seconds")); err == nil {
			message.visibleAt = message.visibleAt.Add(time.Duration(seconds) * time.Second)
		}
		f.messages = append(f.messages, message)
		return message.id
	}
	switch {
	case request.Method == http.MethodPost && strings.HasPrefix(path, "/api/v3/topic/") && strings.HasSuffix(path, "/batch"):
		// A batch send: a multipart/mixed body with a part per message, whose
		// headers are the message's, answered with a result per part.
		_, params, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
		if err != nil || params["boundary"] == "" {
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		topic := strings.TrimSuffix(strings.TrimPrefix(path, "/api/v3/topic/"), "/batch")
		results := []map[string]any{}
		reader := multipart.NewReader(bytes.NewReader(body), params["boundary"])
		for {
			part, err := reader.NextRawPart()
			if err != nil {
				break
			}
			data, _ := io.ReadAll(part)
			results = append(results, map[string]any{"status": "sent", "messageId": publish(topic, http.Header(part.Header), data)})
		}
		if len(results) < 1 || len(results) > 100 {
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		writer.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(writer).Encode(map[string]any{"results": results})
	case request.Method == http.MethodPost && strings.HasPrefix(path, "/api/v3/topic/") && !strings.Contains(path, "/consumer/"):
		writer.WriteHeader(http.StatusCreated)
		_, _ = fmt.Fprintf(writer, `{"messageId":%q}`, publish(strings.TrimPrefix(path, "/api/v3/topic/"), request.Header, body))
	case strings.Contains(path, "/lease/"):
		message := f.leased(path[strings.LastIndex(path, "/")+1:])
		if message == nil {
			writer.WriteHeader(http.StatusNotFound)
			return
		}
		if request.Method == http.MethodDelete {
			if covered, _ := strconv.Atoi(request.Header.Get("Vqs-Experimental-If-Coalesced")); message.coalesced > covered {
				writer.Header().Set("Vqs-Error-Code", "concurrency_coalesced_pending")
				writer.Header().Set("Vqs-Experimental-Coalesced", strconv.Itoa(message.coalesced))
				writer.WriteHeader(http.StatusConflict)
				return
			}
			message.done = true
			writer.WriteHeader(http.StatusNoContent)
			return
		}
		var visibility struct {
			VisibilityTimeoutSeconds int64 `json:"visibilityTimeoutSeconds"`
		}
		_ = json.Unmarshal(body, &visibility)
		message.visibleAt = time.Now().Add(time.Duration(visibility.VisibilityTimeoutSeconds) * time.Second)
		if request.Header.Get("Vqs-Experimental-Handoff") == "1" && visibility.VisibilityTimeoutSeconds == 0 {
			message.handoffs++
			writer.Header().Set("Vqs-Experimental-Handoff", "accepted")
		}
		writer.WriteHeader(http.StatusOK)
		_, _ = writer.Write([]byte(`{"success":true}`))
	default:
		writer.WriteHeader(http.StatusNotFound)
	}
}

// leased returns the message whose current lease is receipt.
func (f *fakeVQS) leased(receipt string) *fakeMessage {
	for _, message := range f.messages {
		if message.receipt == receipt && !message.done {
			return message
		}
	}
	return nil
}

// next leases the first message that is visible, coalescing a keyed one into
// its key's delivery, and returns the push request of its delivery, or nil
// when no message is visible.
func (f *fakeVQS) next() (*fakeMessage, *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := time.Now()
	for _, message := range f.messages {
		if message.done || message.pushing || message.visibleAt.After(now) {
			continue
		}
		if holder := f.pushing(message.concurrencyKey); holder != nil {
			holder.coalesced++
			message.done = true
			continue
		}
		message.deliveries++
		message.receipt = fmt.Sprintf("rh_%s_%d", message.id, message.deliveries)
		message.visibleAt = now.Add(vqsLease)
		message.pushing = true
		request := httptest.NewRequest(http.MethodPost, "/queue", bytes.NewReader(message.body))
		request.Header.Set("Ce-Type", "com.vercel.queue.v2beta")
		request.Header.Set("Ce-Vqsqueuename", message.topic)
		request.Header.Set("Ce-Vqsconsumergroup", "api-queue")
		request.Header.Set("Ce-Vqsmessageid", message.id)
		request.Header.Set("Ce-Vqsreceipthandle", message.receipt)
		request.Header.Set("Ce-Vqsdeliverycount", strconv.Itoa(message.deliveries))
		request.Header.Set("Ce-Vqscreatedat", message.createdAt.Format(time.RFC3339Nano))
		if message.handoffs > 0 {
			request.Header.Set("Ce-Vqsexperimentalhandoffcount", strconv.Itoa(message.handoffs))
		}
		request.Header.Set("Content-Type", "application/json")
		return message, request
	}
	return nil, nil
}

// pushing returns the message of key whose delivery is being pushed and not
// yet acknowledged: one published after that needs a delivery of its own.
func (f *fakeVQS) pushing(key string) *fakeMessage {
	if key == "" {
		return nil
	}
	for _, message := range f.messages {
		if message.pushing && !message.done && message.concurrencyKey == key {
			return message
		}
	}
	return nil
}

// pushed ends the push of message's delivery.
func (f *fakeVQS) pushed(message *fakeMessage) {
	f.mu.Lock()
	defer f.mu.Unlock()
	message.pushing = false
}

func (f *fakeVQS) published() [][]byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([][]byte(nil), f.bodies...)
}

// newWorlds returns count Worlds sharing one fake backend, as instances of
// one deployment would, with a fake Vercel Queues API.
func newWorlds(t *testing.T, count int, options ...testsupport.Option) ([]*World, *fakeVQS, *fakeBackend) {
	t.Helper()
	backend := newFakeBackend(t, options...)
	queue := &fakeVQS{}
	server := httptest.NewServer(queue)
	t.Cleanup(server.Close)
	result := make([]*World, count)
	for index := range result {
		world, err := New(Config{
			PublicURL: "http://localhost/v1/workflow",
			QueueURL:  server.URL + "/api/v3",
		})
		if err != nil {
			t.Fatal(err)
		}
		world.api.baseURL = backend.server.URL
		useOIDCToken(world, "test-oidc")
		result[index] = world
	}
	return result, queue, backend
}

func TestConformance(t *testing.T) {
	testingworld.Conformance(t, func(t *testing.T) worlds.World {
		all, _, _ := newWorlds(t, 1)
		return all[0]
	})
}

func TestWorldVectors(t *testing.T) {
	testingworld.WorldVectors(t, func(t *testing.T, now func() time.Time) worlds.World {
		all, _, _ := newWorlds(t, 1, testsupport.WithClock(now))
		return all[0]
	}, vectorDivergences)
}

func TestConformanceDelivery(t *testing.T) {
	testingworld.ConformanceDelivery(t, func(t *testing.T, executor worlds.Executor) worlds.World {
		all, queue, _ := newWorlds(t, 1)
		ctx, stop := context.WithCancel(context.Background())
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			deliverAll(ctx, t, queue, Flow(all[0], executor))
		}()
		t.Cleanup(func() {
			stop()
			<-stopped
		})
		return all[0]
	})
}

func TestConformanceShared(t *testing.T) {
	testingworld.ConformanceShared(t, func(t *testing.T) (worlds.World, worlds.World) {
		all, _, _ := newWorlds(t, 2)
		return all[0], all[1]
	})
}

func TestPublicURLDefaultsToTheDeploymentURL(t *testing.T) {
	t.Setenv("PORT", "4000")
	t.Setenv("WORKFLOW_PUBLIC_URL", "")
	for deployment, want := range map[string]string{
		"app-abc123.vercel.app": "https://app-abc123.vercel.app",
		"":                      "http://localhost:4000",
	} {
		t.Setenv("VERCEL_URL", deployment)
		world, err := New(Config{})
		if err != nil {
			t.Fatal(err)
		}
		if world.config.PublicURL != want {
			t.Errorf("PublicURL with VERCEL_URL=%q = %q, want %q", deployment, world.config.PublicURL, want)
		}
	}
}

func TestNewValidatesConfig(t *testing.T) {
	t.Setenv("VERCEL_URL", "")
	valid := Config{PublicURL: "https://example.com"}
	for name, mutate := range map[string]func(*Config){
		"relative public URL": func(c *Config) { c.PublicURL = "/v1/workflow" },
		"project and team without a token": func(c *Config) {
			c.ProjectConfig = &ProjectConfig{ProjectID: "prj_1", TeamID: "team_1"}
		},
	} {
		config := valid
		mutate(&config)
		if _, err := New(config); err == nil {
			t.Errorf("%s: New succeeded", name)
		}
	}
	if _, err := New(valid); err != nil {
		t.Fatal(err)
	}
}

// TestRequestsGoWhereTheConfigSays checks where requests go, and with which
// credentials, for each way a World is configured.
func TestRequestsGoWhereTheConfigSays(t *testing.T) {
	t.Setenv("VERCEL_REGION", "sfo1")
	t.Setenv("VERCEL_TARGET_ENV", "preview")
	t.Setenv("VERCEL_TOKEN", "ambient")
	const server, api = "https://vercel-workflow.com/api", "https://api.vercel.com/v1/workflow"
	for name, test := range map[string]struct {
		config                               Config
		backend, queue, token, trusted       string
		project, team, headerEnv, attributed string
	}{
		"in a deployment": {
			backend: server, queue: "https://sfo1.vercel-queue.com/api/v3", token: "Bearer oidc", trusted: "oidc", attributed: "preview",
		},
		"token, project and team": {
			config:  Config{Token: "token", ProjectConfig: &ProjectConfig{ProjectID: "prj_1", TeamID: "team_1"}},
			backend: api, queue: api + "/queues-proxy/api/v3", token: "Bearer token",
			project: "prj_1", team: "team_1", headerEnv: "production", attributed: "production",
		},
		"token and project without a team": {
			config:  Config{Token: "token", ProjectConfig: &ProjectConfig{ProjectID: "prj_1", Environment: "staging"}},
			backend: server, queue: "https://sfo1.vercel-queue.com/api/v3", token: "Bearer token", trusted: "oidc",
			project: "prj_1", headerEnv: "staging", attributed: "staging",
		},
		"an API that authenticates requests": {
			config:  Config{VercelAPIURL: "http://127.0.0.1:9/", ProjectConfig: &ProjectConfig{ProjectID: "prj_1", TeamID: "team_1"}},
			backend: "http://127.0.0.1:9/v1/workflow", queue: "http://127.0.0.1:9/v1/workflow/queues-proxy/api/v3",
			project: "prj_1", team: "team_1", headerEnv: "production", attributed: "production",
		},
	} {
		world, err := New(test.config)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		useOIDCToken(world, "oidc")
		header := http.Header{}
		if err := world.api.authorize(header); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		queue, _ := world.queueURL(envRegion())
		if world.api.baseURL != test.backend || queue != test.queue || world.Environment() != test.attributed {
			t.Errorf("%s: backend %q queue %q environment %q", name, world.api.baseURL, queue, world.Environment())
		}
		for key, want := range map[string]string{"Authorization": test.token, "X-Vercel-Trusted-Oidc-Idp-Token": test.trusted, "X-Vercel-Project-Id": test.project, "X-Vercel-Team-Id": test.team, "X-Vercel-Environment": test.headerEnv} {
			if got := header.Get(key); got != want {
				t.Errorf("%s: %s = %q, want %q", name, key, got, want)
			}
		}
	}
}

func TestVercelsAPITakesTheConfiguredTokenFirst(t *testing.T) {
	for _, test := range []struct {
		config    Config
		ambient   string
		oidcFirst bool
		want      string
	}{
		{Config{Token: "token"}, "ambient", true, "token"},
		{Config{}, "ambient", false, "ambient"},
		{Config{}, "", false, "oidc"},
		{Config{}, "ambient", true, "oidc"},
		{Config{VercelAPIURL: "http://127.0.0.1:9"}, "ambient", false, ""},
	} {
		t.Setenv("VERCEL_TOKEN", test.ambient)
		world, err := New(test.config)
		if err != nil {
			t.Fatal(err)
		}
		useOIDCToken(world, "oidc")
		if got, err := world.apiToken("ask", test.oidcFirst); err != nil || got != test.want {
			t.Errorf("token of %+v = %q, %v, want %q", test, got, err, test.want)
		}
	}
}

func TestNewReadsTheBackendFromTheEnvironment(t *testing.T) {
	t.Setenv("VERCEL_WORKFLOW_SERVER_URL", "https://backend.example.com/")
	t.Setenv("WORKFLOW_VERCEL_BACKEND_URL", "https://proxy.example.com/v1/workflow")
	config := Config{PublicURL: "https://example.com/v1/workflow"}
	direct, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	// Without a token the backend's host is used directly.
	if direct.api.baseURL != "https://backend.example.com/api" || direct.api.forwardTo != "" {
		t.Fatalf("direct backend = %q, forwarded to %q", direct.api.baseURL, direct.api.forwardTo)
	}
	// With one, requests go to the proxy named, which is told the backend.
	config.Token, config.ProjectConfig = "token", &ProjectConfig{ProjectID: "prj_1", TeamID: "team_1"}
	proxied, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	header := http.Header{}
	if err := proxied.api.authorize(header); err != nil {
		t.Fatal(err)
	}
	if proxied.api.baseURL != "https://proxy.example.com/v1/workflow" || header.Get("X-Vercel-Workflow-Api-Url") != "https://backend.example.com/" {
		t.Fatalf("proxied backend = %q, headers %v", proxied.api.baseURL, header)
	}
}

func TestNewReadsTheStreamsTransport(t *testing.T) {
	for value, overHTTP := range map[string]bool{"": false, "http": true, " HTTP ": true, "ws": false, "https": false} {
		t.Setenv("WORKFLOW_STREAMS_TRANSPORT", value)
		world, err := New(Config{PublicURL: "https://example.com/v1/workflow"})
		if err != nil || world.streamsOverHTTP != overHTTP {
			t.Errorf("WORKFLOW_STREAMS_TRANSPORT=%q: over HTTP %v, %v, want %v", value, world.streamsOverHTTP, err, overHTTP)
		}
	}
}

func TestUserAgentNamesTheClientAndDeployment(t *testing.T) {
	t.Setenv("VERCEL_DEPLOYMENT_ID", "dpl_1")
	world, err := New(Config{PublicURL: "https://example.com/v1/workflow"})
	if err != nil {
		t.Fatal(err)
	}
	want := "go-workflow/vercelworld " + runtime.Version() + " " + runtime.GOOS + " (" + runtime.GOARCH + ") dpl_1"
	if world.api.userAgent != want {
		t.Fatalf("user agent = %q, want %q", world.api.userAgent, want)
	}
}

// TestProxyCredentials checks the headers a World sends through Vercel's API
// proxy with an access token.
func TestProxyCredentials(t *testing.T) {
	var header http.Header
	var path string
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		header, path = request.Header.Clone(), request.URL.Path
		writer.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(server.Close)
	world, err := New(Config{PublicURL: "https://example.com/v1/workflow", Token: "vercel-token", VercelAPIURL: server.URL, ProjectConfig: &ProjectConfig{ProjectID: "prj_1", TeamID: "team_1", Environment: "preview"}})
	if err != nil {
		t.Fatal(err)
	}
	useOIDCToken(world, "test-oidc")
	_, _ = world.StepsGet(context.Background(), worlds.StepsGetInput{RunID: "wrun_1", StepID: "step_1"})
	if header.Get("Authorization") != "Bearer vercel-token" || header.Get("X-Vercel-Project-Id") != "prj_1" || header.Get("X-Vercel-Team-Id") != "team_1" || header.Get("X-Vercel-Environment") != "preview" || header.Get("X-Vercel-Trusted-Oidc-Idp-Token") != "" {
		t.Fatalf("proxy headers = %v", header)
	}
	// A queue send goes through the proxy too, with the same credentials and
	// the region to forward it to.
	_, _ = world.Queue(context.Background(), flowInput("w", worlds.WorkflowInvokePayload{RunID: "wrun_1"}))
	if path != "/v1/workflow/queues-proxy/api/v3/topic/__wkf_workflow_w" || header.Get("Authorization") != "Bearer vercel-token" || header.Get("X-Vercel-Project-Id") != "prj_1" || header.Get("X-Vercel-Team-Id") != "team_1" || header.Get("X-Vercel-Environment") != "preview" || header.Get("X-Vercel-Queue-Region") == "" {
		t.Fatalf("proxied queue send = %s with %v", path, header)
	}
}

// useOIDCToken gives world a token as a request to the app does.
func useOIDCToken(world *World, token string) {
	world.requestToken.Store(&token)
}

// runInput returns the argument list of a run without arguments, as a
// payload.
func runInput(t *testing.T) []byte {
	t.Helper()
	input, err := worlds.EncodePayload([]any{}, worlds.PayloadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return input
}

// waitFor polls condition until it holds or a second passes.
func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); !condition(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("condition not met")
		}
	}
}

func TestRunFailedKeepsItsErrorCodeAndRequestID(t *testing.T) {
	all, _, backend := newWorlds(t, 1)
	world := all[0]
	ctx := context.WithValue(context.Background(), requestIDKey{}, "iad1::abc-123")
	runID := worlds.NewRunID()
	if err := worlds.StartRun(ctx, world, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "wf", Input: runInput(t)}); err != nil {
		t.Fatal(err)
	}
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}}); err != nil {
		t.Fatal(err)
	}
	payload, err := worlds.EncodeErrorPayload(worlds.ErrMaxEventsExceeded, worlds.PayloadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	data, err := protocol.Marshal(protocol.RunFailedData{Error: payload, ErrorCode: "MAX_EVENTS_EXCEEDED"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunFailed, Data: data}}); err != nil {
		t.Fatal(err)
	}
	events, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID})
	if err != nil {
		t.Fatal(err)
	}
	last := events.Data[len(events.Data)-1]
	var failed protocol.RunFailedData
	if err := protocol.Unmarshal(last.Data, &failed); err != nil || failed.ErrorCode != "MAX_EVENTS_EXCEEDED" {
		t.Fatalf("run_failed data = %s, err=%v", last.Data, err)
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if len(backend.vercelIDs) < 2 || backend.vercelIDs[len(backend.vercelIDs)-1] != "iad1::abc-123" {
		t.Fatalf("vercelIds = %q", backend.vercelIDs)
	}
}

func TestRunsCreatedInARegionAreRoutedThere(t *testing.T) {
	all, queue, _ := newWorlds(t, 1)
	world := all[0]
	ctx := context.Background()
	runID, err := worlds.CreateRunID(ctx, world, worlds.NewRunID(), RegionSYD1)
	if err != nil {
		t.Fatal(err)
	}
	if region, ok := world.RegionForRunID(runID); !ok || region != RegionSYD1 {
		t.Fatalf("run %s region = %s, %t", runID, region, ok)
	}
	if err := worlds.StartRun(ctx, world, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "wf", Input: runInput(t)}); err != nil {
		t.Fatal(err)
	}
	if region := messageRegion(runID); region != RegionSYD1 {
		t.Fatalf("first delivery routed to %s", region)
	}
	queue.mu.Lock()
	defer queue.mu.Unlock()
	if len(queue.requests) != 1 {
		t.Fatalf("first delivery published %d times", len(queue.requests))
	}
}

// The backend filters runs by one status, so RunsList and the analytics
// refuse several, and analytics refuse a window with one bound.
func TestRunFilterRefusals(t *testing.T) {
	worldsList, _, _ := newWorlds(t, 1)
	world, ctx := worldsList[0], context.Background()
	statuses := []worlds.Status{worlds.StatusRunning, worlds.StatusCompleted}
	if _, err := world.RunsList(ctx, worlds.RunsListInput{Status: statuses}); !errors.Is(err, worlds.ErrInvalidArgument) {
		t.Fatalf("RunsList by two statuses: %v", err)
	}
	if _, err := world.Analytics().RunsList(ctx, worlds.AnalyticsRunsListInput{Status: statuses}); !errors.Is(err, worlds.ErrInvalidArgument) {
		t.Fatalf("analytics RunsList by two statuses: %v", err)
	}
	start := time.Now()
	if _, err := world.Analytics().RunsList(ctx, worlds.AnalyticsRunsListInput{StartTime: &start}); !errors.Is(err, worlds.ErrInvalidArgument) {
		t.Fatalf("analytics RunsList with one bound: %v", err)
	}
}

func TestCapabilitiesMintTheSpecVersionSent(t *testing.T) {
	all, _, _ := newWorlds(t, 1)
	capabilities := all[0].Capabilities()
	if got := worlds.MintedSpecVersion(capabilities); got != worlds.SpecVersionMaxSupported {
		t.Fatalf("capabilities mint spec version %d, the World sends %d", got, worlds.SpecVersionMaxSupported)
	}
	if !capabilities.ConsumedThrough || !capabilities.BatchOutcomeBarrier || !capabilities.RateLimits || !capabilities.RateEventsInBatch || !capabilities.Locks || !capabilities.LockTicks {
		t.Fatalf("capabilities = %+v, want rate limits, locks, lock ticks, consumedThrough and the batch barrier", capabilities)
	}
}

func TestNewRefusesAnUnsupportedSpecVersion(t *testing.T) {
	t.Setenv("WORKFLOW_SPEC_VERSION", "9")
	world, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	if got := world.runCreationMeta(worlds.EventsCreateRunInput{}, worlds.EventTypeRunCreated)["specVersion"]; got != 9 {
		t.Fatalf("new runs are sent at spec version %v, want 9", got)
	}
	t.Setenv("WORKFLOW_SPEC_VERSION", "8")
	if _, err := New(Config{}); err == nil {
		t.Fatal("opened at spec version 8")
	}
}

// vectorDivergences lists the World vectors' calls the World answers
// otherwise, as the backend does.
var vectorDivergences = testingworld.Divergences{
	"run_started on a running run appends nothing": {
		2: "the backend refuses a run_started of a running run as run-already-started, as world-vercel's does, and the World answers it with no event and no run",
		3: "the backend refuses a run_started of a running run as run-already-started, as world-vercel's does, and the World answers it with no event and no run",
	},
	"a run_started of a started run answers with the run and its log, unless the writer asks for no preload": {
		2: "an event written without an occurredAt is sent with the client's time, which the backend stamps it with, not the vector's",
	},
	"a lock_acquired that names no lock_created of its call is refused": {9: "a lock_acquired names its lock_created to the backend by slot alone, so a key other than its call's is not sent and not refused"},
}

type e2eInput struct{ N int }

type e2eOutput struct {
	Sum     int
	Payload string
	Written string
}

func (e2eInput) Workflow(e2eOutput) {}

func double(_ context.Context, n int) (int, error) { return 2 * n, nil }

// writeText writes text to the run's stream.
func writeText(ctx context.Context, text string) (string, error) {
	writer, err := workflow.Writer(ctx)
	if err != nil {
		return "", err
	}
	defer writer.Close()
	if _, err := writer.Write([]byte(text)); err != nil {
		return "", err
	}
	return text, writer.CloseStream()
}

// deliverAll plays Vercel Queues' push: it pushes each message of queue to
// the consumer once it is visible, until ctx is done.
func deliverAll(ctx context.Context, t *testing.T, queue *fakeVQS, consumer http.Handler) {
	for ctx.Err() == nil {
		message, request := queue.next()
		if message == nil {
			time.Sleep(5 * time.Millisecond)
			continue
		}
		if message.deliveries > 50 {
			t.Errorf("message %s kept being redelivered: %s", message.id, message.body)
		}
		go func() {
			defer queue.pushed(message)
			consumer.ServeHTTP(httptest.NewRecorder(), request.WithContext(ctx))
		}()
	}
}

// TestWorkflowsRunEndToEnd runs workflows through the queue consumer and the
// fake backend: steps, a batch of inline steps, a timer declared under a
// cancellation context, a hook, and a stream. Waits keep only their resume
// time in the backend, so replaying past them relies on positions carried
// by operation IDs and on cancellation contexts read from the replay.
func TestWorkflowsRunEndToEnd(t *testing.T) {
	all, queue, backend := newWorlds(t, 1)
	runEndToEnd(t, all[0], queue, 20*time.Second)
	if backend.count("POST v5/runs/:id/events/batch") == 0 {
		t.Fatal("inline steps were not written as a batch")
	}
}

// TestWorkflowsRunEndToEndEncrypted runs the same workflows with the
// deployment's key set, so every payload is encrypted with the run's key.
func TestWorkflowsRunEndToEndEncrypted(t *testing.T) {
	t.Setenv("VERCEL", "1")
	t.Setenv("VERCEL_DEPLOYMENT_KEY", base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{4}, 32)))
	t.Setenv("VERCEL_PROJECT_ID", "prj_e2e")
	all, queue, backend := newWorlds(t, 1)
	runEndToEnd(t, all[0], queue, 20*time.Second)
	runs, err := backend.store.RunsList(context.Background(), worlds.RunsListInput{})
	if err != nil || len(runs.Data) != 1 {
		t.Fatalf("runs = %#v err=%v", runs, err)
	}
	if worlds.PeekPayload(runs.Data[0].Output) != worlds.PayloadPrefixEncrypted || runs.Data[0].EncryptionPublicKey == "" {
		t.Fatalf("run output %q is not encrypted", runs.Data[0].Output)
	}
}

type streamsInput struct {
	workflow.Struct[streamsOutput]
	Numbers workflow.StreamReader
}

type streamsOutput struct {
	Sum     int
	Doubled workflow.StreamReader
}

// sumAndDouble sums numbers and returns a stream of each number doubled.
func sumAndDouble(ctx context.Context, numbers workflow.StreamReader) (streamsOutput, error) {
	writer, doubled, err := workflow.NewStream(ctx)
	if err != nil {
		return streamsOutput{}, err
	}
	sum := 0
	for n, err := range workflow.Values[int](numbers) {
		if err != nil {
			return streamsOutput{}, err
		}
		sum += n
		if err := writer.WriteValue(2 * n); err != nil {
			return streamsOutput{}, err
		}
	}
	return streamsOutput{Sum: sum, Doubled: doubled}, nil
}

// TestStreamsRunEndToEndEncrypted passes a stream in a run's arguments and
// returns one a step made, with the deployment's key set: the argument
// stream's chunks are sealed to the run's public key, and the step's
// encrypted with the run's key. The step's stream then passes to another
// run, which reads a copy sealed to its own key.
func TestStreamsRunEndToEndEncrypted(t *testing.T) {
	t.Setenv("VERCEL", "1")
	t.Setenv("VERCEL_DEPLOYMENT_KEY", base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{5}, 32)))
	t.Setenv("VERCEL_PROJECT_ID", "prj_e2e")
	all, queue, _ := newWorlds(t, 1)
	world := all[0]
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input streamsInput) (streamsOutput, error) {
		return workflow.Step(ctx, sumAndDouble, input.Numbers)
	})
	workflow.RegisterStep(registry, sumAndDouble)
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	go deliverAll(ctx, t, queue, Flow(world, registry))

	numbers := workflow.ReaderFrom(func(yield func(int, error) bool) {
		_ = yield(1, nil) && yield(2, nil) && yield(3, nil)
	})
	run, err := workflow.Start(ctx, streamsInput{Numbers: numbers})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil || output.Sum != 6 {
		t.Fatalf("output = %+v, %v", output, err)
	}
	if err := workflow.Piped(ctx, numbers); err != nil {
		t.Fatal(err)
	}
	var doubled []int
	for n, err := range workflow.Values[int](output.Doubled) {
		if err != nil {
			t.Fatal(err)
		}
		doubled = append(doubled, n)
	}
	if fmt.Sprint(doubled) != "[2 4 6]" {
		t.Fatalf("doubled = %v", doubled)
	}
	// Each stream's chunks are sealed, written from outside the run, or
	// encrypted, written by its step.
	checkStreams := func(runID string) {
		t.Helper()
		names, err := world.StreamsList(ctx, worlds.StreamsListInput{RunID: worlds.RunID(runID)})
		if err != nil || len(names) != 2 {
			t.Fatalf("streams = %q, %v", names, err)
		}
		prefixes := map[worlds.PayloadPrefix]bool{}
		for _, name := range names {
			chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksInput{RunID: worlds.RunID(runID), Name: name})
			if err != nil || len(chunks.Data) == 0 {
				t.Fatalf("%s = %+v, %v", name, chunks, err)
			}
			frames, err := worlds.SplitStreamFrames(chunks.Data[0].Data)
			if err != nil || len(frames) == 0 {
				t.Fatalf("%s frame = %q, %v", name, chunks.Data[0].Data, err)
			}
			prefixes[worlds.PeekPayload(frames[0])] = true
		}
		if !prefixes[worlds.PayloadPrefixSealed] || !prefixes[worlds.PayloadPrefixEncrypted] {
			t.Fatalf("stored frames = %v", prefixes)
		}
	}
	checkStreams(run.ID())

	// A reader of the run's stream passed to another run is copied into
	// it, read with the first run's key and sealed to the second's.
	again, err := workflow.Start(ctx, streamsInput{Numbers: output.Doubled})
	if err != nil {
		t.Fatal(err)
	}
	if output, err := again.Value(ctx); err != nil || output.Sum != 12 {
		t.Fatalf("second output = %+v, %v", output, err)
	}
	if err := workflow.Piped(ctx, output.Doubled); err != nil {
		t.Fatal(err)
	}
	checkStreams(again.ID())
}

// TestWorkflowsRunEndToEndLive runs the same workflows against Vercel's
// workflow backend, with Vercel Queues played locally. It needs the
// variables liveConfig reads.
func TestWorkflowsRunEndToEndLive(t *testing.T) {
	queue := &fakeVQS{}
	server := httptest.NewServer(queue)
	t.Cleanup(server.Close)
	config := liveConfig(t)
	config.QueueURL = server.URL + "/api/v3"
	world, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	// Each request to Vercel takes a round trip, so the workflows take longer.
	runEndToEnd(t, world, queue, 2*time.Minute)
}

type mailboxInput struct{ ChatID int }

func (mailboxInput) Workflow(string) {}

// TestRunInputSurvivesReplay runs a workflow whose hook token comes from its
// input, so a replay that reads the run's input back wrong reaches a
// different token than the first execution recorded.
func TestRunInputSurvivesReplay(t *testing.T) {
	all, queue, _ := newWorlds(t, 1)
	world := all[0]
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input mailboxInput) (string, error) {
		hook := workflow.CreateHook[string](ctx, workflow.HookOptions{Token: fmt.Sprintf("mailbox:%d", input.ChatID)})
		return hook.Next(ctx)
	})
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	go deliverAll(ctx, t, queue, Flow(world, registry))

	run, err := workflow.Start(ctx, mailboxInput{ChatID: 948721655})
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: "mailbox:948721655"}); err == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("hook was not created: %v", ctx.Err())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := workflow.ResumeHook(ctx, "mailbox:948721655", "hello"); err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil || output != "hello" {
		events, _ := world.EventsList(context.Background(), worlds.EventsListInput{RunID: worlds.RunID(run.ID())})
		for _, event := range events.Data {
			t.Logf("%s %s %s %s", event.EventID, event.EventType, event.CorrelationID, event.Data)
		}
		t.Fatalf("output = %q err=%v", output, err)
	}
}

// runEndToEnd runs the workflows on world, delivering through queue, and
// gives up after timeout.
func runEndToEnd(t *testing.T, world *World, queue *fakeVQS, timeout time.Duration) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input e2eInput) (e2eOutput, error) {
		first, err := workflow.Step(ctx, double, input.N)
		if err != nil {
			return e2eOutput{}, err
		}
		many, err := workflow.All(ctx, double, []int{1, 2, 3})
		if err != nil {
			return e2eOutput{}, err
		}
		// The timer is declared under a cancellation context, whose
		// reference the runtime reads back from the replay.
		timerCtx, _, err := workflow.WithCancel(ctx)
		if err != nil {
			return e2eOutput{}, err
		}
		if err := workflow.Sleep(timerCtx, 30*time.Millisecond); err != nil {
			return e2eOutput{}, err
		}
		hook := workflow.CreateHook[string](ctx, workflow.HookOptions{Token: "e2e-" + workflow.GetWorkflowMetadata(ctx).RunID})
		payload, err := hook.Next(ctx)
		if err != nil {
			return e2eOutput{}, err
		}
		written, err := workflow.Step(ctx, writeText, payload)
		if err != nil {
			return e2eOutput{}, err
		}
		sum := first
		for _, value := range many {
			sum += value
		}
		return e2eOutput{Sum: sum, Payload: payload, Written: written}, nil
	})
	workflow.RegisterStep(registry, double)
	workflow.RegisterStep(registry, writeText)
	consumer := Flow(world, registry)
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), timeout)
	defer cancel()
	go deliverAll(ctx, t, queue, consumer)

	run, err := workflow.Start(ctx, e2eInput{N: 5})
	if err != nil {
		t.Fatal(err)
	}
	token := "e2e-" + run.ID()
	for {
		if _, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: token}); err == nil {
			break
		}
		if ctx.Err() != nil {
			events, _ := world.EventsList(context.Background(), worlds.EventsListInput{RunID: worlds.RunID(run.ID())})
			for _, event := range events.Data {
				t.Logf("%s %s %s %s", event.EventID, event.EventType, event.CorrelationID, event.Data)
			}
			t.Fatalf("hook was not created: %v", ctx.Err())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := workflow.ResumeHook(ctx, token, "hello"); err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil {
		events, _ := world.EventsList(context.Background(), worlds.EventsListInput{RunID: worlds.RunID(run.ID())})
		for _, event := range events.Data {
			t.Logf("%s %s %s %s", event.EventID, event.EventType, event.CorrelationID, event.Data)
		}
		t.Fatal(err)
	}
	if want := (e2eOutput{Sum: 10 + 2 + 4 + 6, Payload: "hello", Written: "hello"}); output != want {
		t.Fatalf("output = %+v, want %+v", output, want)
	}
	reader, err := run.Reader(ctx)
	if err != nil {
		t.Fatal(err)
	}
	chunk, err := reader.Next()
	if err != nil || string(chunk.Data) != "hello" {
		t.Fatalf("stream chunk = %+v err=%v", chunk, err)
	}

	// Flows of the run were serialized by their run ID, and step deliveries
	// not at all.
	queue.mu.Lock()
	keyed := 0
	for _, message := range queue.messages {
		body := readBody(t, message.body).Payload.WorkflowInvoke
		switch {
		case body.StepID != "" && message.concurrencyKey != "":
			t.Errorf("step delivery %+v has concurrency key %q", body, message.concurrencyKey)
		case body.StepID == "" && message.concurrencyKey != run.ID():
			t.Errorf("flow %+v has concurrency key %q", body, message.concurrencyKey)
		case body.StepID == "":
			keyed++
		}
	}
	queue.mu.Unlock()
	if keyed == 0 {
		t.Error("no flow was published")
	}

	// The backend kept the wait's resume time only.
	events, err := world.EventsList(ctx, worlds.EventsListInput{RunID: worlds.RunID(run.ID())})
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events.Data {
		if event.EventType != worlds.EventTypeWaitCreated {
			continue
		}
		var data protocol.WaitCreatedData
		if err := protocol.Unmarshal(event.Data, &data); err != nil || data.ResumeAt == 0 {
			t.Fatalf("wait as the backend keeps it = %s err=%v", event.Data, err)
		}
	}
}

// liveConfig returns the configuration of a World on Vercel's workflow
// backend, from the variables the Workflow SDK's tests use:
// WORKFLOW_VERCEL_AUTH_TOKEN, a Vercel access token, and WORKFLOW_VERCEL_PROJECT
// and WORKFLOW_VERCEL_TEAM, the project and team to use. The World is given
// the project's newest production deployment, since the backend refuses to
// create a run without a deployment ID and a run's key is fetched for its
// deployment. It skips the test without a token.
func liveConfig(t *testing.T) Config {
	t.Helper()
	token := os.Getenv("WORKFLOW_VERCEL_AUTH_TOKEN")
	if token == "" {
		t.Skip("set WORKFLOW_VERCEL_AUTH_TOKEN to run against Vercel")
	}
	project, team := os.Getenv("WORKFLOW_VERCEL_PROJECT"), os.Getenv("WORKFLOW_VERCEL_TEAM")
	deployment, err := latestDeployment(context.Background(), token, project, team)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("VERCEL_DEPLOYMENT_ID", deployment)
	return Config{
		PublicURL:     "http://localhost/v1/workflow",
		Token:         token,
		ProjectConfig: &ProjectConfig{ProjectID: project, TeamID: team},
	}
}

// latestDeployment returns the ID of the project's newest ready production
// deployment, through Vercel's API with token.
func latestDeployment(ctx context.Context, token, project, team string) (string, error) {
	query := url.Values{"projectId": {project}, "target": {"production"}, "state": {"READY"}, "limit": {"1"}}
	if team != "" {
		query.Set("teamId", team)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://api.vercel.com/v6/deployments?"+query.Encode(), nil)
	if err != nil {
		return "", err
	}
	request.Header.Set("Authorization", "Bearer "+token)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	var answer struct {
		Deployments []struct {
			UID string `json:"uid"`
		} `json:"deployments"`
	}
	if response.StatusCode != http.StatusOK || json.NewDecoder(response.Body).Decode(&answer) != nil || len(answer.Deployments) == 0 {
		return "", fmt.Errorf("no ready production deployment of project %s: %s", project, response.Status)
	}
	return answer.Deployments[0].UID, nil
}

// lockedInput holds the lock until the hook Token is resumed.
type lockedInput struct{ Token string }

type lockedOutput struct {
	FencingToken uint64
	Released     bool
}

func (lockedInput) Workflow(lockedOutput) {}

// TestLocksAndRateLimitsRunEndToEnd runs two workflows that each take a slot
// of one rate limit and then hold one lock until the other waits for it, so
// the second of them waits for the rate limit's next slot and for the first
// to give the lock back, which hands the slot on.
func TestLocksAndRateLimitsRunEndToEnd(t *testing.T) {
	all, queue, backend := newWorlds(t, 1)
	world := all[0]
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input lockedInput) (lockedOutput, error) {
		limit := workflow.RateLimitOptions{Key: "api", Limit: 1, Period: 500 * time.Millisecond}
		if _, err := workflow.CreateRateLimit(ctx, limit).Value(ctx); err != nil {
			return lockedOutput{}, err
		}
		slot, err := workflow.CreateLock(ctx, "orders", workflow.LockOptions{Lease: time.Minute}).Value(ctx)
		if err != nil {
			return lockedOutput{}, err
		}
		if _, err := workflow.CreateHook[bool](ctx, workflow.HookOptions{Token: input.Token}).Next(ctx); err != nil {
			return lockedOutput{}, err
		}
		release, err := slot.Release(ctx)
		if err != nil {
			return lockedOutput{}, err
		}
		return lockedOutput{FencingToken: slot.FencingToken, Released: release.Released}, nil
	})
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	go deliverAll(ctx, t, queue, Flow(world, registry))

	var runs []*workflow.Run[lockedOutput]
	holds := []string{"locks:first", "locks:second"}
	for _, token := range holds {
		run, err := workflow.Start(ctx, lockedInput{Token: token})
		if err != nil {
			t.Fatal(err)
		}
		runs = append(runs, run)
	}
	waiting := func() bool {
		for _, run := range runs {
			events, _ := world.EventsList(ctx, worlds.EventsListInput{RunID: worlds.RunID(run.ID())})
			for _, event := range events.Data {
				var created protocol.LockCreatedData
				if event.EventType == worlds.EventTypeLockCreated && protocol.Unmarshal(event.Data, &created) == nil && created.RetryAt != nil {
					return true
				}
			}
		}
		return false
	}
	for !waiting() {
		if ctx.Err() != nil {
			t.Fatal("no run waited for the lock")
		}
		time.Sleep(10 * time.Millisecond)
	}
	var resumes sync.WaitGroup
	for _, token := range holds {
		resumes.Go(func() {
			if err := workflow.ResumeHookWithRetries(ctx, token, true, 3000, 10*time.Millisecond); err != nil {
				t.Errorf("resume %s: %v", token, err)
			}
		})
	}
	resumes.Wait()
	tokens := map[uint64]bool{}
	for _, run := range runs {
		output, err := run.Value(ctx)
		events, _ := world.EventsList(context.Background(), worlds.EventsListInput{RunID: worlds.RunID(run.ID())})
		if err != nil || !output.Released || output.FencingToken == 0 {
			for _, event := range events.Data {
				t.Logf("%s %s %s %s", event.EventID, event.EventType, event.CorrelationID, event.Data)
			}
			t.Fatalf("output = %+v err=%v, want a released slot", output, err)
		}
		tokens[output.FencingToken] = true
	}
	if len(tokens) != 2 {
		t.Fatalf("fencing tokens = %v, want one per run", tokens)
	}
	if backend.count("POST v5/runs/:id/events/lock_created") == 0 || backend.count("POST v5/runs/:id/events/rate_created") == 0 {
		t.Fatal("no lock or rate limit call was written")
	}
}

// TestMain compiles the native core before any test's deadline starts.
func TestMain(m *testing.M) { nativecoretest.Main(m) }

func TestRunIDsMatchWorldVercel(t *testing.T) {
	// The expected IDs are what the Workflow SDK's Vercel World encodes.
	for _, test := range []struct {
		ulid   string
		region worlds.Region
		want   string
	}{
		{"01ARZ3NDEKTSV4RRFFQ69G5FAV", RegionIAD1, "41ARZ3NDEK0GV4RRFFQ69G5FAV"},
		{"01ARZ3NDEKTSV4RRFFQ69G5FAV", RegionSYD1, "41ARZ3NDEKBGV4RRFFQ69G5FAV"},
		{"01ARZ3NDEKTSV4RRFFQ69G5FAV", RegionFRA1, "41ARZ3NDEK50V4RRFFQ69G5FAV"},
		{"01KD7T6Y0000000000000000ZZ", RegionIAD1, "41KD7T6Y000GG00000000000ZZ"},
		{"01KD7T6Y0000000000000000ZZ", RegionSYD1, "41KD7T6Y00BGG00000000000ZZ"},
		{"3ZZZZZZZZZZZZZZZZZZZZZZZZZ", RegionFRA1, "7ZZZZZZZZZ50ZZZZZZZZZZZZZZ"},
	} {
		got := tagRunID(worlds.RunID("wrun_"+test.ulid), test.region)
		if got != worlds.RunID("wrun_"+test.want) {
			t.Errorf("tag %s in %s = %s, want wrun_%s", test.ulid, test.region, got, test.want)
		}
		if region, ok := runRegion(got); !ok || region != test.region {
			t.Errorf("region of %s = %s, %t", got, region, ok)
		}
	}
	if region, ok := runRegion("wrun_01ARZ3NDEKTSV4RRFFQ69G5FAV"); !ok || region != RegionIAD1 {
		t.Errorf("untagged run region = %s, %t; want iad1", region, ok)
	}
	if _, ok := runRegion("wrun_missing"); ok {
		t.Error("a non-ULID run ID has a region")
	}
	if got := tagRunID("wrun_missing", RegionSYD1); got != "wrun_missing" {
		t.Errorf("tagging a non-ULID run ID = %s", got)
	}
	// The zero Region is VERCEL_REGION's.
	t.Setenv("VERCEL_REGION", "lhr1")
	if region, _ := runRegion(tagRunID("wrun_01ARZ3NDEKTSV4RRFFQ69G5FAV", "")); region != RegionLHR1 {
		t.Errorf("default region = %s, want lhr1", region)
	}
}

func TestResolveLatestDeploymentID(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	all, _, _ := newWorlds(t, 1)
	world := all[0]
	t.Setenv("VERCEL", "1")
	t.Setenv("VERCEL_TOKEN", "user-token")
	useOIDCToken(world, "test-oidc")
	world.deploymentID, world.project.TeamID = "dpl_current", "team_1"
	var requests []string
	api := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests = append(requests, request.Header.Get("Authorization")+" "+request.URL.String())
		switch {
		case request.URL.Path == "/v6/deployments":
			_, _ = writer.Write([]byte(`{"deployments":[{"uid":"dpl_source"}]}`))
		case request.URL.Path == "/v1/workflow/resolve-latest-deployment/dpl_missing":
			http.Error(writer, "not found", http.StatusNotFound)
		case strings.HasPrefix(request.URL.Path, "/v1/workflow/resolve-latest-deployment/"):
			_, _ = writer.Write([]byte(`{"id":"dpl_latest"}`))
		default:
			http.NotFound(writer, request)
		}
	}))
	defer api.Close()
	world.apiURL = api.URL

	// In a deployment, Vercel's API answers for it, asked with the OIDC token,
	// which names the deployment's own team, rather than VERCEL_TOKEN.
	if id, err := world.ResolveLatestDeploymentID(ctx); err != nil || id != "dpl_latest" {
		t.Fatalf("latest = %q, %v", id, err)
	}
	if want := "Bearer test-oidc /v1/workflow/resolve-latest-deployment/dpl_current?teamId=team_1"; len(requests) != 1 || requests[0] != want {
		t.Fatalf("requests = %q, want %q", requests, want)
	}

	// Outside a deployment, it starts from the project's newest ready
	// deployment in its environment, asked with VERCEL_TOKEN.
	t.Setenv("VERCEL", "")
	requests = nil
	world.deploymentID, world.project.ProjectID, world.project.Environment, world.project.GitBranch = "", "prj_1", "preview", "main"
	if id, err := world.ResolveLatestDeploymentID(ctx); err != nil || id != "dpl_latest" {
		t.Fatalf("latest outside a deployment = %q, %v", id, err)
	}
	if len(requests) != 2 || requests[0] != "Bearer user-token /v6/deployments?branch=main&limit=1&projectId=prj_1&state=READY&target=preview&teamId=team_1" || !strings.Contains(requests[1], "/resolve-latest-deployment/dpl_source") {
		t.Fatalf("requests = %q", requests)
	}
	world.project.GitBranch = ""
	if _, err := world.ResolveLatestDeploymentID(ctx); err == nil || !strings.Contains(err.Error(), "GitBranch") {
		t.Fatalf("latest preview without a branch = %v, want a GitBranch error", err)
	}
	world.project.ProjectID = ""
	if _, err := world.ResolveLatestDeploymentID(ctx); err == nil {
		t.Fatal("latest without a deployment or project resolved")
	}

	// A deployment the token's team cannot see fails with a hint to set the
	// team.
	world.deploymentID = "dpl_missing"
	if _, err := world.ResolveLatestDeploymentID(ctx); err == nil || !strings.Contains(err.Error(), "ProjectConfig.TeamID") {
		t.Fatalf("latest of a deployment of another team = %v, want a TeamID hint", err)
	}
}

func TestEncryptionKeysMatchWorldVercel(t *testing.T) {
	deploymentKey := bytes.Repeat([]byte{1}, 32)
	t.Setenv("VERCEL", "1")
	t.Setenv("VERCEL_DEPLOYMENT_ID", "dpl_this")
	t.Setenv("VERCEL_DEPLOYMENT_KEY", base64.StdEncoding.EncodeToString(deploymentKey))
	t.Setenv("VERCEL_PROJECT_ID", "prj_1")
	t.Setenv("VERCEL_TOKEN", "")
	all, _, _ := newWorlds(t, 1)
	world := all[0]
	ctx := context.Background()

	// A run of this deployment derives its key from the deployment key.
	want, err := worlds.DeriveRunKey(deploymentKey, "prj_1", "wrun_1")
	if err != nil {
		t.Fatal(err)
	}
	for _, deploymentID := range []string{"", "dpl_this"} {
		if key, err := world.EncryptionKeyForRun(ctx, "wrun_1", deploymentID); err != nil || !bytes.Equal(key, want) {
			t.Fatalf("local key for %q = %x err=%v", deploymentID, key, err)
		}
	}

	// A run of another deployment asks Vercel's API, authorized by the OIDC
	// token, retrying while it is unavailable.
	shorten(t, &readRetryBase, time.Millisecond)
	other := bytes.Repeat([]byte{9}, 32)
	calls := 0
	api := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		calls++
		if calls == 1 {
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if request.URL.Path != "/v1/workflow/run-key/dpl_other" || request.URL.Query().Get("projectId") != "prj_1" || request.URL.Query().Get("runId") == "" || request.Header.Get("Authorization") != "Bearer test-oidc" {
			http.Error(writer, "unexpected request "+request.URL.String(), http.StatusBadRequest)
			return
		}
		if request.URL.Query().Get("runId") == "wrun_none" {
			_, _ = writer.Write([]byte(`{"key":null}`))
			return
		}
		_, _ = writer.Write([]byte(`{"key":"` + base64.StdEncoding.EncodeToString(other) + `"}`))
	}))
	defer api.Close()
	world.apiURL = api.URL
	if key, err := world.EncryptionKeyForRun(ctx, "wrun_1", "dpl_other"); err != nil || !bytes.Equal(key, other) || calls != 2 {
		t.Fatalf("fetched key = %x err=%v calls=%d", key, err, calls)
	}

	// Outside a function, a key asked for without a deployment is the one of
	// the deployment the run is pinned to.
	t.Setenv("VERCEL", "")
	pinned := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: pinned, WorkflowName: "flow", Input: []byte(`[1]`), DeploymentID: "dpl_other"}); err != nil {
		t.Fatal(err)
	}
	calls = 1
	if key, err := world.EncryptionKeyForRun(ctx, pinned, ""); err != nil || !bytes.Equal(key, other) || calls != 2 {
		t.Fatalf("key of the run's deployment = %x err=%v calls=%d", key, err, calls)
	}
	// A run the backend does not have yet is this World's deployment's, and
	// without a deployment of its own the World has no key for it.
	own := world.deploymentID
	world.deploymentID = ""
	if key, err := world.EncryptionKeyForRun(ctx, worlds.NewRunID(), ""); err != nil || key != nil {
		t.Fatalf("key of a missing run without a deployment = %x err=%v", key, err)
	}
	world.deploymentID = "dpl_other"
	calls = 1
	if key, err := world.EncryptionKeyForRun(ctx, worlds.NewRunID(), ""); err != nil || !bytes.Equal(key, other) || calls != 2 {
		t.Fatalf("key of a missing run = %x err=%v calls=%d, want the World's deployment's", key, err, calls)
	}
	world.deploymentID = own
	t.Setenv("VERCEL", "1")

	// A rate limit is Vercel's answer, and is not asked about again.
	limited := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		calls++
		writer.WriteHeader(http.StatusTooManyRequests)
	}))
	defer limited.Close()
	calls, world.apiURL = 0, limited.URL
	if _, err := world.EncryptionKeyForRun(ctx, "wrun_1", "dpl_other"); err == nil || calls != 1 {
		t.Fatalf("rate limited key = %v after %d calls, want its failure after one", err, calls)
	}

	// Without a project, payloads are not encrypted.
	t.Setenv("VERCEL_PROJECT_ID", "")
	if key, err := world.EncryptionKeyForRun(ctx, "wrun_1", ""); err != nil || key != nil {
		t.Fatalf("key without project = %x err=%v", key, err)
	}
}
