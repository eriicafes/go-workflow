package worlds_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/localtest"
	"github.com/eriicafes/go-workflow/worlds"
	localworld "github.com/eriicafes/go-workflow/worlds/local"
)

type clientInput struct{ Value int }
type clientOutput struct{ Value int }

func (clientInput) Workflow(clientOutput) {}

type hookTakeoverWorld struct {
	worlds.World
	takeover atomic.Bool
}

func (w *hookTakeoverWorld) EventsCreate(ctx context.Context, input worlds.EventsCreateParams) (worlds.EventResult, error) {
	if input.Event.EventType == worlds.EventTypeHookReceived && input.RunID == runOld && w.takeover.CompareAndSwap(true, false) {
		if _, err := w.World.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runNew, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: "hook_newrun", Data: []byte(`{"token":"racing-token","force":true}`)}}); err != nil {
			return worlds.EventResult{}, err
		}
		if _, err := w.World.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runOld, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCompleted}}); err != nil {
			return worlds.EventResult{}, err
		}
	}
	return w.World.EventsCreate(ctx, input)
}

func TestStaleTokenResumeReturnsTakeoverRaceWithoutRedirectingPayload(t *testing.T) {
	for _, mode := range []string{"direct resume", "HTTP resume", "webhook"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			base := localtest.NewManual(t)
			defer base.Close()
			world := &hookTakeoverWorld{World: base}
			for _, id := range []worlds.RunID{runOld, runNew} {
				if _, err := base.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: id, WorkflowName: "takeover"}); err != nil {
					t.Fatal(err)
				}
			}
			data := []byte(`{"token":"racing-token"}`)
			if mode == "webhook" {
				data = []byte(`{"token":"racing-token","isWebhook":true}`)
			}
			if _, err := base.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runOld, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: "hook_oldrun", Data: data}}); err != nil {
				t.Fatal(err)
			}
			world.takeover.Store(true)
			if mode == "webhook" {
				response := httptest.NewRecorder()
				worlds.HTTPHandler(world, "").ServeHTTP(response, httptest.NewRequest(http.MethodPost, worlds.WebhookPath+"racing-token", bytes.NewBufferString(`{"value":42}`)))
				if response.Code != http.StatusServiceUnavailable {
					t.Fatalf("takeover response=%d body=%s", response.Code, response.Body.String())
				}
			} else {
				client := worlds.NewClient(world)
				if mode == "HTTP resume" {
					client = worlds.NewHTTPClient("http://world/v1/workflow", newInMemoryHTTPClient(worlds.HTTPHandler(world, "")))
				}
				if err := client.HooksResume(ctx, worlds.ClientHooksResumeParams{Token: "racing-token", Data: []byte(`42`)}); err == nil || !strings.Contains(err.Error(), "hook token was force claimed") {
					t.Fatalf("resume race error=%v", err)
				}
			}
			for _, id := range []worlds.RunID{runOld, runNew} {
				page, err := base.EventsList(ctx, worlds.EventsListParams{RunID: id})
				if err != nil {
					t.Fatal(err)
				}
				receives := 0
				for _, event := range page.Data {
					if event.EventType == worlds.EventTypeHookReceived {
						receives++
					}
				}
				want := 0
				if receives != want {
					t.Fatalf("run=%s receives=%d want=%d", id, receives, want)
				}
			}
		})
	}
}

func increment(_ context.Context, value int) (int, error) { return value + 1, nil }

func TestNewClientExecutesWorkflowAndDurableStep(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input clientInput) (clientOutput, error) {
		value, err := workflow.Step(ctx, increment, input.Value)
		return clientOutput{Value: value}, err
	})
	workflow.RegisterStep(registry, increment)
	world := localtest.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 10*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, clientInput{Value: 41})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if output.Value != 42 {
		t.Fatalf("output = %#v", output)
	}
}

func TestNewHTTPClientExecutesWorkflow(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(_ context.Context, input clientInput) (clientOutput, error) {
		return clientOutput{Value: input.Value}, nil
	})
	world := localtest.New(t, registry)
	defer world.Close()
	client := workflow.NewHTTPClient("http://world/v1/workflow", newInMemoryHTTPClient(worlds.HTTPHandler(world, "")))
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), client), 10*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, clientInput{Value: 7})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if output.Value != 7 {
		t.Fatalf("output = %#v", output)
	}
}

func TestNewHTTPClientRejectsInvalidEndpoints(t *testing.T) {
	for _, endpoint := range []string{"", "/v1/workflow", "localhost:8080"} {
		t.Run(endpoint, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("NewHTTPClient did not panic")
				}
			}()
			_ = workflow.NewHTTPClient(endpoint)
		})
	}
}

func TestHTTPClientReportsRPCFailures(t *testing.T) {
	var calls atomic.Int32
	transport := roundTripperFunc(func(request *http.Request) (*http.Response, error) {
		calls.Add(1)
		return &http.Response{
			StatusCode: http.StatusServiceUnavailable,
			Status:     "503 Service Unavailable",
			Header:     make(http.Header),
			Body:       io.NopCloser(bytes.NewReader(nil)),
			Request:    request,
		}, nil
	})
	client := workflow.NewHTTPClient("http://world/v1/workflow", &http.Client{Transport: transport})
	ctx := workflow.NewContext(context.Background(), client)
	if _, err := workflow.Start(ctx, clientInput{}); err == nil {
		t.Fatal("Start accepted a failed RPC response")
	}
	// A failed spec is returned as an error and not cached.
	before := calls.Load()
	for range 2 {
		if spec, err := client.Spec(ctx); err == nil || !reflect.DeepEqual(spec, worlds.Spec{}) {
			t.Fatalf("spec after RPC failure = %#v, %v", spec, err)
		}
	}
	if calls.Load()-before != 2 {
		t.Fatalf("spec calls = %d, want 2", calls.Load()-before)
	}
}

func TestHTTPClientRejectsMalformedRPCResponses(t *testing.T) {
	transport := roundTripperFunc(func(request *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Status:     "200 OK",
			Header:     make(http.Header),
			Body:       io.NopCloser(bytes.NewBufferString("not cbor")),
			Request:    request,
		}, nil
	})
	client := workflow.NewHTTPClient("http://world/v1/workflow", &http.Client{Transport: transport})
	if _, err := workflow.Start(workflow.NewContext(context.Background(), client), clientInput{}); err == nil {
		t.Fatal("Start accepted a malformed RPC response")
	}
}

func newInMemoryHTTPClient(handler http.Handler) *http.Client {
	return &http.Client{Transport: roundTripperFunc(func(request *http.Request) (*http.Response, error) {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)
		return &http.Response{
			StatusCode: recorder.Code,
			Header:     recorder.Result().Header,
			Body:       io.NopCloser(bytes.NewReader(recorder.Body.Bytes())),
			Request:    request,
		}, nil
	})}
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

func TestHTTPClientWritesAndReadsRunStreams(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(_ context.Context, input clientInput) (clientOutput, error) {
		return clientOutput{Value: input.Value}, nil
	})
	world := localtest.New(t, registry)
	defer world.Close()
	client := workflow.NewHTTPClient("http://world/v1/workflow", newInMemoryHTTPClient(worlds.HTTPHandler(world, "")))
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), client), 10*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, clientInput{Value: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err != nil {
		t.Fatal(err)
	}
	writer, err := run.Writer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write([]byte("remote")); err != nil {
		t.Fatal(err)
	}
	if err := writer.CloseStream(); err != nil {
		t.Fatal(err)
	}
	reader, err := run.Reader(ctx)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "remote" {
		t.Fatalf("stream = %q", data)
	}
}

func TestHTTPClientCachesItsSpec(t *testing.T) {
	world := localtest.New(t, nil)
	defer world.Close()
	var requests atomic.Int32
	handler := worlds.HTTPHandler(world, "")
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests.Add(1)
		handler.ServeHTTP(writer, request)
	}))
	defer server.Close()

	client := worlds.NewHTTPClient(server.URL + "/v1/workflow")
	for range 3 {
		spec, err := client.Spec(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if spec.RPCVersion != worlds.RPCVersion || !reflect.DeepEqual(spec.Capabilities, world.Capabilities()) || !spec.Features.CreateBatch {
			t.Fatalf("spec = %#v", spec)
		}
	}
	if requests.Load() != 1 {
		t.Fatalf("requests = %d, want 1", requests.Load())
	}
}

func TestResumeHookQueuesADeliveryWhenTheHookIsNotActive(t *testing.T) {
	ctx := context.Background()
	world := localtest.NewManual(t)
	defer world.Close()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runResume, WorkflowName: "test"}); err != nil {
		t.Fatal(err)
	}
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runResume, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: "hook_resumed", Data: []byte(`{"token":"resume-token"}`)}}); err != nil {
		t.Fatal(err)
	}
	hook, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenParams{Token: "resume-token"})
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte(`{"request":{"method":"POST","url":"/"}}`)
	if _, err := worlds.ResumeHook(ctx, world, hook, payload, ""); err != nil {
		t.Fatal(err)
	}

	// A resume of a disposed hook is refused, as when an earlier resume
	// recorded its payload but stopped before queueing, and queues anyway.
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runResume, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookDisposed, CorrelationID: "hook_resumed"}}); err != nil {
		t.Fatal(err)
	}
	_, err = worlds.ResumeHook(ctx, world, hook, payload, "")
	if _, ok := errors.AsType[*worlds.HookNotFoundError](err); !ok {
		t.Fatalf("error = %v, want &HookNotFoundError{}", err)
	}
	if queued := world.QueuedMessages(); len(queued) != 2 || queued[1].Message.RunID() != runResume || !queued[1].Message.SerializedFlow() {
		t.Fatalf("queued = %#v, want a flow of the run for each resume", queued)
	}
}

func TestHTTPClientReadsStreamsFromAChunkIndex(t *testing.T) {
	world := localtest.New(t, nil)
	ctx := context.Background()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runStream, WorkflowName: "stream"}); err != nil {
		t.Fatal(err)
	}
	if err := world.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiParams{RunID: runStream, Name: "s", Chunks: [][]byte{[]byte("a"), []byte("b"), []byte("c")}}); err != nil {
		t.Fatal(err)
	}
	client := worlds.NewHTTPClient("http://world/v1/workflow", newInMemoryHTTPClient(worlds.HTTPHandler(world, "")))
	chunks, err := client.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runStream, Name: "s", StartIndex: -2})
	if err != nil || len(chunks.Data) != 2 || chunks.Data[0].Index != 1 || string(chunks.Data[1].Data) != "c" {
		t.Fatalf("last two chunks over HTTP = %#v err=%v", chunks, err)
	}
}

func TestHTTPClientReturnsWorldErrors(t *testing.T) {
	world := localtest.New(t, nil)
	defer world.Close()
	client := workflow.NewHTTPClient("http://world/v1/workflow", newInMemoryHTTPClient(worlds.HTTPHandler(world, "")))
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), client), 10*time.Second)
	defer cancel()

	if _, err := client.RunsGet(ctx, worlds.RunsGetParams{RunID: "wrun_missing"}); !errors.Is(err, worlds.ErrRunNotFound) {
		t.Fatalf("RunsGet error = %v, want ErrRunNotFound", err)
	}
	// An error type crosses with its fields.
	err := workflow.ResumeHook(ctx, "token-missing", "value")
	if notFound, ok := errors.AsType[*workflow.HookNotFoundError](err); !ok || notFound.Token != "token-missing" {
		t.Fatalf("ResumeHook error = %v, want a *HookNotFoundError for token-missing", err)
	}
	if hook, ok, err := workflow.GetHook[string](ctx, "token-missing"); hook != nil || ok || err != nil {
		t.Fatalf("GetHook = %v, %v, %v, want not found", hook, ok, err)
	}
	run, err := workflow.GetRun[clientOutput](ctx, "wrun_missing")
	if err != nil {
		t.Fatal(err)
	}
	if exists, err := run.Exists(ctx); exists || err != nil {
		t.Fatalf("Exists = %v, %v, want false", exists, err)
	}
}

func TestCreateRunQueuesAPendingRunAgain(t *testing.T) {
	ctx := context.Background()
	world := localtest.NewManual(t)
	defer world.Close()
	input := worlds.ClientRunsCreateParams{EventRunCreatedRequest: worlds.EventRunCreatedRequest{RunID: runRetried, WorkflowName: "flow"}}
	if _, err := worlds.CreateRun(ctx, queueOutage{world}, input); !errors.Is(err, errQueueUnavailable) {
		t.Fatalf("first create error = %v, want the queue error", err)
	}
	// The run exists already, which a start takes as its own.
	runID, err := worlds.CreateRun(ctx, world, input)
	if err != nil || runID != input.RunID {
		t.Fatalf("retried create = %q, %v", runID, err)
	}
	if queued := world.Queued(); len(queued) != 1 || queued[0].Message.RunID() != input.RunID {
		t.Fatalf("queued = %#v, want the run's delivery", queued)
	}
}

var errQueueUnavailable = errors.New("queue unavailable")

func TestHTTPClientRunsTheServersLockTicks(t *testing.T) {
	ctx := context.Background()
	next := time.UnixMilli(1_700_000_005_000).UTC()
	world := tickingWorld{World: localtest.New(t, nil), next: next}
	defer world.Close()
	server := httptest.NewServer(worlds.HTTPHandler(world, httpPrefix))
	defer server.Close()
	client := worlds.NewHTTPClient(server.URL + httpPrefix)

	result, err := client.LocksTick(ctx, worlds.LocksTickParams{ID: "tick_a", DeploymentID: "dpl_a"})
	want := worlds.LocksTickResult{
		LockHandoffs: []worlds.LockHandoff{{RunID: "wrun_a", CorrelationID: "lock_1", FencingToken: 3, WorkflowName: "w", DeploymentID: "dpl_a"}},
		Next:         &worlds.LockTickRef{ID: "tick_a", At: next},
	}
	if err != nil || !reflect.DeepEqual(result, want) {
		t.Fatalf("LocksTick = %+v, %v, want %+v", result, err, want)
	}

	plain := localtest.New(t, nil)
	defer plain.Close()
	unsupported := httptest.NewServer(worlds.HTTPHandler(untickedWorld{plain}, httpPrefix))
	defer unsupported.Close()
	if _, err := worlds.NewHTTPClient(unsupported.URL+httpPrefix).LocksTick(ctx, worlds.LocksTickParams{ID: "tick_a"}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("LocksTick of a World without ticks = %v, want errors.ErrUnsupported", err)
	}
}

func TestHTTPClientReturnsALockClaimsTooEarlyDetails(t *testing.T) {
	retryAt := time.UnixMilli(1_700_000_001_000).UTC()
	early := &worlds.TooEarlyError{
		RetryAfter:   time.Second,
		RetryAt:      &retryAt,
		LockTick:     &worlds.LockTickRef{ID: "tick_a", At: retryAt},
		LockHandoffs: []worlds.LockHandoff{{RunID: "wrun_b", CorrelationID: "lock_2", FencingToken: 4}},
	}
	world := earlyWorld{World: localtest.New(t, nil), err: early}
	defer world.Close()
	server := httptest.NewServer(worlds.HTTPHandler(world, httpPrefix))
	defer server.Close()

	_, err := worlds.NewHTTPClient(server.URL+httpPrefix).EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: "wrun_a"})
	got, ok := errors.AsType[*worlds.TooEarlyError](err)
	if !ok || !reflect.DeepEqual(got, early) {
		t.Fatalf("EventsCreate = %#v, want %#v", err, early)
	}
}

func TestHTTPClientReturnsALockRefusalByItsCode(t *testing.T) {
	refused := &worlds.LockRefusedError{Code: worlds.LockNotHeld, Message: "lock call lock_1 does not hold fencing token 7"}
	world := earlyWorld{World: localtest.New(t, nil), err: refused}
	defer world.Close()
	server := httptest.NewServer(worlds.HTTPHandler(world, httpPrefix))
	defer server.Close()

	_, err := worlds.NewHTTPClient(server.URL+httpPrefix).EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: "wrun_a"})
	got, ok := errors.AsType[*worlds.LockRefusedError](err)
	if !ok || *got != *refused || !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("EventsCreate = %#v, want %#v matching ErrEventInvalid", err, refused)
	}
}

// queueOutage fails every Queue call.
type queueOutage struct{ *localtest.Manual }

func (queueOutage) Queue(context.Context, worlds.QueueParams) (worlds.QueueResult, error) {
	return worlds.QueueResult{}, errQueueUnavailable
}

// runOld is a run ID minted when the tests start, as a World requires
// of a new run.
var runOld = worlds.NewRunID()

// runResume is a run ID minted when the tests start, as a World requires
// of a new run.
var runResume = worlds.NewRunID()

// runRetried is a run ID minted when the tests start, as a World requires
// of a new run.
var runRetried = worlds.NewRunID()

// runStream is a run ID minted when the tests start, as a World requires
// of a new run.
var runStream = worlds.NewRunID()

// runNew is a run ID minted when the tests start, as a World requires
// of a new run.
var runNew = worlds.NewRunID()

// tickingWorld runs one lock tick, which hands a slot to wrun_a and names
// the next tick at next.
type tickingWorld struct {
	*localworld.World
	next time.Time
}

func (w tickingWorld) LocksTick(_ context.Context, input worlds.LocksTickParams) (worlds.LocksTickResult, error) {
	return worlds.LocksTickResult{
		LockHandoffs: []worlds.LockHandoff{{RunID: "wrun_a", CorrelationID: "lock_1", FencingToken: 3, WorkflowName: "w", DeploymentID: input.DeploymentID}},
		Next:         &worlds.LockTickRef{ID: input.ID, At: w.next},
	}, nil
}

// untickedWorld is a World that implements no Locks and declares no
// LockTicks.
type untickedWorld struct{ worlds.World }

func (w untickedWorld) Capabilities() worlds.Capabilities {
	capabilities := w.World.Capabilities()
	capabilities.LockTicks = false
	return capabilities
}

// earlyWorld refuses every event with err.
type earlyWorld struct {
	*localworld.World
	err error
}

func (w earlyWorld) EventsCreate(context.Context, worlds.EventsCreateParams) (worlds.EventResult, error) {
	return worlds.EventResult{}, w.err
}
