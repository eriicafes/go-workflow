package rpc_test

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
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/rpc"
	"github.com/eriicafes/go-workflow/worlds/worldkit"
)

func TestStaleTokenResumeReturnsTakeoverRaceWithoutRedirectingPayload(t *testing.T) {
	for _, mode := range []string{"direct resume", "HTTP resume", "webhook"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			base := testsupport.New(t, nil, testsupport.HoldQueue())
			defer base.Close()
			world := &hookTakeoverWorld{World: base}
			for _, id := range []worlds.RunID{runOld, runNew} {
				if _, err := base.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: id, WorkflowName: "takeover"}); err != nil {
					t.Fatal(err)
				}
			}
			data := jsonData(worlds.EventTypeHookCreated, `{"token":"racing-token"}`)
			if mode == "webhook" {
				data = jsonData(worlds.EventTypeHookCreated, `{"token":"racing-token","isWebhook":true}`)
			}
			if _, err := base.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runOld, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: "hook_oldrun", Data: data}}); err != nil {
				t.Fatal(err)
			}
			world.takeover.Store(true)
			if mode == "webhook" {
				response := httptest.NewRecorder()
				worldkit.Webhook(world).ServeHTTP(response, httptest.NewRequest(http.MethodPost, worldkit.WebhookPath+"racing-token", bytes.NewBufferString(`{"value":42}`)))
				if response.Code != http.StatusServiceUnavailable {
					t.Fatalf("takeover response=%d body=%s", response.Code, response.Body.String())
				}
			} else {
				client := worlds.NewClient(world)
				if mode == "HTTP resume" {
					client = rpc.NewClient("http://world/v1/workflow", newInMemoryHTTPClient(rpc.Handler(world, "")))
				}
				if err := client.HooksResume(ctx, worlds.ClientHooksResumeParams{Token: "racing-token", Data: []byte(`42`)}); err == nil || !strings.Contains(err.Error(), "was force-claimed by another workflow") {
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

func TestNewHTTPClientExecutesWorkflow(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(_ context.Context, input clientInput) (clientOutput, error) {
		return clientOutput{Value: input.Value}, nil
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	client := workflow.NewHTTPClient("http://world/v1/workflow", newInMemoryHTTPClient(rpc.Handler(world, "")))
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

func TestHTTPClientWritesAndReadsRunStreams(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(_ context.Context, input clientInput) (clientOutput, error) {
		return clientOutput{Value: input.Value}, nil
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	client := workflow.NewHTTPClient("http://world/v1/workflow", newInMemoryHTTPClient(rpc.Handler(world, "")))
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
	world := testsupport.New(t, nil)
	defer world.Close()
	var requests atomic.Int32
	handler := rpc.Handler(world, "")
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests.Add(1)
		handler.ServeHTTP(writer, request)
	}))
	defer server.Close()

	client := rpc.NewClient(server.URL + "/v1/workflow")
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

func TestHTTPClientReadsStreamsFromAChunkIndex(t *testing.T) {
	world := testsupport.New(t, nil)
	ctx := context.Background()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runStream, WorkflowName: "stream"}); err != nil {
		t.Fatal(err)
	}
	if err := world.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiParams{RunID: runStream, Name: "s", Chunks: [][]byte{[]byte("a"), []byte("b"), []byte("c")}}); err != nil {
		t.Fatal(err)
	}
	client := rpc.NewClient("http://world/v1/workflow", newInMemoryHTTPClient(rpc.Handler(world, "")))
	chunks, err := client.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runStream, Name: "s", StartIndex: -2})
	if err != nil || len(chunks.Data) != 2 || chunks.Data[0].Index != 1 || string(chunks.Data[1].Data) != "c" {
		t.Fatalf("last two chunks over HTTP = %#v err=%v", chunks, err)
	}
}

func TestHTTPClientReturnsWorldErrors(t *testing.T) {
	world := testsupport.New(t, nil)
	defer world.Close()
	client := workflow.NewHTTPClient("http://world/v1/workflow", newInMemoryHTTPClient(rpc.Handler(world, "")))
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

func TestHTTPClientRunsTheServersLockTicks(t *testing.T) {
	ctx := context.Background()
	next := time.UnixMilli(1_700_000_005_000).UTC()
	world := tickingWorld{AppendOnlyWorld: testsupport.New(t, nil), next: next}
	defer world.Close()
	server := httptest.NewServer(rpc.Handler(world, httpPrefix))
	defer server.Close()
	client := rpc.NewClient(server.URL + httpPrefix)

	result, err := client.LocksTick(ctx, worlds.LocksTickParams{ID: "tick_a", DeploymentID: "dpl_a"})
	want := worlds.LocksTickResult{
		LockHandoffs: []worlds.LockHandoff{{RunID: "wrun_a", CorrelationID: "lock_1", FencingToken: 3, WorkflowName: "w", DeploymentID: "dpl_a"}},
		Next:         &worlds.LockTickRef{ID: "tick_a", At: next},
	}
	if err != nil || !reflect.DeepEqual(result, want) {
		t.Fatalf("LocksTick = %+v, %v, want %+v", result, err, want)
	}

	plain := testsupport.New(t, nil)
	defer plain.Close()
	unsupported := httptest.NewServer(rpc.Handler(untickedWorld{plain}, httpPrefix))
	defer unsupported.Close()
	if _, err := rpc.NewClient(unsupported.URL+httpPrefix).LocksTick(ctx, worlds.LocksTickParams{ID: "tick_a"}); !errors.Is(err, errors.ErrUnsupported) {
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
	world := earlyWorld{AppendOnlyWorld: testsupport.New(t, nil), err: early}
	defer world.Close()
	server := httptest.NewServer(rpc.Handler(world, httpPrefix))
	defer server.Close()

	_, err := rpc.NewClient(server.URL+httpPrefix).EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: "wrun_a"})
	got, ok := errors.AsType[*worlds.TooEarlyError](err)
	if !ok || !reflect.DeepEqual(got, early) {
		t.Fatalf("EventsCreate = %#v, want %#v", err, early)
	}
}

func TestHTTPClientReturnsALockRefusalByItsCode(t *testing.T) {
	refused := &worlds.LockRefusedError{Code: worlds.LockNotHeld, Message: "lock call lock_1 does not hold fencing token 7"}
	world := earlyWorld{AppendOnlyWorld: testsupport.New(t, nil), err: refused}
	defer world.Close()
	server := httptest.NewServer(rpc.Handler(world, httpPrefix))
	defer server.Close()

	_, err := rpc.NewClient(server.URL+httpPrefix).EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: "wrun_a"})
	got, ok := errors.AsType[*worlds.LockRefusedError](err)
	if !ok || *got != *refused || !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("EventsCreate = %#v, want %#v matching ErrEventInvalid", err, refused)
	}
}

func TestSDKTooEarlyCarriesTheLockTickOfAWaitingCall(t *testing.T) {
	at := time.UnixMilli(1_900_000_000_000).UTC()
	for _, early := range []*worlds.TooEarlyError{
		{RetryAfter: 900 * time.Second, RetryAt: &at, LockTick: &worlds.LockTickRef{ID: "lt:1", At: at}},
		{RetryAfter: time.Second},
	} {
		world := earlyWorld{AppendOnlyWorld: testsupport.New(t, nil), err: early}
		server := httptest.NewServer(rpc.Handler(world, httpPrefix))
		_, err := rpc.NewClient(server.URL+httpPrefix).EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: "wrun_a"})
		server.Close()
		world.Close()
		got, ok := errors.AsType[*worlds.TooEarlyError](err)
		if !ok || !reflect.DeepEqual(got.LockTick, early.LockTick) {
			t.Errorf("EventsCreate = %#v, want the lock tick %+v", err, early.LockTick)
		}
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

type hookTakeoverWorld struct {
	worlds.World
	takeover atomic.Bool
}

func (w *hookTakeoverWorld) EventsCreate(ctx context.Context, input worlds.EventsCreateParams) (worlds.EventResult, error) {
	if input.Event.EventType == worlds.EventTypeHookReceived && input.RunID == runOld && w.takeover.CompareAndSwap(true, false) {
		if _, err := w.World.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runNew, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: "hook_newrun", Data: jsonData(worlds.EventTypeHookCreated, `{"token":"racing-token","force":true}`)}}); err != nil {
			return worlds.EventResult{}, err
		}
		if _, err := w.World.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runOld, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCompleted}}); err != nil {
			return worlds.EventResult{}, err
		}
	}
	return w.World.EventsCreate(ctx, input)
}

var runOld = worlds.NewRunID()

// runResume is a run ID minted when the tests start, as a World requires

// of a new run.

var runNew = worlds.NewRunID()

// tickingWorld runs one lock tick, which hands a slot to wrun_a and names

// the next tick at next.

type clientInput struct{ Value int }

func (clientInput) Workflow(clientOutput) {}

type clientOutput struct{ Value int }

var runStream = worlds.NewRunID()

// runNew is a run ID minted when the tests start, as a World requires

// of a new run.

type tickingWorld struct {
	*testsupport.AppendOnlyWorld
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
	*testsupport.AppendOnlyWorld
	err error
}

func (w earlyWorld) EventsCreate(context.Context, worlds.EventsCreateParams) (worlds.EventResult, error) {
	return worlds.EventResult{}, w.err
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}
