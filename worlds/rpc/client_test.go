package rpc

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
)

func TestHTTPClientCachesItsSpec(t *testing.T) {
	world := testsupport.New(t, nil)
	defer world.Close()
	var requests atomic.Int32
	handler := NewServer(world)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests.Add(1)
		handler.ServeHTTP(writer, request)
	}))
	defer server.Close()

	client := NewClient(server.URL + httpPrefix)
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
	client := newInMemoryClient(world)
	chunks, err := client.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runStream, Name: "s", StartIndex: -2})
	if err != nil || len(chunks.Data) != 2 || chunks.Data[0].Index != 1 || string(chunks.Data[1].Data) != "c" {
		t.Fatalf("last two chunks over HTTP = %#v err=%v", chunks, err)
	}
}

func TestHTTPClientRunsTheServersLockTicks(t *testing.T) {
	ctx := context.Background()
	next := time.UnixMilli(1_700_000_005_000).UTC()
	world := tickingWorld{AppendOnlyWorld: testsupport.New(t, nil), next: next}
	defer world.Close()
	server := httptest.NewServer(NewServer(world))
	defer server.Close()
	client := NewClient(server.URL + httpPrefix)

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
	unsupported := httptest.NewServer(NewServer(untickedWorld{plain}))
	defer unsupported.Close()
	if _, err := NewClient(unsupported.URL+httpPrefix).LocksTick(ctx, worlds.LocksTickParams{ID: "tick_a"}); !errors.Is(err, errors.ErrUnsupported) {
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
	server := httptest.NewServer(NewServer(world))
	defer server.Close()

	_, err := NewClient(server.URL+httpPrefix).EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: "wrun_a"})
	got, ok := errors.AsType[*worlds.TooEarlyError](err)
	if !ok || !reflect.DeepEqual(got, early) {
		t.Fatalf("EventsCreate = %#v, want %#v", err, early)
	}
}

func TestHTTPClientReturnsALockRefusalByItsCode(t *testing.T) {
	refused := &worlds.LockRefusedError{Code: worlds.LockNotHeld, Message: "lock call lock_1 does not hold fencing token 7"}
	world := earlyWorld{AppendOnlyWorld: testsupport.New(t, nil), err: refused}
	defer world.Close()
	server := httptest.NewServer(NewServer(world))
	defer server.Close()

	_, err := NewClient(server.URL+httpPrefix).EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: "wrun_a"})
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
		server := httptest.NewServer(NewServer(world))
		_, err := NewClient(server.URL+httpPrefix).EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: "wrun_a"})
		server.Close()
		world.Close()
		got, ok := errors.AsType[*worlds.TooEarlyError](err)
		if !ok || !reflect.DeepEqual(got.LockTick, early.LockTick) {
			t.Errorf("EventsCreate = %#v, want the lock tick %+v", err, early.LockTick)
		}
	}
}

func TestTheClientReportsHTTPFailures(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	client := NewClient(server.URL)
	// A failed handshake is returned as an error and not cached.
	for range 2 {
		spec, err := client.Spec(context.Background())
		status, ok := err.(interface{ HTTPStatus() int })
		if !ok || status.HTTPStatus() != http.StatusServiceUnavailable || !reflect.DeepEqual(spec, worlds.Spec{}) {
			t.Fatalf("spec = %#v, %v, want the server's 503", spec, err)
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("spec calls = %d, want 2", calls.Load())
	}
}

func TestTheClientRejectsMalformedResponses(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("not cbor")) }))
	defer server.Close()
	if _, err := NewClient(server.URL).Spec(context.Background()); err == nil {
		t.Fatal("Spec accepted a malformed response")
	}
}

func TestTheClientsURLAndToken(t *testing.T) {
	t.Setenv("WORKFLOW_REMOTE_URL", "https://env.example.com/v1/workflow/")
	t.Setenv("WORKFLOW_REMOTE_TOKEN", "env")
	if client := NewClient(""); client.BaseURL() != "https://env.example.com/v1/workflow" || client.Token() != "env" {
		t.Fatalf("client = %q, %q, want the environment's", client.BaseURL(), client.Token())
	}
	if client := NewClient("https://example.com", WithToken("own")); client.BaseURL() != "https://example.com" || client.Token() != "own" {
		t.Fatalf("client = %q, %q, want its own", client.BaseURL(), client.Token())
	}
	t.Setenv("WORKFLOW_REMOTE_URL", "")
	for _, url := range []string{"", "/v1/workflow", "localhost:8080"} {
		if _, err := NewClient(url).Spec(context.Background()); err == nil {
			t.Errorf("a client of %q made a call", url)
		}
	}
}

// newInMemoryClient returns a Client of world that opens no connection.
func newInMemoryClient(world worlds.World) *Client {
	return NewClient("http://world"+httpPrefix, WithHTTPClient(newInMemoryHTTPClient(NewServer(world))))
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

var runStream = worlds.NewRunID()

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
