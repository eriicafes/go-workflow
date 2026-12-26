package worlds_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
)

type clientInput struct{ Value int }

type clientOutput struct{ Value int }

func (clientInput) Workflow(clientOutput) {}

func increment(_ context.Context, value int) (int, error) { return value + 1, nil }

func TestNewClientExecutesWorkflowAndDurableStep(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input clientInput) (clientOutput, error) {
		value, err := workflow.Step(ctx, increment, input.Value)
		return clientOutput{Value: value}, err
	})
	workflow.RegisterStep(registry, increment)
	world := testsupport.New(t, registry)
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

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

func TestResumeHookQueuesNothingWhenTheHookIsGone(t *testing.T) {
	ctx := context.Background()
	world := testsupport.New(t, nil, testsupport.HoldQueue())
	defer world.Close()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runResume, WorkflowName: "test"}); err != nil {
		t.Fatal(err)
	}
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runResume, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: "hook_resumed", Data: jsonData(worlds.EventTypeHookCreated, `{"token":"resume-token"}`)}}); err != nil {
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

	// A resume of a disposed hook is refused as not found and queues
	// nothing.
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runResume, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookDisposed, CorrelationID: "hook_resumed"}}); err != nil {
		t.Fatal(err)
	}
	_, err = worlds.ResumeHook(ctx, world, hook, payload, "")
	if _, ok := errors.AsType[*worlds.HookNotFoundError](err); !ok {
		t.Fatalf("error = %v, want &HookNotFoundError{}", err)
	}
	if err.(*worlds.HookNotFoundError).Token != "resume-token" {
		t.Fatalf("error = %#v, want the hook's token", err)
	}
	if queued := world.Held(); len(queued) != 1 || queued[0].Message.RunID() != runResume || !queued[0].Message.SerializedFlow() {
		t.Fatalf("queued = %#v, want a flow of the run for the first resume only", queued)
	}
}

func TestCreateRunQueuesAPendingRunAgain(t *testing.T) {
	ctx := context.Background()
	world := testsupport.New(t, nil, testsupport.HoldQueue())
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

// queueOutage fails every Queue call.

type queueOutage struct{ *testsupport.AppendOnlyWorld }

func (queueOutage) Queue(context.Context, worlds.QueueParams) (worlds.QueueResult, error) {
	return worlds.QueueResult{}, errQueueUnavailable
}

// runOld is a run ID minted when the tests start, as a World requires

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
