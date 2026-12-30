package worlds_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/nativecore/nativecoretest"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

func TestNormalizeBaseURL(t *testing.T) {
	baseURL, err := worlds.NormalizeBaseURL("https://workflows.example.com/v1/workflow/")
	if err != nil || baseURL != "https://workflows.example.com/v1/workflow" {
		t.Fatalf("NormalizeBaseURL = %q, %v", baseURL, err)
	}
	for _, value := range []string{"", "/v1/workflow", "ftp://workflows.example.com/v1/workflow", "https://workflows.example.com/v1/workflow?key=value", "https://user:password@workflows.example.com/v1/workflow"} {
		if _, err := worlds.NormalizeBaseURL(value); err == nil {
			t.Errorf("NormalizeBaseURL(%q) succeeded", value)
		}
	}
}

func TestEventAppendMaterializesAndReportsSkippedEvents(t *testing.T) {
	world := testsupport.New(t, nil)
	ctx := context.Background()
	created, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{
		RunID:        runTest,
		WorkflowName: "test",
	})
	if err != nil {
		t.Fatal(err)
	}
	if created.EventID != worlds.EventIDForSlot(1) || created.EventType != worlds.EventTypeRunCreated || len(created.Events) != 0 {
		t.Fatalf("unexpected creation result: %#v", created)
	}
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runTest, WorkflowName: "test"}); !errors.Is(err, worlds.ErrRunAlreadyExists) {
		t.Fatalf("duplicate run error = %v, want ErrRunAlreadyExists", err)
	}
	started, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runTest, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}, EventCount: new(0), SkipPreload: true})
	if err != nil {
		t.Fatal(err)
	}
	// A writer that holds no event is sent none, as the Workflow SDK's
	// Worlds send.
	if started.EventID != worlds.EventIDForSlot(2) || len(started.Events) != 0 {
		t.Fatalf("unexpected stale writer result: %#v", started)
	}
	firstPage, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runTest, Pagination: worlds.PaginationOptions{Limit: 1}})
	if err != nil || len(firstPage.Data) != 1 || firstPage.Cursor == "" || !firstPage.HasMore {
		t.Fatalf("first event page: %#v err=%v", firstPage, err)
	}
	secondPage, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runTest, Pagination: worlds.PaginationOptions{Cursor: firstPage.Cursor}})
	if err != nil || len(secondPage.Data) != 1 || secondPage.Data[0].EventID != worlds.EventIDForSlot(2) {
		t.Fatalf("second event page: %#v err=%v", secondPage, err)
	}
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runTest, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCreated}}); err == nil {
		t.Fatal("expected EventsCreate to reject run_created")
	}

	value := "region"
	_, err = world.RunsSetAttributes(ctx, worlds.RunsSetAttributesInput{RunID: runTest, Changes: []worlds.AttributeChange{{Key: "zone", Value: &value}}})
	if err != nil {
		t.Fatalf("attributes: %v", err)
	}
	run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runTest})
	if err != nil || run.Attributes["zone"] != "region" {
		t.Fatalf("run: %#v err=%v", run, err)
	}
	analytics := world.Analytics()
	page, err := analytics.RunsList(ctx, worlds.AnalyticsRunsListInput{Attributes: map[string]string{"zone": "region"}})
	if err != nil || len(page.Data) != 1 {
		t.Fatalf("analytics: %#v err=%v", page, err)
	}
}

func TestStreamsDoNotConsumeEventSlots(t *testing.T) {
	world := testsupport.New(t, nil)
	ctx := context.Background()
	_, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runStream, WorkflowName: "test"})
	if err != nil {
		t.Fatal(err)
	}
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteInput{RunID: runStream, Name: "output", Chunk: []byte("one")}); err != nil {
		t.Fatal(err)
	}
	result, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runStream, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}})
	if err != nil || result.EventID != worlds.EventIDForSlot(2) {
		t.Fatalf("event result=%#v err=%v", result, err)
	}
	chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksInput{RunID: runStream, Name: "output"})
	if err != nil || len(chunks.Data) != 1 || string(chunks.Data[0].Data) != "one" {
		t.Fatalf("chunks=%#v err=%v", chunks, err)
	}
}

func TestOpenStreamWriterWritesThroughTheStreamer(t *testing.T) {
	world := testsupport.New(t, nil)
	ctx := context.Background()
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runStreamWriter, WorkflowName: "test"}); err != nil {
		t.Fatal(err)
	}
	input := worlds.StreamsCreateWriteSessionInput{RunID: runStreamWriter, Name: "audit", WriterID: worlds.NewWriterID()}
	first, err := worlds.CreateStreamWriteSession(ctx, world, input)
	if err != nil {
		t.Fatal(err)
	}
	second, err := worlds.CreateStreamWriteSession(ctx, world, input)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Write(ctx, 0, [][]byte{[]byte("a"), []byte("b")}); err != nil {
		t.Fatal(err)
	}
	if err := second.Write(ctx, 0, [][]byte{[]byte("c")}); err != nil {
		t.Fatal(err)
	}
	if err := first.Dispose(ctx); err != nil {
		t.Fatal(err)
	}
	if err := first.Write(ctx, 2, [][]byte{[]byte("x")}); err == nil {
		t.Fatal("disposed writer accepted a write")
	}
	if err := second.Close(ctx); err != nil {
		t.Fatal(err)
	}
	third, err := worlds.CreateStreamWriteSession(ctx, world, input)
	if err != nil {
		t.Fatal(err)
	}
	// A closed stream drops the write.
	if err := third.Write(ctx, 0, [][]byte{[]byte("late")}); err != nil {
		t.Fatalf("write to a closed stream = %v", err)
	}
	chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksInput{RunID: input.RunID, Name: input.Name})
	if err != nil || len(chunks.Data) != 3 || !chunks.Done || string(chunks.Data[2].Data) != "c" {
		t.Fatalf("chunks = %#v err=%v", chunks, err)
	}
	if !strings.HasPrefix(input.WriterID, "wrtr_") || len(input.WriterID) != len("wrtr_")+26 {
		t.Fatalf("writer ID = %q", input.WriterID)
	}
}

func TestEventResultReportsMaterializedStep(t *testing.T) {
	world := testsupport.New(t, nil)
	ctx := context.Background()
	_, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runStepResult, WorkflowName: "test"})
	if err != nil {
		t.Fatal(err)
	}
	created, err := world.EventsCreate(ctx, worlds.EventsCreateInput{
		RunID: runStepResult,
		Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_result", Data: marshalData(protocol.StepCreatedData{StepName: "result"})},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !created.StepCreated || created.Allocated != 0 || created.Step == nil || created.Step.StepID != "step_result" || created.Step.StepName != "result" {
		t.Fatalf("created result = %#v", created)
	}
}

func TestEventsGetAndAnalyticsWaitsUseDedicatedInterfaces(t *testing.T) {
	world := testsupport.New(t, nil)
	ctx := context.Background()
	_, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runWaitAnalytics, WorkflowName: "test"})
	if err != nil {
		t.Fatal(err)
	}
	dueAt := time.Now().Add(time.Minute).UTC().Truncate(time.Millisecond)
	payload, err := protocol.Marshal(protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(dueAt.UnixMilli())})
	if err != nil {
		t.Fatal(err)
	}
	created, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runWaitAnalytics, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_1", Data: payload}})
	if err != nil {
		t.Fatal(err)
	}
	event, err := world.EventsGet(ctx, worlds.EventsGetInput{RunID: runWaitAnalytics, EventID: created.EventID})
	if err != nil || event.CorrelationID != "wait_1" {
		t.Fatalf("event = %#v, %v", event, err)
	}
	analytics := world.Analytics()
	wait, err := analytics.WaitsGet(ctx, worlds.AnalyticsWaitsGetInput{RunID: runWaitAnalytics, WaitID: "wait_1"})
	if err != nil || wait.ResumeAt == nil || !wait.ResumeAt.Equal(dueAt) || wait.Status != worlds.WaitStatusWaiting {
		t.Fatalf("wait = %#v, %v", wait, err)
	}
	page, err := analytics.WaitsList(ctx, worlds.AnalyticsWaitsListInput{RunID: runWaitAnalytics})
	if err != nil || len(page.Data) != 1 || page.Data[0].WaitID != "wait_1" {
		t.Fatalf("wait page = %#v, %v", page, err)
	}
}

func TestRemovedStepCancelledEventIsRejected(t *testing.T) {
	world := testsupport.New(t, nil)
	ctx := context.Background()
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runStepCancel, WorkflowName: "test"}); err != nil {
		t.Fatal(err)
	}
	_, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runStepCancel, Event: worlds.EventsCreateRequest{EventType: "step_cancelled", CorrelationID: "step_target"}})
	if !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("removed event = %v", err)
	}
}

//go:fix inline

func TestHookTokensUseNanoIDsAlphabet(t *testing.T) {
	const alphabet = "useandom-26T198340PX75pxJACKVERYMINDBUSHWOLF_GQZbfghjklqvwyzrict"
	if token := worlds.NewHookToken(); len(token) != 21 || strings.Trim(token, alphabet) != "" {
		t.Errorf("token %q is not 21 characters of Nano ID's alphabet", token)
	}
}

// runRpc is a run ID minted when the tests start, as a World requires

// of a new run.

var runStepCancel = worlds.NewRunID()

// runStepResult is a run ID minted when the tests start, as a World requires

// of a new run.

var runStepResult = worlds.NewRunID()

// runStreamWriter is a run ID minted when the tests start, as a World requires

// of a new run.

var runStreamWriter = worlds.NewRunID()

// runTest is a run ID minted when the tests start, as a World requires

// of a new run.

var runTest = worlds.NewRunID()

// runWaitAnalytics is a run ID minted when the tests start, as a World requires

// of a new run.

var runWaitAnalytics = worlds.NewRunID()

// runWebhook is a run ID minted when the tests start, as a World requires

// of a new run.

type scriptedStartWorld struct {
	*testsupport.AppendOnlyWorld
	create, queue   []error
	creates, queues int
}

func (w *scriptedStartWorld) EventsCreateRun(ctx context.Context, input worlds.EventsCreateRunInput) (worlds.EventResult, error) {
	w.creates++
	if w.creates <= len(w.create) && w.create[w.creates-1] != nil {
		return worlds.EventResult{}, w.create[w.creates-1]
	}
	return w.AppendOnlyWorld.EventsCreateRun(ctx, input)
}

func (w *scriptedStartWorld) Queue(ctx context.Context, input worlds.QueueInput) (worlds.QueueResult, error) {
	w.queues++
	if w.queues <= len(w.queue) && w.queue[w.queues-1] != nil {
		return worlds.QueueResult{}, w.queue[w.queues-1]
	}
	return w.AppendOnlyWorld.Queue(ctx, input)
}

func TestStartRunDecidesAStartHookCandidateBeforeItReturns(t *testing.T) {
	defer worlds.SetStartHookConfirmDelays(time.Millisecond, time.Millisecond, time.Millisecond)()
	ctx := context.Background()
	disabled := fmt.Errorf("%w: off", worlds.ErrStartHookDisabled)
	throttled := &worlds.ThrottleError{}
	start := func(create, queue []error) (*scriptedStartWorld, worlds.RunID, error) {
		manual := testsupport.New(t, nil, testsupport.HoldQueue())
		world := &scriptedStartWorld{AppendOnlyWorld: manual, create: create, queue: queue}
		runID := worlds.NewRunID()
		return world, runID, worlds.StartRun(ctx, world, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "flow", StartHook: &worlds.StartHook{Token: "token-" + string(runID)}})
	}
	// An admission that is switched off, or fails retryably, is asked for
	// again: the World answers every copy of a candidate the same.
	world, runID, err := start([]error{disabled, throttled}, nil)
	if err != nil || world.creates != 3 || world.queues != 1 {
		t.Fatalf("start = %v after %d creations and %d sends, want it admitted on the third", err, world.creates, world.queues)
	}
	if run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID}); err != nil || run.StartHook == nil {
		t.Fatalf("run = %+v, %v, want the admitted candidate", run, err)
	}
	// A candidate another run's token refuses is refused at once, with the
	// run that holds the token, and its delivery stays queued to be refused.
	taken := worlds.NewRunID()
	err = worlds.StartRun(ctx, world, worlds.EventsCreateRunInput{RunID: taken, WorkflowName: "flow", StartHook: &worlds.StartHook{Token: "token-" + string(runID)}})
	var conflict *worlds.HookConflictError
	if !errors.As(err, &conflict) || conflict.RunID != runID || world.creates != 4 {
		t.Fatalf("start with a held token = %v after %d creations, want the conflict at once", err, world.creates)
	}
}

func TestStartQueueParamsCarriesTheRunsSpecVersion(t *testing.T) {
	world := testsupport.New(t, nil, testsupport.HoldQueue())
	defer world.Close()
	minted := worlds.MintedSpecVersion(world.Capabilities())
	for _, test := range []struct{ given, want int }{{0, minted}, {worlds.SpecVersion, worlds.SpecVersion}} {
		params := worlds.StartQueueInput(world, worlds.EventsCreateRunInput{RunID: "wrun_1", WorkflowName: "w", SpecVersion: test.given})
		invoke := params.Message.WorkflowInvoke
		if invoke.RunSpecVersion != test.want || invoke.RunInput.SpecVersion != test.want || params.Opts.SpecVersion != test.want {
			t.Errorf("given %d: run %d, input %d, options %d, want %d", test.given, invoke.RunSpecVersion, invoke.RunInput.SpecVersion, params.Opts.SpecVersion, test.want)
		}
	}
}

func TestSpecVersionOfNewRunsComesFromTheEnvironment(t *testing.T) {
	locks := worlds.Capabilities{RateLimits: true, Locks: true}
	for _, test := range []struct {
		value        string
		capabilities worlds.Capabilities
		want         int
	}{
		{"", locks, worlds.SpecVersionMaxSupported},
		{"9", locks, worlds.SpecVersionMinSupported},
		{" 11 ", locks, worlds.SpecVersionMaxSupported},
		{"11", worlds.Capabilities{}, worlds.SpecVersion},
	} {
		t.Setenv("WORKFLOW_SPEC_VERSION", test.value)
		if err := worlds.CheckSpecVersion(test.capabilities); err != nil {
			t.Errorf("%q: %v", test.value, err)
		}
		if got := worlds.MintedSpecVersion(test.capabilities); got != test.want {
			t.Errorf("%q mints %d, want %d", test.value, got, test.want)
		}
	}
	for _, value := range []string{"8", "12", "-1", "9.5", "latest"} {
		t.Setenv("WORKFLOW_SPEC_VERSION", value)
		if err := worlds.CheckSpecVersion(locks); err == nil || !strings.Contains(err.Error(), "from 9 to 11") {
			t.Errorf("%q: error = %v", value, err)
		}
	}
}

// olderRuns reports every run at spec version 8.
type olderRuns struct{ *testsupport.AppendOnlyWorld }

func (w olderRuns) RunsGet(ctx context.Context, input worlds.RunsGetInput) (worlds.Run, error) {
	run, err := w.AppendOnlyWorld.RunsGet(ctx, input)
	run.SpecVersion = worlds.SpecVersionMinSupported - 1
	return run, err
}

func TestRunsBelowTheSupportedSpecVersionsAreRefused(t *testing.T) {
	ctx := context.Background()
	world := olderRuns{testsupport.New(t, nil, testsupport.HoldQueue())}
	defer world.Close()
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "older"}); err != nil {
		t.Fatal(err)
	}
	_, wakeErr := worlds.WakeRun(ctx, world, runID, nil)
	_, resumeErr := worlds.ResumeHook(ctx, world, worlds.Hook{RunID: runID, HookID: "hook_a", Token: "token", ResumeContext: worlds.HookResumeContext{RunSpecVersion: worlds.SpecVersionMinSupported - 1}}, nil, "")
	for name, err := range map[string]error{"wake": wakeErr, "resume": resumeErr, "cancel": worlds.CancelRun(ctx, world, runID, "")} {
		if refused, ok := errors.AsType[*worlds.RunNotSupportedError](err); !ok || refused.RunSpecVersion != 8 {
			t.Errorf("%s = %v, want a RunNotSupportedError", name, err)
		}
	}
	if run, err := world.AppendOnlyWorld.RunsGet(ctx, worlds.RunsGetInput{RunID: runID}); err != nil || run.Status != worlds.StatusPending || len(world.Held()) != 0 {
		t.Fatalf("run = %+v, %v, want it left alone", run, err)
	}
}

func TestWorldExecutesWorkflowAndDurableStep(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input incrementInput) (incrementOutput, error) {
		value, err := workflow.Step(ctx, increment, input.Value)
		return incrementOutput{Value: value}, err
	})
	workflow.RegisterStep(registry, increment)
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 10*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, incrementInput{Value: 41})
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

func TestResumeHookQueuesNothingWhenTheHookIsGone(t *testing.T) {
	ctx := context.Background()
	world := testsupport.New(t, nil, testsupport.HoldQueue())
	defer world.Close()
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runResume, WorkflowName: "test"}); err != nil {
		t.Fatal(err)
	}
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runResume, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: "hook_resumed", Data: marshalData(protocol.HookCreatedData{Token: "resume-token", IsWebhook: true})}}); err != nil {
		t.Fatal(err)
	}
	hook, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: "resume-token"})
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte(`{"request":{"method":"POST","url":"/"}}`)
	if _, err := worlds.ResumeHook(ctx, world, hook, payload, ""); err != nil {
		t.Fatal(err)
	}

	// A resume of a disposed hook is refused as not found and queues
	// nothing.
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runResume, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookDisposed, CorrelationID: "hook_resumed"}}); err != nil {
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

func TestStartRunQueuesAPendingRunAgain(t *testing.T) {
	ctx := context.Background()
	world := testsupport.New(t, nil, testsupport.HoldQueue())
	defer world.Close()
	input := worlds.EventsCreateRunInput{RunID: runRetried, WorkflowName: "flow"}
	if err := worlds.StartRun(ctx, queueOutage{world}, input); !errors.Is(err, errQueueUnavailable) {
		t.Fatalf("first create error = %v, want the queue error", err)
	}
	// The run exists already, which a start takes as its own.
	if err := worlds.StartRun(ctx, world, input); err != nil {
		t.Fatalf("retried create = %v", err)
	}
	if queued := world.Queued(); len(queued) != 1 || queued[0].Message.RunID() != input.RunID {
		t.Fatalf("queued = %#v, want the run's delivery", queued)
	}
}

// Run IDs minted when the tests start, as a World requires of new runs.
var (
	runResume  = worlds.NewRunID()
	runRetried = worlds.NewRunID()
	runStream  = worlds.NewRunID()
)

type incrementInput struct{ Value int }

type incrementOutput struct{ Value int }

func (incrementInput) Workflow(incrementOutput) {}

func increment(_ context.Context, value int) (int, error) { return value + 1, nil }

var errQueueUnavailable = errors.New("queue unavailable")

// queueOutage fails every Queue call.
type queueOutage struct{ *testsupport.AppendOnlyWorld }

func (queueOutage) Queue(context.Context, worlds.QueueInput) (worlds.QueueResult, error) {
	return worlds.QueueResult{}, errQueueUnavailable
}

// TestMain compiles the native core before any test's deadline starts.
func TestMain(m *testing.M) { nativecoretest.Main(m) }

// marshalData returns value, an event's data as its protocol type, as a World
// holds it. Data already encoded, or none, is returned as it is.
func marshalData(value any) []byte {
	switch value := value.(type) {
	case nil:
		return nil
	case []byte:
		return value
	}
	data, err := protocol.Marshal(value)
	if err != nil {
		panic(err)
	}
	return data
}
