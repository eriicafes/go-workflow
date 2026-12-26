package worlds_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/oklog/ulid/v2"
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
	created, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{
		RunID:        runTest,
		WorkflowName: "test",
	})
	if err != nil {
		t.Fatal(err)
	}
	if created.EventID != worlds.EventIDForSlot(1) || created.EventType != worlds.EventTypeRunCreated || len(created.Events) != 0 {
		t.Fatalf("unexpected creation result: %#v", created)
	}
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runTest, WorkflowName: "test"}); !errors.Is(err, worlds.ErrRunAlreadyExists) {
		t.Fatalf("duplicate run error = %v, want ErrRunAlreadyExists", err)
	}
	started, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runTest, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}, EventCount: new(0), SkipPreload: true})
	if err != nil {
		t.Fatal(err)
	}
	// A writer that holds no event is sent none, as the Workflow SDK's
	// Worlds send.
	if started.EventID != worlds.EventIDForSlot(2) || len(started.Events) != 0 {
		t.Fatalf("unexpected stale writer result: %#v", started)
	}
	firstPage, err := world.EventsList(ctx, worlds.EventsListParams{RunID: runTest, Pagination: worlds.PaginationOptions{Limit: 1}})
	if err != nil || len(firstPage.Data) != 1 || firstPage.Cursor == "" || !firstPage.HasMore {
		t.Fatalf("first event page: %#v err=%v", firstPage, err)
	}
	secondPage, err := world.EventsList(ctx, worlds.EventsListParams{RunID: runTest, Pagination: worlds.PaginationOptions{Cursor: firstPage.Cursor}})
	if err != nil || len(secondPage.Data) != 1 || secondPage.Data[0].EventID != worlds.EventIDForSlot(2) {
		t.Fatalf("second event page: %#v err=%v", secondPage, err)
	}
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runTest, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCreated}}); err == nil {
		t.Fatal("expected EventsCreate to reject run_created")
	}

	value := "region"
	err = world.RunsSetAttributes(ctx, worlds.RunsSetAttributesParams{RunID: runTest, Changes: []worlds.AttributeChange{{Key: "zone", Value: &value}}})
	if err != nil {
		t.Fatalf("attributes: %v", err)
	}
	run, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: runTest})
	if err != nil || run.Attributes["zone"] != "region" {
		t.Fatalf("run: %#v err=%v", run, err)
	}
	analytics := world.Analytics()
	page, err := analytics.RunsList(ctx, worlds.AnalyticsRunsListParams{Attributes: map[string]string{"zone": "region"}})
	if err != nil || len(page.Data) != 1 {
		t.Fatalf("analytics: %#v err=%v", page, err)
	}
}

func TestStreamsDoNotConsumeEventSlots(t *testing.T) {
	world := testsupport.New(t, nil)
	ctx := context.Background()
	_, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runStream, WorkflowName: "test"})
	if err != nil {
		t.Fatal(err)
	}
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: runStream, Name: "output", Chunk: []byte("one")}); err != nil {
		t.Fatal(err)
	}
	result, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runStream, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}})
	if err != nil || result.EventID != worlds.EventIDForSlot(2) {
		t.Fatalf("event result=%#v err=%v", result, err)
	}
	chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runStream, Name: "output"})
	if err != nil || len(chunks.Data) != 1 || string(chunks.Data[0].Data) != "one" {
		t.Fatalf("chunks=%#v err=%v", chunks, err)
	}
}

func TestOpenStreamWriterWritesThroughTheStreamer(t *testing.T) {
	world := testsupport.New(t, nil)
	ctx := context.Background()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runStreamWriter, WorkflowName: "test"}); err != nil {
		t.Fatal(err)
	}
	input := worlds.StreamsCreateWriteSessionOptions{RunID: runStreamWriter, Name: "audit", WriterID: worlds.NewWriterID()}
	first, err := worlds.CreateStreamWriteSession(ctx, world, input)
	if err != nil {
		t.Fatal(err)
	}
	second, err := worlds.CreateStreamWriteSession(ctx, world, input)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Write(ctx, [][]byte{[]byte("a"), []byte("b")}); err != nil {
		t.Fatal(err)
	}
	if err := second.Write(ctx, [][]byte{[]byte("c")}); err != nil {
		t.Fatal(err)
	}
	if err := first.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if err := first.Write(ctx, [][]byte{[]byte("x")}); err == nil {
		t.Fatal("released writer accepted a write")
	}
	if err := second.Close(ctx); err != nil {
		t.Fatal(err)
	}
	third, err := worlds.CreateStreamWriteSession(ctx, world, input)
	if err != nil {
		t.Fatal(err)
	}
	// A closed stream drops the write.
	if err := third.Write(ctx, [][]byte{[]byte("late")}); err != nil {
		t.Fatalf("write to a closed stream = %v", err)
	}
	chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: input.RunID, Name: input.Name})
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
	_, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runStepResult, WorkflowName: "test"})
	if err != nil {
		t.Fatal(err)
	}
	created, err := world.EventsCreate(ctx, worlds.EventsCreateParams{
		RunID: runStepResult,
		Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_result", Data: jsonData(worlds.EventTypeStepCreated, `{"stepName":"result"}`)},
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
	_, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runWaitAnalytics, WorkflowName: "test"})
	if err != nil {
		t.Fatal(err)
	}
	dueAt := time.Now().Add(time.Minute).UTC().Truncate(time.Millisecond)
	payload, err := worlds.MarshalEventData(worlds.EventTypeWaitCreated, worlds.DataWaitCreated{ResumeAt: dueAt})
	if err != nil {
		t.Fatal(err)
	}
	created, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runWaitAnalytics, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_1", Data: payload}})
	if err != nil {
		t.Fatal(err)
	}
	event, err := world.EventsGet(ctx, worlds.EventsGetParams{RunID: runWaitAnalytics, EventID: created.EventID})
	if err != nil || event.CorrelationID != "wait_1" {
		t.Fatalf("event = %#v, %v", event, err)
	}
	analytics := world.Analytics()
	wait, err := analytics.WaitsGet(ctx, worlds.AnalyticsWaitsGetParams{RunID: runWaitAnalytics, WaitID: "wait_1"})
	if err != nil || wait.ResumeAt == nil || !wait.ResumeAt.Equal(dueAt) || wait.Status != worlds.WaitStatusWaiting {
		t.Fatalf("wait = %#v, %v", wait, err)
	}
	page, err := analytics.WaitsList(ctx, worlds.AnalyticsWaitsListParams{RunID: runWaitAnalytics})
	if err != nil || len(page.Data) != 1 || page.Data[0].WaitID != "wait_1" {
		t.Fatalf("wait page = %#v, %v", page, err)
	}
}

func TestRemovedStepCancelledEventIsRejected(t *testing.T) {
	world := testsupport.New(t, nil)
	ctx := context.Background()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runStepCancel, WorkflowName: "test"}); err != nil {
		t.Fatal(err)
	}
	_, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runStepCancel, Event: worlds.EventsCreateRequest{EventType: "step_cancelled", CorrelationID: "step_target"}})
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

func (w *scriptedStartWorld) EventsCreateRun(ctx context.Context, input worlds.EventRunCreatedRequest) (worlds.EventResult, error) {
	w.creates++
	if w.creates <= len(w.create) && w.create[w.creates-1] != nil {
		return worlds.EventResult{}, w.create[w.creates-1]
	}
	return w.AppendOnlyWorld.EventsCreateRun(ctx, input)
}

func (w *scriptedStartWorld) Queue(ctx context.Context, input worlds.QueueParams) (worlds.QueueResult, error) {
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
		return world, runID, worlds.StartRun(ctx, world, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "flow", StartHook: &worlds.StartHook{Token: "token-" + string(runID)}})
	}
	// An admission that is switched off, or fails retryably, is asked for
	// again: the World answers every copy of a candidate the same.
	world, runID, err := start([]error{disabled, throttled}, nil)
	if err != nil || world.creates != 3 || world.queues != 1 {
		t.Fatalf("start = %v after %d creations and %d sends, want it admitted on the third", err, world.creates, world.queues)
	}
	if run, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: runID}); err != nil || run.StartHook == nil {
		t.Fatalf("run = %+v, %v, want the admitted candidate", run, err)
	}
	// A candidate another run's token refuses is refused at once, with the
	// run that holds the token, and its delivery stays queued to be refused.
	taken := worlds.NewRunID()
	err = worlds.StartRun(ctx, world, worlds.EventRunCreatedRequest{RunID: taken, WorkflowName: "flow", StartHook: &worlds.StartHook{Token: "token-" + string(runID)}})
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
		params := worlds.StartQueueParams(world, worlds.EventRunCreatedRequest{RunID: "wrun_1", WorkflowName: "w", SpecVersion: test.given})
		invoke := params.Message.WorkflowInvoke
		if invoke.RunSpecVersion != test.want || invoke.RunInput.SpecVersion != test.want || params.Opts.SpecVersion != test.want {
			t.Errorf("given %d: run %d, input %d, options %d, want %d", test.given, invoke.RunSpecVersion, invoke.RunInput.SpecVersion, params.Opts.SpecVersion, test.want)
		}
	}
}

// SDK: packages/world/src/slot-identity.test.ts > time is never derived from a slot id > returns null rather than the epoch
func TestSDKRunIDTimeIsNeverReadFromASlot(t *testing.T) {
	for _, slot := range []uint64{1, 999_999} {
		body := strings.TrimPrefix(string(worlds.EventIDForSlot(slot)), "evnt_")
		if at, ok := worlds.RunIDTime(worlds.RunID("wrun_" + body)); ok {
			t.Errorf("RunIDTime of slot %d's body = %v, want no time", slot, at)
		}
	}
}

// SDK: packages/world/src/slot-identity.test.ts > time is never derived from a slot id > still decodes a real ULID
func TestSDKRunIDTimeDecodesARealULID(t *testing.T) {
	if at, ok := worlds.RunIDTime(worlds.RunID("wrun_" + ulid.Make().String())); !ok || at.UnixMilli() <= 0 {
		t.Fatalf("RunIDTime = %v, %v", at, ok)
	}
}
