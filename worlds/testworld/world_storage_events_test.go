package testworld_test

import (
	"context"
	"errors"
	"testing"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/testworld"
)

func TestSinceCursorPastTheLogDoesNotPanic(t *testing.T) {
	ctx := context.Background()
	world := testworld.NewManual(nil)
	defer world.Close()
	runID := runCursors
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "w"}); err != nil {
		t.Fatal(err)
	}
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}, SinceCursor: string(worlds.EventIDForSlot(50))}); err != nil {
		t.Fatal(err)
	}
}

func TestEventsByCorrelationIDHonourDescendingOrder(t *testing.T) {
	ctx := context.Background()
	world := testworld.NewManual(nil)
	defer world.Close()
	runID := runCorrelation
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "w"}); err != nil {
		t.Fatal(err)
	}
	for _, event := range []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeRunStarted},
		{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_a", Data: []byte(`{}`)},
		{EventType: worlds.EventTypeStepStarted, CorrelationID: "step_a"},
		{EventType: worlds.EventTypeStepCompleted, CorrelationID: "step_a"},
	} {
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: event}); err != nil {
			t.Fatal(err)
		}
	}
	input := worlds.EventsListByCorrelationIDParams{RunID: runID, CorrelationID: "step_a", Pagination: worlds.PaginationOptions{Limit: 2, SortOrder: worlds.SortOrderDescending}}
	first, err := world.EventsListByCorrelationID(ctx, input)
	if err != nil || len(first.Data) != 2 || first.Data[0].EventType != worlds.EventTypeStepCompleted || !first.HasMore {
		t.Fatalf("first page = %#v err=%v", first, err)
	}
	input.Pagination.Cursor = first.Cursor
	next, err := world.EventsListByCorrelationID(ctx, input)
	if err != nil || len(next.Data) != 1 || next.Data[0].EventType != worlds.EventTypeStepCreated || next.HasMore {
		t.Fatalf("second page = %#v err=%v", next, err)
	}
}

func TestRolledBackBatchKeepsAPurgedRunsStreams(t *testing.T) {
	ctx := context.Background()
	world := testworld.NewManual(nil)
	defer world.Close()
	runID := runRollback
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "wf", Attributes: map[string]string{worlds.RetentionAttribute: worlds.RetainNone.String()}, AllowReservedAttributes: true}); err != nil {
		t.Fatal(err)
	}
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: runID, Name: "out", Chunk: []byte("chunk")}); err != nil {
		t.Fatal(err)
	}
	// The batch finishes the run, which purges its data, then fails.
	_, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchParams{RunID: runID, Events: []worlds.EventsCreateRequest{{EventType: worlds.EventTypeRunCancelled}, {EventType: worlds.EventTypeRunCreated}}})
	if !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("batch error = %v", err)
	}
	chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: "out"})
	if err != nil || len(chunks.Data) != 1 || chunks.Done {
		t.Fatalf("stream after a rolled-back batch = %+v, %v", chunks, err)
	}
}

func TestInBandWritesKeepConsumedThrough(t *testing.T) {
	ctx := context.Background()
	world := testworld.NewManual(nil)
	defer world.Close()
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "w"}); err != nil {
		t.Fatal(err)
	}
	through := func(slot uint64) *uint64 { return &slot }
	count := 1
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted, ConsumedThrough: through(1)}, InBand: true, ExpectedSeqInBand: count}); err != nil {
		t.Fatal(err)
	}
	count = 2
	batch, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchParams{RunID: runID, InBand: true, ExpectedSeqInBand: count, Events: []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_a", Data: []byte(`{"resumeAt":"2030-01-01T00:00:00Z"}`), ConsumedThrough: through(2)},
		{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_b", Data: []byte(`{"resumeAt":"2030-01-01T00:00:00Z"}`)},
	}})
	if err != nil || batch.Allocated != 2 {
		t.Fatalf("batch = %+v, %v", batch, err)
	}
	// An out-of-band write keeps none.
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_c", Data: []byte(`{"resumeAt":"2030-01-01T00:00:00Z"}`), ConsumedThrough: through(4)}}); err != nil {
		t.Fatal(err)
	}
	page, err := world.EventsList(ctx, worlds.EventsListParams{RunID: runID})
	if err != nil {
		t.Fatal(err)
	}
	want := []*uint64{nil, through(1), through(2), nil, nil}
	for index, event := range page.Data {
		if got := event.ConsumedThrough; (got == nil) != (want[index] == nil) || got != nil && *got != *want[index] {
			t.Fatalf("event %d %s consumed through %v, want %v", index+1, event.EventType, got, want[index])
		}
	}
}

func TestInBandBatchRefusesEverythingBehindARefusedOutcome(t *testing.T) {
	ctx := context.Background()
	world := testworld.NewManual(nil)
	defer world.Close()
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "w"}); err != nil {
		t.Fatal(err)
	}
	count := 1
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}, InBand: true, ExpectedSeqInBand: count}); err != nil {
		t.Fatal(err)
	}
	events := []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_a", Data: []byte(`{"resumeAt":"2030-01-01T00:00:00Z"}`)},
		// A step that was never created: its outcome is refused...
		{EventType: worlds.EventTypeStepCompleted, CorrelationID: "step_missing", Data: []byte(`{"result":null}`)},
		// ...and so is every item behind it, whatever its entity.
		{EventType: worlds.EventTypeStepStarted, CorrelationID: "step_next", Data: []byte(`{"stepName":"next","input":null}`)},
		{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_b", Data: []byte(`{"resumeAt":"2030-01-01T00:00:00Z"}`)},
	}
	count = 2
	batch, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchParams{RunID: runID, InBand: true, ExpectedSeqInBand: count, Events: events})
	if err != nil {
		t.Fatal(err)
	}
	if batch.Results[0].Err != nil || batch.Results[1].Err == nil || batch.Allocated != 1 {
		t.Fatalf("batch = %+v", batch)
	}
	for _, item := range batch.Results[2:] {
		if !errors.Is(item.Err, worlds.ErrEntityConflict) {
			t.Fatalf("item behind the refused outcome = %v, want ErrEntityConflict", item.Err)
		}
	}
	// An out-of-band batch is ordered per entity only.
	events[0].CorrelationID, events[3].CorrelationID = "wait_c", "wait_d"
	batch, err = world.EventsCreateBatch(ctx, worlds.EventsCreateBatchParams{RunID: runID, Events: []worlds.EventsCreateRequest{events[1], events[3]}})
	if err != nil || batch.Results[0].Err == nil || batch.Results[1].Err != nil {
		t.Fatalf("out-of-band batch = %+v, %v", batch, err)
	}
}

func TestRunsAreCreatedAtTheMintedSpecVersion(t *testing.T) {
	ctx := context.Background()
	world := testworld.NewManual(nil)
	defer world.Close()
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "w"}); err != nil {
		t.Fatal(err)
	}
	run, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: runID})
	if want := worlds.MintedSpecVersion(world.Capabilities()); err != nil || run.SpecVersion != want || want != worlds.SpecVersionLocks {
		t.Fatalf("run spec version = %d, %v, want %d", run.SpecVersion, err, worlds.SpecVersionLocks)
	}
}

func TestEventsReportTheSDKsEventCeiling(t *testing.T) {
	// The test World keeps world-sim's fixed ceiling, whatever
	// WORKFLOW_MAX_EVENTS says.
	t.Setenv("WORKFLOW_MAX_EVENTS", "100")
	ctx := context.Background()
	world := testworld.NewManual(nil)
	defer world.Close()
	runID := worlds.NewRunID()
	created, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "w"})
	if err != nil || created.MaxEvents == nil || *created.MaxEvents != worlds.DefaultMaxEventsPerRun {
		t.Fatalf("run_created MaxEvents = %v err = %v, want %d", created.MaxEvents, err, worlds.DefaultMaxEventsPerRun)
	}
	page, err := world.EventsList(ctx, worlds.EventsListParams{RunID: runID})
	if err != nil || page.MaxEvents == nil || *page.MaxEvents != worlds.DefaultMaxEventsPerRun {
		t.Fatalf("page MaxEvents = %v err = %v, want %d", page.MaxEvents, err, worlds.DefaultMaxEventsPerRun)
	}
}

// runCorrelation is a run ID minted when the tests start, as a World requires
// of a new run.
var runCorrelation = worlds.NewRunID()

// runCursors is a run ID minted when the tests start, as a World requires
// of a new run.
var runCursors = worlds.NewRunID()

// runRollback is a run ID minted when the tests start, as a World requires
// of a new run.
var runRollback = worlds.NewRunID()
