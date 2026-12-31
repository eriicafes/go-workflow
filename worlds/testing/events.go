package testingworld

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

func conformEventDeltas(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "delta")
	zero := 0
	started, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}, EventCount: &zero, SkipPreload: true})
	if err != nil {
		t.Fatal(err)
	}
	if started.EventID != worlds.EventIDForSlot(2) || started.Allocated != 0 || len(started.Events) != 0 {
		t.Fatalf("started = %#v", started)
	}
	plain := conformAppend(t, world, runID, worlds.EventTypeWaitCreated, "wait_a", conformWait)
	if plain.EventID != worlds.EventIDForSlot(3) || len(plain.Events) != 0 {
		t.Fatalf("delta without options = %#v", plain)
	}
	// Each result carries the appended event's stored creation time.
	listed, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID})
	if err != nil {
		t.Fatal(err)
	}
	for _, result := range []worlds.EventResult{started, plain} {
		slot, _ := worlds.EventSlot(result.EventID)
		if result.CreatedAt.IsZero() || int(slot) > len(listed.Data) || !result.CreatedAt.Equal(listed.Data[slot-1].CreatedAt) {
			t.Fatalf("result %s CreatedAt = %v, want the stored event's", result.EventID, result.CreatedAt)
		}
	}
	since, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_b", Data: conformWaitData}, SinceCursor: string(worlds.EventIDForSlot(1))})
	if err != nil {
		t.Fatal(err)
	}
	if len(since.Events) != 2 || since.Events[0].EventID != worlds.EventIDForSlot(2) || since.Events[1].EventID != worlds.EventIDForSlot(3) {
		t.Fatalf("SinceCursor delta = %#v", since.Events)
	}
	two := 2
	none, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_c", Data: conformWaitData}, EventCount: &two, ResolveData: worlds.EventsResolveDataNone})
	if err != nil {
		t.Fatal(err)
	}
	if len(none.Events) != 2 || none.Events[0].EventID != worlds.EventIDForSlot(3) || !strings.Contains(string(none.Events[0].Data), "resumeAt") {
		t.Fatalf("EventCount delta with ResolveDataNone = %#v", none.Events)
	}
	large := 100
	beyond, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_d", Data: conformWaitData}, EventCount: &large})
	if err != nil || len(beyond.Events) != 0 {
		t.Fatalf("EventCount beyond log = %#v err=%v", beyond, err)
	}

	_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCreated}})
	conformExpect(t, err, worlds.ErrEventInvalid, "run_created append")
	_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: "bogus"}})
	conformExpect(t, err, worlds.ErrEventInvalid, "unknown event type")
	_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: "wrun_missing", Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}})
	conformExpect(t, err, worlds.ErrRunNotFound, "missing run")
}

// conformRunDeployment checks that a run keeps the deployment it was created
// with, which the Runtime uses to pin the run to a deployment.
func conformRunDeployment(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformRunID("deployment")
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "conformance", Input: []byte(`"input"`), DeploymentID: "dpl_conformance"}); err != nil {
		t.Fatal(err)
	}
	for _, resolve := range []worlds.ResolveData{worlds.ResolveDataAll, worlds.ResolveDataNone} {
		run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID, ResolveData: resolve})
		if err != nil || run.DeploymentID != "dpl_conformance" {
			t.Fatalf("run deployment with ResolveData %q = %q err=%v", resolve, run.DeploymentID, err)
		}
	}
	page, err := world.RunsList(ctx, worlds.RunsListInput{WorkflowName: "conformance"})
	if err != nil {
		t.Fatal(err)
	}
	for _, run := range page.Data {
		if run.RunID == runID && run.DeploymentID != "dpl_conformance" {
			t.Fatalf("listed run deployment = %q", run.DeploymentID)
		}
	}
	unpinned := conformCreateRun(t, world, "unpinned")
	run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: unpinned})
	if err != nil || run.DeploymentID != "" {
		t.Fatalf("unpinned run deployment = %q err=%v", run.DeploymentID, err)
	}
}

// conformInBandFence checks the in-band writer fence: run_created counts as
// one in-band position, an in-band write is accepted only at the run's
// current in-band position and advances it by the positions it allocates, a
// stale or missing one appends nothing, and an out-of-band write is never refused and
// leaves the position alone.
func conformInBandFence(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "fence")
	inBandCount := func() int {
		t.Helper()
		return conformSnapshot(t, world, runID).SeqInBand
	}
	eventCount := func() int {
		t.Helper()
		return conformSnapshot(t, world, runID).Seq
	}
	if count := inBandCount(); count != 1 {
		t.Fatalf("new run SeqInBand = %d, want 1", count)
	}

	zero, one, two, four := 0, 1, 2, 4
	first, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_fence_a", Data: conformWaitData}, InBand: true, ExpectedSeqInBand: new(one)})
	if err != nil || first.Allocated != 1 || inBandCount() != 2 {
		t.Fatalf("fenced append = %#v err=%v, SeqInBand %d", first, err, inBandCount())
	}

	before := eventCount()
	for _, stale := range []int{zero, one} {
		_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_fence_stale", Data: conformWaitData}, InBand: true, ExpectedSeqInBand: new(stale)})
		conformExpectType[*worlds.InBandSupersededError](t, err, "stale in-band append")
	}
	unfenced := []worlds.EventsCreateRequest{{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_unfenced", Data: conformWaitData}}
	_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: unfenced[0], InBand: true})
	conformExpect(t, err, worlds.ErrEventInvalid, "in-band append without a position")
	_, err = world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runID, Events: unfenced, InBand: true})
	conformExpect(t, err, worlds.ErrEventInvalid, "in-band batch without a position")
	if eventCount() != before || inBandCount() != 2 {
		t.Fatalf("refused in-band append wrote events %d -> %d, SeqInBand %d", before, eventCount(), inBandCount())
	}

	if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_fence_out", Data: conformWaitData}}); err != nil || inBandCount() != 2 || eventCount() != before+1 {
		t.Fatalf("out-of-band append err=%v, SeqInBand %d, events %d", err, inBandCount(), eventCount())
	}

	batch, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runID, InBand: true, ExpectedSeqInBand: new(two), Events: []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_fence_b", Data: conformWaitData},
		{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_fence_c", Data: conformWaitData},
	}})
	if err != nil || batch.Allocated != 2 || inBandCount() != 4 {
		t.Fatalf("fenced batch = %#v err=%v, SeqInBand %d", batch, err, inBandCount())
	}

	before = eventCount()
	_, err = world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runID, InBand: true, ExpectedSeqInBand: new(two), Events: []worlds.EventsCreateRequest{{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_fence_d", Data: conformWaitData}}})
	conformExpectType[*worlds.InBandSupersededError](t, err, "stale in-band batch")
	// The refusal carries the run's counters as the World read them.
	if superseded, _ := errors.AsType[*worlds.InBandSupersededError](err); superseded.Seq != before || superseded.SeqInBand != 4 {
		t.Fatalf("stale in-band batch refusal = %#v, want %d positions, 4 in-band", superseded, before)
	}
	if eventCount() != before {
		t.Fatalf("stale in-band batch wrote events %d -> %d", before, eventCount())
	}

	token := "fence:" + string(runID)
	_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: conformEvent(t, worlds.EventTypeHookCreated, "hook_fence", conformHookData(token, false, 0)), InBand: true, ExpectedSeqInBand: new(two)})
	conformExpectType[*worlds.InBandSupersededError](t, err, "stale in-band hook claim")
	claimed, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: conformEvent(t, worlds.EventTypeHookCreated, "hook_fence", conformHookData(token, false, 0)), InBand: true, ExpectedSeqInBand: new(four)})
	if err != nil || claimed.Allocated != 1 || inBandCount() != 5 {
		t.Fatalf("fenced hook claim = %#v err=%v, SeqInBand %d", claimed, err, inBandCount())
	}
	five := 5
	repeat, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: conformEvent(t, worlds.EventTypeHookDisposed, "hook_fence", nil), InBand: true, ExpectedSeqInBand: new(five)})
	if err != nil || repeat.Allocated != 1 || inBandCount() != 6 {
		t.Fatalf("fenced disposal = %#v err=%v, SeqInBand %d", repeat, err, inBandCount())
	}
	// A repeated disposal finds no hook and allocates nothing, so the count
	// stays.
	six := 6
	_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: conformEvent(t, worlds.EventTypeHookDisposed, "hook_fence", nil), InBand: true, ExpectedSeqInBand: new(six)})
	conformExpectType[*worlds.HookNotFoundError](t, err, "repeated fenced disposal")
	if inBandCount() != 6 {
		t.Fatalf("repeated fenced disposal moved SeqInBand to %d", inBandCount())
	}
}

// conformSnapshot returns the snapshot of a listing of runID's log, after
// checking that every page of it carries the same one.
func conformSnapshot(t *testing.T, world worlds.World, runID worlds.RunID) worlds.EventLogSnapshot {
	t.Helper()
	ctx := context.Background()
	first, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID})
	if err != nil {
		t.Fatal(err)
	}
	if first.Snapshot.Seq != len(first.Data) || first.Snapshot.SeqInBand < 1 || first.Snapshot.SeqInBand > first.Snapshot.Seq {
		t.Fatalf("snapshot %+v over %d events", first.Snapshot, len(first.Data))
	}
	paged, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 1}})
	for err == nil {
		if paged.Snapshot != first.Snapshot {
			t.Fatalf("page snapshot %+v, want %+v", paged.Snapshot, first.Snapshot)
		}
		if !paged.HasMore {
			break
		}
		paged, err = world.EventsList(ctx, worlds.EventsListInput{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 1, Cursor: paged.Cursor}})
	}
	if err != nil {
		t.Fatal(err)
	}
	return first.Snapshot
}

// conformSkippedSlots checks an in-band write's skipped-slot report: the
// events between the position it was decided from and its own, and that
// in-band writes are stored at the time they occurred.
func conformSkippedSlots(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "skipped")
	if run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID}); err != nil || run.SpecVersion != worlds.MintedSpecVersion(world.Capabilities()) {
		t.Fatalf("run SpecVersion = %d err=%v, want %d", run.SpecVersion, err, worlds.MintedSpecVersion(world.Capabilities()))
	}
	held := 1
	// Two out-of-band writes land after the position the writer holds.
	conformAppend(t, world, runID, worlds.EventTypeWaitCreated, "wait_skipped_a", conformWait)
	conformAppend(t, world, runID, worlds.EventTypeWaitCreated, "wait_skipped_b", conformWait)
	occurred := time.Now().Add(-time.Hour).Truncate(time.Millisecond).UTC()
	one := 1
	written, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_skipped_c", Data: conformWaitData, OccurredAt: occurred}, InBand: true, ExpectedSeqInBand: new(one), EventCount: &held})
	if err != nil {
		t.Fatal(err)
	}
	if written.EventID != worlds.EventIDForSlot(4) || written.HasMore || len(written.Events) != 2 || written.Events[0].CorrelationID != "wait_skipped_a" || written.Events[1].CorrelationID != "wait_skipped_b" {
		t.Fatalf("skipped-slot report = %#v", written)
	}
	if !written.CreatedAt.Equal(occurred) {
		t.Fatalf("in-band CreatedAt = %v, want its OccurredAt %v", written.CreatedAt, occurred)
	}
	stored, err := world.EventsGet(ctx, worlds.EventsGetInput{RunID: runID, EventID: written.EventID})
	if err != nil || !stored.CreatedAt.Equal(occurred) {
		t.Fatalf("stored in-band CreatedAt = %v err=%v, want %v", stored.CreatedAt, err, occurred)
	}
	// An out-of-band write takes the World's clock.
	out := conformAppend(t, world, runID, worlds.EventTypeWaitCreated, "wait_skipped_d", conformWait)
	if time.Since(out.CreatedAt) > time.Minute {
		t.Fatalf("out-of-band CreatedAt = %v", out.CreatedAt)
	}

	// A batch decided from position 4 reports the out-of-band write after it,
	// and stores each item at its own OccurredAt.
	four, two := 4, 2
	batch, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runID, InBand: true, ExpectedSeqInBand: new(two), EventCount: &four, Events: []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_skipped_e", Data: conformWaitData, OccurredAt: occurred},
		{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_skipped_f", Data: conformWaitData, OccurredAt: occurred.Add(time.Millisecond)},
	}})
	if err != nil || len(batch.Results) != 2 || batch.HasMore || len(batch.Events) != 1 || batch.Events[0].CorrelationID != "wait_skipped_d" {
		t.Fatalf("batch report = %#v err=%v", batch, err)
	}
	for index, item := range batch.Results {
		if item.Err != nil || !item.CreatedAt.Equal(occurred.Add(time.Duration(index)*time.Millisecond)) {
			t.Fatalf("batch item %d = %#v", index, item)
		}
	}
}

// conformFullBatch checks a World takes batches of the most events an
// orchestrator writes at once, the SDK's MAX_IN_BAND_CREATION_BATCH_EVENTS.
func conformFullBatch(t *testing.T, world worlds.World) {
	const size = 64
	ctx := context.Background()
	runID := conformCreateRun(t, world, "full-batch")
	count := 1
	write := func(event func(int) worlds.EventsCreateRequest) {
		t.Helper()
		events := make([]worlds.EventsCreateRequest, size)
		for i := range events {
			events[i] = event(i)
		}
		batch, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runID, Events: events, InBand: true, ExpectedSeqInBand: new(count)})
		if err != nil || len(batch.Results) != size {
			t.Fatalf("batch of %d %s = %d results, %v", size, events[0].EventType, len(batch.Results), err)
		}
		for i, result := range batch.Results {
			if result.Err != nil || result.EventID != worlds.EventIDForSlot(uint64(count+i+1)) {
				t.Fatalf("%s %d = %+v", events[0].EventType, i, result)
			}
		}
		count += size
	}
	step := func(i int) string { return fmt.Sprintf("step_%02d", i) }
	wait := func(i int) string { return fmt.Sprintf("wait_%02d", i) }
	statuses := func(want worlds.Status) {
		t.Helper()
		page, err := world.StepsList(ctx, worlds.StepsListInput{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 2 * size}})
		if err != nil || len(page.Data) != size {
			t.Fatalf("steps = %d, %v, want %d", len(page.Data), err, size)
		}
		for _, step := range page.Data {
			if step.Status != want {
				t.Fatalf("%s is %s, want %s", step.StepID, step.Status, want)
			}
		}
	}
	write(func(i int) worlds.EventsCreateRequest {
		return conformEvent(t, worlds.EventTypeStepCreated, step(i), protocol.StepCreatedData{StepName: "a", Input: []byte(`"input"`)})
	})
	statuses(worlds.StatusPending)
	write(func(i int) worlds.EventsCreateRequest {
		return conformEvent(t, worlds.EventTypeStepStarted, step(i), protocol.StepStartedData{StepName: "a", Attempt: 1})
	})
	statuses(worlds.StatusRunning)
	write(func(i int) worlds.EventsCreateRequest {
		return conformEvent(t, worlds.EventTypeStepCompleted, step(i), protocol.StepResultData{StepName: "a", Result: []byte(`"done"`)})
	})
	statuses(worlds.StatusCompleted)
	write(func(i int) worlds.EventsCreateRequest {
		return conformEvent(t, worlds.EventTypeWaitCreated, wait(i), conformWaitData)
	})
	write(func(i int) worlds.EventsCreateRequest {
		return conformEvent(t, worlds.EventTypeWaitCompleted, wait(i), nil)
	})
	if events := conformAllEvents(t, world, runID); len(events) != count {
		t.Fatalf("log holds %d events, want %d", len(events), count)
	}
}

func conformBatch(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "batch")
	empty, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runID})
	if err != nil || len(empty.Results) != 0 {
		t.Fatalf("empty batch = %#v err=%v", empty, err)
	}
	result, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runID, Events: []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeRunStarted},
		conformEvent(t, worlds.EventTypeStepCreated, "step_a", protocol.StepCreatedData{StepName: "a"}),
		conformEvent(t, worlds.EventTypeStepStarted, "step_a", protocol.StepStartedData{StepName: "a", Attempt: 1}),
	}})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Results) != 3 || result.Allocated != 0 || result.Results[0].EventID != worlds.EventIDForSlot(2) || result.Results[2].EventID != worlds.EventIDForSlot(4) || result.Results[2].EventType != worlds.EventTypeStepStarted {
		t.Fatalf("batch result = %#v", result)
	}
	for _, item := range result.Results {
		if item.Err != nil || item.Allocated != 0 {
			t.Fatalf("batch item = %#v", item)
		}
	}
	if result.Results[1].Step == nil || !result.Results[1].StepCreated {
		t.Fatalf("batch step_created result = %#v", result.Results[1])
	}
	step, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: "step_a"})
	if err != nil || step.Status != worlds.StatusRunning {
		t.Fatalf("batch step = %#v err=%v", step, err)
	}

	// An invalid batch appends nothing.
	before := len(conformAllEvents(t, world, runID))
	_, err = world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runID, Events: []worlds.EventsCreateRequest{{EventType: worlds.EventTypeWaitCreated, CorrelationID: "w", Data: conformWaitData}, {EventType: worlds.EventTypeRunCreated}}})
	conformExpect(t, err, worlds.ErrEventInvalid, "batch with run_created")
	if events := conformAllEvents(t, world, runID); len(events) != before {
		t.Fatalf("events after invalid batch = %d, want %d", len(events), before)
	}
	_, err = world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: "wrun_missing", Events: []worlds.EventsCreateRequest{{EventType: worlds.EventTypeRunStarted}}})
	conformExpect(t, err, worlds.ErrRunNotFound, "batch for missing run")

	// A refused event refuses the later events of its correlation ID, and
	// leaves the others to their own outcomes.
	mixed, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runID, Events: []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_batch", Data: conformWaitData},
		{EventType: worlds.EventTypeRunStarted},
		conformEvent(t, worlds.EventTypeStepCompleted, "step_a", protocol.StepResultData{StepName: "a", Result: []byte(`"out"`)}),
		{EventType: worlds.EventTypeRunStarted},
	}})
	if err != nil || len(mixed.Results) != 4 || mixed.Allocated != 0 {
		t.Fatalf("mixed batch = %#v err=%v", mixed, err)
	}
	if mixed.Results[0].Err != nil || !errors.Is(mixed.Results[1].Err, worlds.ErrEntityConflict) || mixed.Results[2].Err != nil || mixed.Results[3].Err == nil {
		t.Fatalf("mixed batch outcomes = %v, %v, %v, %v", mixed.Results[0].Err, mixed.Results[1].Err, mixed.Results[2].Err, mixed.Results[3].Err)
	}

	conformAppend(t, world, runID, worlds.EventTypeStepCreated, "step_x", protocol.StepCreatedData{StepName: "x"})
	conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_x", protocol.StepStartedData{StepName: "x", Attempt: 1})
	completed, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runID, Events: []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeRunCompleted, Data: marshalData(protocol.RunCompletedData{Output: []byte(`"out"`)})},
		{EventType: worlds.EventTypeWaitCreated, CorrelationID: "late", Data: conformWaitData},
	}})
	if err != nil || completed.Results[0].Err != nil || !is[*worlds.RunExpiredError](completed.Results[1].Err) {
		t.Fatalf("batch appending after its own terminal event = %#v err=%v", completed, err)
	}
	// The finished run refuses another attempt, and so the failure behind
	// it, which alone it accepts.
	ordered, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runID, Events: []worlds.EventsCreateRequest{
		conformEvent(t, worlds.EventTypeStepStarted, "step_x", protocol.StepStartedData{StepName: "x", Attempt: 2}),
		conformEvent(t, worlds.EventTypeStepFailed, "step_x", protocol.StepResultData{StepName: "x", Attempt: 1, Error: []byte(`{"message":"x"}`)}),
	}})
	if err != nil || !is[*worlds.RunExpiredError](ordered.Results[0].Err) || ordered.Results[1].Err == nil || ordered.Allocated != 0 {
		t.Fatalf("batch after a refused event of the same step = %#v err=%v", ordered, err)
	}
	conformAppend(t, world, runID, worlds.EventTypeStepFailed, "step_x", protocol.StepResultData{StepName: "x", Attempt: 1, Error: []byte(`{"message":"x"}`)})
}

func conformEventsList(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "events")
	conformAppend(t, world, runID, worlds.EventTypeRunStarted, "", nil)
	conformAppend(t, world, runID, worlds.EventTypeWaitCreated, "wait_a", protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(time.Date(2030, time.January, 1, 0, 0, 0, 0, time.UTC).UnixMilli())})
	conformAppend(t, world, runID, worlds.EventTypeWaitCreated, "wait_b", conformWait)
	conformCompleteWait(t, world, runID, "wait_a", nil)

	var ascending []worlds.EventID
	cursor := ""
	for {
		page, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 2, Cursor: cursor}})
		if err != nil {
			t.Fatal(err)
		}
		for _, event := range page.Data {
			ascending = append(ascending, event.EventID)
		}
		if !page.HasMore {
			break
		}
		cursor = page.Cursor
	}
	if len(ascending) != 5 {
		t.Fatalf("ascending events = %v", ascending)
	}
	for i, id := range ascending {
		if id != worlds.EventIDForSlot(uint64(i+1)) {
			t.Fatalf("ascending events = %v", ascending)
		}
	}
	// The last page's cursor resumes after it, so a reader that reached the
	// end picks up new events from it.
	resumed := conformCreateRun(t, world, "events_resume")
	last, err := world.EventsList(ctx, worlds.EventsListInput{RunID: resumed})
	if err != nil || last.HasMore || last.Cursor == "" {
		t.Fatalf("last page = %+v err = %v, want a cursor", last, err)
	}
	conformAppend(t, world, resumed, worlds.EventTypeWaitCreated, "wait_after", conformWait)
	next, err := world.EventsList(ctx, worlds.EventsListInput{RunID: resumed, Pagination: worlds.PaginationOptions{Cursor: last.Cursor}})
	if err != nil || len(next.Data) != 1 || next.Data[0].CorrelationID != "wait_after" {
		t.Fatalf("page after the last = %+v err = %v, want the new event", next, err)
	}

	var descending []worlds.EventID
	cursor = ""
	for {
		page, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 2, Cursor: cursor, SortOrder: worlds.SortOrderDescending}})
		if err != nil {
			t.Fatal(err)
		}
		for _, event := range page.Data {
			descending = append(descending, event.EventID)
		}
		if !page.HasMore {
			break
		}
		cursor = page.Cursor
	}
	if len(descending) != 5 || descending[0] != worlds.EventIDForSlot(5) || descending[4] != worlds.EventIDForSlot(1) {
		t.Fatalf("descending events = %v", descending)
	}

	event, err := world.EventsGet(ctx, worlds.EventsGetInput{RunID: runID, EventID: worlds.EventIDForSlot(3)})
	if err != nil || event.EventType != worlds.EventTypeWaitCreated || event.CorrelationID != "wait_a" || len(event.Data) == 0 {
		t.Fatalf("EventsGet = %#v err=%v", event, err)
	}
	// A wait's Data is metadata, so omitting payloads keeps it.
	metadata, err := world.EventsGet(ctx, worlds.EventsGetInput{RunID: runID, EventID: worlds.EventIDForSlot(3), ResolveData: worlds.EventsResolveDataNone})
	if err != nil || !bytes.Equal(metadata.Data, event.Data) {
		t.Fatalf("EventsGet ResolveDataNone = %#v err=%v", metadata, err)
	}
	_, err = world.EventsGet(ctx, worlds.EventsGetInput{RunID: runID, EventID: worlds.EventIDForSlot(99)})
	conformExpect(t, err, worlds.ErrEventNotFound, "missing event")
	_, err = world.EventsGet(ctx, worlds.EventsGetInput{RunID: "wrun_missing", EventID: worlds.EventIDForSlot(1)})
	conformExpect(t, err, worlds.ErrRunNotFound, "event of missing run")
	// A missing run's events list is empty.
	if missing, err := world.EventsList(ctx, worlds.EventsListInput{RunID: "wrun_missing"}); err != nil || len(missing.Data) != 0 || missing.HasMore {
		t.Fatalf("events of missing run = %+v err = %v, want an empty page", missing, err)
	}
	if missing, err := world.EventsListByCorrelationID(ctx, worlds.EventsListByCorrelationIDInput{RunID: "wrun_missing", CorrelationID: "step_a"}); err != nil || len(missing.Data) != 0 || missing.HasMore {
		t.Fatalf("correlated events of missing run = %+v err = %v, want an empty page", missing, err)
	}

	stripped, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID, ResolveData: worlds.EventsResolveDataNone})
	if err != nil || len(stripped.Data) != 5 || !bytes.Equal(stripped.Data[2].Data, event.Data) {
		t.Fatalf("EventsList ResolveDataNone = %#v err=%v", stripped, err)
	}
	// Omitting payloads drops the run input and keeps the workflow name.
	var created map[string]any
	if err := protocol.Unmarshal(stripped.Data[0].Data, &created); err != nil {
		t.Fatalf("run_created Data without payloads = %q: %v", stripped.Data[0].Data, err)
	}
	if _, ok := created["input"]; ok || created["workflowName"] != "conformance" {
		t.Fatalf("run_created Data without payloads = %s", stripped.Data[0].Data)
	}
	correlated, err := world.EventsListByCorrelationID(ctx, worlds.EventsListByCorrelationIDInput{RunID: runID, CorrelationID: "wait_a"})
	if err != nil || len(correlated.Data) != 2 || correlated.Data[0].EventID != worlds.EventIDForSlot(3) || correlated.Data[1].EventID != worlds.EventIDForSlot(5) {
		t.Fatalf("EventsListByCorrelationID = %#v err=%v", correlated, err)
	}
	firstCorrelated, err := world.EventsListByCorrelationID(ctx, worlds.EventsListByCorrelationIDInput{RunID: runID, CorrelationID: "wait_a", Pagination: worlds.PaginationOptions{Limit: 1}})
	if err != nil || len(firstCorrelated.Data) != 1 || !firstCorrelated.HasMore {
		t.Fatalf("first correlated page = %#v err=%v", firstCorrelated, err)
	}
	nextCorrelated, err := world.EventsListByCorrelationID(ctx, worlds.EventsListByCorrelationIDInput{RunID: runID, CorrelationID: "wait_a", Pagination: worlds.PaginationOptions{Limit: 1, Cursor: firstCorrelated.Cursor}})
	if err != nil || len(nextCorrelated.Data) != 1 || nextCorrelated.Data[0].EventID != worlds.EventIDForSlot(5) || nextCorrelated.HasMore {
		t.Fatalf("second correlated page = %#v err=%v", nextCorrelated, err)
	}
}

func conformWaits(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "waits")
	// A wait completes once it was created.
	_, err := conformTryCompleteWait(t, world, runID, "wait_a", nil)
	conformExpect(t, err, worlds.ErrEventNotFound, "wait_completed of a wait never created")
	resumeAt := time.Now().Add(time.Hour).UTC()
	conformAppend(t, world, runID, worlds.EventTypeWaitCreated, "wait_a", protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(resumeAt.UnixMilli())})
	conformAppend(t, world, runID, worlds.EventTypeWaitCreated, "wait_b", protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(resumeAt.UnixMilli())})
	conformCompleteWait(t, world, runID, "wait_a", nil)
	// A wait completes once.
	_, err = conformTryCompleteWait(t, world, runID, "wait_a", nil)
	conformExpect(t, err, worlds.ErrEntityConflict, "repeated wait_completed")
	// Only the run's orchestrator completes a wait.
	_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCompleted, CorrelationID: "wait_b"}})
	conformExpect(t, err, worlds.ErrWaitCompletionOutOfBand, "out-of-band wait_completed")
	if events := conformAllEvents(t, world, runID); len(events) != 4 {
		t.Fatalf("events = %d, want 4", len(events))
	}
	// A run's waits end with it.
	conformAppend(t, world, runID, worlds.EventTypeRunCompleted, "", nil)
	_, err = conformTryCompleteWait(t, world, runID, "wait_b", nil)
	conformExpect(t, err, worlds.ErrEventNotFound, "wait_completed after the run finished")
}

// conformEventsSubscribe checks a World that pushes a run's events: each
// event after the slot subscribed from, in slot order and once, and none
// after unsubscribe returns.
func conformEventsSubscribe(t *testing.T, world worlds.World) {
	subscriber, ok := world.(worlds.EventsSubscriber)
	if !ok {
		t.Skip("the World does not push events")
	}
	ctx := context.Background()
	runID := conformCreateRun(t, world, "subscribe")
	conformAppend(t, world, runID, worlds.EventTypeWaitCreated, "wait_before", conformWait)
	var mu sync.Mutex
	var slots []uint64
	stopped := false
	pushed := make(chan struct{}, 16)
	unsubscribe := subscriber.EventsSubscribe(ctx, runID, 2, func(event worlds.Event) {
		slot, _ := worlds.EventSlot(event.EventID)
		mu.Lock()
		if stopped {
			t.Errorf("event %s pushed after unsubscribe", event.EventID)
		}
		slots = append(slots, slot)
		mu.Unlock()
		pushed <- struct{}{}
	}, func(err error) { t.Errorf("feed stopped: %v", err) })
	for _, id := range []string{"wait_a", "wait_b", "wait_c"} {
		conformAppend(t, world, runID, worlds.EventTypeWaitCreated, id, conformWait)
	}
	deadline := time.After(30 * time.Second)
	for range 3 {
		select {
		case <-pushed:
		case <-deadline:
			mu.Lock()
			t.Fatalf("pushed slots = %v, want 3, 4, 5", slots)
			mu.Unlock()
		}
	}
	unsubscribe()
	mu.Lock()
	stopped = true
	if len(slots) != 3 || slots[0] != 3 || slots[1] != 4 || slots[2] != 5 {
		t.Fatalf("pushed slots = %v, want 3, 4, 5", slots)
	}
	mu.Unlock()
	conformAppend(t, world, runID, worlds.EventTypeWaitCreated, "wait_after", conformWait)
}

// conformEventShapes checks the shapes of events and the entities writes
// return: every event and entity carries its spec version, a
// hook its run's, a wait write returns the wait, a run's attributes are never
// nil, and no writer may append a noop.
//
// SDK: packages/world/src/events.test.ts > sealed-log noop events > is not user-creatable
func conformEventShapes(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "shapes")
	run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID})
	if err != nil || run.Attributes == nil || run.SpecVersion != worlds.MintedSpecVersion(world.Capabilities()) {
		t.Fatalf("run = %+v err = %v, want attributes and spec version %d", run, err, worlds.MintedSpecVersion(world.Capabilities()))
	}
	step := conformAppend(t, world, runID, worlds.EventTypeStepCreated, "step_shape", protocol.StepCreatedData{StepName: "shape", Input: []byte(`"x"`)})
	if step.Step == nil || step.Step.SpecVersion != worlds.SpecVersion {
		t.Fatalf("step_created step = %+v", step.Step)
	}
	if got, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: "step_shape"}); err != nil || got.SpecVersion != worlds.SpecVersion {
		t.Fatalf("step = %+v err = %v", got, err)
	}
	hook := conformAppend(t, world, runID, worlds.EventTypeHookCreated, "hook_shape", conformHookData("shape:"+string(runID), false, 0))
	if hook.Hook == nil || hook.Hook.SpecVersion != worlds.SpecVersion || hook.Hook.ResumeContext.RunSpecVersion != worlds.MintedSpecVersion(world.Capabilities()) {
		t.Fatalf("hook_created hook = %+v", hook.Hook)
	}
	if got, err := world.HooksGet(ctx, worlds.HooksGetInput{HookID: "hook_shape"}); err != nil || got.SpecVersion != worlds.SpecVersion || got.ResumeContext.RunSpecVersion != worlds.MintedSpecVersion(world.Capabilities()) {
		t.Fatalf("hook = %+v err = %v", got, err)
	}
	resumeAt := time.Now().Add(time.Hour).UTC().Truncate(time.Millisecond)
	created := conformAppend(t, world, runID, worlds.EventTypeWaitCreated, "wait_shape", protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(resumeAt.UnixMilli())})
	wait := created.Wait
	if wait == nil || wait.WaitID != string(runID)+"-wait_shape" || wait.RunID != runID || wait.Status != worlds.WaitStatusWaiting || wait.ResumeAt == nil || !wait.ResumeAt.Equal(resumeAt) || wait.CompletedAt != nil || wait.SpecVersion != worlds.SpecVersion {
		t.Fatalf("wait_created wait = %+v", wait)
	}
	completed := conformCompleteWait(t, world, runID, "wait_shape", protocol.WaitCompletedData{ResumeAt: new(protocol.Timestamp(resumeAt.UnixMilli()))})
	wait = completed.Wait
	if wait == nil || wait.Status != worlds.WaitStatusCompleted || wait.CompletedAt == nil || wait.ResumeAt == nil || !wait.ResumeAt.Equal(resumeAt) {
		t.Fatalf("wait_completed wait = %+v", wait)
	}
	batch, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runID, Events: []worlds.EventsCreateRequest{conformEvent(t, worlds.EventTypeWaitCreated, "wait_batch", protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(resumeAt.UnixMilli())})}})
	if err != nil || len(batch.Results) != 1 || batch.Results[0].Wait == nil || batch.Results[0].Wait.Status != worlds.WaitStatusWaiting {
		t.Fatalf("batch = %+v err = %v", batch, err)
	}
	for _, event := range conformAllEvents(t, world, runID) {
		// The run_created event carries the run's spec version, and the
		// others the version of the write.
		want := worlds.SpecVersion
		if event.EventType == worlds.EventTypeRunCreated {
			want = worlds.MintedSpecVersion(world.Capabilities())
		}
		if event.SpecVersion != want {
			t.Fatalf("event %s %s spec version = %d, want %d", event.EventID, event.EventType, event.SpecVersion, want)
		}
	}
	_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeNoop}})
	conformExpect(t, err, worlds.ErrEventInvalid, "noop append")
}

// conformRepeats checks that a World refuses with ErrEntityConflict an event
// that repeats a creation the run's log holds: a wait_created, a
// hook_created, and an attr_set of the workflow.
func conformRepeats(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "repeats")
	conformAppend(t, world, runID, worlds.EventTypeRunStarted, "", nil)
	resumeAt := time.Now().Add(time.Hour).UTC()
	conformAppend(t, world, runID, worlds.EventTypeWaitCreated, "wait_a", protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(resumeAt.UnixMilli())})
	_, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: conformEvent(t, worlds.EventTypeWaitCreated, "wait_a", protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(resumeAt.UnixMilli())})})
	conformExpect(t, err, worlds.ErrEntityConflict, "repeated wait_created")

	token := fmt.Sprintf("repeat-%d", time.Now().UnixNano())
	if _, err := conformClaim(world, runID, "hook_a", token, false); err != nil {
		t.Fatal(err)
	}
	_, err = conformClaim(world, runID, "hook_a", token, false)
	conformExpect(t, err, worlds.ErrEntityConflict, "repeated hook_created")

	gold := "gold"
	attributes := protocol.AttrSetData{Changes: []protocol.AttributeChange{{Key: "tier", Value: &gold}}, Writer: protocol.AttributeWriter{Type: worlds.AttributeWriterWorkflow}}
	conformAppend(t, world, runID, worlds.EventTypeAttrSet, "attr_a", attributes)
	_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: conformEvent(t, worlds.EventTypeAttrSet, "attr_a", attributes)})
	conformExpect(t, err, worlds.ErrEntityConflict, "repeated attr_set")
	if events := conformAllEvents(t, world, runID); len(events) != 5 {
		t.Fatalf("events after refused repeats = %d, want 5", len(events))
	}
}

// sdkRun creates a run of workflowName with input and returns its ID.
func sdkRun(t *testing.T, world worlds.World, workflowName string, input []byte) worlds.RunID {
	t.Helper()
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(context.Background(), worlds.EventsCreateRunInput{RunID: runID, WorkflowName: workflowName, Input: input}); err != nil {
		t.Fatalf("EventsCreateRun: %v", err)
	}
	return runID
}

// sdkStartedRun creates a run and starts it.
func sdkStartedRun(t *testing.T, world worlds.World) worlds.RunID {
	t.Helper()
	runID := sdkRun(t, world, "sdk", []byte(`[]`))
	conformAppend(t, world, runID, worlds.EventTypeRunStarted, "", nil)
	return runID
}

// sdkStep appends the step_created of stepID with input.
func sdkStep(t *testing.T, world worlds.World, runID worlds.RunID, stepID, name string, input []byte) worlds.EventResult {
	t.Helper()
	return conformAppend(t, world, runID, worlds.EventTypeStepCreated, stepID, protocol.StepCreatedData{StepName: name, Input: input})
}

// sdkTry appends an event and returns the World's answer.
func sdkTry(world worlds.World, runID worlds.RunID, eventType worlds.EventType, correlationID string, data any) (worlds.EventResult, error) {
	event := worlds.EventsCreateRequest{EventType: eventType, CorrelationID: correlationID, Data: marshalData(data)}
	return world.EventsCreate(context.Background(), worlds.EventsCreateInput{RunID: runID, Event: event})
}

// sdkTypes returns the types of events, in order.
func sdkTypes(events []worlds.Event) []worlds.EventType {
	types := make([]worlds.EventType, len(events))
	for index, event := range events {
		types[index] = event.EventType
	}
	return types
}

// sdkIDs returns the IDs of events, in order.
func sdkIDs(events []worlds.Event) []worlds.EventID {
	ids := make([]worlds.EventID, len(events))
	for index, event := range events {
		ids[index] = event.EventID
	}
	return ids
}

// sdkSlots returns the log positions of events, in order.
func sdkSlots(t *testing.T, events []worlds.Event) []uint64 {
	t.Helper()
	slots := make([]uint64, len(events))
	for index, event := range events {
		slot, err := worlds.EventSlot(event.EventID)
		if err != nil {
			t.Fatal(err)
		}
		slots[index] = slot
	}
	return slots
}

// sdkDense returns the positions 1 to n.
func sdkDense(n int) []uint64 {
	slots := make([]uint64, n)
	for index := range slots {
		slots[index] = uint64(index + 1)
	}
	return slots
}

// sdkPayloads returns every payload field the run's events still hold.
func sdkPayloads(t *testing.T, world worlds.World, runID worlds.RunID) []string {
	t.Helper()
	var payloads []string
	for _, event := range conformAllEvents(t, world, runID) {
		var data map[string]any
		if len(event.Data) == 0 || protocol.Unmarshal(event.Data, &data) != nil {
			continue
		}
		for _, field := range []string{"input", "output", "result", "error", "metadata", "payload"} {
			if value := data[field]; value != nil {
				payloads = append(payloads, fmt.Sprintf("%s %s=%s", event.EventType, field, value))
			}
		}
	}
	return payloads
}

// sdkCount returns how many of the run's events have eventType.
func sdkCount(t *testing.T, world worlds.World, runID worlds.RunID, eventType worlds.EventType) int {
	t.Helper()
	count := 0
	for _, event := range conformAllEvents(t, world, runID) {
		if event.EventType == eventType {
			count++
		}
	}
	return count
}

// sdkListedAfter returns the run's events after the event at cursor's
// position, in log order.
func sdkListedAfter(t *testing.T, world worlds.World, runID worlds.RunID, cursor worlds.EventID) []worlds.Event {
	t.Helper()
	slot, err := worlds.EventSlot(cursor)
	if err != nil {
		t.Fatal(err)
	}
	events := conformAllEvents(t, world, runID)
	return events[slot:]
}

// sdkLastID returns the ID of the run's last event.
func sdkLastID(t *testing.T, world worlds.World, runID worlds.RunID) worlds.EventID {
	t.Helper()
	events := conformAllEvents(t, world, runID)
	return events[len(events)-1].EventID
}

// SDK: packages/world-local/src/storage.test.ts > Storage > events > create > should create a new event
// SDK: packages/world-local/src/storage.test.ts > Storage > events > create > should handle run completed events
// SDK: packages/world-local/src/storage.test.ts > Storage > events > create > skips the run_started preload when requested
func conformSDKEventsCreate(t *testing.T, world worlds.World) {
	t.Run("an event", func(t *testing.T) {
		runID := sdkRun(t, world, "sdk", []byte(`[]`))
		sdkStep(t, world, runID, "corr_123", "test-step", []byte(`[]`))
		result := conformAppend(t, world, runID, worlds.EventTypeStepStarted, "corr_123", nil)
		event, err := world.EventsGet(context.Background(), worlds.EventsGetInput{RunID: runID, EventID: result.EventID})
		if err != nil || event.RunID != runID || event.EventType != worlds.EventTypeStepStarted || event.CorrelationID != "corr_123" || event.CreatedAt.IsZero() || result.CreatedAt.IsZero() {
			t.Fatalf("step_started = %+v, event %+v err = %v", result, event, err)
		}
		if _, err := worlds.EventSlot(result.EventID); err != nil {
			t.Fatalf("event ID %q: %v", result.EventID, err)
		}
	})
	t.Run("run_completed", func(t *testing.T) {
		runID := sdkRun(t, world, "sdk", []byte(`[]`))
		result := conformAppend(t, world, runID, worlds.EventTypeRunCompleted, "", protocol.RunCompletedData{Output: []byte(`2`)})
		event, err := world.EventsGet(context.Background(), worlds.EventsGetInput{RunID: runID, EventID: result.EventID})
		if err != nil || result.EventType != worlds.EventTypeRunCompleted || event.CorrelationID != "" {
			t.Fatalf("run_completed = %+v, event %+v err = %v", result, event, err)
		}
	})
	t.Run("run_started preload", func(t *testing.T) {
		// A run_started returns the run's log unless SkipPreload is set, a
		// repeat included. A World may leave the preload out.
		runID := sdkRun(t, world, "sdk", []byte(`[]`))
		started := conformAppend(t, world, runID, worlds.EventTypeRunStarted, "", nil)
		log := sdkIDs(conformAllEvents(t, world, runID))
		if len(started.Events) > 0 && (!slices.Equal(sdkIDs(started.Events), log) || started.HasMore) {
			t.Fatalf("run_started preload = %v has more %v, want %v", sdkIDs(started.Events), started.HasMore, log)
		}
		retried, err := world.EventsCreate(context.Background(), worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}})
		if err == nil && len(retried.Events) > 0 && !slices.Equal(sdkIDs(retried.Events), log) {
			t.Fatalf("repeated run_started preload = %v, want %v", sdkIDs(retried.Events), log)
		}
		conformStartedAgain(t, retried, err)
	})
	t.Run("run_started without a preload", func(t *testing.T) {
		runID := sdkRun(t, world, "sdk", []byte(`[]`))
		skipped := worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}, SkipPreload: true}
		started, err := world.EventsCreate(context.Background(), skipped)
		if err != nil || len(started.Events) != 0 {
			t.Fatalf("run_started = %+v err = %v, want no events", started.Events, err)
		}
		retried, err := world.EventsCreate(context.Background(), skipped)
		if err == nil && len(retried.Events) != 0 {
			t.Fatalf("repeated run_started events = %+v, want none", retried.Events)
		}
		conformStartedAgain(t, retried, err)
	})
}

// SDK: packages/world-local/src/storage.test.ts > Storage > events > inline delta (sinceCursor) > returns the events written since the cursor on step_completed, matching events.list
// SDK: packages/world-local/src/storage.test.ts > Storage > events > inline delta (sinceCursor) > captures in-band events (hook_received) interleaved before the terminal write
// SDK: packages/world-local/src/storage.test.ts > Storage > events > inline delta (sinceCursor) > does not return a delta when sinceCursor is omitted
// SDK: packages/world-local/src/storage.test.ts > Storage > events > inline delta (sinceCursor) > returns a delta for non-terminal event types too
// SDK: packages/world-local/src/storage.test.ts > Storage > events > inline delta (sinceCursor) > returns a delta for a wait_completed write
// SDK: packages/world-local/src/storage.test.ts > Storage > events > inline delta (sinceCursor) > returns a delta for a create that committed hook_conflict
// SDK: packages/world-local/src/storage.test.ts > Storage > events > inline delta (sinceCursor) > does not return a delta on a hook_conflict when sinceCursor is omitted
//
// A Go World's SinceCursor delta holds the events after the cursor that
// were in the log before the write. The write's own event is the result
// itself. Together they are what a listing after the cursor returns.
func conformSDKSinceCursorDeltas(t *testing.T, world worlds.World) {
	ctx := context.Background()
	since := func(t *testing.T, runID worlds.RunID, cursor worlds.EventID, eventType worlds.EventType, correlationID string, data any) worlds.EventResult {
		t.Helper()
		event := conformEvent(t, eventType, correlationID, data)
		result, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: event, SinceCursor: string(cursor)})
		if err != nil {
			t.Fatalf("%s with SinceCursor: %v", eventType, err)
		}
		return result
	}
	// matches checks the delta and the written event are what a listing
	// after the cursor returns.
	matches := func(t *testing.T, runID worlds.RunID, cursor worlds.EventID, result worlds.EventResult) {
		t.Helper()
		listed := sdkListedAfter(t, world, runID, cursor)
		want := sdkIDs(listed)
		got := append(sdkIDs(result.Events), result.EventID)
		if !slices.Equal(got, want) || result.HasMore {
			t.Fatalf("delta %v and event %s, more %v; listed after the cursor %v", sdkIDs(result.Events), result.EventID, result.HasMore, want)
		}
	}
	t.Run("step_completed", func(t *testing.T) {
		runID := sdkStartedRun(t, world)
		cursor := sdkLastID(t, world, runID)
		sdkStep(t, world, runID, "corr_seq", "seq-step", []byte(`[]`))
		conformAppend(t, world, runID, worlds.EventTypeStepStarted, "corr_seq", protocol.StepStartedData{StepName: "seq-step"})
		result := since(t, runID, cursor, worlds.EventTypeStepCompleted, "corr_seq", protocol.StepResultData{StepName: "seq-step", Result: []byte(`1`)})
		if types := append(sdkTypes(result.Events), result.EventType); !slices.Equal(types, []worlds.EventType{worlds.EventTypeStepCreated, worlds.EventTypeStepStarted, worlds.EventTypeStepCompleted}) {
			t.Fatalf("delta types = %v", types)
		}
		matches(t, runID, cursor, result)
	})
	t.Run("an interleaved hook_received", func(t *testing.T) {
		runID := sdkStartedRun(t, world)
		token := "tok_inband:" + string(runID)
		conformAppend(t, world, runID, worlds.EventTypeHookCreated, "corr_hook", protocol.HookCreatedData{Token: token})
		cursor := sdkLastID(t, world, runID)
		sdkStep(t, world, runID, "corr_seq2", "seq-step", []byte(`[]`))
		conformAppend(t, world, runID, worlds.EventTypeStepStarted, "corr_seq2", protocol.StepStartedData{StepName: "seq-step"})
		conformAppend(t, world, runID, worlds.EventTypeHookReceived, "corr_hook", protocol.HookReceivedData{Token: token, Payload: []byte(`9`)})
		result := since(t, runID, cursor, worlds.EventTypeStepCompleted, "corr_seq2", protocol.StepResultData{StepName: "seq-step", Result: []byte(`1`)})
		if !slices.Contains(sdkTypes(result.Events), worlds.EventTypeHookReceived) {
			t.Fatalf("delta types = %v, want the hook_received", sdkTypes(result.Events))
		}
		matches(t, runID, cursor, result)
	})
	t.Run("no SinceCursor", func(t *testing.T) {
		runID := sdkStartedRun(t, world)
		sdkStep(t, world, runID, "corr_seq3", "seq-step", []byte(`[]`))
		conformAppend(t, world, runID, worlds.EventTypeStepStarted, "corr_seq3", protocol.StepStartedData{StepName: "seq-step"})
		result := conformAppend(t, world, runID, worlds.EventTypeStepCompleted, "corr_seq3", protocol.StepResultData{StepName: "seq-step", Result: []byte(`1`)})
		if len(result.Events) != 0 || result.HasMore {
			t.Fatalf("delta without SinceCursor = %+v", result.Events)
		}
	})
	t.Run("step_started", func(t *testing.T) {
		runID := sdkStartedRun(t, world)
		cursor := sdkLastID(t, world, runID)
		sdkStep(t, world, runID, "corr_seq4", "seq-step", []byte(`[]`))
		result := since(t, runID, cursor, worlds.EventTypeStepStarted, "corr_seq4", protocol.StepStartedData{StepName: "seq-step"})
		if result.EventType != worlds.EventTypeStepStarted {
			t.Fatalf("written event = %s", result.EventType)
		}
		matches(t, runID, cursor, result)
	})
	t.Run("wait_completed", func(t *testing.T) {
		runID := sdkStartedRun(t, world)
		past := time.Now().Add(-time.Second).UTC()
		conformAppend(t, world, runID, worlds.EventTypeWaitCreated, "corr_wait1", protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(past.UnixMilli())})
		cursor := sdkLastID(t, world, runID)
		// Only the run's orchestrator completes a wait, in band.
		event := conformEvent(t, worlds.EventTypeWaitCompleted, "corr_wait1", protocol.WaitCompletedData{ResumeAt: new(protocol.Timestamp(past.UnixMilli()))})
		result, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: event, SinceCursor: string(cursor), InBand: true, ExpectedSeqInBand: new(conformSnapshot(t, world, runID).SeqInBand)})
		if err != nil {
			t.Fatalf("wait_completed with SinceCursor: %v", err)
		}
		if result.EventType != worlds.EventTypeWaitCompleted || result.Wait == nil || result.Wait.Status != worlds.WaitStatusCompleted || result.HasMore {
			t.Fatalf("wait_completed = %+v", result)
		}
		matches(t, runID, cursor, result)
	})
	t.Run("hook_conflict", func(t *testing.T) {
		runID := sdkStartedRun(t, world)
		token := "delta-conflict-token:" + string(runID)
		conformAppend(t, world, runID, worlds.EventTypeHookCreated, "corr_hook_owner", protocol.HookCreatedData{Token: token})
		cursor := sdkLastID(t, world, runID)
		result := since(t, runID, cursor, worlds.EventTypeHookCreated, "corr_hook_loser", protocol.HookCreatedData{Token: token})
		if result.EventType != worlds.EventTypeHookConflict {
			t.Fatalf("written event = %s, want hook_conflict", result.EventType)
		}
		matches(t, runID, cursor, result)
	})
	t.Run("hook_conflict without SinceCursor", func(t *testing.T) {
		runID := sdkStartedRun(t, world)
		token := "no-delta-conflict-token:" + string(runID)
		conformAppend(t, world, runID, worlds.EventTypeHookCreated, "corr_hook_owner2", protocol.HookCreatedData{Token: token})
		result := conformAppend(t, world, runID, worlds.EventTypeHookCreated, "corr_hook_loser2", protocol.HookCreatedData{Token: token})
		if result.EventType != worlds.EventTypeHookConflict || len(result.Events) != 0 {
			t.Fatalf("conflict = %+v", result)
		}
	})
}

// SDK: packages/world-local/src/storage.test.ts > Storage > events > list > should list all events for a run
// SDK: packages/world-local/src/storage.test.ts > Storage > events > list > should list events in descending order when explicitly requested (newest first)
// SDK: packages/world-local/src/storage.test.ts > Storage > events > list > should support pagination
// SDK: packages/world-local/src/storage.test.ts > Storage > events > list > returns all remaining events when no limit is set
// SDK: packages/world-local/src/storage.test.ts > Storage > runs > maxEvents > lists no ceiling for a run it does not hold
func conformSDKEventsList(t *testing.T, world worlds.World) {
	ctx := context.Background()
	setup := func(t *testing.T) (worlds.RunID, worlds.EventResult, worlds.EventResult) {
		runID := sdkRun(t, world, "sdk", []byte(`[]`))
		started := conformAppend(t, world, runID, worlds.EventTypeRunStarted, "", nil)
		time.Sleep(2 * time.Millisecond)
		sdkStep(t, world, runID, "corr_step_1", "test-step", []byte(`[]`))
		time.Sleep(2 * time.Millisecond)
		stepStarted := conformAppend(t, world, runID, worlds.EventTypeStepStarted, "corr_step_1", nil)
		return runID, started, stepStarted
	}
	t.Run("ascending", func(t *testing.T) {
		runID, started, stepStarted := setup(t)
		page, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID, Pagination: worlds.PaginationOptions{SortOrder: worlds.SortOrderAscending}})
		if err != nil || len(page.Data) != 4 {
			t.Fatalf("events = %+v err = %v", page.Data, err)
		}
		if page.Data[0].EventType != worlds.EventTypeRunCreated || page.Data[1].EventID != started.EventID || page.Data[2].EventType != worlds.EventTypeStepCreated || page.Data[3].EventID != stepStarted.EventID || page.Data[3].CreatedAt.Before(page.Data[2].CreatedAt) {
			t.Fatalf("ascending events = %+v", page.Data)
		}
	})
	t.Run("descending", func(t *testing.T) {
		runID, started, stepStarted := setup(t)
		page, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID, Pagination: worlds.PaginationOptions{SortOrder: worlds.SortOrderDescending}})
		if err != nil || len(page.Data) != 4 {
			t.Fatalf("events = %+v err = %v", page.Data, err)
		}
		if page.Data[0].EventID != stepStarted.EventID || page.Data[1].EventType != worlds.EventTypeStepCreated || page.Data[2].EventID != started.EventID || page.Data[3].EventType != worlds.EventTypeRunCreated || page.Data[0].CreatedAt.Before(page.Data[1].CreatedAt) {
			t.Fatalf("descending events = %+v", page.Data)
		}
	})
	t.Run("pagination", func(t *testing.T) {
		runID := sdkRun(t, world, "sdk", []byte(`[]`))
		for i := range 5 {
			id := fmt.Sprintf("corr_%d", i)
			sdkStep(t, world, runID, id, fmt.Sprintf("step-%d", i), []byte(`[]`))
			conformAppend(t, world, runID, worlds.EventTypeStepCompleted, id, protocol.StepResultData{Result: fmt.Append(nil, i)})
		}
		first, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 2}})
		if err != nil || len(first.Data) != 2 || first.Cursor == "" {
			t.Fatalf("first page = %+v err = %v", first, err)
		}
		second, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 2, Cursor: first.Cursor}})
		if err != nil || len(second.Data) != 2 || second.Data[0].EventID == first.Data[0].EventID {
			t.Fatalf("second page = %+v err = %v", second, err)
		}
	})
	t.Run("no limit", func(t *testing.T) {
		runID := sdkRun(t, world, "sdk", []byte(`[]`))
		conformAppend(t, world, runID, worlds.EventTypeRunStarted, "", nil)
		page, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID, Pagination: worlds.PaginationOptions{SortOrder: worlds.SortOrderAscending}})
		if err != nil || len(page.Data) != 2 || page.HasMore {
			t.Fatalf("events = %+v err = %v", page, err)
		}
	})
	t.Run("no ceiling for a missing run", func(t *testing.T) {
		page, err := world.EventsList(ctx, worlds.EventsListInput{RunID: worlds.NewRunID()})
		if err != nil || page.MaxEvents != nil {
			t.Fatalf("missing run's page = %+v err = %v, want no MaxEvents", page, err)
		}
	})
}

// SDK: packages/world-local/src/storage.test.ts > Storage > events > listByCorrelationId > should list all events with a specific correlation ID
// SDK: packages/world-local/src/storage.test.ts > Storage > events > listByCorrelationId > returns only the named run when two runs share a correlation ID
// SDK: packages/world-local/src/storage.test.ts > Storage > events > listByCorrelationId > should return empty list for non-existent correlation ID
// SDK: packages/world-local/src/storage.test.ts > Storage > events > listByCorrelationId > should respect pagination parameters
// SDK: packages/world-local/src/storage.test.ts > Storage > events > listByCorrelationId > should filter event data when resolveData is "none"
// SDK: packages/world-local/src/storage.test.ts > Storage > events > listByCorrelationId > should return events in ascending order by default
// SDK: packages/world-local/src/storage.test.ts > Storage > events > listByCorrelationId > should support descending order
// SDK: packages/world-local/src/storage.test.ts > Storage > events > listByCorrelationId > should handle hook lifecycle events
func conformSDKEventsByCorrelation(t *testing.T, world worlds.World) {
	ctx := context.Background()
	list := func(t *testing.T, runID worlds.RunID, correlationID string, pagination worlds.PaginationOptions, resolve worlds.EventsResolveData) worlds.PaginatedResponse[worlds.Event] {
		t.Helper()
		page, err := world.EventsListByCorrelationID(ctx, worlds.EventsListByCorrelationIDInput{RunID: runID, CorrelationID: correlationID, Pagination: pagination, ResolveData: resolve})
		if err != nil {
			t.Fatal(err)
		}
		return page
	}
	t.Run("one correlation ID", func(t *testing.T) {
		runID := sdkRun(t, world, "sdk", []byte(`[]`))
		id := "step-abc123"
		sdkStep(t, world, runID, id, "test-step", []byte(`[]`))
		sdkStep(t, world, runID, "different-step", "different-step", []byte(`[]`))
		started := conformAppend(t, world, runID, worlds.EventTypeStepStarted, id, nil)
		time.Sleep(2 * time.Millisecond)
		completed := conformAppend(t, world, runID, worlds.EventTypeStepCompleted, id, protocol.StepResultData{Result: []byte(`1`)})
		conformAppend(t, world, runID, worlds.EventTypeStepStarted, "different-step", nil)
		conformAppend(t, world, runID, worlds.EventTypeRunCompleted, "", protocol.RunCompletedData{Output: []byte(`2`)})
		page := list(t, runID, id, worlds.PaginationOptions{}, "")
		if len(page.Data) != 3 || page.Data[0].EventType != worlds.EventTypeStepCreated || page.Data[1].EventID != started.EventID || page.Data[2].EventID != completed.EventID {
			t.Fatalf("correlated events = %+v", page.Data)
		}
		for _, event := range page.Data {
			if event.CorrelationID != id {
				t.Fatalf("correlated event = %+v", event)
			}
		}
	})
	t.Run("two runs", func(t *testing.T) {
		runID := sdkRun(t, world, "sdk", []byte(`[]`))
		other := sdkRun(t, world, "sdk-2", []byte(`[]`))
		id := "hook-xyz789"
		created := conformAppend(t, world, runID, worlds.EventTypeHookCreated, id, protocol.HookCreatedData{Token: "test-token-" + id + string(runID)})
		time.Sleep(2 * time.Millisecond)
		waited := conformAppend(t, world, other, worlds.EventTypeWaitCreated, id, protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(time.Now().UTC().UnixMilli())})
		time.Sleep(2 * time.Millisecond)
		disposed := conformAppend(t, world, runID, worlds.EventTypeHookDisposed, id, nil)
		page := list(t, runID, id, worlds.PaginationOptions{}, "")
		if !slices.Equal(sdkIDs(page.Data), []worlds.EventID{created.EventID, disposed.EventID}) {
			t.Fatalf("events of the run = %+v", page.Data)
		}
		for _, event := range page.Data {
			if event.RunID != runID {
				t.Fatalf("event of another run = %+v", event)
			}
		}
		if theirs := list(t, other, id, worlds.PaginationOptions{}, ""); !slices.Equal(sdkIDs(theirs.Data), []worlds.EventID{waited.EventID}) {
			t.Fatalf("events of the other run = %+v", theirs.Data)
		}
	})
	t.Run("missing correlation ID", func(t *testing.T) {
		runID := sdkRun(t, world, "sdk", []byte(`[]`))
		sdkStep(t, world, runID, "existing-step", "existing-step", []byte(`[]`))
		conformAppend(t, world, runID, worlds.EventTypeStepStarted, "existing-step", nil)
		page := list(t, runID, "non-existent-correlation-id", worlds.PaginationOptions{}, "")
		if len(page.Data) != 0 || page.HasMore || page.Cursor != "" {
			t.Fatalf("events of a missing correlation ID = %+v", page)
		}
	})
	t.Run("pagination", func(t *testing.T) {
		runID := sdkRun(t, world, "sdk", []byte(`[]`))
		id := "step-paginated"
		sdkStep(t, world, runID, id, "test-step", []byte(`[]`))
		conformAppend(t, world, runID, worlds.EventTypeStepStarted, id, nil)
		time.Sleep(2 * time.Millisecond)
		conformAppend(t, world, runID, worlds.EventTypeStepRetrying, id, protocol.StepResultData{Error: []byte(`"retry error"`)})
		time.Sleep(2 * time.Millisecond)
		conformAppend(t, world, runID, worlds.EventTypeStepStarted, id, nil)
		time.Sleep(2 * time.Millisecond)
		conformAppend(t, world, runID, worlds.EventTypeStepCompleted, id, protocol.StepResultData{Result: []byte(`1`)})
		first := list(t, runID, id, worlds.PaginationOptions{Limit: 2}, "")
		if len(first.Data) != 2 || !first.HasMore || first.Cursor == "" {
			t.Fatalf("first page = %+v", first)
		}
		second := list(t, runID, id, worlds.PaginationOptions{Limit: 3, Cursor: first.Cursor}, "")
		if len(second.Data) != 3 || second.HasMore {
			t.Fatalf("second page = %+v", second)
		}
	})
	t.Run("without data", func(t *testing.T) {
		runID := sdkRun(t, world, "sdk", []byte(`[]`))
		id := "step-with-data"
		conformAppend(t, world, runID, worlds.EventTypeStepCreated, id, protocol.StepCreatedData{StepName: "test-step", Input: []byte("[]")})
		conformAppend(t, world, runID, worlds.EventTypeStepCompleted, id, protocol.StepResultData{Result: []byte("1")})
		page := list(t, runID, id, worlds.PaginationOptions{}, worlds.EventsResolveDataNone)
		if len(page.Data) != 2 || page.Data[0].CorrelationID != id {
			t.Fatalf("events = %+v", page.Data)
		}
		// A Go World records a step_created's inline flag, metadata it keeps.
		var created map[string]any
		if err := protocol.Unmarshal(page.Data[0].Data, &created); err == nil && created["inline"] == false {
			delete(created, "inline")
		}
		if len(created) != 1 || created["stepName"] != "test-step" {
			t.Fatalf("step_created data without payloads = %s", page.Data[0].Data)
		}
		if page.Data[1].Data != nil {
			t.Fatalf("step_completed data without payloads = %s, want none", page.Data[1].Data)
		}
	})
	ordered := func(t *testing.T) (worlds.RunID, string, worlds.EventResult, worlds.EventResult) {
		runID := sdkRun(t, world, "sdk", []byte(`[]`))
		id := "step-ordering"
		sdkStep(t, world, runID, id, "test-step", []byte(`[]`))
		time.Sleep(2 * time.Millisecond)
		started := conformAppend(t, world, runID, worlds.EventTypeStepStarted, id, nil)
		time.Sleep(2 * time.Millisecond)
		completed := conformAppend(t, world, runID, worlds.EventTypeStepCompleted, id, protocol.StepResultData{Result: []byte(`1`)})
		return runID, id, started, completed
	}
	t.Run("ascending by default", func(t *testing.T) {
		runID, id, started, completed := ordered(t)
		page := list(t, runID, id, worlds.PaginationOptions{}, "")
		if len(page.Data) != 3 || page.Data[0].EventType != worlds.EventTypeStepCreated || page.Data[1].EventID != started.EventID || page.Data[2].EventID != completed.EventID || page.Data[1].CreatedAt.Before(page.Data[0].CreatedAt) {
			t.Fatalf("default order = %+v", page.Data)
		}
	})
	t.Run("descending", func(t *testing.T) {
		runID, id, started, completed := ordered(t)
		page := list(t, runID, id, worlds.PaginationOptions{SortOrder: worlds.SortOrderDescending}, "")
		if len(page.Data) != 3 || page.Data[0].EventID != completed.EventID || page.Data[1].EventID != started.EventID || page.Data[2].EventType != worlds.EventTypeStepCreated || page.Data[0].CreatedAt.Before(page.Data[1].CreatedAt) {
			t.Fatalf("descending order = %+v", page.Data)
		}
	})
	t.Run("hook lifecycle", func(t *testing.T) {
		runID := sdkRun(t, world, "sdk", []byte(`[]`))
		id := "hook_test123"
		created := conformAppend(t, world, runID, worlds.EventTypeHookCreated, id, protocol.HookCreatedData{Token: "test-token-" + string(runID)})
		time.Sleep(2 * time.Millisecond)
		first := conformAppend(t, world, runID, worlds.EventTypeHookReceived, id, protocol.HookReceivedData{Payload: []byte(`1`)})
		time.Sleep(2 * time.Millisecond)
		second := conformAppend(t, world, runID, worlds.EventTypeHookReceived, id, protocol.HookReceivedData{Payload: []byte(`2`)})
		time.Sleep(2 * time.Millisecond)
		disposed := conformAppend(t, world, runID, worlds.EventTypeHookDisposed, id, nil)
		page := list(t, runID, id, worlds.PaginationOptions{}, "")
		want := []worlds.EventID{created.EventID, first.EventID, second.EventID, disposed.EventID}
		types := []worlds.EventType{worlds.EventTypeHookCreated, worlds.EventTypeHookReceived, worlds.EventTypeHookReceived, worlds.EventTypeHookDisposed}
		if !slices.Equal(sdkIDs(page.Data), want) || !slices.Equal(sdkTypes(page.Data), types) {
			t.Fatalf("hook events = %+v", page.Data)
		}
	})
}

// SDK: packages/world-local/src/storage/slot-identity.test.ts > slot event ids > numbers a new run densely from the first slot, in log order
// SDK: packages/world-local/src/storage/slot-identity.test.ts > slot event ids > stays dense when writers race for the same slot
// SDK: packages/world-local/src/storage/slot-identity.test.ts > slot event ids > leaves no hole behind writes that are rejected
// SDK: packages/world-local/src/storage/slot-identity.test.ts > slot event ids > leaves no hole when a rejected write is overtaken by another
// SDK: packages/world-local/src/storage/slot-identity.test.ts > slot event ids > orders a terminal event after every event it raced
func conformSDKSlotIDs(t *testing.T, world worlds.World) {
	create := func(runID worlds.RunID, id, name string) (worlds.EventResult, error) {
		return sdkTry(world, runID, worlds.EventTypeStepCreated, id, protocol.StepCreatedData{StepName: name, Input: []byte(`[]`)})
	}
	t.Run("dense", func(t *testing.T) {
		runID := sdkStartedRun(t, world)
		for i := range 5 {
			if _, err := create(runID, fmt.Sprintf("step_%d", i), fmt.Sprintf("step%d", i)); err != nil {
				t.Fatal(err)
			}
		}
		events := conformAllEvents(t, world, runID)
		if slots := sdkSlots(t, events); !slices.Equal(slots, sdkDense(7)) {
			t.Fatalf("slots = %v", slots)
		}
	})
	t.Run("racing writers", func(t *testing.T) {
		runID := sdkStartedRun(t, world)
		const width = 20
		errs := make([]error, width)
		var group sync.WaitGroup
		for i := range width {
			group.Go(func() { _, errs[i] = create(runID, fmt.Sprintf("step_%d", i), fmt.Sprintf("step%d", i)) })
		}
		group.Wait()
		if err := errors.Join(errs...); err != nil {
			t.Fatal(err)
		}
		if slots := sdkSlots(t, conformAllEvents(t, world, runID)); !slices.Equal(slots, sdkDense(width+2)) {
			t.Fatalf("slots = %v", slots)
		}
	})
	t.Run("rejected writes", func(t *testing.T) {
		runID := sdkStartedRun(t, world)
		const width = 20
		errs := make([]error, width)
		var group sync.WaitGroup
		for i := range width {
			group.Go(func() { _, errs[i] = create(runID, "step_contended", "contended") })
		}
		group.Wait()
		accepted := 0
		for _, err := range errs {
			if err == nil {
				accepted++
			}
		}
		if accepted != 1 {
			t.Fatalf("accepted = %d of %d: %v", accepted, width, errors.Join(errs...))
		}
		if _, err := create(runID, "step_after", "after"); err != nil {
			t.Fatal(err)
		}
		if slots := sdkSlots(t, conformAllEvents(t, world, runID)); !slices.Equal(slots, sdkDense(4)) {
			t.Fatalf("slots = %v", slots)
		}
	})
	t.Run("rejected writes overtaken", func(t *testing.T) {
		runID := sdkStartedRun(t, world)
		const width = 8
		start := func(i int) (worlds.EventResult, error) {
			return sdkTry(world, runID, worlds.EventTypeStepStarted, fmt.Sprintf("step_%d", i), protocol.StepStartedData{StepName: fmt.Sprintf("step%d", i), Attempt: 1, Input: []byte(`[]`), Inline: true})
		}
		for i := range width {
			if _, err := start(i); err != nil {
				t.Fatal(err)
			}
		}
		errs := make([]error, width)
		var group sync.WaitGroup
		for i := range width {
			group.Go(func() { _, errs[i] = start(i) })
		}
		group.Wait()
		for i, err := range errs {
			if err == nil {
				t.Fatalf("repeated creating step_started %d was accepted", i)
			}
		}
		if _, err := create(runID, "step_after", "after"); err != nil {
			t.Fatal(err)
		}
		if slots := sdkSlots(t, conformAllEvents(t, world, runID)); !slices.Equal(slots, sdkDense(width+3)) {
			t.Fatalf("slots = %v", slots)
		}
	})
	t.Run("terminal event last", func(t *testing.T) {
		runID := sdkStartedRun(t, world)
		if _, err := create(runID, "step_a", "a"); err != nil {
			t.Fatal(err)
		}
		conformAppend(t, world, runID, worlds.EventTypeRunCompleted, "", protocol.RunCompletedData{Output: []byte(`"done"`)})
		events := conformAllEvents(t, world, runID)
		if last := events[len(events)-1]; last.EventID != worlds.EventIDForSlot(uint64(len(events))) || last.EventType != worlds.EventTypeRunCompleted {
			t.Fatalf("last event = %+v of %d", last, len(events))
		}
	})
}

// SDK: packages/world-local/src/storage/slot-identity.test.ts > skipped-slot report > hands back the events occupying the slots the write skipped
// SDK: packages/world-local/src/storage/slot-identity.test.ts > skipped-slot report > reports nothing when the write lands on the slot it asked for
// SDK: packages/world-local/src/storage/slot-identity.test.ts > skipped-slot report > reports nothing when the writer sends no count
// SDK: packages/world-local/src/storage/slot-identity.test.ts > skipped-slot report > lets the sinceCursor delta answer when the writer asks for both
// SDK: packages/world-local/src/storage/slot-identity.test.ts > skipped-slot report > gives every racing writer the events it was decided without
func conformSDKSkippedSlotReport(t *testing.T, world worlds.World) {
	ctx := context.Background()
	fill := func(t *testing.T, runID worlds.RunID, count int) []worlds.EventID {
		t.Helper()
		ids := make([]worlds.EventID, count)
		for i := range count {
			ids[i] = sdkStep(t, world, runID, fmt.Sprintf("filler_%d", i), fmt.Sprintf("filler%d", i), []byte(`[]`)).EventID
		}
		return ids
	}
	wait := func(t *testing.T, runID worlds.RunID, params worlds.EventsCreateInput) worlds.EventResult {
		t.Helper()
		params.RunID, params.Event = runID, conformEvent(t, worlds.EventTypeWaitCreated, "wait_a", protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(time.Unix(0, 0).UTC().UnixMilli())})
		result, err := world.EventsCreate(ctx, params)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	stale := 2
	t.Run("skipped slots", func(t *testing.T) {
		runID := sdkStartedRun(t, world)
		filled := fill(t, runID, 3)
		result := wait(t, runID, worlds.EventsCreateInput{EventCount: &stale})
		if result.EventID != worlds.EventIDForSlot(uint64(stale+len(filled)+1)) || !slices.Equal(sdkIDs(result.Events), filled) || result.HasMore {
			t.Fatalf("report = %+v, want %v", result, filled)
		}
	})
	t.Run("no skipped slot", func(t *testing.T) {
		runID := sdkStartedRun(t, world)
		result := wait(t, runID, worlds.EventsCreateInput{EventCount: &stale})
		if result.EventID != worlds.EventIDForSlot(3) || len(result.Events) != 0 {
			t.Fatalf("report = %+v", result)
		}
	})
	t.Run("no count", func(t *testing.T) {
		runID := sdkStartedRun(t, world)
		fill(t, runID, 2)
		if result := wait(t, runID, worlds.EventsCreateInput{}); len(result.Events) != 0 {
			t.Fatalf("report = %+v", result.Events)
		}
	})
	t.Run("count and cursor", func(t *testing.T) {
		// EventCount takes precedence over SinceCursor. Here both name the
		// same position, so the answer is every event after it, the write's
		// own being the result.
		runID := sdkStartedRun(t, world)
		filled := fill(t, runID, 3)
		result := wait(t, runID, worlds.EventsCreateInput{EventCount: &stale, SinceCursor: string(worlds.EventIDForSlot(uint64(stale)))})
		if result.EventID != worlds.EventIDForSlot(uint64(stale+len(filled)+1)) || !slices.Equal(sdkIDs(result.Events), filled) || result.HasMore {
			t.Fatalf("report = %+v, want %v", result, filled)
		}
	})
	t.Run("racing writers", func(t *testing.T) {
		runID := sdkStartedRun(t, world)
		const width = 8
		results := make([]worlds.EventResult, width)
		errs := make([]error, width)
		var group sync.WaitGroup
		for i := range width {
			group.Go(func() {
				event := conformEvent(t, worlds.EventTypeStepCreated, fmt.Sprintf("racer_%d", i), protocol.StepCreatedData{StepName: fmt.Sprintf("racer%d", i), Input: []byte(`[]`)})
				results[i], errs[i] = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: event, EventCount: &stale})
			})
		}
		group.Wait()
		if err := errors.Join(errs...); err != nil {
			t.Fatal(err)
		}
		for _, result := range results {
			landed, err := worlds.EventSlot(result.EventID)
			if err != nil {
				t.Fatal(err)
			}
			span := int(landed) - stale - 1
			if len(result.Events) > span || result.HasMore != (len(result.Events) < span) {
				t.Fatalf("writer at %d reported %d of %d, more %v", landed, len(result.Events), span, result.HasMore)
			}
			for _, slot := range sdkSlots(t, result.Events) {
				if slot <= uint64(stale) || slot >= landed {
					t.Fatalf("writer at %d reported slot %d", landed, slot)
				}
			}
		}
	})
}

// SDK: packages/world-local/src/storage/in-band-fence.test.ts > in-band fence (world-local) > does not advance the count when the World refuses an in-band write with a 4xx
// SDK: packages/world-local/src/storage/in-band-fence.test.ts > in-band fence (world-local) > does not advance the count when an in-band write fails: nothing was written
// SDK: packages/world-local/src/storage/in-band-fence.test.ts > in-band fence (world-local) > keeps the counters on every page of a paginated load
// SDK: packages/world-local/src/storage/in-band-fence.test.ts > in-band fence (world-local) > allocates nothing for an in-band hook_received that converges on its committed resume
func conformSDKInBandFence(t *testing.T, world worlds.World) {
	ctx := context.Background()
	slots := func(t *testing.T, runID worlds.RunID) (worlds.EventLogSnapshot, []uint64) {
		t.Helper()
		return conformSnapshot(t, world, runID), sdkSlots(t, conformAllEvents(t, world, runID))
	}
	inBand := func(runID worlds.RunID, event worlds.EventsCreateRequest, count int, params worlds.EventsCreateInput) (worlds.EventResult, error) {
		params.RunID, params.Event, params.InBand, params.ExpectedSeqInBand = runID, event, true, &count
		return world.EventsCreate(ctx, params)
	}
	t.Run("refused write", func(t *testing.T) {
		runID := sdkRun(t, world, "fenceWorkflow", []byte(`[]`))
		created := conformEvent(t, worlds.EventTypeStepCreated, "step_1", protocol.StepCreatedData{StepName: "add", Input: []byte(`[1]`)})
		if _, err := inBand(runID, created, 1, worlds.EventsCreateInput{}); err != nil {
			t.Fatal(err)
		}
		snapshot, before := slots(t, runID)
		_, err := inBand(runID, created, snapshot.SeqInBand, worlds.EventsCreateInput{})
		conformExpect(t, err, worlds.ErrEntityConflict, "repeated in-band step_created")
		if is[*worlds.InBandSupersededError](err) {
			t.Fatalf("repeated in-band step_created = %v, want no fence refusal", err)
		}
		if after, now := slots(t, runID); after != snapshot || !slices.Equal(now, before) {
			t.Fatalf("after the refusal: %+v %v, want %+v %v", after, now, snapshot, before)
		}
	})
	t.Run("failed write", func(t *testing.T) {
		runID := sdkRun(t, world, "fenceWorkflow", []byte(`[]`))
		snapshot, before := slots(t, runID)
		_, err := inBand(runID, conformEvent(t, worlds.EventTypeStepStarted, "step_missing", protocol.StepStartedData{StepName: "add", Attempt: 1}), snapshot.SeqInBand, worlds.EventsCreateInput{})
		if err == nil {
			t.Fatal("step_started of a missing step was accepted")
		}
		if after, now := slots(t, runID); after.SeqInBand != snapshot.SeqInBand || !slices.Equal(now, before) {
			t.Fatalf("after the failure: %+v %v, want %+v %v", after, now, snapshot, before)
		}
	})
	t.Run("every page", func(t *testing.T) {
		runID := sdkRun(t, world, "fenceWorkflow", []byte(`[]`))
		for i := range 3 {
			value := fmt.Sprint(i)
			conformAppend(t, world, runID, worlds.EventTypeAttrSet, "", protocol.AttrSetData{Changes: []protocol.AttributeChange{{Key: "k", Value: &value}}, Writer: protocol.AttributeWriter{Type: worlds.AttributeWriterWorkflow}})
		}
		first, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 2}})
		if err != nil {
			t.Fatal(err)
		}
		second, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 2, Cursor: first.Cursor}})
		if err != nil || first.Snapshot != second.Snapshot || first.Snapshot.Seq != 4 {
			t.Fatalf("snapshots %+v and %+v err = %v, want equal with 4 events", first.Snapshot, second.Snapshot, err)
		}
	})
	t.Run("converging resume", func(t *testing.T) {
		runID := sdkRun(t, world, "fenceWorkflow", []byte(`[]`))
		if _, err := inBand(runID, worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}, 1, worlds.EventsCreateInput{}); err != nil {
			t.Fatal(err)
		}
		token := "tok-" + string(runID)
		if _, err := inBand(runID, conformEvent(t, worlds.EventTypeHookCreated, "hook_1", protocol.HookCreatedData{Token: token}), 2, worlds.EventsCreateInput{}); err != nil {
			t.Fatal(err)
		}
		sdkRequireResumeDedup(t, world, token)
		payload := []byte(`{"n":1}`)
		data, _ := worlds.EncodeHookReceived(payload, "fenceWorkflow")
		resume := worlds.EventsCreateRequest{EventType: worlds.EventTypeHookReceived, CorrelationID: "hook_1", Data: data}
		dedup := worlds.EventsCreateInput{ResumeID: "resume_1", ResumePayloadDigest: worlds.ResumeDigest(payload)}
		first, err := inBand(runID, resume, 3, dedup)
		if err != nil || first.Allocated != 1 {
			t.Fatalf("resume = %+v err = %v", first, err)
		}
		replay, err := inBand(runID, resume, 4, dedup)
		if err != nil || replay.EventID != first.EventID || replay.Allocated != 0 {
			t.Fatalf("replayed resume = %+v err = %v, want the first resume's event", replay, err)
		}
		if snapshot := conformSnapshot(t, world, runID); snapshot != (worlds.EventLogSnapshot{Seq: 4, SeqInBand: 4}) {
			t.Fatalf("snapshot = %+v, want 4 events, 4 in-band", snapshot)
		}
	})
}

// conformSDKEventData checks events a World takes without Data, a
// step_started and a run_cancelled, and that it keeps a run_cancelled's
// reason.
//
// SDK: packages/world/src/events.test.ts > step_started ownerMessageId > accepts a bare step_started with no eventData (legacy contract)
// SDK: packages/world/src/events.test.ts > run_cancelled cancelReason > retains cancelReason when reading back a stored run_cancelled event (not stripped)
func conformSDKEventData(t *testing.T, world worlds.World) {
	runID := conformCreateRun(t, world, "sdk_bare")
	conformAppend(t, world, runID, worlds.EventTypeRunStarted, "", nil)
	conformAppend(t, world, runID, worlds.EventTypeStepCreated, "step_bare", protocol.StepCreatedData{StepName: "bare", Input: []byte(`"input"`)})
	conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_bare", nil)
	conformAppend(t, world, runID, worlds.EventTypeRunCancelled, "", nil)

	reasoned := conformCreateRun(t, world, "sdk_cancel_reason")
	data, err := worlds.EncodeRunCancelled("operator cancelled")
	if err != nil {
		t.Fatal(err)
	}
	conformAppend(t, world, reasoned, worlds.EventTypeRunCancelled, "", data)
	events := conformAllEvents(t, world, reasoned)
	if last := events[len(events)-1]; last.EventType != worlds.EventTypeRunCancelled || worlds.RunCancelReason(last.Data) != "operator cancelled" {
		t.Fatalf("run_cancelled = %s %s, want its cancel reason", last.EventType, last.Data)
	}
}
