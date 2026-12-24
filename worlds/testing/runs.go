package testingworld

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/oklog/ulid/v2"
)

func conformRunCreate(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformRunID("create")
	source := "wrun_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	executionContext := map[string]any{worlds.ExecutionContextReplayedFromRunID: source}
	created, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "conformance", Input: []byte(`"input"`), Attributes: map[string]string{"team": "a"}, ExecutionContext: executionContext})
	if err != nil {
		t.Fatal(err)
	}
	if created.EventID != worlds.EventIDForSlot(1) || created.EventType != worlds.EventTypeRunCreated || created.Allocated != 1 || len(created.Events) != 0 {
		t.Fatalf("create result = %#v", created)
	}
	_, err = world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "conformance"})
	conformExpect(t, err, worlds.ErrRunAlreadyExists, "duplicate run")
	_, err = world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{WorkflowName: "conformance"})
	conformExpect(t, err, worlds.ErrEventInvalid, "empty run ID")

	run, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: runID})
	if err != nil {
		t.Fatal(err)
	}
	if run.RunID != runID || run.WorkflowName != "conformance" || run.Status != worlds.StatusPending || string(run.Input) != `"input"` || run.Attributes["team"] != "a" || run.CreatedAt.IsZero() || run.StartedAt != nil {
		t.Fatalf("run = %#v", run)
	}
	if run.ExecutionContext[worlds.ExecutionContextReplayedFromRunID] != source {
		t.Fatalf("run executionContext = %#v", run.ExecutionContext)
	}
	stripped, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: runID, ResolveData: worlds.ResolveDataNone})
	if err != nil || stripped.Input != nil {
		t.Fatalf("ResolveDataNone run = %#v err=%v", stripped, err)
	}
	_, err = world.RunsGet(ctx, worlds.RunsGetParams{RunID: "wrun_missing"})
	conformExpect(t, err, worlds.ErrRunNotFound, "missing run")

	events := conformAllEvents(t, world, runID)
	if len(events) != 1 || events[0].EventType != worlds.EventTypeRunCreated || events[0].RunID != runID || events[0].CreatedAt.IsZero() {
		t.Fatalf("events = %#v", events)
	}
	var data worlds.DataRunCreated
	if err := worlds.UnmarshalEventData(events[0].EventType, events[0].Data, &data); err != nil || data.WorkflowName != "conformance" || string(data.Input) != `"input"` || data.ExecutionContext[worlds.ExecutionContextReplayedFromRunID] != source {
		t.Fatalf("run_created data = %s err=%v", events[0].Data, err)
	}

	empty := conformRunID("empty_attrs")
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: empty, WorkflowName: "conformance"}); err != nil {
		t.Fatal(err)
	}
	run, err = world.RunsGet(ctx, worlds.RunsGetParams{RunID: empty})
	if err != nil || run.Attributes == nil {
		t.Fatalf("run without attributes = %#v err=%v", run, err)
	}
}

func conformRunLifecycle(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "lifecycle")
	first := conformAppend(t, world, runID, worlds.EventTypeRunStarted, "", nil)
	one := 1
	replay, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}, EventCount: &one})
	conformStartedAgain(t, replay, err)
	if err == nil && (len(replay.Events) != 1 || replay.Events[0].EventID != first.EventID) {
		t.Fatalf("run_started replay = %#v", replay)
	}
	run, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: runID})
	if err != nil || run.Status != worlds.StatusRunning || run.StartedAt == nil {
		t.Fatalf("running run = %#v err=%v", run, err)
	}
	// A run is updated by its own events only: a wait of the run leaves it
	// as it was.
	time.Sleep(2 * time.Millisecond)
	conformAppend(t, world, runID, worlds.EventTypeWaitCreated, "wait_lifecycle", worlds.DataWaitCreated{ResumeAt: time.Now().Add(time.Hour)})
	if waited, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: runID}); err != nil || !waited.UpdatedAt.Equal(run.UpdatedAt) {
		t.Fatalf("run after a wait = %#v err=%v, want UpdatedAt %v", waited, err, run.UpdatedAt)
	}
	conformAppend(t, world, runID, worlds.EventTypeRunCompleted, "", worlds.DataRunCompleted{Output: json.RawMessage(`"output"`)})
	run, err = world.RunsGet(ctx, worlds.RunsGetParams{RunID: runID})
	if err != nil || run.Status != worlds.StatusCompleted || string(run.Output) != `"output"` || run.CompletedAt == nil {
		t.Fatalf("completed run = %#v err=%v", run, err)
	}
	if !run.UpdatedAt.Equal(*run.CompletedAt) {
		t.Fatalf("UpdatedAt = %v, CompletedAt = %v", run.UpdatedAt, run.CompletedAt)
	}
	stripped, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: runID, ResolveData: worlds.ResolveDataNone})
	if err != nil || stripped.Output != nil || stripped.Input != nil {
		t.Fatalf("ResolveDataNone run = %#v err=%v", stripped, err)
	}
	_, err = world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait", Data: conformWaitData}})
	conformExpectType[*worlds.RunExpiredError](t, err, "append after completion")
	_, err = world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCancelled}})
	conformExpectType[*worlds.RunExpiredError](t, err, "cancel completed run")

	failed := conformCreateRun(t, world, "failed")
	conformAppend(t, world, failed, worlds.EventTypeRunFailed, "", worlds.DataRunFailed{Error: json.RawMessage(`{"message":"boom"}`)})
	run, err = world.RunsGet(ctx, worlds.RunsGetParams{RunID: failed})
	if err != nil || run.Status != worlds.StatusFailed || string(run.Error) != `{"message":"boom"}` || run.CompletedAt == nil {
		t.Fatalf("failed run = %#v err=%v", run, err)
	}

	cancelled := conformCreateRun(t, world, "cancelled")
	cancel := conformAppend(t, world, cancelled, worlds.EventTypeRunCancelled, "", nil)
	// Cancelling a cancelled run records the request and leaves the run as
	// it was.
	again, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: cancelled, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCancelled}})
	if err != nil || again.EventID == cancel.EventID || again.Allocated != 1 {
		t.Fatalf("repeated run_cancelled = %#v err=%v", again, err)
	}
	if events := conformAllEvents(t, world, cancelled); len(events) != 3 {
		t.Fatalf("cancelled run events = %d, want 3", len(events))
	}
	if run, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: cancelled}); err != nil || run.Status != worlds.StatusCancelled || run.CompletedAt == nil || !run.CompletedAt.Equal(cancel.CreatedAt) {
		t.Fatalf("run cancelled twice = %#v err=%v", run, err)
	}
}

func conformRunsWaitForTerminalStatus(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "wait_terminal")
	run, err := world.RunsWaitForTerminalStatus(ctx, worlds.RunsWaitForTerminalStatusParams{RunID: runID, Timeout: 50 * time.Millisecond})
	if err != nil || run.Status != worlds.StatusPending {
		t.Fatalf("timed out wait = %#v err=%v", run, err)
	}
	go func() {
		time.Sleep(100 * time.Millisecond)
		_, _ = world.EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCompleted, Data: jsonData(worlds.EventTypeRunCompleted, `{"output":"ImRvbmUi"}`)}})
	}()
	run, err = world.RunsWaitForTerminalStatus(ctx, worlds.RunsWaitForTerminalStatusParams{RunID: runID, Timeout: 10 * time.Second})
	if err != nil || run.Status != worlds.StatusCompleted || string(run.Output) != `"done"` {
		t.Fatalf("terminal wait = %#v err=%v", run, err)
	}
	_, err = world.RunsWaitForTerminalStatus(ctx, worlds.RunsWaitForTerminalStatusParams{RunID: "wrun_missing", Timeout: time.Second})
	conformExpect(t, err, worlds.ErrRunNotFound, "wait for missing run")
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := world.RunsWaitForTerminalStatus(cancelled, worlds.RunsWaitForTerminalStatusParams{RunID: conformCreateRun(t, world, "wait_cancel"), Timeout: time.Second}); err == nil {
		t.Fatal("wait with a cancelled context succeeded")
	}
}

func conformRunsList(t *testing.T, world worlds.World) {
	ctx := context.Background()
	name := fmt.Sprintf("list_%d", time.Now().UnixNano())
	ids := make([]worlds.RunID, 3)
	for i := range ids {
		ids[i] = conformRunID("list")
		if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: ids[i], WorkflowName: name, Input: []byte(`"in"`)}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Millisecond)
	}
	conformAppend(t, world, ids[1], worlds.EventTypeRunStarted, "", nil)

	// Runs list newest first unless asked otherwise.
	all, err := world.RunsList(ctx, worlds.RunsListParams{WorkflowName: name})
	if err != nil || len(all.Data) != 3 || all.Data[0].RunID != ids[2] || all.Data[2].RunID != ids[0] {
		t.Fatalf("runs in the default order = %#v err=%v", all, err)
	}
	asc, err := world.RunsList(ctx, worlds.RunsListParams{WorkflowName: name, Pagination: worlds.PaginationOptions{SortOrder: worlds.SortOrderAscending}})
	if err != nil || len(asc.Data) != 3 || asc.Data[0].RunID != ids[0] {
		t.Fatalf("ascending runs = %#v err=%v", asc, err)
	}
	running, err := world.RunsList(ctx, worlds.RunsListParams{WorkflowName: name, Status: []worlds.Status{worlds.StatusRunning}})
	if err != nil || len(running.Data) != 1 || running.Data[0].RunID != ids[1] {
		t.Fatalf("running runs = %#v err=%v", running, err)
	}
	// An empty status filter matches no runs.
	if none, err := world.RunsList(ctx, worlds.RunsListParams{WorkflowName: name, Status: []worlds.Status{}}); err != nil || len(none.Data) != 0 || none.HasMore {
		t.Fatalf("runs of no status = %#v err=%v", none, err)
	}
	var seen []worlds.RunID
	cursor := ""
	for {
		page, err := world.RunsList(ctx, worlds.RunsListParams{WorkflowName: name, Pagination: worlds.PaginationOptions{Limit: 2, Cursor: cursor, SortOrder: worlds.SortOrderAscending}, ResolveData: worlds.ResolveDataNone})
		if err != nil {
			t.Fatal(err)
		}
		for _, run := range page.Data {
			if run.Input != nil {
				t.Fatalf("ResolveDataNone run input = %q", run.Input)
			}
			seen = append(seen, run.RunID)
		}
		if !page.HasMore {
			break
		}
		if page.Cursor == "" {
			t.Fatal("HasMore page without cursor")
		}
		cursor = page.Cursor
	}
	if len(seen) != 3 || seen[0] != ids[0] || seen[1] != ids[1] || seen[2] != ids[2] {
		t.Fatalf("paged runs = %v", seen)
	}
}

func conformAttributes(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "attrs")
	zone, tier := "eu", "gold"
	if err := world.RunsSetAttributes(ctx, worlds.RunsSetAttributesParams{RunID: runID, Changes: []worlds.AttributeChange{{Key: "zone", Value: &zone}, {Key: "tier", Value: &tier}}}); err != nil {
		t.Fatal(err)
	}
	if err := world.RunsSetAttributes(ctx, worlds.RunsSetAttributesParams{RunID: runID, Changes: []worlds.AttributeChange{{Key: "tier"}}}); err != nil {
		t.Fatal(err)
	}
	run, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: runID})
	if err != nil {
		t.Fatal(err)
	}
	if world.Features().SetAttributes {
		if run.Attributes["zone"] != "eu" || len(run.Attributes) != 1 {
			t.Fatalf("attributes = %#v", run.Attributes)
		}
	}
	conformAppend(t, world, runID, worlds.EventTypeRunCancelled, "", nil)
	if world.Features().SetAttributes {
		err = world.RunsSetAttributes(ctx, worlds.RunsSetAttributesParams{RunID: runID, Changes: []worlds.AttributeChange{{Key: "zone", Value: &tier}}})
		conformExpectType[*worlds.RunExpiredError](t, err, "attributes on terminal run")
	}
}

func conformRunBatches(t *testing.T, world worlds.World) {
	ctx := context.Background()
	running := conformCreateRun(t, world, "batch_running")
	conformAppend(t, world, running, worlds.EventTypeRunStarted, "", nil)
	completed := conformCreateRun(t, world, "batch_completed")
	conformAppend(t, world, completed, worlds.EventTypeRunStarted, "", nil)
	conformAppend(t, world, completed, worlds.EventTypeRunCompleted, "", worlds.DataRunCompleted{Output: []byte(`"output"`)})
	cancelled := conformCreateRun(t, world, "batch_cancelled")
	conformAppend(t, world, cancelled, worlds.EventTypeRunCancelled, "", nil)
	missing := conformRunID("batch_missing")

	// GetRuns reads runs in the order asked, nil for a missing one, through
	// RunsGetMany when the World implements it.
	runs, err := worlds.GetRuns(ctx, world, worlds.RunsGetManyParams{RunIDs: []worlds.RunID{completed, missing, running, completed}, ResolveData: worlds.ResolveDataNone})
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 4 || runs[0] == nil || runs[0].RunID != completed || runs[0].Status != worlds.StatusCompleted || runs[0].Output != nil ||
		runs[1] != nil || runs[2] == nil || runs[2].RunID != running || runs[3] == nil || runs[3].RunID != completed || runs[3] == runs[0] {
		t.Fatalf("GetRuns = %+v", runs)
	}

	// CancelRuns reports each run's outcome in the order asked, through
	// RunsCancelMany when the World implements it.
	result, err := worlds.CancelRuns(ctx, worlds.NewClient(world), worlds.RunsCancelManyRequest{RunIDs: []worlds.RunID{missing, completed, running, cancelled}, CancelReason: "batch"})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Results) != 4 || result.Summary.Requested != 4 {
		t.Fatalf("CancelRuns = %+v", result)
	}
	want := []worlds.RunsCancelResult{
		{RunID: missing, Outcome: worlds.CancelNotFound},
		{RunID: completed, Outcome: worlds.CancelNotCancellable, Status: worlds.StatusCompleted},
		{RunID: running, Outcome: worlds.CancelCancelled},
	}
	for index := range want {
		if result.Results[index] != want[index] {
			t.Fatalf("result %d = %+v, want %+v", index, result.Results[index], want[index])
		}
	}
	// A World that cancels one run at a time cannot tell an already
	// cancelled run from one it cancelled.
	if last := result.Results[3]; last.RunID != cancelled || (last.Outcome != worlds.CancelAlreadyCancelled && last.Outcome != worlds.CancelCancelled) {
		t.Fatalf("already cancelled run = %+v", last)
	}
	if run, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: running}); err != nil || run.Status != worlds.StatusCancelled {
		t.Fatalf("cancelled run = %+v, err=%v", run, err)
	}
	if run, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: completed}); err != nil || run.Status != worlds.StatusCompleted {
		t.Fatalf("completed run = %+v, err=%v", run, err)
	}

	_, err = worlds.CancelRuns(ctx, worlds.NewClient(world), worlds.RunsCancelManyRequest{})
	conformExpect(t, err, worlds.ErrCancelInvalid, "CancelRuns without run IDs")
	_, err = worlds.CancelRuns(ctx, worlds.NewClient(world), worlds.RunsCancelManyRequest{RunIDs: []worlds.RunID{running, running}})
	conformExpect(t, err, worlds.ErrCancelInvalid, "CancelRuns with a repeated run ID")
}

func conformSnapshots(t *testing.T, world worlds.World) {
	snapshots, ok := world.(worlds.Snapshots)
	if !ok {
		t.Skip("the World does not store snapshots")
	}
	ctx := context.Background()
	runID := conformCreateRun(t, world, "snapshot")
	if snapshot, err := snapshots.SnapshotsLoad(ctx, worlds.SnapshotsLoadParams{RunID: runID}); err != nil || snapshot != nil {
		t.Fatalf("SnapshotsLoad before a save = %+v, err=%v", snapshot, err)
	}
	for _, want := range []worlds.Snapshot{
		{Data: []byte{0, 1, 2}, Metadata: []byte(`{"eventsCursor":null,"createdAt":"2026-01-01T00:00:00.000Z"}`)},
		// A save replaces the run's snapshot, and metadata the World does
		// not know comes back unchanged.
		{Data: []byte{3}, Metadata: []byte(`{"eventsCursor":"c1","createdAt":"2026-01-01T00:00:01.000Z","eventCount":4,"future":{"a":1}}`)},
	} {
		if err := snapshots.SnapshotsSave(ctx, worlds.SnapshotsSaveParams{RunID: runID, Snapshot: want}); err != nil {
			t.Fatal(err)
		}
		got, err := snapshots.SnapshotsLoad(ctx, worlds.SnapshotsLoadParams{RunID: runID})
		if err != nil || got == nil || string(got.Data) != string(want.Data) || string(got.Metadata) != string(want.Metadata) {
			t.Fatalf("SnapshotsLoad = %+v, err=%v, want %+v", got, err, want)
		}
	}
	for range 2 {
		// Deleting is idempotent.
		if err := snapshots.SnapshotsDelete(ctx, worlds.SnapshotsDeleteParams{RunID: runID}); err != nil {
			t.Fatal(err)
		}
	}
	if snapshot, err := snapshots.SnapshotsLoad(ctx, worlds.SnapshotsLoadParams{RunID: runID}); err != nil || snapshot != nil {
		t.Fatalf("SnapshotsLoad after a delete = %+v, err=%v", snapshot, err)
	}

	// Deleting a finished run's data deletes its snapshot.
	if !world.Features().DeleteData {
		return
	}
	if err := snapshots.SnapshotsSave(ctx, worlds.SnapshotsSaveParams{RunID: runID, Snapshot: worlds.Snapshot{Data: []byte{1}, Metadata: []byte(`{"eventsCursor":null,"createdAt":"2026-01-01T00:00:00.000Z"}`)}}); err != nil {
		t.Fatal(err)
	}
	conformAppend(t, world, runID, worlds.EventTypeRunStarted, "", nil)
	conformAppend(t, world, runID, worlds.EventTypeRunCompleted, "", worlds.DataRunCompleted{Output: []byte(`"output"`)})
	if _, err := world.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyRequest{RunIDs: []worlds.RunID{runID}}); err != nil {
		t.Fatal(err)
	}
	if snapshot, err := snapshots.SnapshotsLoad(ctx, worlds.SnapshotsLoadParams{RunID: runID}); err != nil || snapshot != nil {
		t.Fatalf("SnapshotsLoad after deleting the run's data = %+v, err=%v", snapshot, err)
	}
}

func conformDeleteData(t *testing.T, world worlds.World) {
	ctx := context.Background()

	// Every World deletes the data of a run created with $retention "0" as
	// it finishes.
	purged := conformRunID("retain_none")
	attributes := map[string]string{worlds.RetentionAttribute: worlds.RetainNone.String(), "tier": "gold"}
	create := worlds.EventRunCreatedRequest{RunID: purged, WorkflowName: "conformance", Input: []byte(`"input"`), Attributes: attributes, AllowReservedAttributes: true}
	if world.Capabilities().AtomicStartHook.On() {
		// A start hook's metadata is user data too.
		create.StartHook = &worlds.StartHook{Token: fmt.Sprintf("conformance-delete-start-%s", purged), Metadata: []byte(`"start-metadata"`)}
	}
	if _, err := world.EventsCreateRun(ctx, create); err != nil {
		t.Fatal(err)
	}
	token := fmt.Sprintf("conformance-delete-%s", purged)
	conformAppend(t, world, purged, worlds.EventTypeRunStarted, "", nil)
	conformAppend(t, world, purged, worlds.EventTypeStepCreated, "step_a", worlds.DataStepCreated{StepName: "work", Input: []byte(`"step-input"`)})
	conformAppend(t, world, purged, worlds.EventTypeStepStarted, "step_a", nil)
	conformAppend(t, world, purged, worlds.EventTypeStepCompleted, "step_a", worlds.DataStepResult{Result: []byte(`"step-output"`)})
	conformAppend(t, world, purged, worlds.EventTypeStepCreated, "step_b", worlds.DataStepCreated{StepName: "late", Input: []byte(`"late-input"`)})
	conformAppend(t, world, purged, worlds.EventTypeStepStarted, "step_b", nil)
	conformAppend(t, world, purged, worlds.EventTypeHookCreated, "hook_a", worlds.DataHookCreated{Token: token, Metadata: []byte(`"metadata"`)})
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: purged, Name: "out", Chunk: []byte("chunk")}); err != nil {
		t.Fatal(err)
	}
	conformAppend(t, world, purged, worlds.EventTypeRunCompleted, "", worlds.DataRunCompleted{Output: []byte(`"output"`)})
	// A step still running when the run finished settles after it, and what
	// it brought is deleted too.
	conformAppend(t, world, purged, worlds.EventTypeStepCompleted, "step_b", worlds.DataStepResult{Result: []byte(`"late-output"`)})
	conformExpectDataDeleted(t, world, purged)
	if hook, err := world.HooksGet(ctx, worlds.HooksGetParams{HookID: "hook_a"}); err == nil && (hook.Metadata != nil || hook.Token != token) {
		t.Fatalf("deleted run's hook = %+v", hook)
	}
	if create.StartHook != nil {
		if hook, err := world.HooksGet(ctx, worlds.HooksGetParams{HookID: worlds.StartHookID(purged)}); err == nil && hook.Metadata != nil {
			t.Fatalf("deleted run's start hook metadata = %s", hook.Metadata)
		}
		if start := worlds.RunStartHook(conformAllEvents(t, world, purged)[0].Data); start == nil || start.Metadata != nil || start.Token != create.StartHook.Token {
			t.Fatalf("deleted run's run_created start hook = %+v", start)
		}
	}
	err := world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: purged, Name: "out", Chunk: []byte("more")})
	conformExpectDropped(t, err, "write to a deleted run's stream")
	err = world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: purged, Name: "new", Chunk: []byte("more")})
	conformExpectDropped(t, err, "new stream of a deleted run")
	// A deleted run's streams hold nothing and are closed, a new one too.
	for _, name := range []string{"out", "new"} {
		if chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: purged, Name: name}); err != nil || len(chunks.Data) != 0 || !chunks.Done {
			t.Fatalf("deleted run's stream %s = %#v err=%v", name, chunks, err)
		}
	}

	// RunsDeleteDataMany is optional.
	if !world.Features().DeleteData {
		_, err := world.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyRequest{RunIDs: []worlds.RunID{purged}})
		conformExpect(t, err, errors.ErrUnsupported, "RunsDeleteDataMany without DeleteData")
		return
	}

	// A retention other than RetainNone keeps the data, until
	// RunsDeleteDataMany deletes it.
	kept := conformRunID("retain_kept")
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: kept, WorkflowName: "conformance", Input: []byte(`"input"`), Attributes: map[string]string{worlds.RetentionAttribute: "86400"}, AllowReservedAttributes: true}); err != nil {
		t.Fatal(err)
	}
	conformAppend(t, world, kept, worlds.EventTypeRunStarted, "", nil)
	conformAppend(t, world, kept, worlds.EventTypeStepCreated, "step_a", worlds.DataStepCreated{StepName: "work", Input: []byte(`"step-input"`)})
	conformAppend(t, world, kept, worlds.EventTypeRunCompleted, "", worlds.DataRunCompleted{Output: []byte(`"output"`)})
	run, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: kept})
	if err != nil || run.ExpiredAt != nil || string(run.Output) != `"output"` {
		t.Fatalf("kept run = %+v, err=%v", run, err)
	}
	running := conformCreateRun(t, world, "retain_running")
	conformAppend(t, world, running, worlds.EventTypeRunStarted, "", nil)
	missing := conformRunID("retain_missing")

	result, err := world.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyRequest{RunIDs: []worlds.RunID{kept, purged, running, missing}})
	if err != nil {
		t.Fatal(err)
	}
	want := []worlds.RunsDeleteDataResult{
		{RunID: kept, Outcome: worlds.DeleteDataDeleted},
		{RunID: purged, Outcome: worlds.DeleteDataAlreadyDeleted},
		{RunID: running, Outcome: worlds.DeleteDataSkipped, Reason: worlds.DeleteDataRunNotTerminal, Status: worlds.StatusRunning},
		{RunID: missing, Outcome: worlds.DeleteDataNotFound},
	}
	wantSummary := worlds.DeleteDataSummary{Requested: 4, Deleted: 1, AlreadyDeleted: 1, Skipped: 1, NotFound: 1}
	if len(result.Results) != len(want) || result.Summary != wantSummary {
		t.Fatalf("RunsDeleteDataMany = %+v", result)
	}
	for index := range want {
		if result.Results[index] != want[index] {
			t.Fatalf("result %d = %+v, want %+v", index, result.Results[index], want[index])
		}
	}
	conformExpectDataDeleted(t, world, kept)
	if run, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: running}); err != nil || run.ExpiredAt != nil {
		t.Fatalf("running run = %+v, err=%v", run, err)
	}

	_, err = world.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyRequest{})
	conformExpect(t, err, worlds.ErrDeleteDataInvalid, "RunsDeleteDataMany without run IDs")
	_, err = world.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyRequest{RunIDs: []worlds.RunID{kept, kept}})
	conformExpect(t, err, worlds.ErrDeleteDataInvalid, "RunsDeleteDataMany with a repeated run ID")
}

// conformExpectDataDeleted checks that a run's data is gone and its records
// stay: the run with its attributes, its steps with their names, its events
// with their metadata, and its streams, empty and closed.
func conformExpectDataDeleted(t *testing.T, world worlds.World, runID worlds.RunID) {
	t.Helper()
	ctx := context.Background()
	run, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: runID})
	if err != nil || run.ExpiredAt == nil || run.Input != nil || run.Output != nil || run.Error != nil || !run.Status.Terminal() {
		t.Fatalf("deleted run = %+v, err=%v", run, err)
	}
	if !worlds.RunDataExpired(run, time.Now()) {
		t.Fatalf("deleted run expires at %v, after now", run.ExpiredAt)
	}
	if run.Attributes[worlds.RetentionAttribute] == worlds.RetainNone.String() && run.Attributes["tier"] != "gold" {
		t.Fatalf("deleted run attributes = %#v", run.Attributes)
	}
	steps, err := world.StepsList(ctx, worlds.StepsListParams{RunID: runID})
	if err != nil || len(steps.Data) == 0 {
		t.Fatalf("deleted run steps = %+v, err=%v", steps, err)
	}
	for _, step := range steps.Data {
		if step.StepName == "" || step.Input != nil || step.Output != nil || step.Error != nil {
			t.Fatalf("deleted run step = %+v", step)
		}
	}
	for _, event := range conformAllEvents(t, world, runID) {
		if payload := worlds.EventPayload(event); payload != nil {
			t.Fatalf("deleted run %s event payload = %s", event.EventType, payload)
		}
		if event.EventType == worlds.EventTypeStepCreated {
			var created worlds.DataStepCreated
			if worlds.UnmarshalEventData(event.EventType, event.Data, &created) != nil || created.StepName == "" {
				t.Fatalf("deleted run step_created data = %s", event.Data)
			}
		}
	}
	names, err := world.StreamsList(ctx, worlds.StreamsListParams{RunID: runID})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: name})
		if err != nil || len(chunks.Data) != 0 || !chunks.Done {
			t.Fatalf("deleted run stream %q = %+v, err=%v", name, chunks, err)
		}
	}
}

// conformResilientStart checks that a first delivery's run_started carrying the
// run's creation creates a run whose run_created never landed, and is stored
// without it. The run is created at the World's clock, not at the time its
// writer decided the run_started, and starts at its creation.
func conformResilientStart(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformRunID("resilient")
	data, err := worlds.RunCreatedData(worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "conformance", DeploymentID: "conformance", Input: []byte(`"input"`), Attributes: map[string]string{"seed": "x"}})
	if err != nil {
		t.Fatal(err)
	}
	one := 1
	decided := time.Now().Add(-time.Hour).UTC().Truncate(time.Millisecond)
	started, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted, Data: data, OccurredAt: decided}, InBand: true, ExpectedSeqInBand: one})
	if err != nil || started.EventID != worlds.EventIDForSlot(2) || started.Allocated != 1 || conformSnapshot(t, world, runID).SeqInBand != 2 {
		t.Fatalf("run_started = %+v err = %v, want the second event of a created run", started, err)
	}
	run, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: runID})
	if err != nil || run.Status != worlds.StatusRunning || run.WorkflowName != "conformance" || string(run.Input) != `"input"` || run.Attributes["seed"] != "x" {
		t.Fatalf("run = %+v err = %v", run, err)
	}
	if !run.CreatedAt.After(decided) || run.StartedAt == nil || !run.StartedAt.Equal(run.CreatedAt) {
		t.Fatalf("run created at %v and started at %v, want both at the World's clock, after the run_started's %v", run.CreatedAt, run.StartedAt, decided)
	}
	events := conformAllEvents(t, world, runID)
	if len(events) != 2 || events[0].EventType != worlds.EventTypeRunCreated || events[1].EventType != worlds.EventTypeRunStarted || len(events[1].Data) != 0 {
		t.Fatalf("events = %+v, want run_created and a run_started without data", events)
	}
	if !events[0].CreatedAt.Equal(run.CreatedAt) {
		t.Fatalf("run_created at %v, want the run's creation %v", events[0].CreatedAt, run.CreatedAt)
	}
	// On a run that exists, the creation is ignored, and a repeat appends
	// nothing.
	again, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted, Data: data}})
	conformStartedAgain(t, again, err)
}

// conformRunInputInLog checks that the first event of a run's log is its
// run_created and holds the run's input, which the runtime replays the run
// with, whether the run was created by run_created or by a first delivery's
// run_started.
func conformRunInputInLog(t *testing.T, world worlds.World) {
	ctx := context.Background()
	input := []byte(`"input from the log"`)
	created := conformRunID("input_created")
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: created, WorkflowName: "conformance", Input: input}); err != nil {
		t.Fatal(err)
	}
	started := conformRunID("input_started")
	data, err := worlds.RunCreatedData(worlds.EventRunCreatedRequest{RunID: started, WorkflowName: "conformance", DeploymentID: "conformance", Input: input})
	if err != nil {
		t.Fatal(err)
	}
	one := 1
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: started, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted, Data: data}, InBand: true, ExpectedSeqInBand: one}); err != nil {
		t.Fatal(err)
	}
	for _, runID := range []worlds.RunID{created, started} {
		page, err := world.EventsList(ctx, worlds.EventsListParams{RunID: runID})
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Data) == 0 || page.Data[0].EventType != worlds.EventTypeRunCreated || string(worlds.EventPayload(page.Data[0])) != string(input) {
			t.Fatalf("first event of %s = %+v, want a run_created holding the run's input", runID, page.Data)
		}
	}
}

// conformStartedAgain checks the answer to a run_started of a run that
// started before. It is not started again: the World appends nothing, and
// the answer holds no event.
func conformStartedAgain(t *testing.T, result worlds.EventResult, err error) {
	t.Helper()
	if err != nil || result.EventID != "" || result.Allocated != 0 {
		t.Fatalf("repeated run_started = %#v err = %v, want no event", result, err)
	}
}

// conformValidation checks what a World validates: a new run's ID and
// attributes, an attr_set's changes, and the step a step event names.
func conformValidation(t *testing.T, world worlds.World) {
	ctx := context.Background()
	minted := func(at time.Time) worlds.RunID {
		return worlds.RunID("wrun_" + ulid.MustNew(ulid.Timestamp(at), rand.Reader).String())
	}
	for label, runID := range map[string]worlds.RunID{
		"a run ID that is not a ULID": "wrun_not_a_ulid",
		"a run ID minted a day ago":   minted(time.Now().Add(-worlds.RunIDMaxAge - time.Minute)),
		"a run ID minted ahead":       minted(time.Now().Add(worlds.RunIDMaxLead + time.Minute)),
	} {
		_, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "conformance"})
		conformExpect(t, err, worlds.ErrEventInvalid, label)
	}
	_, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: conformRunID("reserved"), WorkflowName: "conformance", Attributes: map[string]string{"$owner": "x"}})
	conformExpect(t, err, worlds.ErrAttributeInvalid, "a reserved attribute without AllowReservedAttributes")
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: conformRunID("reserved"), WorkflowName: "conformance", Attributes: map[string]string{"$owner": "x"}, AllowReservedAttributes: true}); err != nil {
		t.Fatalf("a reserved attribute with AllowReservedAttributes: %v", err)
	}

	runID := conformCreateRun(t, world, "validation")
	conformAppend(t, world, runID, worlds.EventTypeRunStarted, "", nil)
	long := string(make([]byte, worlds.MaxAttributeValueBytes+1))
	gold := "gold"
	for label, changes := range map[string][]worlds.AttributeChange{
		"an attribute value over the limit": {{Key: "tier", Value: &long}},
		"a key changed twice":               {{Key: "tier", Value: &gold}, {Key: "tier", Value: nil}},
		"a reserved key":                    {{Key: "$tier", Value: &gold}},
	} {
		_, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: conformEvent(t, worlds.EventTypeAttrSet, "", worlds.DataAttrSet{Changes: changes, Writer: worlds.AttributeWriter{Type: worlds.AttributeWriterWorkflow}})})
		conformExpect(t, err, worlds.ErrAttributeInvalid, label)
	}

	_, err = world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: conformEvent(t, worlds.EventTypeStepStarted, "step_missing", worlds.DataStepStarted{StepName: "missing", Attempt: 1})})
	conformExpect(t, err, worlds.ErrStepNotFound, "step_started of a missing step")
	conformAppend(t, world, runID, worlds.EventTypeStepCreated, "step_done", worlds.DataStepCreated{StepName: "done"})
	conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_done", worlds.DataStepStarted{StepName: "done", Attempt: 1})
	conformAppend(t, world, runID, worlds.EventTypeStepCompleted, "step_done", worlds.DataStepResult{StepName: "done"})
	for _, event := range []worlds.EventsCreateRequest{
		conformEvent(t, worlds.EventTypeStepStarted, "step_done", worlds.DataStepStarted{StepName: "done", Attempt: 2}),
		conformEvent(t, worlds.EventTypeStepFailed, "step_done", worlds.DataStepResult{StepName: "done", Attempt: 1, Error: []byte(`{"message":"x"}`)}),
	} {
		_, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: event})
		conformExpect(t, err, worlds.ErrEntityConflict, string(event.EventType)+" of a finished step")
	}
}
