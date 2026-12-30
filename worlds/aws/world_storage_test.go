package awsworld

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

func TestCursor(t *testing.T) {
	cursor := encodeCursor(map[string]string{"pk": "RUN#a", "sk": "META"})
	key, err := cursorKey(cursor)
	if err != nil || read(key, "pk") != "RUN#a" || read(key, "sk") != "META" {
		t.Fatalf("key = %v err=%v", key, err)
	}
	if key, err := cursorKey(""); err != nil || key != nil {
		t.Fatalf("empty cursor = %v err=%v", key, err)
	}
	if _, err := cursorKey("not a cursor!"); err == nil {
		t.Fatal("invalid cursor accepted")
	}
}

func TestSortedPage(t *testing.T) {
	values := []string{"a", "b", "c", "d", "e"}
	identity := func(value string) string { return value }
	var seen []string
	pagination := worlds.PaginationOptions{Limit: 2}
	for {
		page, err := sortedPage(append([]string(nil), values...), identity, pagination)
		if err != nil {
			t.Fatal(err)
		}
		seen = append(seen, page.Data...)
		if !page.HasMore {
			// The last page's cursor resumes after it.
			if after, err := sortedPage(append([]string(nil), values...), identity, worlds.PaginationOptions{Limit: 2, Cursor: page.Cursor}); err != nil || len(after.Data) != 0 {
				t.Fatalf("page after the last = %+v err = %v", after, err)
			}
			break
		}
		pagination.Cursor = page.Cursor
	}
	if len(seen) != 5 || seen[4] != "e" {
		t.Fatalf("ascending = %v", seen)
	}
	desc, err := sortedPage(append([]string(nil), values...), identity, worlds.PaginationOptions{Limit: 2, SortOrder: worlds.SortOrderDescending})
	if err != nil || desc.Data[0] != "e" || !desc.HasMore {
		t.Fatalf("descending = %#v err=%v", desc, err)
	}
	next, err := sortedPage(append([]string(nil), values...), identity, worlds.PaginationOptions{Cursor: desc.Cursor, SortOrder: worlds.SortOrderDescending})
	if err != nil || len(next.Data) != 3 || next.Data[0] != "c" || next.HasMore {
		t.Fatalf("descending rest = %#v err=%v", next, err)
	}
}

func TestBackoff(t *testing.T) {
	for attempt := range 40 {
		delay := backoff(attempt, 5*time.Millisecond, 250*time.Millisecond)
		if delay < 2*time.Millisecond || delay > 250*time.Millisecond {
			t.Fatalf("attempt %d delay = %v", attempt, delay)
		}
	}
}

func TestEventsReportTheRunsEventCeiling(t *testing.T) {
	for _, test := range []struct {
		env  string
		want int
	}{{"", worlds.DefaultMaxEventsPerRun}, {"100", 100}} {
		t.Setenv("WORKFLOW_MAX_EVENTS", test.env)
		ctx := context.Background()
		client := dynamoClient(t)
		world := dynamoWorld(t, client, newTable(t, client))
		runID := worlds.NewRunID()
		created, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "wf"})
		if err != nil || created.MaxEvents == nil || *created.MaxEvents != test.want {
			t.Fatalf("WORKFLOW_MAX_EVENTS %q: run_created = %+v err = %v, want MaxEvents %d", test.env, created, err, test.want)
		}
		started, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}})
		if err != nil || started.MaxEvents == nil || *started.MaxEvents != test.want {
			t.Fatalf("WORKFLOW_MAX_EVENTS %q: run_started MaxEvents = %v err = %v, want %d", test.env, started.MaxEvents, err, test.want)
		}
		page, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID})
		if err != nil || page.MaxEvents == nil || *page.MaxEvents != test.want {
			t.Fatalf("WORKFLOW_MAX_EVENTS %q: page MaxEvents = %v err = %v, want %d", test.env, page.MaxEvents, err, test.want)
		}
		missing, err := world.EventsList(ctx, worlds.EventsListInput{RunID: worlds.NewRunID()})
		if err != nil || missing.MaxEvents != nil {
			t.Fatalf("missing run's page MaxEvents = %v err = %v, want none", missing.MaxEvents, err)
		}
	}
}

func TestPayloadsAreReadFromEvents(t *testing.T) {
	ctx := context.Background()
	dynamo := newFakeDynamo()
	world := testWorld(t, dynamo, &fakeSQS{}, nil)
	now := time.Now().UTC()
	store := func(item map[string]ddb.AttributeValue) { dynamo.items[itemID(item)] = item }
	event := func(slot uint64, eventType worlds.EventType, correlationID string, data any) {
		encoded, _ := protocol.Marshal(data)
		store(eventItem(worlds.Event{RunID: "wrun_1", EventID: worlds.EventIDForSlot(slot), EventType: eventType, CorrelationID: correlationID, Data: encoded, CreatedAt: now}, slot))
	}
	event(1, worlds.EventTypeRunCreated, "", protocol.RunCreatedData{WorkflowName: "flow", Input: []byte(`"in"`)})
	event(2, worlds.EventTypeStepCreated, "step_a", protocol.StepCreatedData{StepName: "a", Input: []byte(`"step in"`)})
	event(3, worlds.EventTypeStepRetrying, "step_a", protocol.StepResultData{Error: []byte(`"retry"`)})
	event(4, worlds.EventTypeHookCreated, "hook_a", protocol.HookCreatedData{Token: "tok", Metadata: []byte(`"meta"`)})
	event(5, worlds.EventTypeRunFailed, "", protocol.RunFailedData{Error: []byte(`"boom"`)})
	store(runItem(runView{Run: worlds.Run{RunID: "wrun_1", WorkflowName: "flow", Status: worlds.StatusFailed, CreatedAt: now, UpdatedAt: now}, eventCount: 5, resultEventID: worlds.EventIDForSlot(5)}))
	store(stepItem(stepView{Step: worlds.Step{RunID: "wrun_1", StepID: "step_a", Status: worlds.StatusPending, CreatedAt: now, UpdatedAt: now}, createdEventID: worlds.EventIDForSlot(2), errorEventID: worlds.EventIDForSlot(3)}))
	// The run finished, so its hook is readable while its token retention
	// lasts.
	retained := now.Add(time.Hour)
	hook, err := hookItem(worlds.Hook{RunID: "wrun_1", HookID: "hook_a", Token: "tok", TokenRetentionUntil: &retained, CreatedAt: now})
	if err != nil {
		t.Fatal(err)
	}
	setString(hook, "createdEventId", string(worlds.EventIDForSlot(4)))
	store(hook)

	run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: "wrun_1"})
	if err != nil || string(run.Input) != `"in"` || run.Output != nil || string(run.Error) != `"boom"` {
		t.Fatalf("run = %q %q %q err=%v", run.Input, run.Output, run.Error, err)
	}
	if run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: "wrun_1", ResolveData: worlds.ResolveDataNone}); err != nil || run.Input != nil || string(run.Error) != `"boom"` {
		t.Fatalf("unresolved run = %q %q err=%v", run.Input, run.Error, err)
	}
	step, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: "wrun_1", StepID: "step_a"})
	if err != nil || string(step.Input) != `"step in"` || step.Output != nil || string(step.Error) != `"retry"` {
		t.Fatalf("step = %q %q %q err=%v", step.Input, step.Output, step.Error, err)
	}
	if step, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: "wrun_1", StepID: "step_a", ResolveData: worlds.ResolveDataNone}); err != nil || step.Input != nil || string(step.Error) != `"retry"` {
		t.Fatalf("unresolved step = %q %q err=%v", step.Input, step.Error, err)
	}
	got, err := world.HooksGet(ctx, worlds.HooksGetInput{HookID: "hook_a"})
	if err != nil || string(got.Metadata) != `"meta"` {
		t.Fatalf("hook metadata = %q err=%v", got.Metadata, err)
	}
	// Without data, the hook's run is read for its availability and no
	// event is.
	calls := dynamo.batchCalls
	if got, err := world.HooksGet(ctx, worlds.HooksGetInput{HookID: "hook_a", ResolveData: worlds.ResolveDataNone}); err != nil || got.Metadata != nil || dynamo.batchCalls != calls+1 {
		t.Fatalf("unresolved hook metadata = %q err=%v, batch reads %d", got.Metadata, err, dynamo.batchCalls-calls)
	}
}

func TestCompletedPayloadsSkippedWithoutData(t *testing.T) {
	ctx := context.Background()
	dynamo := newFakeDynamo()
	world := testWorld(t, dynamo, &fakeSQS{}, nil)
	now := time.Now().UTC()
	output, _ := protocol.Marshal(protocol.RunCompletedData{Output: []byte(`"out"`)})
	event := eventItem(worlds.Event{RunID: "wrun_1", EventID: worlds.EventIDForSlot(2), EventType: worlds.EventTypeRunCompleted, Data: output, CreatedAt: now}, 2)
	dynamo.items[itemID(event)] = event
	item := runItem(runView{Run: worlds.Run{RunID: "wrun_1", Status: worlds.StatusCompleted, CreatedAt: now, UpdatedAt: now}, eventCount: 2, resultEventID: worlds.EventIDForSlot(2)})
	dynamo.items[itemID(item)] = item

	run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: "wrun_1", ResolveData: worlds.ResolveDataNone})
	if err != nil || run.Output != nil || run.Error != nil || dynamo.batchCalls != 0 {
		t.Fatalf("run = %q %q err=%v batch calls=%d", run.Output, run.Error, err, dynamo.batchCalls)
	}
	if run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: "wrun_1"}); err != nil || string(run.Output) != `"out"` || run.Error != nil {
		t.Fatalf("resolved run = %q %q err=%v", run.Output, run.Error, err)
	}
}

func TestRunsGetManyReadsInBatches(t *testing.T) {
	ctx := context.Background()
	dynamo := newFakeDynamo()
	world := testWorld(t, dynamo, &fakeSQS{}, nil)
	now := time.Now().UTC()
	var ids []worlds.RunID
	for index := range 150 {
		id := worlds.RunID(fmt.Sprintf("wrun_%d", index))
		ids = append(ids, id)
		input, _ := protocol.Marshal(protocol.RunCreatedData{WorkflowName: "flow", Input: fmt.Appendf(nil, "%d", index)})
		event := eventItem(worlds.Event{RunID: id, EventID: worlds.EventIDForSlot(1), EventType: worlds.EventTypeRunCreated, Data: input, CreatedAt: now}, 1)
		run := runItem(runView{Run: worlds.Run{RunID: id, WorkflowName: "flow", Status: worlds.StatusPending, CreatedAt: now, UpdatedAt: now}, eventCount: 1})
		dynamo.items[itemID(event)], dynamo.items[itemID(run)] = event, run
	}
	ids = append(ids, "wrun_missing", ids[0])
	runs, err := world.RunsGetMany(ctx, worlds.RunsGetManyInput{RunIDs: ids})
	if err != nil || len(runs) != len(ids) {
		t.Fatalf("runs = %d err=%v, want %d", len(runs), err, len(ids))
	}
	for index, id := range ids {
		if id == "wrun_missing" {
			if runs[index] != nil {
				t.Fatalf("missing run = %+v", runs[index])
			}
			continue
		}
		if want := strings.TrimPrefix(string(id), "wrun_"); runs[index] == nil || runs[index].RunID != id || string(runs[index].Input) != want {
			t.Fatalf("run %d = %+v, want %s with input %s", index, runs[index], id, want)
		}
	}
	if runs[151] == runs[0] {
		t.Fatal("a run asked for twice is one copy")
	}
	// Two batches of runs, then two of their events.
	if dynamo.batchCalls != 4 {
		t.Fatalf("batch reads = %d, want 4", dynamo.batchCalls)
	}
	if runs, err := world.RunsGetMany(ctx, worlds.RunsGetManyInput{RunIDs: ids[:2], ResolveData: worlds.ResolveDataNone}); err != nil || runs[1].Input != nil || dynamo.batchCalls != 5 {
		t.Fatalf("unresolved runs = %+v err=%v batch reads = %d", runs, err, dynamo.batchCalls)
	}
}
