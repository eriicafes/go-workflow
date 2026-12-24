package testingworld

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

func conformSteps(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "steps")
	conformAppend(t, world, runID, worlds.EventTypeRunStarted, "", nil)
	created := conformAppend(t, world, runID, worlds.EventTypeStepCreated, "step_a", worlds.DataStepCreated{StepName: "fetch", Input: json.RawMessage(`"step-in"`)})
	if created.Step == nil || !created.StepCreated || created.Step.StepID != "step_a" || created.Step.StepName != "fetch" || created.Step.Status != worlds.StatusPending || string(created.Step.Input) != `"step-in"` {
		t.Fatalf("step_created result = %#v step=%#v", created, created.Step)
	}
	plain := conformAppend(t, world, runID, worlds.EventTypeWaitCreated, "wait", conformWait)
	if plain.Step != nil || plain.StepCreated {
		t.Fatalf("non-step result has step: %#v", plain)
	}
	started := conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_a", worlds.DataStepStarted{StepName: "fetch", Attempt: 1})
	step, err := world.StepsGet(ctx, worlds.StepsGetParams{RunID: runID, StepID: "step_a"})
	if err != nil || step.Status != worlds.StatusRunning || step.Attempt != 1 || step.StartedAt == nil {
		t.Fatalf("running step = %#v err=%v", step, err)
	}
	// The runtime reads an attempt's number and start time back from its
	// step_started.
	startedEvent, err := world.EventsGet(ctx, worlds.EventsGetParams{RunID: runID, EventID: started.EventID})
	var startedData worlds.DataStepStarted
	if err != nil || worlds.UnmarshalEventData(startedEvent.EventType, startedEvent.Data, &startedData) != nil || startedData.Attempt != 1 || startedData.StepName != "fetch" || startedEvent.CreatedAt.IsZero() {
		t.Fatalf("step_started = %#v err=%v", startedEvent, err)
	}
	listed, err := world.EventsList(ctx, worlds.EventsListParams{RunID: runID})
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range listed.Data {
		if event.EventID == started.EventID && event.CreatedAt.IsZero() {
			t.Fatalf("listed step_started has no creation time: %#v", event)
		}
	}
	firstStartedAt := *step.StartedAt
	// Starting a running step records a new attempt, so a delivery can take
	// over a step whose previous attempt's delivery died.
	restarted, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: conformEvent(t, worlds.EventTypeStepStarted, "step_a", worlds.DataStepStarted{StepName: "fetch", Attempt: 2})})
	if err != nil || restarted.EventID == started.EventID || restarted.Allocated != 1 {
		t.Fatalf("restarted step = %#v err=%v", restarted, err)
	}
	step, err = world.StepsGet(ctx, worlds.StepsGetParams{RunID: runID, StepID: "step_a"})
	if err != nil || step.Status != worlds.StatusRunning || step.Attempt != 2 || step.StartedAt == nil || !step.StartedAt.Equal(firstStartedAt) {
		t.Fatalf("restarted step = %#v err=%v", step, err)
	}
	retryAt := time.Now().Add(time.Minute).UTC().Truncate(time.Millisecond)
	conformAppend(t, world, runID, worlds.EventTypeStepRetrying, "step_a", worlds.DataStepResult{Error: json.RawMessage(`{"message":"transient"}`), RetryAfter: &retryAt})
	step, err = world.StepsGet(ctx, worlds.StepsGetParams{RunID: runID, StepID: "step_a"})
	if err != nil || step.Status != worlds.StatusPending || step.RetryAfter == nil || !step.RetryAfter.Equal(retryAt) || string(step.Error) != `{"message":"transient"}` {
		t.Fatalf("retrying step = %#v err=%v", step, err)
	}
	// A step is not started before its retry is due: it is refused with a
	// TooEarlyError, which says how long to wait.
	_, err = world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: conformEvent(t, worlds.EventTypeStepStarted, "step_a", nil)})
	var early *worlds.TooEarlyError
	if !errors.As(err, &early) || early.RetryAfter <= 0 || early.RetryAfter > time.Minute {
		t.Fatalf("step started before its retry = %v, want a *TooEarlyError", err)
	}
	// Once its retry is due it starts: a retry due now.
	due := time.Now().Add(-time.Millisecond).UTC()
	conformAppend(t, world, runID, worlds.EventTypeStepRetrying, "step_a", worlds.DataStepResult{Error: json.RawMessage(`{"message":"transient"}`), RetryAfter: &due})
	conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_a", nil)
	conformAppend(t, world, runID, worlds.EventTypeStepCompleted, "step_a", worlds.DataStepResult{Result: json.RawMessage(`"step-out"`)})
	step, err = world.StepsGet(ctx, worlds.StepsGetParams{RunID: runID, StepID: "step_a"})
	if err != nil || step.Status != worlds.StatusCompleted || step.Attempt != 3 || string(step.Output) != `"step-out"` || step.CompletedAt == nil {
		t.Fatalf("completed step = %#v err=%v", step, err)
	}
	stripped, err := world.StepsGet(ctx, worlds.StepsGetParams{RunID: runID, StepID: "step_a", ResolveData: worlds.ResolveDataNone})
	if err != nil || stripped.Input != nil || stripped.Output != nil {
		t.Fatalf("ResolveDataNone step = %#v err=%v", stripped, err)
	}
	_, err = world.StepsGet(ctx, worlds.StepsGetParams{RunID: runID, StepID: "step_missing"})
	conformExpect(t, err, worlds.ErrStepNotFound, "missing step")

	time.Sleep(2 * time.Millisecond)
	conformAppend(t, world, runID, worlds.EventTypeStepCreated, "step_b", worlds.DataStepCreated{StepName: "second"})
	cause := errors.New("fatal")
	encoded, err := worlds.EncodeErrorPayload(worlds.FatalError{Cause: cause}, worlds.PayloadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_b", nil)
	conformAppend(t, world, runID, worlds.EventTypeStepFailed, "step_b", worlds.DataStepResult{Error: encoded})
	step, err = world.StepsGet(ctx, worlds.StepsGetParams{RunID: runID, StepID: "step_b"})
	if err != nil || step.Status != worlds.StatusFailed || string(step.Error) != string(encoded) || step.CompletedAt == nil {
		t.Fatalf("failed step = %#v err=%v", step, err)
	}
	var fatal worlds.FatalError
	decoded := worlds.DecodeErrorPayload(step.Error, nil)
	if !errors.Is(decoded, cause) || !errors.As(decoded, &fatal) {
		t.Fatalf("stored step error lost its cause or fatal marker: %s", step.Error)
	}
	// Steps list newest first unless asked otherwise.
	steps, err := world.StepsList(ctx, worlds.StepsListParams{RunID: runID})
	if err != nil || len(steps.Data) != 2 || steps.Data[0].StepID != "step_b" || steps.Data[1].StepID != "step_a" {
		t.Fatalf("steps in the default order = %#v err=%v", steps, err)
	}
	ascending := worlds.PaginationOptions{SortOrder: worlds.SortOrderAscending, Limit: 1}
	paged, err := world.StepsList(ctx, worlds.StepsListParams{RunID: runID, Pagination: ascending})
	if err != nil || len(paged.Data) != 1 || paged.Data[0].StepID != "step_a" || !paged.HasMore || paged.Cursor == "" {
		t.Fatalf("first step page = %#v err=%v", paged, err)
	}
	ascending.Cursor = paged.Cursor
	next, err := world.StepsList(ctx, worlds.StepsListParams{RunID: runID, Pagination: ascending})
	if err != nil || len(next.Data) != 1 || next.Data[0].StepID != "step_b" || next.HasMore {
		t.Fatalf("second step page = %#v err=%v", next, err)
	}
}

// conformTerminalSteps checks what a finished run admits: a step, wait, or
// hook creation is an ErrEntityConflict that is also a *RunExpiredError, a
// missing step or hook is refused as on a running run, another attempt or a
// step_failed of a step that is not running is a *RunExpiredError, a step's
// step_completed and step_retrying are recorded, and its waits are gone.
func conformTerminalSteps(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "terminal_steps")
	conformAppend(t, world, runID, worlds.EventTypeStepCreated, "step_a", worlds.DataStepCreated{StepName: "a"})
	conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_a", worlds.DataStepStarted{StepName: "a", Attempt: 1})
	conformAppend(t, world, runID, worlds.EventTypeStepCreated, "step_b", worlds.DataStepCreated{StepName: "b"})
	conformAppend(t, world, runID, worlds.EventTypeStepCreated, "step_c", worlds.DataStepCreated{StepName: "c"})
	conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_c", worlds.DataStepStarted{StepName: "c", Attempt: 1})
	conformAppend(t, world, runID, worlds.EventTypeStepCreated, "step_f", worlds.DataStepCreated{StepName: "f"})
	conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_f", worlds.DataStepStarted{StepName: "f", Attempt: 1})
	conformAppend(t, world, runID, worlds.EventTypeWaitCreated, "wait_a", worlds.DataWaitCreated{ResumeAt: time.Now()})
	conformAppend(t, world, runID, worlds.EventTypeRunCancelled, "", nil)
	for _, conflict := range []worlds.EventsCreateRequest{
		conformEvent(t, worlds.EventTypeStepCreated, "step_d", worlds.DataStepCreated{StepName: "d"}),
		conformEvent(t, worlds.EventTypeStepStarted, "step_e", worlds.DataStepStarted{StepName: "e", Attempt: 1, Inline: true, Input: []byte(`"in"`)}),
		conformEvent(t, worlds.EventTypeWaitCreated, "wait_b", worlds.DataWaitCreated{ResumeAt: time.Now()}),
		conformEvent(t, worlds.EventTypeRunCompleted, "", nil),
	} {
		_, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: conflict})
		conformExpect(t, err, worlds.ErrEntityConflict, string(conflict.EventType)+" after the run finished")
		conformExpectType[*worlds.RunExpiredError](t, err, string(conflict.EventType)+" after the run finished")
	}
	// A missing or finished step is refused as on a running run, before the
	// run's end is checked.
	_, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: conformEvent(t, worlds.EventTypeStepStarted, "step_missing", worlds.DataStepStarted{StepName: "m", Attempt: 1})})
	conformExpect(t, err, worlds.ErrStepNotFound, "step_started of a missing step after the run finished")
	_, err = world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: conformEvent(t, worlds.EventTypeHookReceived, "hook_missing", conformReceived(t, "x"))})
	conformExpectType[*worlds.HookNotFoundError](t, err, "hook_received of a missing hook after the run finished")
	for _, expired := range []worlds.EventsCreateRequest{
		conformEvent(t, worlds.EventTypeStepStarted, "step_b", worlds.DataStepStarted{StepName: "b", Attempt: 1}),
		conformEvent(t, worlds.EventTypeStepFailed, "step_b", worlds.DataStepResult{StepName: "b", Error: []byte(`{"message":"x"}`)}),
	} {
		_, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: expired})
		conformExpectType[*worlds.RunExpiredError](t, err, string(expired.EventType)+" after the run finished")
		if errors.Is(err, worlds.ErrEntityConflict) {
			t.Fatalf("%s after the run finished: error = %v, want no conflict", expired.EventType, err)
		}
	}
	_, err = conformTryCompleteWait(t, world, runID, "wait_a", nil)
	conformExpect(t, err, worlds.ErrEventNotFound, "wait_completed after the run finished")
	// A step_completed and a step_retrying are not checked against the run,
	// so they finish even a pending step.
	conformAppend(t, world, runID, worlds.EventTypeStepCompleted, "step_b", worlds.DataStepResult{StepName: "b"})
	conformAppend(t, world, runID, worlds.EventTypeStepCompleted, "step_a", worlds.DataStepResult{StepName: "a"})
	conformAppend(t, world, runID, worlds.EventTypeStepRetrying, "step_c", worlds.DataStepResult{StepName: "c", Attempt: 1, Error: []byte(`{"message":"x"}`)})
	conformAppend(t, world, runID, worlds.EventTypeStepFailed, "step_f", worlds.DataStepResult{StepName: "f", Attempt: 1, Error: []byte(`{"message":"x"}`)})
	for id, want := range map[worlds.StepID]worlds.Status{"step_a": worlds.StatusCompleted, "step_b": worlds.StatusCompleted, "step_c": worlds.StatusPending, "step_f": worlds.StatusFailed} {
		step, err := world.StepsGet(ctx, worlds.StepsGetParams{RunID: runID, StepID: id})
		if err != nil || step.Status != want {
			t.Fatalf("late result of %s = %#v, %v", id, step, err)
		}
	}
}

// conformStepAdmission checks the step checks the runtime relies on: a
// repeated step_created is refused, and a step's result is
// recorded whether or not its step is running.
func conformStepAdmission(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "step_admission")
	conformAppend(t, world, runID, worlds.EventTypeRunStarted, "", nil)
	conformAppend(t, world, runID, worlds.EventTypeStepCreated, "step_a", worlds.DataStepCreated{StepName: "first", Input: json.RawMessage(`"in"`)})

	// A repeated step_created is refused and keeps the step.
	_, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: conformEvent(t, worlds.EventTypeStepCreated, "step_a", worlds.DataStepCreated{StepName: "second"})})
	conformExpect(t, err, worlds.ErrEntityConflict, "repeated step_created")
	if step, err := world.StepsGet(ctx, worlds.StepsGetParams{RunID: runID, StepID: "step_a"}); err != nil || step.StepName != "first" {
		t.Fatalf("step after a repeated step_created = %#v err=%v", step, err)
	}

	// A step that ran out of attempts fails without starting, and a step
	// whose input could not be encoded fails right after its creation.
	conformAppend(t, world, runID, worlds.EventTypeStepFailed, "step_a", worlds.DataStepResult{StepName: "first", Attempt: 1, Error: json.RawMessage(`{"message":"x"}`)})
	step, err := world.StepsGet(ctx, worlds.StepsGetParams{RunID: runID, StepID: "step_a"})
	if err != nil || step.StepName != "first" || step.Status != worlds.StatusFailed || step.CompletedAt == nil {
		t.Fatalf("step = %#v err=%v", step, err)
	}
	conformAppend(t, world, runID, worlds.EventTypeStepCreated, "step_b", worlds.DataStepCreated{StepName: "second"})
	conformAppend(t, world, runID, worlds.EventTypeStepCompleted, "step_b", worlds.DataStepResult{StepName: "second", Result: json.RawMessage(`"out"`)})
	step, err = world.StepsGet(ctx, worlds.StepsGetParams{RunID: runID, StepID: "step_b"})
	if err != nil || step.Status != worlds.StatusCompleted || string(step.Output) != `"out"` {
		t.Fatalf("step = %#v err=%v", step, err)
	}

	// A step that completes after a retry keeps the retry's error, and its
	// retry time.
	conformAppend(t, world, runID, worlds.EventTypeStepCreated, "step_c", worlds.DataStepCreated{StepName: "third"})
	conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_c", worlds.DataStepStarted{StepName: "third", Attempt: 1})
	conformAppend(t, world, runID, worlds.EventTypeStepRetrying, "step_c", worlds.DataStepResult{StepName: "third", Attempt: 1, Error: json.RawMessage(`{"message":"retry"}`)})
	conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_c", worlds.DataStepStarted{StepName: "third", Attempt: 2})
	conformAppend(t, world, runID, worlds.EventTypeStepCompleted, "step_c", worlds.DataStepResult{StepName: "third", Attempt: 2, Result: json.RawMessage(`"done"`)})
	step, err = world.StepsGet(ctx, worlds.StepsGetParams{RunID: runID, StepID: "step_c"})
	if err != nil || step.Status != worlds.StatusCompleted || string(step.Output) != `"done"` || string(step.Error) != `{"message":"retry"}` {
		t.Fatalf("step completed after a retry = %#v err=%v, want its output and the retry's error", step, err)
	}
	if step, err := world.StepsGet(ctx, worlds.StepsGetParams{RunID: runID, StepID: "step_c", ResolveData: worlds.ResolveDataNone}); err != nil || step.Output != nil || string(step.Error) != `{"message":"retry"}` {
		t.Fatalf("unresolved step completed after a retry = %#v err=%v, want only its error", step, err)
	}
}

// conformInlineSteps checks an inline step, which its first step_started
// creates, with its name and input, and which no step_created precedes.
func conformInlineSteps(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "inline_steps")
	conformAppend(t, world, runID, worlds.EventTypeRunStarted, "", nil)
	creation := worlds.DataStepStarted{StepName: "inline", WorkflowName: "conformance", Attempt: 1, Input: json.RawMessage(`"inline-in"`), Inline: true}
	started := conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_inline", creation)
	if started.Allocated != 1 {
		t.Fatalf("creating step_started = %#v", started)
	}
	step, err := world.StepsGet(ctx, worlds.StepsGetParams{RunID: runID, StepID: "step_inline"})
	if err != nil || step.StepName != "inline" || step.Status != worlds.StatusRunning || step.Attempt != 1 || string(step.Input) != `"inline-in"` || step.StartedAt == nil {
		t.Fatalf("inline step = %#v err=%v", step, err)
	}
	events := conformAllEvents(t, world, runID)
	for _, event := range events {
		if event.EventType == worlds.EventTypeStepCreated {
			t.Fatalf("an inline step recorded step_created: %#v", event)
		}
	}
	stored := events[len(events)-1]
	var data worlds.DataStepStarted
	if stored.EventType != worlds.EventTypeStepStarted || worlds.UnmarshalEventData(stored.EventType, stored.Data, &data) != nil || !data.Inline || data.StepName != "inline" || data.WorkflowName != "conformance" || data.Attempt != 1 || string(data.Input) != `"inline-in"` {
		t.Fatalf("stored creating step_started = %#v", stored)
	}
	// Its input is a payload: listing without data removes it.
	stripped, err := world.EventsGet(ctx, worlds.EventsGetParams{RunID: runID, EventID: started.EventID, ResolveData: worlds.EventsResolveDataNone})
	data = worlds.DataStepStarted{}
	if err != nil || worlds.UnmarshalEventData(stripped.EventType, stripped.Data, &data) != nil || data.Input != nil || data.StepName != "inline" {
		t.Fatalf("creating step_started without data = %#v err=%v", stripped, err)
	}
	// An inline step is created once.
	_, err = world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: conformEvent(t, worlds.EventTypeStepStarted, "step_inline", creation)})
	conformExpect(t, err, worlds.ErrEntityConflict, "repeated creating step_started")

	// A failed inline attempt retries as a step delivery, which starts and
	// completes it.
	retryAt := time.Now().UTC().Truncate(time.Millisecond)
	conformAppend(t, world, runID, worlds.EventTypeStepRetrying, "step_inline", worlds.DataStepResult{StepName: "inline", Attempt: 1, Error: json.RawMessage(`{"message":"x"}`), RetryAfter: &retryAt, CreatorMessageID: "msg_flow"})
	conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_inline", worlds.DataStepStarted{StepName: "inline", Attempt: 2})
	conformAppend(t, world, runID, worlds.EventTypeStepCompleted, "step_inline", worlds.DataStepResult{StepName: "inline", WorkflowName: "conformance", Result: json.RawMessage(`"inline-out"`)})
	step, err = world.StepsGet(ctx, worlds.StepsGetParams{RunID: runID, StepID: "step_inline"})
	if err != nil || step.Status != worlds.StatusCompleted || step.Attempt != 2 || string(step.Input) != `"inline-in"` || string(step.Output) != `"inline-out"` {
		t.Fatalf("completed inline step = %#v err=%v", step, err)
	}
}

func conformLargePayloads(t *testing.T, world worlds.World) {
	ctx := context.Background()
	// Each payload fits in its own event, while together they exceed what a
	// World could keep in one record of a step. Event data carries payloads
	// in base64, so each must stay under 300 KB to fit a 400 KB record.
	payload := func(fill string) json.RawMessage {
		return json.RawMessage(`"` + strings.Repeat(fill, 250<<10) + `"`)
	}
	input, output := payload("i"), payload("o")
	runID := conformRunID("payloads")
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "payloads", Input: input}); err != nil {
		t.Fatal(err)
	}
	conformAppend(t, world, runID, worlds.EventTypeRunStarted, "", nil)
	conformAppend(t, world, runID, worlds.EventTypeStepCreated, "step_a", worlds.DataStepCreated{StepName: "big", Input: input})
	conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_a", nil)
	conformAppend(t, world, runID, worlds.EventTypeStepCompleted, "step_a", worlds.DataStepResult{Result: output})
	encoded, err := json.Marshal(worlds.NewError(errors.New("failed")))
	if err != nil {
		t.Fatal(err)
	}
	conformAppend(t, world, runID, worlds.EventTypeRunFailed, "", worlds.DataRunFailed{Error: encoded})

	step, err := world.StepsGet(ctx, worlds.StepsGetParams{RunID: runID, StepID: "step_a"})
	if err != nil || string(step.Input) != string(input) || string(step.Output) != string(output) {
		t.Fatalf("step input %d bytes, output %d bytes, err=%v", len(step.Input), len(step.Output), err)
	}
	steps, err := world.StepsList(ctx, worlds.StepsListParams{RunID: runID})
	if err != nil || len(steps.Data) != 1 || string(steps.Data[0].Output) != string(output) {
		t.Fatalf("listed steps = %d, err=%v", len(steps.Data), err)
	}
	stripped, err := world.StepsGet(ctx, worlds.StepsGetParams{RunID: runID, StepID: "step_a", ResolveData: worlds.ResolveDataNone})
	if err != nil || stripped.Input != nil || stripped.Output != nil || stripped.Status != worlds.StatusCompleted {
		t.Fatalf("ResolveDataNone step = %d/%d bytes, status %s, err=%v", len(stripped.Input), len(stripped.Output), stripped.Status, err)
	}

	run, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: runID})
	if err != nil || string(run.Input) != string(input) || string(run.Error) != string(encoded) {
		t.Fatalf("run input %d bytes, error %s, err=%v", len(run.Input), run.Error, err)
	}
	strippedRun, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: runID, ResolveData: worlds.ResolveDataNone})
	if err != nil || strippedRun.Input != nil || string(strippedRun.Error) != string(encoded) {
		t.Fatalf("ResolveDataNone run = input %d bytes, error %s, err=%v", len(strippedRun.Input), strippedRun.Error, err)
	}
}

// conformPayloadsOverAKilobyte checks that the payloads of every kind a
// World records, each over a kilobyte, come back whole: from the writes'
// results, a batch's included, and from the reads of the run, its step
// and its events. A result's entities are checked when it holds
// them. A World may send such payloads to the World rules as references, so
// this checks it commits what they name.
func conformPayloadsOverAKilobyte(t *testing.T, world worlds.World) {
	ctx := context.Background()
	payloads := map[string]bool{}
	payload := func(fill string) []byte {
		value := []byte(`"` + strings.Repeat(fill, 2<<10) + `"`)
		payloads[string(value)] = true
		return value
	}
	same := func(label string, got, want []byte) {
		t.Helper()
		if string(got) != string(want) {
			t.Fatalf("%s: %d bytes, want the %d written", label, len(got), len(want))
		}
	}
	input, stepInput, output, runOutput, metadata, received := payload("i"), payload("s"), payload("o"), payload("r"), payload("m"), payload("h")
	failure, err := json.Marshal(worlds.NewError(errors.New(strings.Repeat("e", 2<<10))))
	if err != nil {
		t.Fatal(err)
	}
	payloads[string(failure)] = true
	runInput := func(label string, result worlds.EventResult) {
		t.Helper()
		if result.Run != nil {
			same(label+" run input", result.Run.Input, input)
		}
	}

	runID := conformRunID("references")
	created, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "references", Input: input})
	if err != nil {
		t.Fatal(err)
	}
	runInput("run_created", created)
	runInput("run_started", conformAppend(t, world, runID, worlds.EventTypeRunStarted, "", nil))
	if step := conformAppend(t, world, runID, worlds.EventTypeStepCreated, "step_a", worlds.DataStepCreated{StepName: "a", Input: stepInput}).Step; step != nil {
		same("step_created step input", step.Input, stepInput)
	}
	conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_a", nil)
	if step := conformAppend(t, world, runID, worlds.EventTypeStepRetrying, "step_a", worlds.DataStepResult{Error: failure}).Step; step != nil {
		same("step_retrying step error", step.Error, failure)
	}
	if step := conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_a", nil).Step; step != nil {
		same("second step_started step input", step.Input, stepInput)
		same("second step_started step error", step.Error, failure)
	}
	if step := conformAppend(t, world, runID, worlds.EventTypeStepCompleted, "step_a", worlds.DataStepResult{Result: output}).Step; step != nil {
		same("step_completed step input", step.Input, stepInput)
		same("step_completed step output", step.Output, output)
	}
	batch, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchParams{RunID: runID, Events: []worlds.EventsCreateRequest{
		conformEvent(t, worlds.EventTypeStepCreated, "step_b", worlds.DataStepCreated{StepName: "b", Input: stepInput}),
		conformEvent(t, worlds.EventTypeStepCreated, "step_c", worlds.DataStepCreated{StepName: "c", Input: output}),
	}})
	if err != nil || len(batch.Results) != 2 || batch.Results[0].Err != nil || batch.Results[1].Err != nil {
		t.Fatalf("batch = %+v, err=%v", batch.Results, err)
	}
	for i, want := range [][]byte{stepInput, output} {
		if step := batch.Results[i].Step; step != nil {
			same(fmt.Sprintf("batch step %d input", i), step.Input, want)
		}
	}
	if hook := conformAppend(t, world, runID, worlds.EventTypeHookCreated, "hook_a", worlds.DataHookCreated{Token: "references-" + string(runID), Metadata: metadata}).Hook; hook != nil {
		same("hook_created hook metadata", hook.Metadata, metadata)
	}
	conformAppend(t, world, runID, worlds.EventTypeHookReceived, "hook_a", conformReceived(t, received))
	ended := conformAppend(t, world, runID, worlds.EventTypeRunCompleted, "", worlds.DataRunCompleted{Output: runOutput})
	runInput("run_completed", ended)
	if ended.Run != nil {
		same("run_completed run output", ended.Run.Output, runOutput)
	}

	run, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: runID})
	if err != nil {
		t.Fatal(err)
	}
	same("read run input", run.Input, input)
	same("read run output", run.Output, runOutput)
	step, err := world.StepsGet(ctx, worlds.StepsGetParams{RunID: runID, StepID: "step_a"})
	if err != nil {
		t.Fatal(err)
	}
	same("read step input", step.Input, stepInput)
	same("read step output", step.Output, output)
	same("read step error", step.Error, failure)
	for _, event := range conformAllEvents(t, world, runID) {
		if value := worlds.EventPayload(event); value != nil && !payloads[string(value)] {
			t.Fatalf("%s %s holds a payload of %d bytes that was not written", event.EventType, event.CorrelationID, len(value))
		}
	}
	if received := conformCount(conformAllEvents(t, world, runID), worlds.EventTypeHookReceived); received != 1 {
		t.Fatalf("%d hook_received, want 1", received)
	}
}

// conformCount counts the events of eventType.
func conformCount(events []worlds.Event, eventType worlds.EventType) int {
	count := 0
	for _, event := range events {
		if event.EventType == eventType {
			count++
		}
	}
	return count
}
