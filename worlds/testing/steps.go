package testingworld

import (
	"context"
	"encoding/json"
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

func conformSteps(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "steps")
	conformAppend(t, world, runID, worlds.EventTypeRunStarted, "", nil)
	created := conformAppend(t, world, runID, worlds.EventTypeStepCreated, "step_a", protocol.StepCreatedData{StepName: "fetch", Input: []byte(`"step-in"`)})
	if created.Step == nil || !created.StepCreated || created.Step.StepID != "step_a" || created.Step.StepName != "fetch" || created.Step.Status != worlds.StatusPending || string(created.Step.Input) != `"step-in"` {
		t.Fatalf("step_created result = %#v step=%#v", created, created.Step)
	}
	plain := conformAppend(t, world, runID, worlds.EventTypeWaitCreated, "wait", conformWait)
	if plain.Step != nil || plain.StepCreated {
		t.Fatalf("non-step result has step: %#v", plain)
	}
	started := conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_a", protocol.StepStartedData{StepName: "fetch", Attempt: 1})
	step, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: "step_a"})
	if err != nil || step.Status != worlds.StatusRunning || step.Attempt != 1 || step.StartedAt == nil {
		t.Fatalf("running step = %#v err=%v", step, err)
	}
	// The runtime reads an attempt's number and start time back from its
	// step_started.
	startedEvent, err := world.EventsGet(ctx, worlds.EventsGetInput{RunID: runID, EventID: started.EventID})
	var startedData protocol.StepStartedData
	if err != nil || protocol.Unmarshal(startedEvent.Data, &startedData) != nil || startedData.Attempt != 1 || startedData.StepName != "fetch" || startedEvent.CreatedAt.IsZero() {
		t.Fatalf("step_started = %#v err=%v", startedEvent, err)
	}
	listed, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID})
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
	restarted, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: conformEvent(t, worlds.EventTypeStepStarted, "step_a", protocol.StepStartedData{StepName: "fetch", Attempt: 2})})
	if err != nil || restarted.EventID == started.EventID || restarted.Allocated != 0 {
		t.Fatalf("restarted step = %#v err=%v", restarted, err)
	}
	step, err = world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: "step_a"})
	if err != nil || step.Status != worlds.StatusRunning || step.Attempt != 2 || step.StartedAt == nil || !step.StartedAt.Equal(firstStartedAt) {
		t.Fatalf("restarted step = %#v err=%v", step, err)
	}
	retryAt := time.Now().Add(time.Minute).UTC().Truncate(time.Millisecond)
	conformAppend(t, world, runID, worlds.EventTypeStepRetrying, "step_a", protocol.StepResultData{Error: []byte(`{"message":"transient"}`), RetryAfter: new(protocol.Timestamp(retryAt.UnixMilli()))})
	step, err = world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: "step_a"})
	if err != nil || step.Status != worlds.StatusPending || step.RetryAfter == nil || !step.RetryAfter.Equal(retryAt) || string(step.Error) != `{"message":"transient"}` {
		t.Fatalf("retrying step = %#v err=%v", step, err)
	}
	// A step is not started before its retry is due: it is refused with a
	// TooEarlyError, which says how long to wait.
	_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: conformEvent(t, worlds.EventTypeStepStarted, "step_a", nil)})
	var early *worlds.TooEarlyError
	if !errors.As(err, &early) || early.RetryAfter <= 0 || early.RetryAfter > time.Minute {
		t.Fatalf("step started before its retry = %v, want a *TooEarlyError", err)
	}
	// Once its retry is due it starts: a retry due now.
	due := time.Now().Add(-time.Millisecond).UTC()
	conformAppend(t, world, runID, worlds.EventTypeStepRetrying, "step_a", protocol.StepResultData{Error: []byte(`{"message":"transient"}`), RetryAfter: new(protocol.Timestamp(due.UnixMilli()))})
	conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_a", nil)
	conformAppend(t, world, runID, worlds.EventTypeStepCompleted, "step_a", protocol.StepResultData{Result: []byte(`"step-out"`)})
	step, err = world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: "step_a"})
	if err != nil || step.Status != worlds.StatusCompleted || step.Attempt != 3 || string(step.Output) != `"step-out"` || step.CompletedAt == nil {
		t.Fatalf("completed step = %#v err=%v", step, err)
	}
	stripped, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: "step_a", ResolveData: worlds.ResolveDataNone})
	if err != nil || stripped.Input != nil || stripped.Output != nil {
		t.Fatalf("ResolveDataNone step = %#v err=%v", stripped, err)
	}
	_, err = world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: "step_missing"})
	conformExpect(t, err, worlds.ErrStepNotFound, "missing step")

	time.Sleep(2 * time.Millisecond)
	conformAppend(t, world, runID, worlds.EventTypeStepCreated, "step_b", protocol.StepCreatedData{StepName: "second"})
	cause := errors.New("fatal")
	encoded, err := worlds.EncodeErrorPayload(worlds.FatalError{Cause: cause}, worlds.PayloadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_b", nil)
	conformAppend(t, world, runID, worlds.EventTypeStepFailed, "step_b", protocol.StepResultData{Error: encoded})
	step, err = world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: "step_b"})
	if err != nil || step.Status != worlds.StatusFailed || string(step.Error) != string(encoded) || step.CompletedAt == nil {
		t.Fatalf("failed step = %#v err=%v", step, err)
	}
	var fatal worlds.FatalError
	decoded := worlds.DecodeErrorPayload(step.Error, nil)
	if !errors.Is(decoded, cause) || !errors.As(decoded, &fatal) {
		t.Fatalf("stored step error lost its cause or fatal marker: %s", step.Error)
	}
	// Steps list newest first unless asked otherwise.
	steps, err := world.StepsList(ctx, worlds.StepsListInput{RunID: runID})
	if err != nil || len(steps.Data) != 2 || steps.Data[0].StepID != "step_b" || steps.Data[1].StepID != "step_a" {
		t.Fatalf("steps in the default order = %#v err=%v", steps, err)
	}
	ascending := worlds.PaginationOptions{SortOrder: worlds.SortOrderAscending, Limit: 1}
	paged, err := world.StepsList(ctx, worlds.StepsListInput{RunID: runID, Pagination: ascending})
	if err != nil || len(paged.Data) != 1 || paged.Data[0].StepID != "step_a" || !paged.HasMore || paged.Cursor == "" {
		t.Fatalf("first step page = %#v err=%v", paged, err)
	}
	ascending.Cursor = paged.Cursor
	next, err := world.StepsList(ctx, worlds.StepsListInput{RunID: runID, Pagination: ascending})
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
	conformAppend(t, world, runID, worlds.EventTypeStepCreated, "step_a", protocol.StepCreatedData{StepName: "a"})
	conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_a", protocol.StepStartedData{StepName: "a", Attempt: 1})
	conformAppend(t, world, runID, worlds.EventTypeStepCreated, "step_b", protocol.StepCreatedData{StepName: "b"})
	conformAppend(t, world, runID, worlds.EventTypeStepCreated, "step_c", protocol.StepCreatedData{StepName: "c"})
	conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_c", protocol.StepStartedData{StepName: "c", Attempt: 1})
	conformAppend(t, world, runID, worlds.EventTypeStepCreated, "step_f", protocol.StepCreatedData{StepName: "f"})
	conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_f", protocol.StepStartedData{StepName: "f", Attempt: 1})
	conformAppend(t, world, runID, worlds.EventTypeWaitCreated, "wait_a", protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(time.Now().UnixMilli())})
	conformAppend(t, world, runID, worlds.EventTypeRunCancelled, "", nil)
	for _, conflict := range []worlds.EventsCreateRequest{
		conformEvent(t, worlds.EventTypeStepCreated, "step_d", protocol.StepCreatedData{StepName: "d"}),
		conformEvent(t, worlds.EventTypeStepStarted, "step_e", protocol.StepStartedData{StepName: "e", Attempt: 1, Inline: true, Input: []byte(`"in"`)}),
		conformEvent(t, worlds.EventTypeWaitCreated, "wait_b", protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(time.Now().UnixMilli())}),
		conformEvent(t, worlds.EventTypeRunCompleted, "", nil),
	} {
		_, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: conflict})
		conformExpect(t, err, worlds.ErrEntityConflict, string(conflict.EventType)+" after the run finished")
		conformExpectType[*worlds.RunExpiredError](t, err, string(conflict.EventType)+" after the run finished")
	}
	// A missing or finished step is refused as on a running run, before the
	// run's end is checked.
	_, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: conformEvent(t, worlds.EventTypeStepStarted, "step_missing", protocol.StepStartedData{StepName: "m", Attempt: 1})})
	conformExpect(t, err, worlds.ErrStepNotFound, "step_started of a missing step after the run finished")
	_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: conformEvent(t, worlds.EventTypeHookReceived, "hook_missing", conformReceived(t, "x"))})
	conformExpectType[*worlds.HookNotFoundError](t, err, "hook_received of a missing hook after the run finished")
	for _, expired := range []worlds.EventsCreateRequest{
		conformEvent(t, worlds.EventTypeStepStarted, "step_b", protocol.StepStartedData{StepName: "b", Attempt: 1}),
		conformEvent(t, worlds.EventTypeStepFailed, "step_b", protocol.StepResultData{StepName: "b", Error: []byte(`{"message":"x"}`)}),
	} {
		_, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: expired})
		conformExpectType[*worlds.RunExpiredError](t, err, string(expired.EventType)+" after the run finished")
		if errors.Is(err, worlds.ErrEntityConflict) {
			t.Fatalf("%s after the run finished: error = %v, want no conflict", expired.EventType, err)
		}
	}
	_, err = conformTryCompleteWait(t, world, runID, "wait_a", nil)
	conformExpect(t, err, worlds.ErrEventNotFound, "wait_completed after the run finished")
	// A step_completed and a step_retrying are not checked against the run,
	// so they finish even a pending step.
	conformAppend(t, world, runID, worlds.EventTypeStepCompleted, "step_b", protocol.StepResultData{StepName: "b"})
	conformAppend(t, world, runID, worlds.EventTypeStepCompleted, "step_a", protocol.StepResultData{StepName: "a"})
	conformAppend(t, world, runID, worlds.EventTypeStepRetrying, "step_c", protocol.StepResultData{StepName: "c", Attempt: 1, Error: []byte(`{"message":"x"}`)})
	conformAppend(t, world, runID, worlds.EventTypeStepFailed, "step_f", protocol.StepResultData{StepName: "f", Attempt: 1, Error: []byte(`{"message":"x"}`)})
	for id, want := range map[worlds.StepID]worlds.Status{"step_a": worlds.StatusCompleted, "step_b": worlds.StatusCompleted, "step_c": worlds.StatusPending, "step_f": worlds.StatusFailed} {
		step, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: id})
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
	conformAppend(t, world, runID, worlds.EventTypeStepCreated, "step_a", protocol.StepCreatedData{StepName: "first", Input: []byte(`"in"`)})

	// A repeated step_created is refused and keeps the step.
	_, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: conformEvent(t, worlds.EventTypeStepCreated, "step_a", protocol.StepCreatedData{StepName: "second"})})
	conformExpect(t, err, worlds.ErrEntityConflict, "repeated step_created")
	if step, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: "step_a"}); err != nil || step.StepName != "first" {
		t.Fatalf("step after a repeated step_created = %#v err=%v", step, err)
	}

	// A step that ran out of attempts fails without starting, and a step
	// whose input could not be encoded fails right after its creation.
	conformAppend(t, world, runID, worlds.EventTypeStepFailed, "step_a", protocol.StepResultData{StepName: "first", Attempt: 1, Error: []byte(`{"message":"x"}`)})
	step, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: "step_a"})
	if err != nil || step.StepName != "first" || step.Status != worlds.StatusFailed || step.CompletedAt == nil {
		t.Fatalf("step = %#v err=%v", step, err)
	}
	conformAppend(t, world, runID, worlds.EventTypeStepCreated, "step_b", protocol.StepCreatedData{StepName: "second"})
	conformAppend(t, world, runID, worlds.EventTypeStepCompleted, "step_b", protocol.StepResultData{StepName: "second", Result: []byte(`"out"`)})
	step, err = world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: "step_b"})
	if err != nil || step.Status != worlds.StatusCompleted || string(step.Output) != `"out"` {
		t.Fatalf("step = %#v err=%v", step, err)
	}

	// A step that completes after a retry keeps the retry's error, and its
	// retry time.
	conformAppend(t, world, runID, worlds.EventTypeStepCreated, "step_c", protocol.StepCreatedData{StepName: "third"})
	conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_c", protocol.StepStartedData{StepName: "third", Attempt: 1})
	conformAppend(t, world, runID, worlds.EventTypeStepRetrying, "step_c", protocol.StepResultData{StepName: "third", Attempt: 1, Error: []byte(`{"message":"retry"}`)})
	conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_c", protocol.StepStartedData{StepName: "third", Attempt: 2})
	conformAppend(t, world, runID, worlds.EventTypeStepCompleted, "step_c", protocol.StepResultData{StepName: "third", Attempt: 2, Result: []byte(`"done"`)})
	step, err = world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: "step_c"})
	if err != nil || step.Status != worlds.StatusCompleted || string(step.Output) != `"done"` || string(step.Error) != `{"message":"retry"}` {
		t.Fatalf("step completed after a retry = %#v err=%v, want its output and the retry's error", step, err)
	}
	if step, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: "step_c", ResolveData: worlds.ResolveDataNone}); err != nil || step.Output != nil || string(step.Error) != `{"message":"retry"}` {
		t.Fatalf("unresolved step completed after a retry = %#v err=%v, want only its error", step, err)
	}
}

// conformInlineSteps checks an inline step, which its first step_started
// creates, with its name and input, and which no step_created precedes.
func conformInlineSteps(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "inline_steps")
	conformAppend(t, world, runID, worlds.EventTypeRunStarted, "", nil)
	creation := protocol.StepStartedData{StepName: "inline", WorkflowName: "conformance", Attempt: 1, Input: []byte(`"inline-in"`), Inline: true}
	started := conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_inline", creation)
	if started.Allocated != 0 {
		t.Fatalf("creating step_started = %#v", started)
	}
	step, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: "step_inline"})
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
	var data protocol.StepStartedData
	if stored.EventType != worlds.EventTypeStepStarted || protocol.Unmarshal(stored.Data, &data) != nil || !data.Inline || data.StepName != "inline" || data.WorkflowName != "conformance" || data.Attempt != 1 || string(data.Input) != `"inline-in"` {
		t.Fatalf("stored creating step_started = %#v", stored)
	}
	// Its input is a payload: listing without data removes it.
	stripped, err := world.EventsGet(ctx, worlds.EventsGetInput{RunID: runID, EventID: started.EventID, ResolveData: worlds.EventsResolveDataNone})
	data = protocol.StepStartedData{}
	if err != nil || protocol.Unmarshal(stripped.Data, &data) != nil || data.Input != nil || data.StepName != "inline" {
		t.Fatalf("creating step_started without data = %#v err=%v", stripped, err)
	}
	// An inline step is created once.
	_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: conformEvent(t, worlds.EventTypeStepStarted, "step_inline", creation)})
	conformExpect(t, err, worlds.ErrEntityConflict, "repeated creating step_started")

	// A failed inline attempt retries as a step delivery, which starts and
	// completes it.
	retryAt := time.Now().UTC().Truncate(time.Millisecond)
	conformAppend(t, world, runID, worlds.EventTypeStepRetrying, "step_inline", protocol.StepResultData{StepName: "inline", Attempt: 1, Error: []byte(`{"message":"x"}`), RetryAfter: new(protocol.Timestamp(retryAt.UnixMilli())), CreatorMessageID: "msg_flow"})
	conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_inline", protocol.StepStartedData{StepName: "inline", Attempt: 2})
	conformAppend(t, world, runID, worlds.EventTypeStepCompleted, "step_inline", protocol.StepResultData{StepName: "inline", WorkflowName: "conformance", Result: []byte(`"inline-out"`)})
	step, err = world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: "step_inline"})
	if err != nil || step.Status != worlds.StatusCompleted || step.Attempt != 2 || string(step.Input) != `"inline-in"` || string(step.Output) != `"inline-out"` {
		t.Fatalf("completed inline step = %#v err=%v", step, err)
	}
}

func conformLargePayloads(t *testing.T, world worlds.World) {
	ctx := context.Background()
	// Each payload fits in its own event, while together they exceed what a
	// World could keep in one record of a step. Event data carries payloads
	// in base64, so each must stay under 300 KB to fit a 400 KB record.
	payload := func(fill string) []byte {
		return []byte(`"` + strings.Repeat(fill, 250<<10) + `"`)
	}
	input, output := payload("i"), payload("o")
	runID := conformRunID("payloads")
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "payloads", Input: input}); err != nil {
		t.Fatal(err)
	}
	conformAppend(t, world, runID, worlds.EventTypeRunStarted, "", nil)
	conformAppend(t, world, runID, worlds.EventTypeStepCreated, "step_a", protocol.StepCreatedData{StepName: "big", Input: input})
	conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_a", nil)
	conformAppend(t, world, runID, worlds.EventTypeStepCompleted, "step_a", protocol.StepResultData{Result: output})
	encoded, err := json.Marshal(worlds.NewError(errors.New("failed")))
	if err != nil {
		t.Fatal(err)
	}
	conformAppend(t, world, runID, worlds.EventTypeRunFailed, "", protocol.RunFailedData{Error: encoded})

	step, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: "step_a"})
	if err != nil || string(step.Input) != string(input) || string(step.Output) != string(output) {
		t.Fatalf("step input %d bytes, output %d bytes, err=%v", len(step.Input), len(step.Output), err)
	}
	steps, err := world.StepsList(ctx, worlds.StepsListInput{RunID: runID})
	if err != nil || len(steps.Data) != 1 || string(steps.Data[0].Output) != string(output) {
		t.Fatalf("listed steps = %d, err=%v", len(steps.Data), err)
	}
	stripped, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: "step_a", ResolveData: worlds.ResolveDataNone})
	if err != nil || stripped.Input != nil || stripped.Output != nil || stripped.Status != worlds.StatusCompleted {
		t.Fatalf("ResolveDataNone step = %d/%d bytes, status %s, err=%v", len(stripped.Input), len(stripped.Output), stripped.Status, err)
	}

	run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID})
	if err != nil || string(run.Input) != string(input) || string(run.Error) != string(encoded) {
		t.Fatalf("run input %d bytes, error %s, err=%v", len(run.Input), run.Error, err)
	}
	strippedRun, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID, ResolveData: worlds.ResolveDataNone})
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
	created, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "references", Input: input})
	if err != nil {
		t.Fatal(err)
	}
	runInput("run_created", created)
	runInput("run_started", conformAppend(t, world, runID, worlds.EventTypeRunStarted, "", nil))
	if step := conformAppend(t, world, runID, worlds.EventTypeStepCreated, "step_a", protocol.StepCreatedData{StepName: "a", Input: stepInput}).Step; step != nil {
		same("step_created step input", step.Input, stepInput)
	}
	conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_a", nil)
	if step := conformAppend(t, world, runID, worlds.EventTypeStepRetrying, "step_a", protocol.StepResultData{Error: failure}).Step; step != nil {
		same("step_retrying step error", step.Error, failure)
	}
	if step := conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_a", nil).Step; step != nil {
		same("second step_started step input", step.Input, stepInput)
		same("second step_started step error", step.Error, failure)
	}
	if step := conformAppend(t, world, runID, worlds.EventTypeStepCompleted, "step_a", protocol.StepResultData{Result: output}).Step; step != nil {
		same("step_completed step input", step.Input, stepInput)
		same("step_completed step output", step.Output, output)
	}
	batch, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runID, Events: []worlds.EventsCreateRequest{
		conformEvent(t, worlds.EventTypeStepCreated, "step_b", protocol.StepCreatedData{StepName: "b", Input: stepInput}),
		conformEvent(t, worlds.EventTypeStepCreated, "step_c", protocol.StepCreatedData{StepName: "c", Input: output}),
	}})
	if err != nil || len(batch.Results) != 2 || batch.Results[0].Err != nil || batch.Results[1].Err != nil {
		t.Fatalf("batch = %+v, err=%v", batch.Results, err)
	}
	for i, want := range [][]byte{stepInput, output} {
		if step := batch.Results[i].Step; step != nil {
			same(fmt.Sprintf("batch step %d input", i), step.Input, want)
		}
	}
	if hook := conformAppend(t, world, runID, worlds.EventTypeHookCreated, "hook_a", protocol.HookCreatedData{Token: "references-" + string(runID), Metadata: metadata}).Hook; hook != nil {
		same("hook_created hook metadata", hook.Metadata, metadata)
	}
	conformAppend(t, world, runID, worlds.EventTypeHookReceived, "hook_a", conformReceived(t, received))
	ended := conformAppend(t, world, runID, worlds.EventTypeRunCompleted, "", protocol.RunCompletedData{Output: runOutput})
	runInput("run_completed", ended)
	if ended.Run != nil {
		same("run_completed run output", ended.Run.Output, runOutput)
	}

	run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID})
	if err != nil {
		t.Fatal(err)
	}
	same("read run input", run.Input, input)
	same("read run output", run.Output, runOutput)
	step, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: "step_a"})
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

// SDK: packages/world-local/src/storage.test.ts > Storage > steps > create > should create a new step
// SDK: packages/world-local/src/storage.test.ts > Storage > steps > get > should retrieve a step with runId and stepId
// SDK: packages/world-local/src/storage.test.ts > Storage > steps > get > should throw error for non-existent step
// SDK: packages/world-local/src/storage.test.ts > Storage > steps > update via events > should update step status to running via step_started event
// SDK: packages/world-local/src/storage.test.ts > Storage > steps > update via events > should update step status to completed via step_completed event
// SDK: packages/world-local/src/storage.test.ts > Storage > steps > update via events > should update step status to failed via step_failed event
func conformSDKSteps(t *testing.T, world worlds.World) {
	ctx := context.Background()
	get := func(t *testing.T, runID worlds.RunID, stepID worlds.StepID) worlds.Step {
		t.Helper()
		step, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: stepID})
		if err != nil {
			t.Fatal(err)
		}
		return step
	}
	t.Run("create", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		created := sdkStep(t, world, runID, "step_123", "test-step", []byte(`[1,2]`))
		step := created.Step
		if step == nil || step.RunID != runID || step.StepID != "step_123" || step.StepName != "test-step" || step.Status != worlds.StatusPending || string(step.Input) != `[1,2]` {
			t.Fatalf("step = %+v", step)
		}
		if step.Output != nil || step.Error != nil || step.Attempt != 0 || step.StartedAt != nil || step.CompletedAt != nil || step.CreatedAt.IsZero() || step.UpdatedAt.IsZero() {
			t.Fatalf("new step = %+v", step)
		}
	})
	for _, stepID := range []worlds.StepID{"step_123", "unique_step_123"} {
		t.Run("get "+string(stepID), func(t *testing.T) {
			runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
			created := sdkStep(t, world, runID, string(stepID), "test-step", []byte(`[1]`)).Step
			got := get(t, runID, stepID)
			if got.StepID != created.StepID || got.StepName != created.StepName || got.Status != created.Status || string(got.Input) != string(created.Input) || got.Attempt != created.Attempt || !got.CreatedAt.Equal(created.CreatedAt) {
				t.Fatalf("step = %+v, created %+v", got, created)
			}
		})
	}
	t.Run("missing step", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		_, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: "nonexistent_step"})
		conformExpect(t, err, worlds.ErrStepNotFound, "missing step")
	})
	t.Run("step_started", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		sdkStep(t, world, runID, "step_123", "test-step", []byte(`[1]`))
		conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_123", nil)
		if step := get(t, runID, "step_123"); step.Status != worlds.StatusRunning || step.StartedAt == nil || step.Attempt != 1 {
			t.Fatalf("started step = %+v", step)
		}
	})
	t.Run("step_completed", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		sdkStep(t, world, runID, "step_123", "test-step", []byte(`[1]`))
		conformAppend(t, world, runID, worlds.EventTypeStepCompleted, "step_123", protocol.StepResultData{Result: []byte(`[1]`)})
		if step := get(t, runID, "step_123"); step.Status != worlds.StatusCompleted || string(step.Output) != `[1]` || step.CompletedAt == nil {
			t.Fatalf("completed step = %+v", step)
		}
	})
	t.Run("step_failed", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		sdkStep(t, world, runID, "step_123", "test-step", []byte(`[1]`))
		serialized := []byte(`[1,2,3]`)
		conformAppend(t, world, runID, worlds.EventTypeStepFailed, "step_123", protocol.StepResultData{Error: serialized})
		if step := get(t, runID, "step_123"); step.Status != worlds.StatusFailed || string(step.Error) != string(serialized) || step.CompletedAt == nil {
			t.Fatalf("failed step = %+v", step)
		}
	})
}

// SDK: packages/world-local/src/storage.test.ts > Storage > steps > list > should list all steps for a run
// SDK: packages/world-local/src/storage.test.ts > Storage > steps > list > should support pagination
// SDK: packages/world-local/src/storage.test.ts > Storage > steps > list > should handle pagination when new items are created after getting a cursor
// SDK: packages/world-local/src/storage.test.ts > Storage > steps > list > should handle pagination with cursor after items are added mid-pagination
// SDK: packages/world-local/src/storage.test.ts > Storage > steps > list > should reproduce GitHub issue #298: pagination after reaching the end and creating new items
func conformSDKStepsList(t *testing.T, world worlds.World) {
	ctx := context.Background()
	list := func(t *testing.T, runID worlds.RunID, pagination worlds.PaginationOptions) worlds.PaginatedResponse[worlds.Step] {
		t.Helper()
		page, err := world.StepsList(ctx, worlds.StepsListInput{RunID: runID, Pagination: pagination})
		if err != nil {
			t.Fatal(err)
		}
		return page
	}
	create := func(t *testing.T, runID worlds.RunID, from, to int) {
		t.Helper()
		for i := from; i < to; i++ {
			sdkStep(t, world, runID, fmt.Sprintf("step_%d", i), fmt.Sprintf("step-%d", i), []byte(`[]`))
			// Steps list in creation order, which a World keeps to the
			// millisecond.
			time.Sleep(2 * time.Millisecond)
		}
	}
	ids := func(steps []worlds.Step) []worlds.StepID {
		ids := make([]worlds.StepID, len(steps))
		for index, step := range steps {
			ids[index] = step.StepID
		}
		return ids
	}
	t.Run("newest first", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		create(t, runID, 1, 3)
		page := list(t, runID, worlds.PaginationOptions{})
		if !slices.Equal(ids(page.Data), []worlds.StepID{"step_2", "step_1"}) || page.Data[0].CreatedAt.Before(page.Data[1].CreatedAt) {
			t.Fatalf("steps = %+v", page.Data)
		}
	})
	t.Run("pagination", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		create(t, runID, 0, 5)
		first := list(t, runID, worlds.PaginationOptions{Limit: 2})
		if len(first.Data) != 2 || first.Cursor == "" {
			t.Fatalf("first page = %+v", first)
		}
		second := list(t, runID, worlds.PaginationOptions{Limit: 2, Cursor: first.Cursor})
		if len(second.Data) != 2 || second.Data[0].StepID == first.Data[0].StepID {
			t.Fatalf("second page = %+v", second)
		}
	})
	t.Run("new items after a cursor", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		create(t, runID, 0, 4)
		first := list(t, runID, worlds.PaginationOptions{Limit: 4})
		if len(first.Data) != 4 || first.HasMore || first.Cursor == "" {
			t.Fatalf("first page = %+v", first)
		}
		create(t, runID, 4, 8)
		newest := list(t, runID, worlds.PaginationOptions{Limit: 4})
		if len(newest.Data) != 4 || !newest.HasMore {
			t.Fatalf("newest page = %+v", newest)
		}
		older := list(t, runID, worlds.PaginationOptions{Limit: 4, Cursor: newest.Cursor})
		if len(older.Data) != 4 || older.HasMore {
			t.Fatalf("older page = %+v", older)
		}
		for _, id := range ids(older.Data) {
			if slices.Contains(ids(newest.Data), id) {
				t.Fatalf("step %s on both pages", id)
			}
		}
	})
	t.Run("new items mid-pagination", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		create(t, runID, 0, 4)
		first := list(t, runID, worlds.PaginationOptions{Limit: 2})
		if len(first.Data) != 2 || !first.HasMore {
			t.Fatalf("first page = %+v", first)
		}
		second := list(t, runID, worlds.PaginationOptions{Limit: 2, Cursor: first.Cursor})
		if len(second.Data) != 2 || second.HasMore || second.Cursor == "" {
			t.Fatalf("second page = %+v", second)
		}
		create(t, runID, 4, 8)
		if third := list(t, runID, worlds.PaginationOptions{Limit: 2, Cursor: second.Cursor}); len(third.Data) != 0 || third.HasMore {
			t.Fatalf("page after the end = %+v", third)
		}
		if retry := list(t, runID, worlds.PaginationOptions{Limit: 2, Cursor: first.Cursor}); !slices.Equal(ids(retry.Data), ids(second.Data)) {
			t.Fatalf("second page again = %v, want %v", ids(retry.Data), ids(second.Data))
		}
	})
	t.Run("issue 298", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		create(t, runID, 0, 4)
		first := list(t, runID, worlds.PaginationOptions{Limit: 4})
		if len(first.Data) != 4 || first.HasMore || first.Cursor == "" {
			t.Fatalf("first page = %+v", first)
		}
		create(t, runID, 4, 8)
		if next := list(t, runID, worlds.PaginationOptions{Limit: 4, Cursor: first.Cursor}); len(next.Data) != 0 || next.HasMore {
			t.Fatalf("page after the end = %+v", next)
		}
		fresh := list(t, runID, worlds.PaginationOptions{Limit: 4})
		if !fresh.HasMore || !slices.Equal(ids(fresh.Data), []worlds.StepID{"step_7", "step_6", "step_5", "step_4"}) {
			t.Fatalf("fresh page = %+v", fresh)
		}
		if second := list(t, runID, worlds.PaginationOptions{Limit: 4, Cursor: fresh.Cursor}); !slices.Equal(ids(second.Data), []worlds.StepID{"step_3", "step_2", "step_1", "step_0"}) {
			t.Fatalf("second page = %v", ids(second.Data))
		}
	})
}

// SDK: packages/world-local/src/storage.test.ts > Storage > steps > lazy step start > creates the step on the fly when step_started carries input
// SDK: packages/world-local/src/storage.test.ts > Storage > steps > lazy step start > records a single-orchestrator step created by its start alone, keeping the input on it
// SDK: packages/world-local/src/storage.test.ts > Storage > steps > lazy step start > still rejects a bare step_started (no input) on a missing step
// SDK: packages/world-local/src/storage.test.ts > Storage > steps > lazy step start > rejects a lazy step_started on a terminal run
// SDK: packages/world-local/src/storage.test.ts > Storage > steps > lazy step start > rejects a second lazy step_started for an existing step (concurrent loser)
// SDK: packages/world-local/src/storage.test.ts > Storage > steps > lazy step start > crash recovery re-starts via a non-lazy step_started on the existing step
// SDK: packages/world-local/src/storage.test.ts > Storage > steps > lazy step start > a lazy step_started followed by step_failed marks the step failed
//
// A Go World creates a step from its step_started when the step_started is
// an inline step's first, whose protocol.StepStartedData has Inline, StepName and
// Input.
func conformSDKLazySteps(t *testing.T, world worlds.World) {
	ctx := context.Background()
	lazy := func(runID worlds.RunID, stepID string, input []byte) (worlds.EventResult, error) {
		return sdkTry(world, runID, worlds.EventTypeStepStarted, stepID, protocol.StepStartedData{StepName: "lazy-step", Attempt: 1, Input: input, Inline: true})
	}
	get := func(t *testing.T, runID worlds.RunID, stepID worlds.StepID) worlds.Step {
		t.Helper()
		step, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: stepID})
		if err != nil {
			t.Fatal(err)
		}
		return step
	}
	t.Run("created on the fly", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		result, err := lazy(runID, "lazy_step_1", []byte(`[7,8,9]`))
		if err != nil || result.Allocated != 0 {
			t.Fatalf("lazy step_started = %+v err = %v", result, err)
		}
		if step := get(t, runID, "lazy_step_1"); step.StepName != "lazy-step" || step.Status != worlds.StatusRunning || step.Attempt != 1 || string(step.Input) != `[7,8,9]` {
			t.Fatalf("lazy step = %+v", step)
		}
	})
	t.Run("created by its start alone", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		if _, err := lazy(runID, "lazy_step_2", []byte(`[1]`)); err != nil {
			t.Fatal(err)
		}
		page, err := world.EventsListByCorrelationID(ctx, worlds.EventsListByCorrelationIDInput{RunID: runID, CorrelationID: "lazy_step_2", ResolveData: worlds.EventsResolveDataAll})
		if err != nil || !slices.Equal(sdkTypes(page.Data), []worlds.EventType{worlds.EventTypeStepStarted}) {
			t.Fatalf("events = %+v err = %v", page.Data, err)
		}
		var data protocol.StepStartedData
		if protocol.Unmarshal(page.Data[0].Data, &data) != nil || string(data.Input) != `[1]` || !data.Inline {
			t.Fatalf("step_started data = %s", page.Data[0].Data)
		}
		if step := get(t, runID, "lazy_step_2"); string(step.Input) != `[1]` {
			t.Fatalf("step input = %s", step.Input)
		}
	})
	t.Run("bare step_started of a missing step", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		_, err := sdkTry(world, runID, worlds.EventTypeStepStarted, "never_created", protocol.StepStartedData{StepName: "legacy-step"})
		conformExpect(t, err, worlds.ErrStepNotFound, "bare step_started of a missing step")
	})
	t.Run("terminal run", func(t *testing.T) {
		runID := sdkStartedRun(t, world)
		conformAppend(t, world, runID, worlds.EventTypeRunCompleted, "", protocol.RunCompletedData{Output: []byte(`[1]`)})
		_, err := lazy(runID, "lazy_on_terminal", []byte(`[1]`))
		conformExpectType[*worlds.RunExpiredError](t, err, "lazy step_started on a finished run")
	})
	t.Run("second lazy step_started", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		if first, err := lazy(runID, "lazy_step_3", []byte(`[1]`)); err != nil || first.Allocated != 0 {
			t.Fatalf("first lazy step_started = %+v err = %v", first, err)
		}
		if step := get(t, runID, "lazy_step_3"); step.Attempt != 1 {
			t.Fatalf("step = %+v", step)
		}
		_, err := lazy(runID, "lazy_step_3", []byte(`[1]`))
		conformExpect(t, err, worlds.ErrEntityConflict, "second lazy step_started")
	})
	t.Run("restart", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		if _, err := lazy(runID, "lazy_step_4", []byte(`[1]`)); err != nil {
			t.Fatal(err)
		}
		conformAppend(t, world, runID, worlds.EventTypeStepStarted, "lazy_step_4", nil)
		if step := get(t, runID, "lazy_step_4"); step.Status != worlds.StatusRunning || step.Attempt != 2 {
			t.Fatalf("restarted step = %+v", step)
		}
	})
	t.Run("lazy step_started then step_failed", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		if _, err := sdkTry(world, runID, worlds.EventTypeStepStarted, "lazy_step_fail", protocol.StepStartedData{StepName: "ghost-step", Attempt: 1, Input: []byte(`[1]`), Inline: true}); err != nil {
			t.Fatal(err)
		}
		conformAppend(t, world, runID, worlds.EventTypeStepFailed, "lazy_step_fail", protocol.StepResultData{Error: []byte(`[2,3]`)})
		if step := get(t, runID, "lazy_step_fail"); step.Status != worlds.StatusFailed || step.Attempt != 1 {
			t.Fatalf("failed step = %+v", step)
		}
	})
}

// SDK: packages/world-local/src/storage.test.ts > Storage > step terminal state validation > completed step > should reject step_started on completed step
// SDK: packages/world-local/src/storage.test.ts > Storage > step terminal state validation > completed step > should reject step_completed on already completed step
// SDK: packages/world-local/src/storage.test.ts > Storage > step terminal state validation > completed step > should reject step_failed on completed step
// SDK: packages/world-local/src/storage.test.ts > Storage > step terminal state validation > failed step > should reject step_started on failed step
// SDK: packages/world-local/src/storage.test.ts > Storage > step terminal state validation > failed step > should reject step_completed on failed step
// SDK: packages/world-local/src/storage.test.ts > Storage > step terminal state validation > failed step > should reject step_failed on already failed step
// SDK: packages/world-local/src/storage.test.ts > Storage > step terminal state validation > failed step > should reject step_retrying on failed step
// SDK: packages/world-local/src/storage.test.ts > Storage > step terminal state validation > step_retrying validation > should reject step_retrying on completed step
// SDK: packages/world-local/src/storage.test.ts > Storage > step_retrying event handling > should reject step_retrying on completed step
// SDK: packages/world-local/src/storage.test.ts > Storage > step_retrying event handling > should reject step_retrying on failed step
// SDK: packages/world-local/src/storage.test.ts > Storage > concurrent terminal state races > should reject step_started after concurrent step_completed
func conformSDKFinishedSteps(t *testing.T, world worlds.World) {
	finish := map[worlds.EventType]protocol.StepResultData{
		worlds.EventTypeStepCompleted: {Result: []byte(`[1]`)},
		worlds.EventTypeStepFailed:    {Error: []byte(`"Failed permanently"`)},
	}
	next := map[worlds.EventType]any{
		worlds.EventTypeStepStarted:   nil,
		worlds.EventTypeStepCompleted: protocol.StepResultData{Result: []byte(`[2]`)},
		worlds.EventTypeStepFailed:    protocol.StepResultData{Error: []byte(`"Should not work"`)},
		worlds.EventTypeStepRetrying:  protocol.StepResultData{Error: []byte(`"Retry attempt"`)},
	}
	for _, ended := range []worlds.EventType{worlds.EventTypeStepCompleted, worlds.EventTypeStepFailed} {
		for _, eventType := range []worlds.EventType{worlds.EventTypeStepStarted, worlds.EventTypeStepCompleted, worlds.EventTypeStepFailed, worlds.EventTypeStepRetrying} {
			t.Run(fmt.Sprintf("%s on a step after %s", eventType, ended), func(t *testing.T) {
				runID := sdkStartedRun(t, world)
				sdkStep(t, world, runID, "step_terminal", "test-step", []byte(`[]`))
				conformAppend(t, world, runID, ended, "step_terminal", finish[ended])
				_, err := sdkTry(world, runID, eventType, "step_terminal", next[eventType])
				conformExpect(t, err, worlds.ErrEntityConflict, string(eventType)+" on a finished step")
			})
		}
	}
}

// SDK: packages/world-local/src/storage.test.ts > Storage > step_retrying event handling > should set step status to pending and record error
// SDK: packages/world-local/src/storage.test.ts > Storage > step_retrying event handling > should increment attempt when step_started is called after step_retrying
// SDK: packages/world-local/src/storage.test.ts > Storage > event ordering validation > should reject step_completed before step_created
// SDK: packages/world-local/src/storage.test.ts > Storage > event ordering validation > should reject step_started before step_created
// SDK: packages/world-local/src/storage.test.ts > Storage > event ordering validation > should reject step_failed before step_created
// SDK: packages/world-local/src/storage.test.ts > Storage > event ordering validation > should allow step_completed without step_started (instant completion)
// SDK: packages/world-local/src/storage.test.ts > Storage > event ordering validation > should reject hook_disposed before hook_created
// SDK: packages/world-local/src/storage.test.ts > Storage > event ordering validation > should reject hook_received before hook_created
func conformSDKStepOrdering(t *testing.T, world worlds.World) {
	ctx := context.Background()
	get := func(t *testing.T, runID worlds.RunID, stepID worlds.StepID) worlds.Step {
		t.Helper()
		step, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: stepID})
		if err != nil {
			t.Fatal(err)
		}
		return step
	}
	t.Run("step_retrying", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		sdkStep(t, world, runID, "step_retry_1", "test-step", []byte(`[]`))
		conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_retry_1", nil)
		serialized := []byte(`[9,9,9]`)
		retryAfter := time.Now().Add(5 * time.Second).UTC()
		conformAppend(t, world, runID, worlds.EventTypeStepRetrying, "step_retry_1", protocol.StepResultData{Error: serialized, RetryAfter: new(protocol.Timestamp(retryAfter.UnixMilli()))})
		if step := get(t, runID, "step_retry_1"); step.Status != worlds.StatusPending || string(step.Error) != string(serialized) || step.RetryAfter == nil {
			t.Fatalf("retrying step = %+v", step)
		}
	})
	t.Run("attempt after a retry", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		sdkStep(t, world, runID, "step_retry_2", "test-step", []byte(`[]`))
		conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_retry_2", nil)
		if step := get(t, runID, "step_retry_2"); step.Attempt != 1 {
			t.Fatalf("first attempt = %d", step.Attempt)
		}
		conformAppend(t, world, runID, worlds.EventTypeStepRetrying, "step_retry_2", protocol.StepResultData{Error: []byte(`"Temporary failure"`)})
		conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_retry_2", nil)
		if step := get(t, runID, "step_retry_2"); step.Attempt != 2 {
			t.Fatalf("second attempt = %d", step.Attempt)
		}
	})
	for _, before := range []struct {
		eventType worlds.EventType
		data      any
	}{
		{worlds.EventTypeStepCompleted, protocol.StepResultData{Result: []byte(`[1]`)}},
		{worlds.EventTypeStepStarted, nil},
		{worlds.EventTypeStepFailed, protocol.StepResultData{Error: []byte(`"Failed"`)}},
	} {
		t.Run(string(before.eventType)+" before step_created", func(t *testing.T) {
			runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
			_, err := sdkTry(world, runID, before.eventType, "nonexistent_step", before.data)
			conformExpect(t, err, worlds.ErrStepNotFound, string(before.eventType)+" before step_created")
		})
	}
	t.Run("instant completion", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		sdkStep(t, world, runID, "instant_complete", "test-step", []byte(`[]`))
		conformAppend(t, world, runID, worlds.EventTypeStepCompleted, "instant_complete", protocol.StepResultData{Result: []byte(`[1]`)})
		if step := get(t, runID, "instant_complete"); step.Status != worlds.StatusCompleted {
			t.Fatalf("step = %+v", step)
		}
	})
	t.Run("hook events before hook_created", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		_, err := sdkTry(world, runID, worlds.EventTypeHookDisposed, "nonexistent_hook", nil)
		conformExpectType[*worlds.HookNotFoundError](t, err, "hook_disposed before hook_created")
		_, err = sdkTry(world, runID, worlds.EventTypeHookReceived, "nonexistent_hook_received", protocol.HookReceivedData{Payload: []byte(`{}`)})
		conformExpectType[*worlds.HookNotFoundError](t, err, "hook_received before hook_created")
	})
}

// SDK: packages/world-local/src/storage.test.ts > Storage > concurrent terminal state races > should reject concurrent step_completed for the same step
// SDK: packages/world-local/src/storage.test.ts > Storage > concurrent terminal state races > should reject concurrent step_failed for the same step
// SDK: packages/world-local/src/storage.test.ts > Storage > concurrent terminal state races > should reject concurrent wait_completed for the same wait
// SDK: packages/world-local/src/storage.test.ts > Storage > concurrent terminal state races > should reject concurrent hook_disposed for the same hook
// SDK: packages/world-local/src/storage.test.ts > Storage > concurrent entity-creation races > should reject concurrent step_created with the same correlationId
// SDK: packages/world-local/src/storage.test.ts > Storage > concurrent entity-creation races > should reject concurrent wait_created with the same correlationId
func conformSDKRaces(t *testing.T, world worlds.World) {
	// race runs two writes at once and returns their errors, the accepted
	// one's nil.
	race := func(first, second func() error) []error {
		errs := make([]error, 2)
		var group sync.WaitGroup
		group.Go(func() { errs[0] = first() })
		group.Go(func() { errs[1] = second() })
		group.Wait()
		return errs
	}
	write := func(runID worlds.RunID, eventType worlds.EventType, correlationID string, data any) func() error {
		return func() error {
			_, err := sdkTry(world, runID, eventType, correlationID, data)
			return err
		}
	}
	// loser returns the error of the one refused write.
	loser := func(t *testing.T, errs []error) error {
		t.Helper()
		var refused []error
		for _, err := range errs {
			if err != nil {
				refused = append(refused, err)
			}
		}
		if len(refused) != 1 {
			t.Fatalf("refused writes = %v, want one", errs)
		}
		return refused[0]
	}
	for _, eventType := range []worlds.EventType{worlds.EventTypeStepCompleted, worlds.EventTypeStepFailed} {
		t.Run("concurrent "+string(eventType), func(t *testing.T) {
			runID := sdkStartedRun(t, world)
			sdkStep(t, world, runID, "step_race", "test-step", []byte(`[]`))
			conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_race", nil)
			data := func(n int) protocol.StepResultData {
				if eventType == worlds.EventTypeStepCompleted {
					return protocol.StepResultData{Result: fmt.Appendf(nil, "[%d]", n)}
				}
				return protocol.StepResultData{Error: fmt.Appendf(nil, `"err%d"`, n)}
			}
			err := loser(t, race(write(runID, eventType, "step_race", data(1)), write(runID, eventType, "step_race", data(2))))
			conformExpect(t, err, worlds.ErrEntityConflict, "the losing "+string(eventType))
		})
	}
	t.Run("concurrent wait_completed", func(t *testing.T) {
		runID := sdkStartedRun(t, world)
		conformAppend(t, world, runID, worlds.EventTypeWaitCreated, "wait_race_1", protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(time.Date(2099, time.January, 1, 0, 0, 0, 0, time.UTC).UnixMilli())})
		// Only the run's orchestrator completes a wait, so the race is
		// between two of its in-band writes: one is fenced out.
		count := conformSnapshot(t, world, runID).SeqInBand
		complete := func() error {
			_, err := world.EventsCreate(context.Background(), worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCompleted, CorrelationID: "wait_race_1"}, InBand: true, ExpectedSeqInBand: new(count)})
			return err
		}
		err := loser(t, race(complete, complete))
		if !errors.Is(err, worlds.ErrEntityConflict) && !is[*worlds.InBandSupersededError](err) {
			t.Fatalf("the losing wait_completed = %v, want a conflict or InBandSupersededError", err)
		}
		if count := sdkCount(t, world, runID, worlds.EventTypeWaitCompleted); count != 1 {
			t.Fatalf("wait_completed events = %d, want 1", count)
		}
	})
	t.Run("concurrent hook_disposed", func(t *testing.T) {
		runID := sdkStartedRun(t, world)
		conformAppend(t, world, runID, worlds.EventTypeHookCreated, "hook_race_1", protocol.HookCreatedData{Token: "hook-race-token-1:" + string(runID)})
		err := loser(t, race(write(runID, worlds.EventTypeHookDisposed, "hook_race_1", nil), write(runID, worlds.EventTypeHookDisposed, "hook_race_1", nil)))
		if !errors.Is(err, worlds.ErrEntityConflict) && !is[*worlds.HookNotFoundError](err) {
			t.Fatalf("the losing hook_disposed = %v, want a conflict or HookNotFoundError", err)
		}
		if count := sdkCount(t, world, runID, worlds.EventTypeHookDisposed); count != 1 {
			t.Fatalf("hook_disposed events = %d, want 1", count)
		}
	})
	t.Run("concurrent step_created", func(t *testing.T) {
		runID := sdkStartedRun(t, world)
		err := loser(t, race(
			write(runID, worlds.EventTypeStepCreated, "step_dup_1", protocol.StepCreatedData{StepName: "test-step", Input: []byte(`[1]`)}),
			write(runID, worlds.EventTypeStepCreated, "step_dup_1", protocol.StepCreatedData{StepName: "test-step", Input: []byte(`[2]`)}),
		))
		conformExpect(t, err, worlds.ErrEntityConflict, "the losing step_created")
		if count := sdkCount(t, world, runID, worlds.EventTypeStepCreated); count != 1 {
			t.Fatalf("step_created events = %d, want 1", count)
		}
	})
	t.Run("concurrent wait_created", func(t *testing.T) {
		runID := sdkStartedRun(t, world)
		err := loser(t, race(
			write(runID, worlds.EventTypeWaitCreated, "wait_dup_1", protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(time.Date(2099, time.January, 1, 0, 0, 0, 0, time.UTC).UnixMilli())}),
			write(runID, worlds.EventTypeWaitCreated, "wait_dup_1", protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(time.Date(2099, time.January, 2, 0, 0, 0, 0, time.UTC).UnixMilli())}),
		))
		conformExpect(t, err, worlds.ErrEntityConflict, "the losing wait_created")
		if count := sdkCount(t, world, runID, worlds.EventTypeWaitCreated); count != 1 {
			t.Fatalf("wait_created events = %d, want 1", count)
		}
	})
}

// SDK: packages/world-local/src/storage.test.ts > Storage > terminal-run step_started fencing > %s > rejects restarting a running step but accepts %s
// SDK: packages/world-local/src/storage.test.ts > Storage > allowed operations on terminal runs > should allow step_completed on completed run for in-progress step
// SDK: packages/world-local/src/storage.test.ts > Storage > allowed operations on terminal runs > should allow step_failed on completed run for in-progress step
// SDK: packages/world-local/src/storage.test.ts > Storage > allowed operations on terminal runs > should auto-delete hooks when run completes (world-local specific behavior)
// SDK: packages/world-local/src/storage.test.ts > Storage > disallowed operations on terminal runs > should reject step_created on completed run
// SDK: packages/world-local/src/storage.test.ts > Storage > disallowed operations on terminal runs > should reject step_started on completed run for pending step
// SDK: packages/world-local/src/storage.test.ts > Storage > disallowed operations on terminal runs > should reject hook_created on completed run
// SDK: packages/world-local/src/storage.test.ts > Storage > disallowed operations on terminal runs > should reject attr_set on completed run
// SDK: packages/world-local/src/storage.test.ts > Storage > disallowed operations on terminal runs > should reject step_created on failed run
// SDK: packages/world-local/src/storage.test.ts > Storage > disallowed operations on terminal runs > should reject step_created on cancelled run
// SDK: packages/world-local/src/storage.test.ts > Storage > disallowed operations on terminal runs > should reject hook_created on failed run
// SDK: packages/world-local/src/storage.test.ts > Storage > disallowed operations on terminal runs > should reject hook_created on cancelled run
// SDK: packages/world-local/src/storage.test.ts > Storage > disallowed operations on terminal runs > should reject hook_received on a completed run
// SDK: packages/world-local/src/storage.test.ts > Storage > run cancellation with in-flight entities > should allow in-progress step to complete after run cancelled
// SDK: packages/world-local/src/storage.test.ts > Storage > run cancellation with in-flight entities > should reject step_created after run cancelled
// SDK: packages/world-local/src/storage.test.ts > Storage > run cancellation with in-flight entities > should reject step_started for pending step after run cancelled
func conformSDKFinishedRunSteps(t *testing.T, world worlds.World) {
	ctx := context.Background()
	ends := map[worlds.EventType]any{
		worlds.EventTypeRunCompleted: protocol.RunCompletedData{Output: []byte(`[3]`)},
		worlds.EventTypeRunFailed:    protocol.RunFailedData{Error: []byte(`"run failed"`)},
		worlds.EventTypeRunCancelled: nil,
	}
	endings := []worlds.EventType{worlds.EventTypeRunCompleted, worlds.EventTypeRunFailed, worlds.EventTypeRunCancelled}
	getStep := func(t *testing.T, runID worlds.RunID, stepID worlds.StepID) worlds.Step {
		t.Helper()
		step, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: stepID})
		if err != nil {
			t.Fatal(err)
		}
		return step
	}
	for _, end := range endings {
		for _, settle := range []struct {
			eventType worlds.EventType
			data      protocol.StepResultData
			status    worlds.Status
		}{
			{worlds.EventTypeStepCompleted, protocol.StepResultData{Result: []byte(`[1]`)}, worlds.StatusCompleted},
			{worlds.EventTypeStepFailed, protocol.StepResultData{Error: []byte(`"step failed"`)}, worlds.StatusFailed},
		} {
			t.Run(fmt.Sprintf("%s then a restart and %s", end, settle.eventType), func(t *testing.T) {
				runID := sdkStartedRun(t, world)
				sdkStep(t, world, runID, "step_in_progress", "test-step", []byte(`[]`))
				conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_in_progress", nil)
				started := getStep(t, runID, "step_in_progress")
				if started.Status != worlds.StatusRunning {
					t.Fatalf("started step = %+v", started)
				}
				conformAppend(t, world, runID, end, "", ends[end])
				ended, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID})
				if err != nil {
					t.Fatal(err)
				}
				before := conformAllEvents(t, world, runID)
				_, err = sdkTry(world, runID, worlds.EventTypeStepStarted, "step_in_progress", nil)
				conformExpectType[*worlds.RunExpiredError](t, err, "restarting a running step of a finished run")
				if step := getStep(t, runID, "step_in_progress"); step.Status != started.Status || step.Attempt != started.Attempt || !step.UpdatedAt.Equal(started.UpdatedAt) {
					t.Fatalf("step after a refused restart = %+v, want %+v", step, started)
				}
				if after := conformAllEvents(t, world, runID); len(after) != len(before) {
					t.Fatalf("events after a refused restart = %d, want %d", len(after), len(before))
				}
				conformAppend(t, world, runID, settle.eventType, "step_in_progress", settle.data)
				if step := getStep(t, runID, "step_in_progress"); step.Status != settle.status || step.Attempt != started.Attempt {
					t.Fatalf("settled step = %+v", step)
				}
				if run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID}); err != nil || run.Status != ended.Status || !run.UpdatedAt.Equal(ended.UpdatedAt) {
					t.Fatalf("run after the step settled = %+v, want %+v (err %v)", run, ended, err)
				}
				after := conformAllEvents(t, world, runID)
				if last := after[len(after)-1]; len(after) != len(before)+1 || last.EventType != settle.eventType || last.CorrelationID != "step_in_progress" {
					t.Fatalf("events after the step settled = %v", sdkTypes(after))
				}
			})
		}
	}
	for _, settle := range []worlds.EventType{worlds.EventTypeStepCompleted, worlds.EventTypeStepFailed} {
		for _, end := range []worlds.EventType{worlds.EventTypeRunCompleted, worlds.EventTypeRunCancelled} {
			t.Run(fmt.Sprintf("%s of a running step after %s", settle, end), func(t *testing.T) {
				runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
				sdkStep(t, world, runID, "step_in_progress", "test-step", []byte(`[]`))
				conformAppend(t, world, runID, worlds.EventTypeStepStarted, "step_in_progress", nil)
				conformAppend(t, world, runID, end, "", ends[end])
				data := protocol.StepResultData{Result: []byte(`[1]`)}
				want := worlds.StatusCompleted
				if settle == worlds.EventTypeStepFailed {
					data, want = protocol.StepResultData{Error: []byte(`"step failed"`)}, worlds.StatusFailed
				}
				conformAppend(t, world, runID, settle, "step_in_progress", data)
				if step := getStep(t, runID, "step_in_progress"); step.Status != want {
					t.Fatalf("step = %+v", step)
				}
			})
		}
	}
	t.Run("hooks end with the run", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		conformAppend(t, world, runID, worlds.EventTypeHookCreated, "hook_auto_delete", protocol.HookCreatedData{Token: "test-token-auto-delete:" + string(runID)})
		if _, err := world.HooksGet(ctx, worlds.HooksGetInput{HookID: "hook_auto_delete"}); err != nil {
			t.Fatal(err)
		}
		conformAppend(t, world, runID, worlds.EventTypeRunCompleted, "", ends[worlds.EventTypeRunCompleted])
		_, err := world.HooksGet(ctx, worlds.HooksGetInput{HookID: "hook_auto_delete"})
		conformExpectType[*worlds.HookNotFoundError](t, err, "hook of a completed run")
	})
	for _, end := range endings {
		t.Run("creations after "+string(end), func(t *testing.T) {
			runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
			sdkStep(t, world, runID, "pending_step", "test-step", []byte(`[]`))
			conformAppend(t, world, runID, end, "", ends[end])
			_, err := sdkTry(world, runID, worlds.EventTypeStepCreated, "new_step", protocol.StepCreatedData{StepName: "test-step", Input: []byte(`[]`)})
			conformExpectType[*worlds.RunExpiredError](t, err, "step_created after "+string(end))
			_, err = sdkTry(world, runID, worlds.EventTypeHookCreated, "new_hook", protocol.HookCreatedData{Token: "new-token:" + string(runID)})
			conformExpectType[*worlds.RunExpiredError](t, err, "hook_created after "+string(end))
			_, err = sdkTry(world, runID, worlds.EventTypeStepStarted, "pending_step", nil)
			conformExpectType[*worlds.RunExpiredError](t, err, "step_started of a pending step after "+string(end))
			phase := "too-late"
			_, err = sdkTry(world, runID, worlds.EventTypeAttrSet, "attr_after_complete", protocol.AttrSetData{Changes: []protocol.AttributeChange{{Key: "phase", Value: &phase}}, Writer: protocol.AttributeWriter{Type: worlds.AttributeWriterWorkflow}})
			conformExpectType[*worlds.RunExpiredError](t, err, "attr_set after "+string(end))
		})
	}
	t.Run("hook_received after the run completed", func(t *testing.T) {
		runID := sdkRun(t, world, "test-workflow", []byte(`[]`))
		conformAppend(t, world, runID, worlds.EventTypeHookCreated, "hook_before_complete", protocol.HookCreatedData{Token: "token-before-complete:" + string(runID)})
		conformAppend(t, world, runID, worlds.EventTypeRunCompleted, "", ends[worlds.EventTypeRunCompleted])
		_, err := sdkTry(world, runID, worlds.EventTypeHookReceived, "hook_before_complete", protocol.HookReceivedData{Payload: []byte(`{}`)})
		conformExpectType[*worlds.HookNotFoundError](t, err, "hook_received after the run completed")
	})
}
