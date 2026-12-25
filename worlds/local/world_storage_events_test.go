package localworld

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// TestEventsListCursor checks an events page's cursor is "key:" and its last
// event's ID, and that a bare event ID and a "<time>|<event ID>" cursor name
// the same position. A cursor that names no event starts from the first.
func TestEventsListCursor(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	appendEvent(t, world, runID, worlds.EventTypeWaitCreated, "wait_a", waitData)
	first, err := world.EventsList(ctx, worlds.EventsListParams{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 1}})
	if err != nil || len(first.Data) != 1 || !first.HasMore {
		t.Fatalf("first page = %#v err=%v", first, err)
	}
	id := string(worlds.EventIDForSlot(1))
	if first.Cursor != "key:"+id {
		t.Fatalf("cursor = %q, want key:%s", first.Cursor, id)
	}
	for _, cursor := range []string{first.Cursor, id, "2026-01-02T03:04:05.006Z|" + id} {
		page, err := world.EventsList(ctx, worlds.EventsListParams{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 1, Cursor: cursor}})
		if err != nil || len(page.Data) != 1 || page.Data[0].EventID != worlds.EventIDForSlot(2) {
			t.Fatalf("page after %q = %#v err=%v", cursor, page, err)
		}
		correlated, err := world.EventsListByCorrelationID(ctx, worlds.EventsListByCorrelationIDParams{RunID: runID, CorrelationID: "wait_a", Pagination: worlds.PaginationOptions{Cursor: cursor}})
		if err != nil || len(correlated.Data) != 1 || correlated.Cursor != "key:"+string(worlds.EventIDForSlot(3)) {
			t.Fatalf("correlated page after %q = %#v err=%v", cursor, correlated, err)
		}
	}
	restarted, err := world.EventsList(ctx, worlds.EventsListParams{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 1, Cursor: "not-a-cursor"}})
	if err != nil || len(restarted.Data) != 1 || restarted.Data[0].EventID != worlds.EventIDForSlot(1) {
		t.Fatalf("page after an invalid cursor = %#v err=%v", restarted, err)
	}
	// A write's SinceCursor takes a page's cursor too.
	since, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_b", Data: waitData}, SinceCursor: "key:" + string(worlds.EventIDForSlot(2))})
	if err != nil || len(since.Events) != 1 || since.Events[0].CorrelationID != "wait_a" {
		t.Fatalf("SinceCursor delta = %#v err=%v", since.Events, err)
	}
}

// TestUnsafeIDsAreRefused checks an ID holding ".", "/", "\", or a NUL byte
// is refused wherever a caller supplies one.
func TestUnsafeIDsAreRefused(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	calls := map[string]func() error{
		"create run": func() error {
			_, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: "wrun_a.b", WorkflowName: "storage"})
			return err
		},
		"append to run": func() error {
			_, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: "wrun/a", Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}})
			return err
		},
		"append correlation": func() error {
			_, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: `wait\a`, Data: waitData}})
			return err
		},
		"create hook": func() error {
			_, err := claimToken(world, runID, "hook.a", "token", worlds.DataHookCreated{}, worlds.EventsCreateParams{})
			return err
		},
		"batch correlation": func() error {
			_, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchParams{RunID: runID, Events: []worlds.EventsCreateRequest{{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait\x00a", Data: waitData}}})
			return err
		},
		"get run": func() error {
			_, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: "../wrun"})
			return err
		},
		"get step": func() error {
			_, err := world.StepsGet(ctx, worlds.StepsGetParams{RunID: runID, StepID: "step/a"})
			return err
		},
		"list steps": func() error {
			_, err := world.StepsList(ctx, worlds.StepsListParams{RunID: "wrun.a"})
			return err
		},
		"get hook": func() error {
			_, err := world.HooksGet(ctx, worlds.HooksGetParams{HookID: "hook/a"})
			return err
		},
		"get event": func() error {
			_, err := world.EventsGet(ctx, worlds.EventsGetParams{RunID: runID, EventID: "evnt.1"})
			return err
		},
		"list events": func() error {
			_, err := world.EventsList(ctx, worlds.EventsListParams{RunID: "wrun.a"})
			return err
		},
		"list correlated events": func() error {
			_, err := world.EventsListByCorrelationID(ctx, worlds.EventsListByCorrelationIDParams{RunID: runID, CorrelationID: "a.b"})
			return err
		},
	}
	for name, call := range calls {
		if err := call(); !errors.Is(err, worlds.ErrEventInvalid) {
			t.Errorf("%s = %v, want ErrEventInvalid", name, err)
		}
	}
	if page, err := world.EventsList(ctx, worlds.EventsListParams{RunID: runID}); err != nil || len(page.Data) != 2 {
		t.Fatalf("refused writes left %d events err=%v", len(page.Data), err)
	}
}

// TestTimesAreMilliseconds checks the World records times to the
// millisecond, its own clock's and an in-band write's OccurredAt.
func TestTimesAreMilliseconds(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	whole := func(name string, at time.Time) {
		t.Helper()
		if at.IsZero() || !at.Equal(at.Truncate(time.Millisecond)) {
			t.Fatalf("%s = %s, want a whole millisecond", name, at.Format(time.RFC3339Nano))
		}
	}
	run, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: runID})
	if err != nil {
		t.Fatal(err)
	}
	whole("run CreatedAt", run.CreatedAt)
	whole("run StartedAt", *run.StartedAt)
	occurred := time.Now().Add(-time.Minute).UTC().Truncate(time.Millisecond)
	one := 1
	written, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_a", Data: jsonData(worlds.EventTypeStepCreated, `{"stepName":"a"}`), OccurredAt: occurred.Add(400 * time.Microsecond)}, InBand: true, ExpectedSeqInBand: one})
	if err != nil || !written.CreatedAt.Equal(occurred) {
		t.Fatalf("in-band CreatedAt = %v err=%v, want %v", written.CreatedAt, err, occurred)
	}
	step, err := world.StepsGet(ctx, worlds.StepsGetParams{RunID: runID, StepID: "step_a"})
	if err != nil || !step.CreatedAt.Equal(occurred) {
		t.Fatalf("step CreatedAt = %v err=%v, want %v", step.CreatedAt, err, occurred)
	}
	steps, err := world.StepsList(ctx, worlds.StepsListParams{RunID: runID})
	if err != nil || steps.Cursor != occurred.Format("2006-01-02T15:04:05.000Z")+"|step_a" {
		t.Fatalf("steps cursor = %q err=%v", steps.Cursor, err)
	}
}

// TestForceClaimedDeliveryNamesTheTokensOwner checks a delivery to a hook
// whose token was taken by force is redirected to the hook that holds the
// token now, with the token, however many times it was taken since.
func TestForceClaimedDeliveryNamesTheTokensOwner(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	first, second, third := startedRun(t, world), startedRun(t, world), startedRun(t, world)
	if _, err := claimToken(world, first, "hook_first", "shared-token", worlds.DataHookCreated{}, worlds.EventsCreateParams{}); err != nil {
		t.Fatal(err)
	}
	if _, err := claimToken(world, second, "hook_second", "shared-token", worlds.DataHookCreated{Force: true}, worlds.EventsCreateParams{}); err != nil {
		t.Fatal(err)
	}
	deliver := func(runID worlds.RunID, hookID string) error {
		data, _ := worlds.MarshalEventData(worlds.EventTypeHookReceived, worlds.DataHookReceived{Payload: []byte("payload"), WorkflowName: "storage", Token: "shared-token"})
		_, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookReceived, CorrelationID: hookID, Data: data}})
		return err
	}
	redirect, ok := errors.AsType[*worlds.HookForceClaimedError](deliver(first, "hook_first"))
	if !ok || redirect.Token != "shared-token" || redirect.RunID != second || redirect.HookID != "hook_second" {
		t.Fatalf("delivery to the first hook = %#v", redirect)
	}
	if _, err := claimToken(world, third, "hook_third", "shared-token", worlds.DataHookCreated{Force: true}, worlds.EventsCreateParams{}); err != nil {
		t.Fatal(err)
	}
	for runID, hookID := range map[worlds.RunID]string{first: "hook_first", second: "hook_second"} {
		redirect, ok := errors.AsType[*worlds.HookForceClaimedError](deliver(runID, hookID))
		if !ok || redirect.Token != "shared-token" || redirect.RunID != third || redirect.HookID != "hook_third" {
			t.Fatalf("delivery to %s = %#v, want a redirect to the third hook", hookID, redirect)
		}
	}
	// Once the token is free, the redirect names the hook that took it.
	appendEvent(t, world, third, worlds.EventTypeHookDisposed, "hook_third", nil)
	redirect, ok = errors.AsType[*worlds.HookForceClaimedError](deliver(first, "hook_first"))
	if !ok || redirect.Token != "shared-token" || redirect.RunID != second || redirect.HookID != "hook_second" {
		t.Fatalf("delivery after the token was released = %#v", redirect)
	}
}

// TestTokenKeepsItsRetentionFromTheClaim checks a token's row holds its
// hook's retention from the claim on, and that the token is held while its
// run is unfinished whatever the retention, then until the retention ends.
func TestTokenKeepsItsRetentionFromTheClaim(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	retained, lapsed, other := startedRun(t, world), startedRun(t, world), startedRun(t, world)
	until := time.Now().Add(time.Hour).UTC().Truncate(time.Millisecond)
	if _, err := claimToken(world, retained, "hook_retained", "retained-token", worlds.DataHookCreated{TokenRetentionUntil: &until}, worlds.EventsCreateParams{}); err != nil {
		t.Fatal(err)
	}
	if stored := scalar[int64](t, world, "SELECT retention_until FROM hook_tokens WHERE token = 'retained-token'"); stored != until.UnixMilli() {
		t.Fatalf("retention_until = %d, want %d", stored, until.UnixMilli())
	}
	// A retention that passes while the run is unfinished releases nothing.
	soon := time.Now().Add(20 * time.Millisecond).UTC()
	if _, err := claimToken(world, lapsed, "hook_lapsed", "lapsed-token", worlds.DataHookCreated{TokenRetentionUntil: &soon}, worlds.EventsCreateParams{}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(40 * time.Millisecond)
	conflict, err := claimToken(world, other, "hook_other_a", "lapsed-token", worlds.DataHookCreated{}, worlds.EventsCreateParams{})
	if err != nil || conflict.EventType != worlds.EventTypeHookConflict {
		t.Fatalf("claim of an unfinished run's token = %#v err=%v", conflict, err)
	}
	if hook, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenParams{Token: "lapsed-token"}); err != nil || hook.HookID != "hook_lapsed" {
		t.Fatalf("unfinished run's hook by token = %#v err=%v", hook, err)
	}
	// A start hook's token row holds its retention too.
	started := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: started, WorkflowName: "storage", StartHook: &worlds.StartHook{Token: "start-token", TokenRetentionUntil: &until}}); err != nil {
		t.Fatal(err)
	}
	if stored := scalar[int64](t, world, "SELECT retention_until FROM hook_tokens WHERE token = 'start-token'"); stored != until.UnixMilli() {
		t.Fatalf("start hook retention_until = %d, want %d", stored, until.UnixMilli())
	}
	// Once the runs finish, a lapsed token is free and a retained one held.
	appendEvent(t, world, retained, worlds.EventTypeRunCancelled, "", nil)
	appendEvent(t, world, lapsed, worlds.EventTypeRunCancelled, "", nil)
	if claimed, err := claimToken(world, other, "hook_other_b", "lapsed-token", worlds.DataHookCreated{}, worlds.EventsCreateParams{}); err != nil || claimed.EventType != worlds.EventTypeHookCreated {
		t.Fatalf("claim of a finished run's lapsed token = %#v err=%v", claimed, err)
	}
	if conflict, err := claimToken(world, other, "hook_other_c", "retained-token", worlds.DataHookCreated{}, worlds.EventsCreateParams{}); err != nil || conflict.EventType != worlds.EventTypeHookConflict {
		t.Fatalf("claim of a retained token = %#v err=%v", conflict, err)
	}
	if hook, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenParams{Token: "retained-token"}); err != nil || hook.HookID != "hook_retained" {
		t.Fatalf("retained hook by token = %#v err=%v", hook, err)
	}
}

// TestNewRunsAreMintedAtTheirCapabilities checks a new run, created or
// started without its run_created, records the spec version the World's
// capabilities mint: locks.
func TestNewRunsAreMintedAtTheirCapabilities(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	if minted := worlds.MintedSpecVersion(world.Capabilities()); minted != worlds.SpecVersionLocks {
		t.Fatalf("minted spec version = %d, want %d", minted, worlds.SpecVersionLocks)
	}
	created := startedRun(t, world)
	started := worlds.NewRunID()
	data, _ := worlds.MarshalEventData(worlds.EventTypeRunCreated, worlds.DataRunCreated{WorkflowName: "storage", DeploymentID: "storage", Input: []byte(`[]`)})
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: started, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted, Data: data}}); err != nil {
		t.Fatal(err)
	}
	for _, runID := range []worlds.RunID{created, started} {
		run, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: runID})
		if err != nil || run.SpecVersion != worlds.SpecVersionLocks {
			t.Fatalf("run spec version = %d err=%v, want %d", run.SpecVersion, err, worlds.SpecVersionLocks)
		}
		first, err := world.EventsGet(ctx, worlds.EventsGetParams{RunID: runID, EventID: worlds.EventIDForSlot(1)})
		if err != nil || first.SpecVersion != worlds.SpecVersionLocks {
			t.Fatalf("run_created spec version = %d err=%v", first.SpecVersion, err)
		}
	}
}

// TestConsumedThroughIsKeptInBand checks an in-band write's ConsumedThrough,
// alone or in a batch, is stored on its event and read back, and an
// out-of-band write's is dropped.
func TestConsumedThroughIsKeptInBand(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	through := uint64(2)
	single := worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_a", Data: waitData, ConsumedThrough: &through}
	written, err := writeInBand(t, world, runID, single)
	if err != nil {
		t.Fatal(err)
	}
	outOfBand := single
	outOfBand.CorrelationID = "wait_b"
	unfenced := appendWith(t, world, runID, outOfBand)
	batch, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchParams{RunID: runID, InBand: true, ExpectedSeqInBand: seqInBand(t, world, runID), Events: []worlds.EventsCreateRequest{{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_c", Data: waitData, ConsumedThrough: &through}}})
	if err != nil || batch.Results[0].Err != nil {
		t.Fatalf("batch = %+v err=%v", batch, err)
	}
	for eventID, want := range map[worlds.EventID]*uint64{written.EventID: &through, unfenced.EventID: nil, batch.Results[0].EventID: &through} {
		event, err := world.EventsGet(ctx, worlds.EventsGetParams{RunID: runID, EventID: eventID})
		if err != nil || (event.ConsumedThrough == nil) != (want == nil) || want != nil && *event.ConsumedThrough != *want {
			t.Fatalf("event %s ConsumedThrough = %v err=%v, want %v", eventID, event.ConsumedThrough, err, want)
		}
	}
	page, err := world.EventsList(ctx, worlds.EventsListParams{RunID: runID})
	if err != nil || page.Data[2].ConsumedThrough == nil || *page.Data[2].ConsumedThrough != through {
		t.Fatalf("listed event = %+v err=%v", page.Data[2], err)
	}
}

// TestInBandBatchStopsAtARefusedOutcome checks an in-band batch refuses
// every event after an outcome it refused, whatever its correlation ID,
// while an out-of-band batch refuses only the outcome's own.
func TestInBandBatchStopsAtARefusedOutcome(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	events := []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_before", Data: waitData},
		{EventType: worlds.EventTypeStepCompleted, CorrelationID: "step_missing", Data: jsonData(worlds.EventTypeStepCompleted, `{}`)},
		{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_after", Data: waitData},
	}
	fenced, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchParams{RunID: runID, InBand: true, ExpectedSeqInBand: seqInBand(t, world, runID), Events: events})
	if err != nil || fenced.Results[0].Err != nil || fenced.Results[1].Err == nil || !errors.Is(fenced.Results[2].Err, worlds.ErrStepNotStartable) || fenced.Allocated != 1 {
		t.Fatalf("in-band batch = %+v err=%v", fenced, err)
	}
	for index := range events {
		events[index].CorrelationID += "_unfenced"
	}
	unfenced, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchParams{RunID: runID, Events: events})
	if err != nil || unfenced.Results[1].Err == nil || unfenced.Results[2].Err != nil || unfenced.Allocated != 0 {
		t.Fatalf("out-of-band batch = %+v err=%v", unfenced, err)
	}
}

// writeInBand writes event to the run in band, fenced at the run's current
// in-band position.
func writeInBand(t *testing.T, world *World, runID worlds.RunID, event worlds.EventsCreateRequest) (worlds.EventResult, error) {
	t.Helper()
	return world.EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: runID, Event: event, InBand: true, ExpectedSeqInBand: seqInBand(t, world, runID)})
}

// appendWith writes event to the run out of band.
func appendWith(t *testing.T, world *World, runID worlds.RunID, event worlds.EventsCreateRequest) worlds.EventResult {
	t.Helper()
	result, err := world.EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: runID, Event: event})
	if err != nil {
		t.Fatalf("%s %s: %v", event.EventType, event.CorrelationID, err)
	}
	return result
}

// seqInBand returns the run's current in-band position.
func seqInBand(t *testing.T, world *World, runID worlds.RunID) int {
	t.Helper()
	page, err := world.EventsList(context.Background(), worlds.EventsListParams{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 1}})
	if err != nil {
		t.Fatal(err)
	}
	return page.Snapshot.SeqInBand
}

// callEvent returns an event of eventType whose Data is value in JSON.
func callEvent(t *testing.T, eventType worlds.EventType, correlationID string, value any) worlds.EventsCreateRequest {
	t.Helper()
	return worlds.EventsCreateRequest{EventType: eventType, CorrelationID: correlationID, Data: eventData(t, eventType, value)}
}

func TestEventsReportTheRunsEventCeiling(t *testing.T) {
	for _, test := range []struct {
		env  string
		want int
	}{{"", worlds.DefaultMaxEventsPerRun}, {"100", 100}, {"none", worlds.DefaultMaxEventsPerRun}, {"0", worlds.DefaultMaxEventsPerRun}} {
		t.Setenv("WORKFLOW_MAX_EVENTS", test.env)
		world := storageWorld(t, Config{})
		runID := worlds.NewRunID()
		created, err := world.EventsCreateRun(context.Background(), worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "storage"})
		if err != nil || created.MaxEvents == nil || *created.MaxEvents != test.want {
			t.Fatalf("WORKFLOW_MAX_EVENTS %q: run_created = %+v err = %v, want MaxEvents %d", test.env, created, err, test.want)
		}
		if started := appendEvent(t, world, runID, worlds.EventTypeRunStarted, "", nil); started.MaxEvents == nil || *started.MaxEvents != test.want {
			t.Fatalf("WORKFLOW_MAX_EVENTS %q: run_started MaxEvents = %v, want %d", test.env, started.MaxEvents, test.want)
		}
		page, err := world.EventsList(context.Background(), worlds.EventsListParams{RunID: runID})
		if err != nil || page.MaxEvents == nil || *page.MaxEvents != test.want {
			t.Fatalf("WORKFLOW_MAX_EVENTS %q: page MaxEvents = %v err = %v, want %d", test.env, page.MaxEvents, err, test.want)
		}
		missing, err := world.EventsList(context.Background(), worlds.EventsListParams{RunID: worlds.NewRunID()})
		if err != nil || missing.MaxEvents != nil {
			t.Fatalf("missing run's page MaxEvents = %v err = %v, want none", missing.MaxEvents, err)
		}
	}
}

func TestSinceCursorPastTheLogDoesNotPanic(t *testing.T) {
	ctx := context.Background()
	world := callWorld(t)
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
	world := callWorld(t)
	runID := runCorrelation
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "w"}); err != nil {
		t.Fatal(err)
	}
	for _, event := range []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeRunStarted},
		{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_a", Data: jsonData(worlds.EventTypeStepCreated, `{"stepName":"a"}`)},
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
	world := callWorld(t)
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
	world := callWorld(t)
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
		{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_a", Data: jsonData(worlds.EventTypeWaitCreated, `{"resumeAt":"2030-01-01T00:00:00Z"}`), ConsumedThrough: through(2)},
		{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_b", Data: jsonData(worlds.EventTypeWaitCreated, `{"resumeAt":"2030-01-01T00:00:00Z"}`)},
	}})
	if err != nil || batch.Allocated != 2 {
		t.Fatalf("batch = %+v, %v", batch, err)
	}
	// An out-of-band write keeps none.
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_c", Data: jsonData(worlds.EventTypeWaitCreated, `{"resumeAt":"2030-01-01T00:00:00Z"}`), ConsumedThrough: through(4)}}); err != nil {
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
	world := callWorld(t)
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "w"}); err != nil {
		t.Fatal(err)
	}
	count := 1
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}, InBand: true, ExpectedSeqInBand: count}); err != nil {
		t.Fatal(err)
	}
	events := []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_a", Data: jsonData(worlds.EventTypeWaitCreated, `{"resumeAt":"2030-01-01T00:00:00Z"}`)},
		// A step that was never created: its outcome is refused...
		{EventType: worlds.EventTypeStepCompleted, CorrelationID: "step_missing", Data: jsonData(worlds.EventTypeStepCompleted, `{"result":null}`)},
		// ...and so is every item behind it, whatever its entity.
		{EventType: worlds.EventTypeStepStarted, CorrelationID: "step_next", Data: jsonData(worlds.EventTypeStepStarted, `{"stepName":"next","input":null}`)},
		{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_b", Data: jsonData(worlds.EventTypeWaitCreated, `{"resumeAt":"2030-01-01T00:00:00Z"}`)},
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
		if !errors.Is(item.Err, worlds.ErrStepNotStartable) {
			t.Fatalf("item behind the refused outcome = %v, want ErrStepNotStartable", item.Err)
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
	world := callWorld(t)
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "w"}); err != nil {
		t.Fatal(err)
	}
	run, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: runID})
	if want := worlds.MintedSpecVersion(world.Capabilities()); err != nil || run.SpecVersion != want || want != worlds.SpecVersionLocks {
		t.Fatalf("run spec version = %d, %v, want %d", run.SpecVersion, err, worlds.SpecVersionLocks)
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

// jsonData returns event Data of eventType from its JSON view.
func jsonData(eventType worlds.EventType, text string) []byte {
	data, err := worlds.EventDataFromJSON(eventType, []byte(text))
	if err != nil {
		panic(err)
	}
	return data
}

// TestEventDataThatIsNotCBORIsRefused checks event data the core cannot
// decode is refused as invalid, with a message naming the event.
func TestEventDataThatIsNotCBORIsRefused(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "wf", Input: []byte("123")}); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		data []byte
		want string
	}{
		{[]byte(`{"stepName":"x"}`), "workflow: event is invalid: step_created data: not valid CBOR: "},
		{[]byte{0xa0}, "workflow: event is invalid: step_created data: missing field `stepName`"},
	} {
		_, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_1", Data: test.data}})
		if !errors.Is(err, worlds.ErrEventInvalid) || !strings.HasPrefix(err.Error(), test.want) {
			t.Errorf("data %q: err = %v, want %q", test.data, err, test.want)
		}
	}
	_, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchParams{RunID: runID, Events: []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_1", Data: []byte{0xa1, 0x68, 's', 't', 'e', 'p', 'N', 'a', 'm', 'e', 0x61, 'x'}},
		{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_2", Data: []byte(`{"stepName":"x"}`)},
	}})
	if want := "workflow: event is invalid: step_created data of the batch's event 1: not valid CBOR: "; !errors.Is(err, worlds.ErrEventInvalid) || !strings.HasPrefix(err.Error(), want) {
		t.Errorf("batch: err = %v, want %q", err, want)
	}
}

// SDK: packages/world-local/src/storage.test.ts > Storage > path traversal prevention (VULN-916) > rejects traversal runId on events.create: ${JSON.stringify(runId)}
// SDK: packages/world-local/src/storage.test.ts > Storage > path traversal prevention (VULN-916) > rejects traversal runId on runs.get: ${JSON.stringify(runId)}
// SDK: packages/world-local/src/storage.test.ts > Storage > path traversal prevention (VULN-916) > rejects traversal runId on steps.list: ${JSON.stringify(runId)}
// SDK: packages/world-local/src/storage.test.ts > Storage > path traversal prevention (VULN-916) > rejects traversal runId on events.list: ${JSON.stringify(runId)}
// SDK: packages/world-local/src/storage.test.ts > Storage > path traversal prevention (VULN-916) > rejects traversal stepId on steps.get
// SDK: packages/world-local/src/storage.test.ts > Storage > path traversal prevention (VULN-916) > rejects traversal correlationId on events.create
// SDK: packages/world-local/src/storage.test.ts > Storage > path traversal prevention (VULN-916) > rejects empty correlationId on step_created
// SDK: packages/world-local/src/storage.test.ts > Storage > path traversal prevention (VULN-916) > rejects empty correlationId on hook_created
// SDK: packages/world-local/src/storage.test.ts > Storage > path traversal prevention (VULN-916) > rejects empty correlationId on wait_created
// SDK: packages/world-local/src/storage.test.ts > Storage > path traversal prevention (VULN-916) > rejects traversal hookId on hooks.get
func TestSDKTraversalIDsAreRefused(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	refused := func(t *testing.T, label string, err error) {
		t.Helper()
		if !errors.Is(err, worlds.ErrEventInvalid) || !strings.Contains(err.Error(), "unsafe") {
			t.Errorf("%s = %v, want an unsafe ID refused as ErrEventInvalid", label, err)
		}
	}
	for _, id := range []worlds.RunID{"../../../package", "../runs/wrun_01ARZ3NDEKTSV4RRFFQ69G5FAV", "../nonexistent/wrun_01ARZ3NDEKTSV4RRFFQ69G5FAV", "a/b", `a\b`, ".hidden", ".locks"} {
		_, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: id, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}})
		refused(t, fmt.Sprintf("run_started of %q", id), err)
		_, err = world.RunsGet(ctx, worlds.RunsGetParams{RunID: id})
		refused(t, fmt.Sprintf("RunsGet %q", id), err)
		_, err = world.StepsList(ctx, worlds.StepsListParams{RunID: id})
		refused(t, fmt.Sprintf("StepsList %q", id), err)
		_, err = world.EventsList(ctx, worlds.EventsListParams{RunID: id})
		refused(t, fmt.Sprintf("EventsList %q", id), err)
	}
	runID := startedRun(t, world)
	_, err := world.StepsGet(ctx, worlds.StepsGetParams{RunID: runID, StepID: "../escape"})
	refused(t, "StepsGet ../escape", err)
	_, err = world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepStarted, CorrelationID: "../escape"}})
	refused(t, "step_started of ../escape", err)
	resumeAt, _ := worlds.MarshalEventData(worlds.EventTypeWaitCreated, worlds.DataWaitCreated{ResumeAt: time.Now().Add(time.Second)})
	for eventType, data := range map[worlds.EventType][]byte{
		worlds.EventTypeStepCreated: []byte(`{"stepName":"step","input":""}`),
		worlds.EventTypeHookCreated: []byte(`{"token":"tok"}`),
		worlds.EventTypeWaitCreated: resumeAt,
	} {
		_, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: eventType, Data: data}})
		refused(t, string(eventType)+" without a correlation ID", err)
	}
	_, err = world.HooksGet(ctx, worlds.HooksGetParams{HookID: "../escape"})
	refused(t, "HooksGet ../escape", err)
}

// sdkLargeSteps appends count step_created events whose input is size bytes.
func sdkLargeSteps(t *testing.T, world *World, runID worlds.RunID, count, size int) {
	t.Helper()
	input := []byte(strings.Repeat("1", size))
	for i := range count {
		data, _ := worlds.MarshalEventData(worlds.EventTypeStepCreated, worlds.DataStepCreated{StepName: "add", Input: input})
		appendEvent(t, world, runID, worlds.EventTypeStepCreated, fmt.Sprintf("step_%d", i), data)
	}
}

// SDK: packages/world-local/src/storage/events-page-bytes.test.ts > ends a page of large events early, and the cursor reaches every event
func TestSDKLargeEventPagesEndEarly(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "wf", DeploymentID: "dep-1"}); err != nil {
		t.Fatal(err)
	}
	sdkLargeSteps(t, world, runID, 300, 64<<10)
	var pages []int
	var seen []worlds.EventID
	cursor := ""
	for {
		page, err := world.EventsList(ctx, worlds.EventsListParams{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 1000, Cursor: cursor}})
		if err != nil {
			t.Fatal(err)
		}
		pages = append(pages, len(page.Data))
		for _, event := range page.Data {
			seen = append(seen, event.EventID)
		}
		if !page.HasMore {
			break
		}
		cursor = page.Cursor
	}
	unique := slices.Clone(seen)
	slices.Sort(unique)
	if len(seen) != 301 || !slices.Equal(unique, seen) || len(slices.Compact(unique)) != 301 {
		t.Fatalf("events = %d, in order and once: %v", len(seen), slices.Equal(unique, seen))
	}
	if len(pages) <= 2 || slices.Max(pages) >= 150 {
		t.Fatalf("pages = %v, want several, none of 150 events", pages)
	}
}

// SDK: packages/world-local/src/storage/events-page-bytes.test.ts > returns small events in one page, as before
func TestSDKSmallEventsListInOnePage(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "wf", DeploymentID: "dep-1"}); err != nil {
		t.Fatal(err)
	}
	sdkLargeSteps(t, world, runID, 200, 8)
	page, err := world.EventsList(ctx, worlds.EventsListParams{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 1000}})
	if err != nil || len(page.Data) != 201 || page.HasMore {
		t.Fatalf("page of %d events, more %v, err = %v", len(page.Data), page.HasMore, err)
	}
}

// TestRateCreatedReservesSlots checks a rate_created commits rate_acquired
// when its key's slot is now and rate_created with the slot when it is
// later, one interval after the slot before, and stores the key's next free
// slot.
func TestRateCreatedReservesSlots(t *testing.T) {
	t.Parallel()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	first, err := writeInBand(t, world, runID, rateCreated(t, "rate_a", "key", time.Hour))
	if err != nil || first.EventType != worlds.EventTypeRateAcquired {
		t.Fatalf("first call = %+v err=%v, want rate_acquired", first, err)
	}
	var acquired worlds.DataRateAcquired
	if err := worlds.UnmarshalEventData(first.EventType, first.Data, &acquired); err != nil || acquired.AcquireAt == nil || acquired.AcquireAt.After(first.CreatedAt) || acquired.CreatedSlot != nil {
		t.Fatalf("first call data = %s err=%v", first.Data, err)
	}
	second, err := writeInBand(t, world, runID, rateCreated(t, "rate_b", "key", time.Hour))
	if err != nil || second.EventType != worlds.EventTypeRateCreated {
		t.Fatalf("second call = %+v err=%v, want rate_created", second, err)
	}
	var created worlds.DataRateCreated
	if err := worlds.UnmarshalEventData(second.EventType, second.Data, &created); err != nil || created.AcquireAt == nil || created.AllowReservedKey || created.CreatorMessageID != "msg" {
		t.Fatalf("second call data = %s err=%v", second.Data, err)
	}
	if wait := created.AcquireAt.Sub(*acquired.AcquireAt); wait < time.Hour-time.Millisecond || wait > time.Hour+time.Second {
		t.Fatalf("second slot %s after the first, want an hour", wait)
	}
	tat := scalar[int64](t, world, "SELECT tat_us FROM rate_limits WHERE tag = '' AND key = 'key'")
	if want := created.AcquireAt.Add(time.Hour); time.UnixMicro(tat).Sub(want).Abs() > time.Millisecond {
		t.Fatalf("stored tat = %s, want %s", time.UnixMicro(tat).UTC(), want)
	}
}

// TestRateCreatedPastItsDeadlineReservesNothing checks a call whose slot
// comes after its deadline commits rate_failed and leaves the key's next
// free slot alone.
func TestRateCreatedPastItsDeadlineReservesNothing(t *testing.T) {
	t.Parallel()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	if _, err := writeInBand(t, world, runID, rateCreated(t, "rate_a", "key", time.Hour)); err != nil {
		t.Fatal(err)
	}
	tat := scalar[int64](t, world, "SELECT tat_us FROM rate_limits WHERE key = 'key'")
	call := rateCall("key", time.Hour)
	call.ExpiresAt = time.Now().Add(time.Minute)
	failed, err := writeInBand(t, world, runID, callEvent(t, worlds.EventTypeRateCreated, "rate_b", call))
	if err != nil || failed.EventType != worlds.EventTypeRateFailed {
		t.Fatalf("late call = %+v err=%v, want rate_failed", failed, err)
	}
	var data worlds.DataRateFailed
	if err := worlds.UnmarshalEventData(failed.EventType, failed.Data, &data); err != nil || data.Reason != "max_wait" || data.AcquireAt == nil {
		t.Fatalf("rate_failed data = %s err=%v", failed.Data, err)
	}
	if after := scalar[int64](t, world, "SELECT tat_us FROM rate_limits WHERE key = 'key'"); after != tat {
		t.Fatalf("tat moved from %d to %d", tat, after)
	}
}

// TestRateWritesAreRefused checks the rate writes a World refuses, and that
// a refused write reserves nothing.
func TestRateWritesAreRefused(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	if _, err := writeInBand(t, world, runID, rateCreated(t, "rate_taken", "key", time.Second)); err != nil {
		t.Fatal(err)
	}
	reserved := rateCall("$key", time.Second)
	unlimited := rateCall("other", time.Second)
	unlimited.Limit = 0
	finished := startedRun(t, world)
	appendEvent(t, world, finished, worlds.EventTypeRunCancelled, "", nil)
	for name, refusal := range map[string]struct {
		runID   worlds.RunID
		event   worlds.EventsCreateRequest
		inBand  bool
		matches error
	}{
		"out of band":     {runID, rateCreated(t, "rate_a", "other", time.Second), false, worlds.ErrEventInvalid},
		"reserved key":    {runID, callEvent(t, worlds.EventTypeRateCreated, "rate_b", reserved), true, worlds.ErrRateLimitCallInvalid},
		"invalid limit":   {runID, callEvent(t, worlds.EventTypeRateCreated, "rate_c", unlimited), true, worlds.ErrRateLimitCallInvalid},
		"repeated call":   {runID, rateCreated(t, "rate_taken", "other", time.Second), true, worlds.ErrEntityConflict},
		"rate_failed":     {runID, callEvent(t, worlds.EventTypeRateFailed, "rate_d", worlds.DataRateFailed{Reason: "max_wait"}), true, worlds.ErrEventInvalid},
		"no created slot": {runID, callEvent(t, worlds.EventTypeRateAcquired, "rate_taken", worlds.DataRateAcquired{}), true, worlds.ErrEventInvalid},
		"finished run":    {finished, rateCreated(t, "rate_e", "other", time.Second), true, worlds.ErrEntityConflict},
	} {
		var err error
		if refusal.inBand {
			_, err = writeInBand(t, world, refusal.runID, refusal.event)
		} else {
			_, err = world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: refusal.runID, Event: refusal.event})
		}
		if !errors.Is(err, refusal.matches) || !errors.Is(err, worlds.ErrEventInvalid) && !errors.Is(err, worlds.ErrEntityConflict) {
			t.Errorf("%s = %v, want %v", name, err, refusal.matches)
		}
	}
	allowed := rateCall("$key", time.Second)
	allowed.AllowReservedKey = true
	if result, err := writeInBand(t, world, runID, callEvent(t, worlds.EventTypeRateCreated, "rate_f", allowed)); err != nil || result.EventType != worlds.EventTypeRateAcquired {
		t.Fatalf("reserved key allowed = %+v err=%v", result, err)
	}
	if keys := scalar[int](t, world, "SELECT count(*) FROM rate_limits"); keys != 2 {
		t.Fatalf("%d keys reserved, want the two calls admitted", keys)
	}
}

// TestRateAcquiredTakesTheRecordedSlot checks a rate_acquired is refused
// before its call's slot and commits the recorded slot once it comes, once.
func TestRateAcquiredTakesTheRecordedSlot(t *testing.T) {
	t.Parallel()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	if _, err := writeInBand(t, world, runID, rateCreated(t, "rate_a", "key", 300*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	waiting, err := writeInBand(t, world, runID, rateCreated(t, "rate_b", "key", 300*time.Millisecond))
	if err != nil || waiting.EventType != worlds.EventTypeRateCreated {
		t.Fatalf("waiting call = %+v err=%v", waiting, err)
	}
	slot, _ := worlds.EventSlot(waiting.EventID)
	claim := callEvent(t, worlds.EventTypeRateAcquired, "rate_b", worlds.DataRateAcquired{CreatedSlot: &slot})
	_, err = writeInBand(t, world, runID, claim)
	if early, ok := errors.AsType[*worlds.TooEarlyError](err); !ok || early.RetryAfter != time.Second {
		t.Fatalf("early claim = %v, want too early by a second", err)
	}
	wrongSlot := slot - 1
	if _, err := writeInBand(t, world, runID, callEvent(t, worlds.EventTypeRateAcquired, "rate_b", worlds.DataRateAcquired{CreatedSlot: &wrongSlot})); !errors.Is(err, worlds.ErrEntityConflict) {
		t.Fatalf("claim of another slot = %v, want ErrEntityConflict", err)
	}
	time.Sleep(350 * time.Millisecond)
	acquired, err := writeInBand(t, world, runID, claim)
	if err != nil || acquired.EventType != worlds.EventTypeRateAcquired {
		t.Fatalf("claim = %+v err=%v", acquired, err)
	}
	var created, data worlds.DataRateAcquired
	_ = worlds.UnmarshalEventData(waiting.EventType, waiting.Data, &created)
	if err := worlds.UnmarshalEventData(acquired.EventType, acquired.Data, &data); err != nil || data.CreatedSlot == nil || *data.CreatedSlot != slot || !data.AcquireAt.Equal(*created.AcquireAt) || *data.Key != "key" {
		t.Fatalf("claim data = %s err=%v", acquired.Data, err)
	}
	if _, err := writeInBand(t, world, runID, claim); !errors.Is(err, worlds.ErrEntityConflict) {
		t.Fatalf("second claim = %v, want ErrEntityConflict", err)
	}
}

// TestLateRateAcquiredReservesAgain checks a call woken past its grace is
// reserved again, with one more late wake, and what that decided committed
// in its place.
func TestLateRateAcquiredReservesAgain(t *testing.T) {
	t.Parallel()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	if _, err := writeInBand(t, world, runID, rateCreated(t, "rate_a", "key", time.Hour)); err != nil {
		t.Fatal(err)
	}
	waiting, err := writeInBand(t, world, runID, rateCreated(t, "rate_b", "key", time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	// The slot came ten minutes ago, past its grace of a minute.
	var data worlds.DataRateCreated
	_ = worlds.UnmarshalEventData(waiting.EventType, waiting.Data, &data)
	past := world.clock().Add(-10 * time.Minute)
	data.AcquireAt = &past
	rewriteEvent(t, world, runID, waiting.EventID, data)
	slot, _ := worlds.EventSlot(waiting.EventID)
	again, err := writeInBand(t, world, runID, callEvent(t, worlds.EventTypeRateAcquired, "rate_b", worlds.DataRateAcquired{CreatedSlot: &slot}))
	if err != nil || again.EventType != worlds.EventTypeRateCreated {
		t.Fatalf("late claim = %+v err=%v, want rate_created", again, err)
	}
	var reserved worlds.DataRateCreated
	if err := worlds.UnmarshalEventData(again.EventType, again.Data, &reserved); err != nil || reserved.LateWakes == nil || *reserved.LateWakes != 1 || reserved.CreatorMessageID != "msg" || !reserved.AcquireAt.After(world.clock()) {
		t.Fatalf("reserved again = %s err=%v", again.Data, err)
	}
}

// TestRateEventsInBatch checks an in-band batch decides each rate write as
// the single write does, in order, and an out-of-band batch refuses them.
func TestRateEventsInBatch(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	events := []worlds.EventsCreateRequest{rateCreated(t, "rate_a", "key", time.Hour), rateCreated(t, "rate_b", "key", time.Hour)}
	batch, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchParams{RunID: runID, InBand: true, ExpectedSeqInBand: seqInBand(t, world, runID), Events: events})
	if err != nil || batch.Allocated != 2 || batch.Results[0].EventType != worlds.EventTypeRateAcquired || batch.Results[1].EventType != worlds.EventTypeRateCreated {
		t.Fatalf("in-band batch = %+v err=%v", batch, err)
	}
	events = []worlds.EventsCreateRequest{rateCreated(t, "rate_c", "key", time.Hour)}
	unfenced, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchParams{RunID: runID, Events: events})
	if err != nil || !errors.Is(unfenced.Results[0].Err, worlds.ErrEventInvalid) {
		t.Fatalf("out-of-band batch = %+v err=%v", unfenced, err)
	}
}

// rateCall returns a call of one slot per period on key, with a day to
// wait.
func rateCall(key string, period time.Duration) worlds.DataRateCreated {
	return worlds.DataRateCreated{Key: key, Limit: 1, PeriodMs: uint64(period.Milliseconds()), ExpiresAt: time.Now().Add(24 * time.Hour), CreatorMessageID: "msg"}
}

// rateCreated returns the rate_created of rateCall.
func rateCreated(t *testing.T, correlationID, key string, period time.Duration) worlds.EventsCreateRequest {
	t.Helper()
	return callEvent(t, worlds.EventTypeRateCreated, correlationID, rateCall(key, period))
}

// rewriteEvent replaces the Data of the run's event eventID with value.
func rewriteEvent(t *testing.T, world *World, runID worlds.RunID, eventID worlds.EventID, value any) {
	t.Helper()
	if err := world.write(context.Background(), func(s *store) error {
		event, ok, err := s.readEvent(runID, eventSlot(worlds.Event{EventID: eventID}))
		if err != nil || !ok {
			return errors.Join(err, worlds.ErrEventNotFound)
		}
		event.Data = eventData(t, event.EventType, value)
		return s.updateEventData(event)
	}); err != nil {
		t.Fatal(err)
	}
}

func TestRateEventsInABatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		first, second, duplicate := newRateCall(nil), newRateCall(nil), newRateCall(nil)
		duplicate.CorrelationID = first.CorrelationID
		result := writeBatch(t, w, runID, first, second, duplicate)
		// Each is decided as its single write would be, in order.
		if result.Results[0].Err != nil || result.Results[0].EventType != worlds.EventTypeRateAcquired {
			t.Fatalf("first = %+v", result.Results[0])
		}
		if result.Results[1].Err != nil || result.Results[1].EventType != worlds.EventTypeRateCreated {
			t.Fatalf("second = %+v", result.Results[1])
		}
		if !errors.Is(result.Results[2].Err, worlds.ErrEntityConflict) || result.Allocated != 2 {
			t.Fatalf("duplicate = %+v, allocated %d", result.Results[2], result.Allocated)
		}
		// An out-of-band batch reserves nothing.
		out, err := w.EventsCreateBatch(context.Background(), worlds.EventsCreateBatchParams{RunID: runID, Events: []worlds.EventsCreateRequest{newRateCall(nil)}})
		if err != nil {
			t.Fatal(err)
		}
		expectRefusal(t, out.Results[0].Err, worlds.ErrEventInvalid, "(in-band)")
		// Lock writes are not batched.
		_, err = w.EventsCreateBatch(context.Background(), worlds.EventsCreateBatchParams{RunID: runID, Events: []worlds.EventsCreateRequest{newLockCall("db", 1, time.Hour)}})
		expectRefusal(t, err, worlds.ErrEventInvalid, "cannot be written in a batch")
	})
}

// lateTwice takes one call through two late wakes, each reserved again
// behind another call, and returns its run and its third rate_created.
func lateTwice(t *testing.T, w *World, expiresAt time.Time) (worlds.RunID, worlds.EventResult) {
	t.Helper()
	runID := newCallRun(t, w)
	commitCall(t, w, runID, newRateCall(nil))
	waiting := commitCall(t, w, runID, newRateCall(map[string]any{"expiresAt": expiresAt}))
	for _, lateWakes := range []uint32{1, 2} {
		time.Sleep(time.Until(acquireAtOf(t, waiting).Add(rateGrace(time.Minute, lateWakes-1) + time.Millisecond)))
		commitCall(t, w, runID, newRateCall(nil))
		waiting = commitCall(t, w, runID, rateAcquired(t, w, runID, waiting))
		if waiting.EventType != worlds.EventTypeRateCreated || decode[rateData](t, waiting.EventType, waiting.Data).LateWakes != lateWakes {
			t.Fatalf("wake %d committed %s %s", lateWakes, waiting.EventType, waiting.Data)
		}
	}
	return runID, waiting
}

// rateCreated returns a new rate limit call's rate_created: one per minute
// on the key openai, waiting up to 10 minutes, with fields set in its Data.
func newRateCall(fields map[string]any) worlds.EventsCreateRequest {
	data, _ := worlds.MarshalEventData(worlds.EventTypeRateCreated, merge(map[string]any{"key": "openai", "limit": 1, "periodMs": 60_000, "expiresAt": time.Now().Add(10 * time.Minute), "creatorMessageId": "msg_1"}, fields))
	return worlds.EventsCreateRequest{EventType: worlds.EventTypeRateCreated, CorrelationID: nextCall("rate"), Data: data, SpecVersion: worlds.SpecVersionRateLimits}
}

// rateAcquired returns the rate_acquired a waiting call writes once woken.
func rateAcquired(t *testing.T, w *World, runID worlds.RunID, waiting worlds.EventResult) worlds.EventsCreateRequest {
	t.Helper()
	slot := slotOf(t, waiting)
	data, _ := worlds.MarshalEventData(worlds.EventTypeRateAcquired, worlds.DataRateAcquired{CreatedSlot: &slot})
	return worlds.EventsCreateRequest{EventType: worlds.EventTypeRateAcquired, CorrelationID: correlationOf(t, w, runID, waiting), Data: data, SpecVersion: worlds.SpecVersionRateLimits}
}

// acquireAtOf returns the slot a committed rate event records.
func acquireAtOf(t *testing.T, result worlds.EventResult) time.Time {
	t.Helper()
	data := decode[rateData](t, result.EventType, result.Data)
	if data.AcquireAt == nil {
		t.Fatalf("%s %s has no acquireAt", result.EventType, result.Data)
	}
	return *data.AcquireAt
}

// writeBatch writes events to the run as one in-band batch.
func writeBatch(t *testing.T, w *World, runID worlds.RunID, events ...worlds.EventsCreateRequest) worlds.EventBatchResult {
	t.Helper()
	page, err := w.EventsList(context.Background(), worlds.EventsListParams{RunID: runID})
	if err != nil {
		t.Fatal(err)
	}
	count := page.Snapshot.SeqInBand
	result, err := w.EventsCreateBatch(context.Background(), worlds.EventsCreateBatchParams{RunID: runID, InBand: true, ExpectedSeqInBand: count, Events: events})
	if err != nil {
		t.Fatal(err)
	}
	return result
}

// merge returns base with fields set.
func merge(base, fields map[string]any) map[string]any {
	merged := make(map[string]any, len(base)+len(fields))
	for key, value := range base {
		merged[key] = value
	}
	for key, value := range fields {
		merged[key] = value
	}
	return merged
}

// rateData is the Data of a rate_created, rate_acquired or rate_failed: the
// call a request asks for, or the one the World commits.
type rateData struct {
	Key              string     `json:"key"`
	Limit            uint64     `json:"limit"`
	PeriodMs         uint64     `json:"periodMs"`
	Burst            *uint64    `json:"burst,omitempty"`
	ExpiresAt        time.Time  `json:"expiresAt"`
	AcquireAt        *time.Time `json:"acquireAt,omitempty"`
	LateWakes        uint32     `json:"lateWakes,omitempty"`
	Reason           string     `json:"reason,omitempty"`
	CreatedSlot      *uint64    `json:"createdSlot,omitempty"`
	CreatorMessageID string     `json:"creatorMessageId,omitempty"`
}

// Ported from world-local's rate-limits.test.ts: a rate_created reserves
// its call's slot in the write and commits the decision in its place, and a
// rate_acquired is checked against the rate_created it names. The clock is
// synctest's, so it stands still between writes.

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > commits rate_acquired in place of a call whose slot is now
func TestSDKRateCreatedAcquiresANowSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		event := commitCall(t, w, runID, newRateCall(nil))
		data := decode[rateData](t, event.EventType, event.Data)
		if event.EventType != worlds.EventTypeRateAcquired || data.Key != "openai" || data.Limit != 1 || data.AcquireAt.After(event.CreatedAt) {
			t.Fatalf("committed %s %s at %s", event.EventType, event.Data, event.CreatedAt)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > commits rate_created with acquireAt for a call that has to wait
func TestSDKRateCreatedWaitsWithAcquireAt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		first := commitCall(t, w, runID, newRateCall(nil))
		second := commitCall(t, w, runID, newRateCall(nil))
		if second.EventType != worlds.EventTypeRateCreated {
			t.Fatalf("committed %s, want rate_created", second.EventType)
		}
		// One per minute: exactly one interval after the first slot.
		if gap := acquireAtOf(t, second).Sub(acquireAtOf(t, first)); gap != time.Minute {
			t.Fatalf("gap = %s, want 1m", gap)
		}
		// Kept, so the creating message arms the wait's timer.
		if data := decode[rateData](t, second.EventType, second.Data); data.CreatorMessageID != "msg_1" {
			t.Fatalf("creatorMessageId = %q", data.CreatorMessageID)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > commits rate_failed past the deadline, and reserves nothing
func TestSDKRateCreatedFailsPastItsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		commitCall(t, w, runID, newRateCall(nil))
		failed := commitCall(t, w, runID, newRateCall(map[string]any{"expiresAt": time.Now().Add(30 * time.Second)}))
		if failed.EventType != worlds.EventTypeRateFailed || decode[rateData](t, failed.EventType, failed.Data).Reason != "max_wait" {
			t.Fatalf("committed %s %s", failed.EventType, failed.Data)
		}
		// Nothing was reserved: the next call gets the slot the failed one
		// would have had.
		next := commitCall(t, w, runID, newRateCall(nil))
		if !acquireAtOf(t, next).Equal(acquireAtOf(t, failed)) {
			t.Fatalf("next slot %s, failed call's %s", acquireAtOf(t, next), acquireAtOf(t, failed))
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > caps a far-future deadline at 30 days, and records the capped one
func TestSDKRateCreatedCapsAFarDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		event := commitCall(t, w, runID, newRateCall(map[string]any{"expiresAt": time.Now().Add(100 * 365 * 24 * time.Hour)}))
		if expiresAt := decode[rateData](t, event.EventType, event.Data).ExpiresAt; !expiresAt.Equal(time.Now().Add(maxRateWait)) {
			t.Fatalf("expiresAt = %s, want 30 days from now", expiresAt)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > shares a key across runs
func TestSDKRateKeysAreSharedAcrossRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		a, b := newCallRun(t, w), newCallRun(t, w)
		if event := commitCall(t, w, a, newRateCall(nil)); event.EventType != worlds.EventTypeRateAcquired {
			t.Fatalf("a committed %s", event.EventType)
		}
		if event := commitCall(t, w, b, newRateCall(nil)); event.EventType != worlds.EventTypeRateCreated {
			t.Fatalf("b committed %s", event.EventType)
		}
		// Another key is not affected.
		if event := commitCall(t, w, b, newRateCall(map[string]any{"key": "anthropic"})); event.EventType != worlds.EventTypeRateAcquired {
			t.Fatalf("another key committed %s", event.EventType)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > records a call made early but granted late at its slot, not at its occurredAt
func TestSDKRateCreatedGrantedLateRecordsItsSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		call := map[string]any{"key": "late", "limit": 10, "periodMs": 1000}
		interval := 100 * time.Millisecond
		a, b := newCallRun(t, w), newCallRun(t, w)
		first := commitCall(t, w, a, newRateCall(call))
		// b's orchestrator makes its call a moment later, its occurredAt and
		// the event's createdAt, but the write reaches the World only once
		// the key's next slot has passed.
		occurredAt := time.Now().Add(time.Millisecond)
		time.Sleep(time.Until(acquireAtOf(t, first).Add(interval)))
		created := newRateCall(call)
		created.OccurredAt = occurredAt
		second := commitCall(t, w, b, created)
		if second.EventType != worlds.EventTypeRateAcquired {
			t.Fatalf("committed %s", second.EventType)
		}
		// Its slot is one interval after the first call's, not its createdAt.
		if gap := acquireAtOf(t, second).Sub(acquireAtOf(t, first)); gap < interval {
			t.Fatalf("gap = %s, want at least %s", gap, interval)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > accepts rate_acquired once, after acquireAt, for its own rate_created
func TestSDKRateAcquiredOnceAfterItsSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		commitCall(t, w, runID, newRateCall(nil))
		waiting := commitCall(t, w, runID, newRateCall(nil))
		acquired := rateAcquired(t, w, runID, waiting)

		_, err := writeCall(w, runID, acquired)
		if _, ok := errors.AsType[*worlds.TooEarlyError](err); !ok {
			t.Fatalf("early claim = %v, want a *TooEarlyError", err)
		}
		other := acquired
		other.CorrelationID = "rate_other"
		_, err = writeCall(w, runID, other)
		expectRefusal(t, err, worlds.ErrEntityConflict, "does not hold")
		_, err = writeCall(w, runID, withCallData(t, acquired, map[string]any{"createdSlot": 1}))
		expectRefusal(t, err, worlds.ErrEntityConflict, "does not hold")

		time.Sleep(time.Until(acquireAtOf(t, waiting)))
		done := commitCall(t, w, runID, acquired)
		data := decode[rateData](t, done.EventType, done.Data)
		// The recorded acquireAt, never one the request carried.
		if done.EventType != worlds.EventTypeRateAcquired || !data.AcquireAt.Equal(acquireAtOf(t, waiting)) || *data.CreatedSlot != slotOf(t, waiting) {
			t.Fatalf("committed %s %s", done.EventType, done.Data)
		}
		_, err = writeCall(w, runID, acquired)
		expectRefusal(t, err, worlds.ErrEntityConflict, "already acquired")
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > admits a burst at once on an idle key, then one per interval
func TestSDKRateCreatedAdmitsABurstThenOnePerInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		// 3 per minute with a full burst: three at once, then 20 s apart.
		call := map[string]any{"key": "bursty", "limit": 3, "burst": 3}
		var events []worlds.EventResult
		for range 4 {
			events = append(events, commitCall(t, w, runID, newRateCall(call)))
		}
		for index, want := range []worlds.EventType{worlds.EventTypeRateAcquired, worlds.EventTypeRateAcquired, worlds.EventTypeRateAcquired, worlds.EventTypeRateCreated} {
			if events[index].EventType != want {
				t.Fatalf("call %d committed %s, want %s", index, events[index].EventType, want)
			}
		}
		// Recorded, so a reservation made again allows the same burst.
		if burst := decode[rateData](t, events[0].EventType, events[0].Data).Burst; burst == nil || *burst != 3 {
			t.Fatalf("burst = %v", burst)
		}
		if gap := acquireAtOf(t, events[3]).Sub(acquireAtOf(t, events[0])); gap != 20*time.Second {
			t.Fatalf("gap = %s, want 20s", gap)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > admits a burst larger than the limit, and refuses one past a day
func TestSDKRateCreatedAdmitsABurstOverTheLimitUpToADay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		// 1 per minute, a burst of 5: five at once, then one per minute.
		for index := range 6 {
			event := commitCall(t, w, runID, newRateCall(map[string]any{"key": "saved", "burst": 5}))
			if want := index < 5; (event.EventType == worlds.EventTypeRateAcquired) != want {
				t.Fatalf("call %d committed %s", index, event.EventType)
			}
		}
		_, err := writeCall(w, runID, newRateCall(map[string]any{"burst": 0}))
		expectRefusal(t, err, worlds.ErrRateLimitCallInvalid, "burst must be a whole number")
		// 1 per minute saves up at most a day: a burst of 1 + 24 * 60.
		_, err = writeCall(w, runID, newRateCall(map[string]any{"burst": 1 + 24*60 + 1}))
		expectRefusal(t, err, worlds.ErrRateLimitCallInvalid, "more than 24 hours")
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > keeps the burst when it reserves a late wake again
func TestSDKRateAcquiredLateKeepsTheBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		// 2 per minute with a burst of 2: two at once, then 30 s apart.
		call := map[string]any{"key": "bursty-late", "limit": 2, "burst": 2}
		commitCall(t, w, runID, newRateCall(call))
		commitCall(t, w, runID, newRateCall(call))
		waiting := commitCall(t, w, runID, newRateCall(call))
		time.Sleep(time.Until(acquireAtOf(t, waiting).Add(rateGrace(time.Minute, 0) + time.Millisecond)))
		late := commitCall(t, w, runID, rateAcquired(t, w, runID, waiting))
		if data := decode[rateData](t, late.EventType, late.Data); data.Burst == nil || *data.Burst != 2 || data.LateWakes != 1 {
			t.Fatalf("committed %s", late.Data)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > reserves a call again when it wakes past its grace window
func TestSDKRateAcquiredPastItsGraceIsReservedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		commitCall(t, w, runID, newRateCall(nil))
		waiting := commitCall(t, w, runID, newRateCall(nil))
		acquired := rateAcquired(t, w, runID, waiting)

		// Overslept, and meanwhile a third call took the key's next slot.
		time.Sleep(time.Until(acquireAtOf(t, waiting).Add(rateGrace(time.Minute, 0) + time.Millisecond)))
		third := commitCall(t, w, runID, newRateCall(nil))
		if third.EventType != worlds.EventTypeRateCreated {
			t.Fatalf("third committed %s", third.EventType)
		}
		late := commitCall(t, w, runID, acquired)
		if late.EventType != worlds.EventTypeRateCreated || correlationOf(t, w, runID, late) != acquired.CorrelationID {
			t.Fatalf("late claim committed %s", late.EventType)
		}
		// Behind the third call, not next to it.
		if !acquireAtOf(t, late).Equal(acquireAtOf(t, third).Add(time.Minute)) {
			t.Fatalf("slot %s, third call's %s", acquireAtOf(t, late), acquireAtOf(t, third))
		}
		// The old rate_created is settled; the new one is the call's.
		_, err := writeCall(w, runID, acquired)
		expectRefusal(t, err, worlds.ErrEntityConflict, "already acquired")
		if data := decode[rateData](t, late.EventType, late.Data); data.LateWakes != 1 {
			t.Fatalf("lateWakes = %d, want 1", data.LateWakes)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > lets a call late on every wake through at its largest grace
func TestSDKRateAcquiredLateOnEveryWakeGoesAheadAtItsLargestGrace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID, waiting := lateTwice(t, w, time.Now().Add(time.Hour))
		slot := acquireAtOf(t, waiting)
		time.Sleep(time.Until(slot.Add(rateGrace(time.Minute, 2) + time.Millisecond)))
		through := commitCall(t, w, runID, rateAcquired(t, w, runID, waiting))
		if through.EventType != worlds.EventTypeRateAcquired || !acquireAtOf(t, through).Equal(slot) {
			t.Fatalf("committed %s %s", through.EventType, through.Data)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > reserves it again past the ceiling, keeping the count at its largest
func TestSDKRateAcquiredPastTheCeilingIsReservedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID, waiting := lateTwice(t, w, time.Now().Add(time.Hour))
		time.Sleep(time.Until(acquireAtOf(t, waiting).Add(rateLateAdmitMax(time.Minute) + time.Millisecond)))
		// Another call takes the key's slot, so the call waits behind it.
		commitCall(t, w, runID, newRateCall(nil))
		again := commitCall(t, w, runID, rateAcquired(t, w, runID, waiting))
		if again.EventType != worlds.EventTypeRateCreated || decode[rateData](t, again.EventType, again.Data).LateWakes != 2 {
			t.Fatalf("committed %s %s", again.EventType, again.Data)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > fails a late admission past the call deadline
func TestSDKRateAcquiredLateFailsPastItsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		// The two reservations made again put its slot about 300 s out; the
		// third wake is 24 s after that. A deadline in between lets it be
		// reserved, but not go ahead.
		runID, waiting := lateTwice(t, w, time.Now().Add(310*time.Second))
		slot := acquireAtOf(t, waiting)
		if expiresAt := decode[rateData](t, waiting.EventType, waiting.Data).ExpiresAt; slot.After(expiresAt) {
			t.Fatalf("slot %s after the deadline %s", slot, expiresAt)
		}
		time.Sleep(time.Until(slot.Add(rateGrace(time.Minute, 2) + time.Millisecond)))
		if failed := commitCall(t, w, runID, rateAcquired(t, w, runID, waiting)); failed.EventType != worlds.EventTypeRateFailed {
			t.Fatalf("committed %s", failed.EventType)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > refuses rate events it may not decide
func TestSDKRateEventsTheWorldMayNotDecide(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		older := newCallRun(t, w)
		setSpecVersion(t, w, older, worlds.SpecVersion)
		_, err := writeCall(w, older, newRateCall(nil))
		expectRefusal(t, err, worlds.ErrEventInvalid, "spec version")

		runID := newCallRun(t, w)
		_, err = w.EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: runID, Event: newRateCall(nil)})
		expectRefusal(t, err, worlds.ErrEventInvalid, "(in-band)")
		_, err = writeCall(w, runID, worlds.EventsCreateRequest{EventType: worlds.EventTypeRateFailed, CorrelationID: "rate_x", Data: jsonData(worlds.EventTypeRateFailed, `{}`)})
		expectRefusal(t, err, worlds.ErrEventInvalid, "only by the World")
		_, err = writeCall(w, runID, newRateCall(map[string]any{"key": ""}))
		expectRefusal(t, err, worlds.ErrRateLimitCallInvalid, "non-empty")
		// None of those reserved anything.
		if event := commitCall(t, w, runID, newRateCall(nil)); event.EventType != worlds.EventTypeRateAcquired {
			t.Fatalf("committed %s", event.EventType)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > reserves nothing for a finished run
func TestSDKRateCreatedReservesNothingForAFinishedRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		complete(t, w, runID)
		_, err := writeCall(w, runID, newRateCall(nil))
		expectRefusal(t, err, worlds.ErrEntityConflict, "terminal state")
		other := newCallRun(t, w)
		if event := commitCall(t, w, other, newRateCall(nil)); event.EventType != worlds.EventTypeRateAcquired {
			t.Fatalf("committed %s", event.EventType)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > refuses a second rate_created for a call, reserving nothing
func TestSDKRateCreatedTwiceReservesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		call := newRateCall(nil)
		first := commitCall(t, w, runID, call)
		_, err := writeCall(w, runID, call)
		expectRefusal(t, err, worlds.ErrEntityConflict, "already exists")
		// The key's next slot is one interval after the first call's, not
		// two.
		next := commitCall(t, w, runID, newRateCall(nil))
		if gap := acquireAtOf(t, next).Sub(acquireAtOf(t, first)); gap != time.Minute {
			t.Fatalf("gap = %s, want 1m", gap)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > refuses a late rate_acquired on a cancelled run, reserving nothing
func TestSDKRateAcquiredOnACancelledRunReservesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		commitCall(t, w, runID, newRateCall(nil))
		waiting := commitCall(t, w, runID, newRateCall(nil))
		slot := acquireAtOf(t, waiting)
		// Cancelled out of band, so the in-band fence does not stop the
		// wake.
		if _, err := w.EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCancelled}}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Until(slot.Add(rateGrace(time.Minute, 0) + time.Millisecond)))
		_, err := writeCall(w, runID, rateAcquired(t, w, runID, waiting))
		expectRefusal(t, err, worlds.ErrEntityConflict, "terminal state")
		// Another run gets the slot right after the cancelled call's, which
		// it still holds, not one more interval later.
		other := newCallRun(t, w)
		if next := commitCall(t, w, other, newRateCall(nil)); !acquireAtOf(t, next).Equal(slot.Add(time.Minute)) {
			t.Fatalf("slot %s, want %s", acquireAtOf(t, next), slot.Add(time.Minute))
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > refuses a reserved $ key unless the call opts in
func TestSDKRateCreatedRefusesAReservedKeyUnlessAllowed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		_, err := writeCall(w, runID, newRateCall(map[string]any{"key": "$sdk.internal"}))
		expectRefusal(t, err, worlds.ErrRateLimitCallInvalid, "reserved prefix")
		allowed := commitCall(t, w, runID, newRateCall(map[string]any{"key": "$sdk.internal", "allowReservedKey": true}))
		if allowed.EventType != worlds.EventTypeRateAcquired || strings.Contains(string(allowed.Data), "allowReservedKey") {
			t.Fatalf("committed %s %s", allowed.EventType, allowed.Data)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > one key used with different settings > a new limit applies after the slots already reserved at the old one
func TestSDKRateKeyUsedWithANewLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		// The old deployment: one per minute. Two calls hold the next minute.
		a := commitCall(t, w, runID, newRateCall(map[string]any{"key": "changed"}))
		b := commitCall(t, w, runID, newRateCall(map[string]any{"key": "changed"}))
		if gap := acquireAtOf(t, b).Sub(acquireAtOf(t, a)); gap != time.Minute {
			t.Fatalf("gap = %s", gap)
		}
		// The new deployment raises it to one per second. Its first call
		// still waits behind the old call's interval; after that, one per
		// second.
		c := commitCall(t, w, runID, newRateCall(map[string]any{"key": "changed", "limit": 60}))
		d := commitCall(t, w, runID, newRateCall(map[string]any{"key": "changed", "limit": 60}))
		if acquireAtOf(t, c).Sub(acquireAtOf(t, a)) != 2*time.Minute || acquireAtOf(t, d).Sub(acquireAtOf(t, c)) != time.Second {
			t.Fatalf("slots %s %s %s", acquireAtOf(t, a), acquireAtOf(t, c), acquireAtOf(t, d))
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > one key used with different settings > a call with a longer interval holds the key for every call after it
func TestSDKRateKeyHeldByACallWithALongerInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		// Two call sites share a key: one at 60 per minute, one at 1 per day.
		fast := map[string]any{"key": "shared", "limit": 60, "periodMs": 60_000}
		daily := map[string]any{"key": "shared", "limit": 1, "periodMs": 24 * 60 * 60_000}
		x := commitCall(t, w, runID, newRateCall(fast))
		// The daily call only waits out the fast call's 1-second interval...
		y := commitCall(t, w, runID, newRateCall(daily))
		if gap := acquireAtOf(t, y).Sub(acquireAtOf(t, x)); gap != time.Second {
			t.Fatalf("gap = %s, want 1s", gap)
		}
		// ...but takes a whole day of the key: the next fast call waits a day.
		z := commitCall(t, w, runID, newRateCall(merge(fast, map[string]any{"expiresAt": time.Now().Add(48 * time.Hour)})))
		if gap := acquireAtOf(t, z).Sub(acquireAtOf(t, y)); gap != 24*time.Hour {
			t.Fatalf("gap = %s, want 24h", gap)
		}
		// With a deadline before that, it fails instead, reserving nothing.
		impatient := commitCall(t, w, runID, newRateCall(merge(fast, map[string]any{"expiresAt": time.Now().Add(time.Minute)})))
		if impatient.EventType != worlds.EventTypeRateFailed {
			t.Fatalf("committed %s", impatient.EventType)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > one key used with different settings > a bursting call can go ahead of calls already waiting without one
func TestSDKRateKeyLetsABurstingCallGoAhead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		plain := map[string]any{"key": "mixed", "limit": 10, "periodMs": 1000}
		// Five calls without a burst: one now, four waiting 100 ms apart.
		var queued []worlds.EventResult
		for range 5 {
			queued = append(queued, commitCall(t, w, runID, newRateCall(plain)))
		}
		if queued[4].EventType != worlds.EventTypeRateCreated {
			t.Fatalf("fifth call committed %s", queued[4].EventType)
		}
		// A call with a burst of 10 on the same key goes ahead at once.
		bursting := commitCall(t, w, runID, newRateCall(merge(plain, map[string]any{"burst": 10})))
		if bursting.EventType != worlds.EventTypeRateAcquired || !acquireAtOf(t, bursting).Before(acquireAtOf(t, queued[4])) {
			t.Fatalf("committed %s %s", bursting.EventType, bursting.Data)
		}
	})
}

// maxRateWait is the longest a rate limit call may wait for its slot: the
// World rules cap a later deadline to this long after they decide the call.
const maxRateWait = 30 * 24 * time.Hour

// rateGrace is how late a rate limit call of period may wake and still go
// ahead, as the World rules allow: a tenth of the period, between 5 seconds
// and a minute, doubled for each of its first two late wakes.
func rateGrace(period time.Duration, lateWakes uint32) time.Duration {
	first := min(max(5*time.Second, period/10), time.Minute)
	return first << min(lateWakes, 2)
}

// rateLateAdmitMax is the latest past its slot a call of period that woke
// late at the largest grace is still let through.
func rateLateAdmitMax(period time.Duration) time.Duration {
	return rateGrace(period, 2) + period
}
