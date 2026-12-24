package localworld

import (
	"context"
	"errors"
	"strings"
	"testing"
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
	if err != nil || unfenced.Results[1].Err == nil || unfenced.Results[2].Err != nil || unfenced.Allocated != 2 {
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
