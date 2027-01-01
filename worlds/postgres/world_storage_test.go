package postgresworld

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestQueryBuilder(t *testing.T) {
	var q query
	if q.clause() != "" || q.limit(0) != "" {
		t.Fatalf("empty query = %q %q", q.clause(), q.limit(0))
	}
	q.where("a = " + q.arg("x"))
	q.where("b = ANY(" + q.arg([]string{"y"}) + ")")
	if got := q.clause(); got != " WHERE a = $1 AND b = ANY($2)" {
		t.Fatalf("clause = %q", got)
	}
	q.status("c", []worlds.Status{worlds.StatusPending, worlds.StatusRunning})
	if got := q.clause(); got != " WHERE a = $1 AND b = ANY($2) AND c IN ($3::workflow.status, $4::workflow.status)" {
		t.Fatalf("clause = %q", got)
	}
	if got := q.limit(5); got != " LIMIT $5" || q.args[4] != 6 {
		t.Fatalf("limit = %q args=%v", got, q.args)
	}
}

// TestStatusFilter checks that runs listed by status, and by the filters,
// orders and cursors beside it, are the ones a comparison of the status's text
// selects, in both run lists.
func TestStatusFilter(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := t.Context()
	random := rand.New(rand.NewPCG(1, 2))
	statuses := []worlds.Status{worlds.StatusPending, worlds.StatusRunning, worlds.StatusCompleted, worlds.StatusFailed, worlds.StatusCancelled}
	cursors := []string{"", "", "wrun_", "wrun_zzz", "'", "0"}
	for range 200 {
		id := string(worlds.NewRunID())
		cursors = append(cursors, id)
		if _, err := world.pool.Exec(ctx, world.q(`INSERT INTO workflow.workflow_runs (id, deployment_id, status, name, attributes) VALUES ($1, 'd', $2::text::workflow.status, $3, $4)`),
			id, string(statuses[random.IntN(4)]), "name"+strconv.Itoa(random.IntN(3)), fmt.Sprintf(`{"zone": "%d"}`, random.IntN(2))); err != nil {
			t.Fatal(err)
		}
	}
	for range 1000 {
		filter := make([]worlds.Status, 1+random.IntN(7))
		names := make([]string, len(filter))
		for i := range filter {
			filter[i] = statuses[random.IntN(len(statuses))]
			names[i] = string(filter[i])
		}
		name := []string{"", "name0", "name1", "none"}[random.IntN(4)]
		page := worlds.PaginationOptions{Limit: 1 + random.IntN(40), Cursor: cursors[random.IntN(len(cursors))], SortOrder: worlds.SortOrderDescending}
		if random.IntN(2) == 0 {
			page.SortOrder = worlds.SortOrderAscending
		}
		want := func(sortOrder worlds.SortOrder, zone string) worlds.PaginatedResponse[string] {
			var q query
			q.where("status::text = ANY(" + q.arg(names) + ")")
			if name != "" {
				q.where("name = " + q.arg(name))
			}
			if zone != "" {
				q.where("attributes->>'zone' = " + q.arg(zone))
			}
			descending := sortOrder == worlds.SortOrderDescending
			q.keyset(page.Cursor, "id", descending)
			rows, err := world.pool.Query(ctx, world.q("SELECT id FROM workflow.workflow_runs"+q.clause()+order("id", descending)+q.limit(page.Limit)), q.args...)
			if err != nil {
				t.Fatal(err)
			}
			ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
			if err != nil {
				t.Fatal(err)
			}
			return keysetPage(ids, page.Limit, func(id string) string { return id })
		}
		runs, err := world.RunsList(ctx, worlds.RunsListInput{WorkflowName: name, Status: filter, Pagination: page})
		if got := listed(runs, func(run worlds.Run) string { return string(run.RunID) }); err != nil || !reflect.DeepEqual(got, want(page.SortOrder, "")) {
			t.Fatalf("runs %q %v %+v = %v, %v", name, filter, page, got, err)
		}
		var attributes map[string]string
		zone := []string{"", "0", "1"}[random.IntN(3)]
		if zone != "" {
			attributes = map[string]string{"zone": zone}
		}
		analyticsRuns, err := world.Analytics().RunsList(ctx, worlds.AnalyticsRunsListInput{WorkflowName: name, Status: filter, Attributes: attributes, Pagination: page})
		if got := listed(analyticsRuns, func(run worlds.AnalyticsRun) string { return string(run.RunID) }); err != nil || !reflect.DeepEqual(got, want(worlds.SortOrderAscending, zone)) {
			t.Fatalf("analytics runs %q %v zone %q %+v = %v, %v", name, filter, zone, page, got, err)
		}
	}
}

// TestUnknownStatusIsRefused checks that a run list refuses a status that
// isn't one, as world-postgres does, and takes an empty filter.
func TestUnknownStatusIsRefused(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := t.Context()
	for _, status := range [][]worlds.Status{{"unknown"}, {worlds.StatusRunning, "unknown"}, {""}, {"RUNNING"}, {"'); --"}} {
		_, err := world.RunsList(ctx, worlds.RunsListInput{Status: status})
		_, analyticsErr := world.Analytics().RunsList(ctx, worlds.AnalyticsRunsListInput{Status: status})
		for _, err := range []error{err, analyticsErr} {
			if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != "22P02" {
				t.Errorf("runs of status %q: %v, want an invalid enum value", status, err)
			}
		}
	}
	if runs, err := world.RunsList(ctx, worlds.RunsListInput{Status: []worlds.Status{}}); err != nil || len(runs.Data) != 0 {
		t.Errorf("runs of no status = %#v err=%v", runs, err)
	}
}

func TestKeysetCursor(t *testing.T) {
	var q query
	q.keyset("", "id", true)
	if got := q.clause(); got != "" {
		t.Fatalf("keyset without a cursor = %q", got)
	}
	q.keyset("wrun_a", "id", true)
	if got := q.clause(); got != " WHERE id < $1" || q.args[0] != "wrun_a" {
		t.Fatalf("descending keyset = %q args=%v", got, q.args)
	}
	q = query{}
	q.keyset("wrun_a", "id", false)
	if got := q.clause(); got != " WHERE id > $1" {
		t.Fatalf("ascending keyset = %q", got)
	}
	if got := order("id", false); got != " ORDER BY id" {
		t.Fatalf("order = %q", got)
	}
	if got := order("id", true); got != " ORDER BY id DESC" {
		t.Fatalf("descending order = %q", got)
	}
}

func TestKeysetPage(t *testing.T) {
	id := func(v string) string { return v }
	page := keysetPage([]string{"a", "b", "c"}, 2, id)
	if !reflect.DeepEqual(page.Data, []string{"a", "b"}) || !page.HasMore || page.Cursor != "b" {
		t.Fatalf("page = %#v", page)
	}
	page = keysetPage([]string{"a", "b"}, 2, id)
	if page.HasMore || page.Cursor != "b" {
		t.Fatalf("last page = %#v", page)
	}
	page = keysetPage([]string{"a", "b"}, 0, id)
	if len(page.Data) != 2 || page.HasMore {
		t.Fatalf("unlimited page = %#v", page)
	}
}

// TestListsOrderByID checks runs, steps, and hooks list in the order of
// their IDs whatever order they were stored in, and that a page's cursor is
// its last ID.
func TestListsOrderByID(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	// The later ID is stored first.
	earlier, later := worlds.NewRunID(), worlds.NewRunID()
	for _, id := range []worlds.RunID{later, earlier} {
		if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: id, WorkflowName: "ordered"}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Millisecond)
	}
	runs, err := world.RunsList(ctx, worlds.RunsListInput{WorkflowName: "ordered", Pagination: worlds.PaginationOptions{Limit: 1}})
	if err != nil || len(runs.Data) != 1 || runs.Data[0].RunID != later || !runs.HasMore || runs.Cursor != string(later) {
		t.Fatalf("first page of runs = %#v err=%v, want %s", runs, err, later)
	}
	runs, err = world.RunsList(ctx, worlds.RunsListInput{WorkflowName: "ordered", Pagination: worlds.PaginationOptions{Cursor: runs.Cursor}})
	if err != nil || len(runs.Data) != 1 || runs.Data[0].RunID != earlier || runs.Cursor != string(earlier) {
		t.Fatalf("second page of runs = %#v err=%v, want %s", runs, err, earlier)
	}
	for _, step := range []string{"step_02", "step_01"} {
		data, _ := protocol.Marshal(protocol.StepCreatedData{StepName: "s"})
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: earlier, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCreated, CorrelationID: step, Data: data}}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Millisecond)
	}
	steps, err := world.StepsList(ctx, worlds.StepsListInput{RunID: earlier})
	if err != nil || len(steps.Data) != 2 || steps.Data[0].StepID != "step_02" || steps.Data[1].StepID != "step_01" || steps.Cursor != "step_01" {
		t.Fatalf("steps = %#v err=%v", steps, err)
	}
	for _, hook := range []string{"hook_02", "hook_01"} {
		data, _ := protocol.Marshal(protocol.HookCreatedData{Token: hook + string(earlier)})
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: earlier, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: hook, Data: data}}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Millisecond)
	}
	hooks, err := world.HooksList(ctx, worlds.HooksListInput{RunID: earlier, Pagination: worlds.PaginationOptions{Limit: 1}})
	if err != nil || len(hooks.Data) != 1 || hooks.Data[0].HookID != "hook_01" || hooks.Cursor != "hook_01" {
		t.Fatalf("first page of hooks = %#v err=%v", hooks, err)
	}
	hooks, err = world.HooksList(ctx, worlds.HooksListInput{RunID: earlier, Pagination: worlds.PaginationOptions{Cursor: hooks.Cursor}})
	if err != nil || len(hooks.Data) != 1 || hooks.Data[0].HookID != "hook_02" {
		t.Fatalf("second page of hooks = %#v err=%v", hooks, err)
	}
}

// An analytics time window selects the runs active in it: created by its end,
// and not finished before its start.
func TestAnalyticsWindowSelectsActiveRuns(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	finished, running := worlds.NewRunID(), worlds.NewRunID()
	for _, id := range []worlds.RunID{finished, running} {
		if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: id, WorkflowName: "window", Attributes: map[string]string{string(id): "yes"}}); err != nil {
			t.Fatal(err)
		}
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: id, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}}); err != nil {
			t.Fatal(err)
		}
	}
	data, _ := protocol.Marshal(protocol.RunCompletedData{})
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: finished, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCompleted, Data: data}}); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	for _, test := range []struct {
		start, end time.Duration
		want       []worlds.RunID
	}{
		{-time.Hour, time.Hour, []worlds.RunID{finished, running}},
		{time.Hour, 2 * time.Hour, []worlds.RunID{running}},
		{-2 * time.Hour, -time.Hour, nil},
	} {
		start, end := now.Add(test.start), now.Add(test.end)
		runs, err := world.Analytics().RunsList(ctx, worlds.AnalyticsRunsListInput{WorkflowName: "window", StartTime: &start, EndTime: &end})
		if err != nil {
			t.Fatal(err)
		}
		attributes, err := world.Analytics().AttributesList(ctx, worlds.AnalyticsAttributesListInput{WorkflowName: "window", StartTime: &start, EndTime: &end})
		if err != nil {
			t.Fatal(err)
		}
		var listed, attributed []worlds.RunID
		for _, run := range runs.Data {
			listed = append(listed, run.RunID)
		}
		for _, attribute := range attributes.Data {
			attributed = append(attributed, worlds.RunID(attribute.Key))
		}
		if !slices.Equal(listed, test.want) || !slices.Equal(attributed, test.want) {
			t.Fatalf("window from %s to %s: runs %v and attributes of %v, want %v", test.start, test.end, listed, attributed, test.want)
		}
	}
}

func TestOffsetPage(t *testing.T) {
	values := []int{1, 2, 3}
	page, err := offsetPage(values, worlds.PaginationOptions{Limit: 2})
	if err != nil || len(page.Data) != 2 || !page.HasMore || page.Cursor != "2" {
		t.Fatalf("first = %#v err=%v", page, err)
	}
	page, err = offsetPage(values, worlds.PaginationOptions{Limit: 2, Cursor: page.Cursor})
	if err != nil || len(page.Data) != 1 || page.HasMore || page.Cursor != "3" {
		t.Fatalf("second = %#v err=%v", page, err)
	}
	if _, err := offsetPage(values, worlds.PaginationOptions{Cursor: "x"}); !errors.Is(err, worlds.ErrInvalidArgument) {
		t.Fatalf("invalid cursor err = %v", err)
	}
}

// rejection returns the run a start hook candidate's recorded refusal
// names, or "" when none is recorded.
func rejection(t *testing.T, world *World, runID worlds.RunID) string {
	t.Helper()
	var conflicting string
	err := world.pool.QueryRow(context.Background(), `SELECT coalesce(max(conflicting_run_id), '') FROM workflow_start_hook_admissions WHERE run_id = $1 AND decision = 'rejected'`, runID).Scan(&conflicting)
	if err != nil {
		t.Fatalf("rejection of %s: %v", runID, err)
	}
	return conflicting
}

func count(t *testing.T, world *World, query string, args ...any) int {
	t.Helper()
	var n int
	if err := world.pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// TestStartHookRefusalCommitsWithItsDecision checks an admitted candidate's
// acceptance is recorded with its run, a refused candidate's refusal is
// recorded by the write that refuses it, which creates no run
// and no hook, and that the candidate is refused again with it.
func TestStartHookRefusalCommitsWithItsDecision(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	owner, refused := worlds.NewRunID(), worlds.NewRunID()
	start := &worlds.StartHook{Token: "start-token"}
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: owner, WorkflowName: "w", StartHook: start}); err != nil {
		t.Fatal(err)
	}
	if conflicting := rejection(t, world, owner); conflicting != "" {
		t.Fatalf("owner refused by %q", conflicting)
	}
	if accepted := count(t, world, `SELECT count(*) FROM workflow_start_hook_admissions WHERE run_id = $1 AND decision = 'accepted' AND token = $2`, owner, start.Token); accepted != 1 {
		t.Fatalf("owner's accepted admissions = %d", accepted)
	}
	for range 2 {
		_, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: refused, WorkflowName: "w", StartHook: start})
		conflict, ok := errors.AsType[*worlds.HookConflictError](err)
		if !ok || conflict.RunID != owner || conflict.Token != start.Token {
			t.Fatalf("conflicting start = %v, want a conflict naming %s", err, owner)
		}
		if conflicting := rejection(t, world, refused); conflicting != string(owner) {
			t.Fatalf("refused candidate's refusal names %q", conflicting)
		}
	}
	if runs, hooks := count(t, world, `SELECT count(*) FROM workflow_runs WHERE id = $1`, refused), count(t, world, `SELECT count(*) FROM workflow_hooks WHERE run_id = $1`, refused); runs != 0 || hooks != 0 {
		t.Fatalf("refused candidate left %d runs and %d hooks", runs, hooks)
	}
}

// TestConcurrentStartHookAdmissions races candidates for one token, and
// copies of each candidate, across two instances: one candidate is accepted,
// every copy of it gets its run_created, and every other candidate gets one
// refusal naming it, recorded for good.
func TestConcurrentStartHookAdmissions(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	a := testWorld(t, testPool(t, url, schema), Config{})
	b := testWorld(t, testPool(t, url, schema), Config{})
	ctx := context.Background()
	const candidates, copies = 4, 3
	runs := make([]worlds.RunID, candidates)
	for i := range runs {
		runs[i] = worlds.NewRunID()
	}
	type answer struct {
		runID  worlds.RunID
		result worlds.EventResult
		err    error
	}
	answers := make(chan answer, candidates*copies)
	var group sync.WaitGroup
	for i, runID := range runs {
		for c := range copies {
			world := a
			if (i+c)%2 == 1 {
				world = b
			}
			group.Go(func() {
				result, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "w", StartHook: &worlds.StartHook{Token: "raced"}})
				answers <- answer{runID, result, err}
			})
		}
	}
	group.Wait()
	close(answers)
	var winner worlds.RunID
	if err := a.pool.QueryRow(ctx, `SELECT run_id FROM workflow_hooks WHERE token = 'raced' AND claims_token`).Scan(&winner); err != nil {
		t.Fatal(err)
	}
	for got := range answers {
		if got.runID == winner {
			if got.err != nil || got.result.EventID != worlds.EventIDForSlot(1) {
				t.Fatalf("copy of the accepted candidate = %#v err=%v", got.result, got.err)
			}
			continue
		}
		if conflict, ok := errors.AsType[*worlds.HookConflictError](got.err); !ok || conflict.RunID != winner {
			t.Fatalf("copy of refused candidate %s = %v, want a conflict naming %s", got.runID, got.err, winner)
		}
	}
	var created int
	if err := a.pool.QueryRow(ctx, `SELECT count(*) FROM workflow_events WHERE run_id = $1 AND type = 'run_created'`, winner).Scan(&created); err != nil || created != 1 {
		t.Fatalf("copies of the accepted candidate created %d runs, err %v", created, err)
	}
	for _, runID := range runs {
		conflicting := rejection(t, a, runID)
		if want := runID == winner; want && conflicting != "" || !want && conflicting != string(winner) {
			t.Fatalf("%s refused by %q, winner %s", runID, conflicting, winner)
		}
	}
	if n := count(t, a, `SELECT count(*) FROM workflow_runs`); n != 1 {
		t.Fatalf("runs = %d", n)
	}
}

// TestResumeOfAFinishedRun checks a resume of a hook its finished run
// deleted is refused as the hook's, with or without a resume ID.
func TestResumeOfAFinishedRun(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "w"}); err != nil {
		t.Fatal(err)
	}
	for _, event := range []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeHookCreated, CorrelationID: "hook_a", Data: marshalData(protocol.HookCreatedData{Token: "finished", IsWebhook: true})},
		{EventType: worlds.EventTypeRunCompleted},
	} {
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: event}); err != nil {
			t.Fatal(err)
		}
	}
	data, _ := worlds.EncodeHookReceived([]byte(`"late"`), "w")
	received := worlds.EventsCreateRequest{EventType: worlds.EventTypeHookReceived, CorrelationID: "hook_a", Data: data}
	_, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: received, ResumeID: "resume_late"})
	if _, ok := errors.AsType[*worlds.HookNotFoundError](err); !ok {
		t.Fatalf("resume of a finished run = %v, want a *HookNotFoundError", err)
	}
	_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: received})
	if _, ok := errors.AsType[*worlds.HookNotFoundError](err); !ok {
		t.Fatalf("hook_received without a resume ID on a finished run = %v, want a *HookNotFoundError", err)
	}
}

// TestResumeStoresItsPayloadDigest checks a resume sent without a digest is
// stored with its payload's, so a repeat with another payload is refused.
func TestResumeStoresItsPayloadDigest(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "w"}); err != nil {
		t.Fatal(err)
	}
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: "hook_a", Data: marshalData(protocol.HookCreatedData{Token: "digest", IsWebhook: true})}}); err != nil {
		t.Fatal(err)
	}
	resume := func(payload string) (worlds.EventResult, error) {
		data, _ := worlds.EncodeHookReceived([]byte(payload), "w")
		return world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookReceived, CorrelationID: "hook_a", Data: data}, ResumeID: "resume_a"})
	}
	first, err := resume(`"one"`)
	if err != nil {
		t.Fatal(err)
	}
	var digest string
	if err := world.pool.QueryRow(ctx, `SELECT coalesce(resume_payload_digest, '') FROM workflow_events WHERE run_id = $1 AND resume_id = 'resume_a' AND id = $2 AND type = 'hook_received'`, runID, first.EventID).Scan(&digest); err != nil || digest != worlds.ResumeDigest([]byte(`"one"`)) {
		t.Fatalf("stored digest = %q err=%v", digest, err)
	}
	if repeat, err := resume(`"one"`); err != nil || repeat.EventID != first.EventID || repeat.Allocated != 0 {
		t.Fatalf("repeated resume = %#v err=%v", repeat, err)
	}
	if _, err := resume(`"two"`); !errors.Is(err, worlds.ErrEntityConflict) {
		t.Fatalf("resume repeated with another payload = %v, want ErrEntityConflict", err)
	}
}

// TestForceClaimedRefusalNamesTheTokensHolder checks a delivery to a hook
// whose token was taken over, and taken over again, is refused naming the
// token and the hook that holds it now.
func TestForceClaimedRefusalNamesTheTokensHolder(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	runs := []worlds.RunID{worlds.NewRunID(), worlds.NewRunID(), worlds.NewRunID()}
	for i, runID := range runs {
		if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "w"}); err != nil {
			t.Fatal(err)
		}
		event := worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: fmt.Sprintf("hook_%d", i), Data: marshalData(protocol.HookCreatedData{Token: "chained", Force: true, IsWebhook: true})}
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: event}); err != nil {
			t.Fatal(err)
		}
	}
	data, _ := protocol.Marshal(protocol.HookReceivedData{Payload: []byte(`"late"`), WorkflowName: "w", Token: "chained"})
	_, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runs[0], Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookReceived, CorrelationID: "hook_0", Data: data}})
	claimed, ok := errors.AsType[*worlds.HookForceClaimedError](err)
	if !ok || claimed.Token != "chained" || claimed.RunID != runs[2] || claimed.HookID != "hook_2" {
		t.Fatalf("delivery to a hook taken over twice = %#v (%v), want token chained held by hook_2 of %s", claimed, err, runs[2])
	}
	// Once the holder disposes its hook, the refusal names the claimant the
	// disposal recorded.
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runs[2], Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookDisposed, CorrelationID: "hook_2"}}); err != nil {
		t.Fatal(err)
	}
	_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runs[0], Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookReceived, CorrelationID: "hook_0", Data: data}})
	if claimed, ok := errors.AsType[*worlds.HookForceClaimedError](err); !ok || claimed.RunID != runs[1] || claimed.HookID != "hook_1" {
		t.Fatalf("delivery after the holder disposed = %#v (%v), want hook_1 of %s", claimed, err, runs[1])
	}
}

// TestRunsAreCreatedAtTheMintedSpecVersion checks a run is created at the
// newest spec version the World's capabilities allow.
func TestRunsAreCreatedAtTheMintedSpecVersion(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	runID := startRun(t, world, "")
	run, err := world.RunsGet(context.Background(), worlds.RunsGetInput{RunID: runID})
	if err != nil || run.SpecVersion != worlds.SpecVersionLocks || worlds.MintedSpecVersion(world.Capabilities()) != worlds.SpecVersionLocks {
		t.Fatalf("run spec version = %d err=%v", run.SpecVersion, err)
	}
}

// TestConsumedThroughIsStoredOnInBandWrites checks an in-band write's
// consumedThrough is stored with its event and returned on its answer and
// its reads, and an out-of-band write's is not.
func TestConsumedThroughIsStoredOnInBandWrites(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	runID := startRun(t, world, "")
	through := uint64(1)
	count := seqInBand(t, world, runID)
	written, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID,
		Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted, ConsumedThrough: &through}, InBand: true, ExpectedSeqInBand: new(count)})
	if err != nil {
		t.Fatal(err)
	}
	if written.Event == nil || written.Event.ConsumedThrough == nil || *written.Event.ConsumedThrough != through || written.Run == nil || written.Run.Status != worlds.StatusRunning {
		t.Fatalf("in-band answer = %+v", written)
	}
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_out", Data: marshalData(protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(time.Date(2030, time.January, 1, 0, 0, 0, 0, time.UTC).UnixMilli())}), ConsumedThrough: &through}}); err != nil {
		t.Fatal(err)
	}
	step := batchEvent(t, worlds.EventTypeStepCreated, "step", protocol.StepCreatedData{StepName: "s", Input: []byte(`"x"`)})
	step.ConsumedThrough = new(uint64(3))
	batch, err := batchInBand(t, world, runID, step, batchEvent(t, worlds.EventTypeWaitCreated, "wait_in", protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(time.Now().Add(time.Hour).UnixMilli())}))
	if err != nil || batch.Results[0].Err != nil || batch.Results[0].Event == nil || batch.Results[0].Step == nil || batch.Results[1].Wait == nil {
		t.Fatalf("batch = %+v err=%v", batch, err)
	}
	page, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID})
	if err != nil {
		t.Fatal(err)
	}
	var marks []any
	for _, event := range page.Data {
		if event.ConsumedThrough == nil {
			marks = append(marks, nil)
		} else {
			marks = append(marks, *event.ConsumedThrough)
		}
	}
	if want := []any{nil, uint64(1), nil, uint64(3), nil}; fmt.Sprint(marks) != fmt.Sprint(want) {
		t.Fatalf("consumedThrough of the log = %v, want %v", marks, want)
	}
}

// TestBatchOutcomeBarrier checks an in-band batch refuses every item after
// a refused outcome, whatever its entity, and an out-of-band batch only the
// items of the refused one's.
func TestBatchOutcomeBarrier(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	runID := startRun(t, world, "")
	events := []worlds.EventsCreateRequest{
		batchEvent(t, worlds.EventTypeStepCreated, "step_a", protocol.StepCreatedData{StepName: "a", Input: []byte(`"x"`)}),
		batchEvent(t, worlds.EventTypeStepCompleted, "step_missing", protocol.StepResultData{}),
		batchEvent(t, worlds.EventTypeWaitCreated, "wait", protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(time.Now().Add(time.Hour).UnixMilli())}),
	}
	barred, err := batchInBand(t, world, runID, events...)
	if err != nil {
		t.Fatal(err)
	}
	if barred.Results[0].Err != nil || !errors.Is(barred.Results[1].Err, worlds.ErrStepNotFound) || !errors.Is(barred.Results[2].Err, worlds.ErrStepNotStartable) || barred.Allocated != 1 {
		t.Fatalf("in-band batch = %+v", barred)
	}
	events[0] = batchEvent(t, worlds.EventTypeStepCreated, "step_b", protocol.StepCreatedData{StepName: "b", Input: []byte(`"x"`)})
	open, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runID, Events: events})
	if err != nil {
		t.Fatal(err)
	}
	if open.Results[0].Err != nil || open.Results[1].Err == nil || open.Results[2].Err != nil || open.Allocated != 0 {
		t.Fatalf("out-of-band batch = %+v", open)
	}
}

// BenchmarkEventsCreate measures appending one event to a run's log: a
// step_created, and a hook_received with a resume ID and payload digest.
// Each run takes at most 1000 events.
func BenchmarkEventsCreate(b *testing.B) {
	world := newTestWorld(b)
	ctx := context.Background()
	newRun := func() worlds.RunID {
		runID := worlds.NewRunID()
		if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "bench", Input: []byte(`"in"`)}); err != nil {
			b.Fatal(err)
		}
		return runID
	}
	b.Run("step_created", func(b *testing.B) {
		var runID worlds.RunID
		i := 0
		for b.Loop() {
			if i%1000 == 0 {
				b.StopTimer()
				runID = newRun()
				b.StartTimer()
			}
			data, _ := protocol.Marshal(protocol.StepCreatedData{StepName: "s", Input: []byte(`"x"`)})
			if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCreated, CorrelationID: fmt.Sprintf("step_%d", i), Data: data}}); err != nil {
				b.Fatal(err)
			}
			i++
		}
	})
	b.Run("hook_received", func(b *testing.B) {
		var runID worlds.RunID
		i := 0
		for b.Loop() {
			if i%1000 == 0 {
				b.StopTimer()
				runID = newRun()
				hook := worlds.HookID(fmt.Sprintf("hook_bench_%s", runID))
				if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: string(hook), Data: marshalData(protocol.HookCreatedData{Token: "bench-" + string(runID), IsWebhook: true})}}); err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
			}
			data, _ := protocol.Marshal(protocol.HookReceivedData{Payload: []byte(`"x"`)})
			if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookReceived, CorrelationID: fmt.Sprintf("hook_bench_%s", runID), Data: data}, ResumeID: fmt.Sprintf("resume_%d", i), ResumePayloadDigest: "00"}); err != nil {
				b.Fatal(err)
			}
			i++
		}
	})
}

// TestRateLimitReservesSlots reserves a key's slots one period apart: the
// first call goes at once, the second waits for its slot and is refused
// before it, and a call whose slot comes after its deadline fails and
// reserves nothing.
func TestRateLimitReservesSlots(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	runID := startRun(t, world, "")

	first, err := writeInBand(t, world, runID, worlds.EventTypeRateCreated, "rate_a", rateCreated("key", time.Hour, time.Now().Add(24*time.Hour)))
	if err != nil {
		t.Fatal(err)
	}
	var acquired protocol.RateAcquiredData
	if first.EventType != worlds.EventTypeRateAcquired || protocol.Unmarshal(first.Data, &acquired) != nil || acquired.AcquireAt == nil || timeOf(*acquired.AcquireAt).After(first.CreatedAt) || *acquired.Key != "key" {
		t.Fatalf("idle key's answer = %s %s at %v", first.EventType, first.Data, first.CreatedAt)
	}

	second, err := writeInBand(t, world, runID, worlds.EventTypeRateCreated, "rate_b", rateCreated("key", time.Hour, time.Now().Add(24*time.Hour)))
	if err != nil {
		t.Fatal(err)
	}
	var created protocol.RateCreatedData
	if second.EventType != worlds.EventTypeRateCreated || protocol.Unmarshal(second.Data, &created) != nil || created.AcquireAt == nil ||
		timeOf(*created.AcquireAt).Sub(timeOf(*acquired.AcquireAt)) < time.Hour-time.Millisecond || created.AllowReservedKey || created.CreatorMessageID != "msg_creator" {
		t.Fatalf("busy key's answer = %s %s", second.EventType, second.Data)
	}
	slot := slotOfResult(t, second)
	_, err = writeInBand(t, world, runID, worlds.EventTypeRateAcquired, "rate_b", protocol.RateAcquiredData{CreatedSlot: &slot})
	if early, ok := errors.AsType[*worlds.TooEarlyError](err); !ok || early.RetryAfter < 59*time.Minute || early.RetryAfter%time.Second != 0 {
		t.Fatalf("early claim = %v", err)
	}
	tat := rateTat(t, world, "key")

	failed, err := writeInBand(t, world, runID, worlds.EventTypeRateCreated, "rate_c", rateCreated("key", time.Hour, time.Now().Add(time.Minute)))
	if err != nil {
		t.Fatal(err)
	}
	var failure protocol.RateFailedData
	if failed.EventType != worlds.EventTypeRateFailed || protocol.Unmarshal(failed.Data, &failure) != nil || failure.Reason != "max_wait" || failure.AcquireAt == nil {
		t.Fatalf("call past its deadline = %s %s", failed.EventType, failed.Data)
	}
	if got := rateTat(t, world, "key"); got != tat {
		t.Fatalf("a failed call moved the key's tat from %d to %d", tat, got)
	}
}

// TestRateAcquiredTakesItsRecordedSlot claims a slot once it is due, and
// refuses a second claim.
func TestRateAcquiredTakesItsRecordedSlot(t *testing.T) {
	t.Parallel()
	clock := newTestClock()
	url, schema := testSchema(t)
	world := testWorld(t, testPool(t, url, schema), Config{Now: clock.Now})
	runID := startRun(t, world, "")
	deadline := time.Now().Add(time.Hour)
	if _, err := writeInBand(t, world, runID, worlds.EventTypeRateCreated, "rate_a", rateCreated("key", 200*time.Millisecond, deadline)); err != nil {
		t.Fatal(err)
	}
	waiting, err := writeInBand(t, world, runID, worlds.EventTypeRateCreated, "rate_b", rateCreated("key", 200*time.Millisecond, deadline))
	if err != nil || waiting.EventType != worlds.EventTypeRateCreated {
		t.Fatalf("second call = %s err=%v", waiting.EventType, err)
	}
	var created protocol.RateCreatedData
	if err := protocol.Unmarshal(waiting.Data, &created); err != nil {
		t.Fatal(err)
	}
	clock.add(timeOf(*created.AcquireAt).Sub(clock.Now()))
	slot := slotOfResult(t, waiting)
	claimed, err := writeInBand(t, world, runID, worlds.EventTypeRateAcquired, "rate_b", protocol.RateAcquiredData{CreatedSlot: &slot})
	if err != nil {
		t.Fatal(err)
	}
	var acquired protocol.RateAcquiredData
	if claimed.EventType != worlds.EventTypeRateAcquired || protocol.Unmarshal(claimed.Data, &acquired) != nil || *acquired.CreatedSlot != slot || *acquired.AcquireAt != *created.AcquireAt {
		t.Fatalf("claim = %s %s", claimed.EventType, claimed.Data)
	}
	if _, err := writeInBand(t, world, runID, worlds.EventTypeRateAcquired, "rate_b", protocol.RateAcquiredData{CreatedSlot: &slot}); !errors.Is(err, worlds.ErrEntityConflict) {
		t.Fatalf("second claim = %v", err)
	}
	other := uint64(1)
	if _, err := writeInBand(t, world, runID, worlds.EventTypeRateAcquired, "rate_c", protocol.RateAcquiredData{CreatedSlot: &other}); !errors.Is(err, worlds.ErrEntityConflict) {
		t.Fatalf("claim of another event = %v", err)
	}
}

// TestRateWritesAreRefused checks the rate limit writes refused before any
// key is touched.
func TestRateWritesAreRefused(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	runID := startRun(t, world, "")
	deadline := time.Now().Add(time.Hour)
	data, _ := protocol.Marshal(rateCreated("key", time.Second, deadline))
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRateCreated, CorrelationID: "rate", Data: data}}); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("out-of-band rate_created = %v", err)
	}
	if _, err := writeInBand(t, world, runID, worlds.EventTypeRateCreated, "rate", rateCreated("$reserved", time.Second, deadline)); !errors.Is(err, worlds.ErrRateLimitCallInvalid) {
		t.Fatalf("reserved key = %v", err)
	}
	reserved := rateCreated("$reserved", time.Second, deadline)
	reserved.AllowReservedKey = true
	committed, err := writeInBand(t, world, runID, worlds.EventTypeRateCreated, "rate_reserved", reserved)
	var fields map[string]any
	if err != nil || protocol.Unmarshal(committed.Data, &fields) != nil || fields["allowReservedKey"] != nil {
		t.Fatalf("allowed reserved key = %s err=%v, want a committed event without the opt-in", committed.Data, err)
	}
	invalid := rateCreated("key", time.Second, deadline)
	invalid.Limit = 0
	if _, err := writeInBand(t, world, runID, worlds.EventTypeRateCreated, "rate", invalid); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("limit 0 = %v", err)
	}
	if _, err := writeInBand(t, world, runID, worlds.EventTypeRateFailed, "rate", protocol.RateFailedData{Reason: "max_wait"}); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("rate_failed = %v", err)
	}
	older := startRun(t, world, "")
	if _, err := world.pool.Exec(ctx, `UPDATE workflow_runs SET spec_version = $2 WHERE id = $1`, older, strconv.Itoa(worlds.SpecVersion)); err != nil {
		t.Fatal(err)
	}
	if _, err := writeInBand(t, world, older, worlds.EventTypeRateCreated, "rate", rateCreated("key", time.Second, deadline)); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("rate_created on a spec 9 run = %v", err)
	}
	if keys := count(t, world, `SELECT count(*) FROM workflow_rate_limits WHERE key = 'key'`); keys != 0 {
		t.Fatal("a refused write reserved a slot")
	}
}

// TestRateEventsInBatch decides a batch's rate limit writes in order, as
// single writes, and reserves nothing behind a refused outcome.
func TestRateEventsInBatch(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	runID := startRun(t, world, "")
	deadline := time.Now().Add(24 * time.Hour)
	result, err := batchInBand(t, world, runID,
		batchEvent(t, worlds.EventTypeRateCreated, "rate_a", rateCreated("key", time.Hour, deadline)),
		batchEvent(t, worlds.EventTypeRateCreated, "rate_b", rateCreated("key", time.Hour, deadline)),
	)
	if err != nil {
		t.Fatal(err)
	}
	if result.Results[0].Err != nil || result.Results[0].EventType != worlds.EventTypeRateAcquired || result.Results[1].Err != nil || result.Results[1].EventType != worlds.EventTypeRateCreated || result.Allocated != 2 {
		t.Fatalf("batch = %+v", result)
	}
	tat := rateTat(t, world, "key")
	// A refused outcome bars the rate limit write behind it.
	result, err = batchInBand(t, world, runID,
		batchEvent(t, worlds.EventTypeStepCompleted, "step_missing", protocol.StepResultData{}),
		batchEvent(t, worlds.EventTypeRateCreated, "rate_c", rateCreated("key", time.Hour, deadline)),
	)
	if err != nil {
		t.Fatal(err)
	}
	if !errors.Is(result.Results[0].Err, worlds.ErrStepNotFound) || !errors.Is(result.Results[1].Err, worlds.ErrStepNotStartable) || result.Allocated != 0 {
		t.Fatalf("barred batch = %+v", result)
	}
	if got := rateTat(t, world, "key"); got != tat {
		t.Fatal("a barred write reserved a slot")
	}
}

// rateCreated returns a rate_created request on key of one call per period.
func rateCreated(key string, period time.Duration, deadline time.Time) protocol.RateCreatedData {
	return protocol.RateCreatedData{Key: key, Limit: 1, PeriodMs: uint64(period.Milliseconds()), ExpiresAt: protocol.Timestamp(deadline.UTC().UnixMilli()), CreatorMessageID: "msg_creator"}
}

// rateTat returns key's stored tat in microseconds.
func rateTat(t *testing.T, world *World, key string) int64 {
	t.Helper()
	var tat int64
	if err := world.pool.QueryRow(context.Background(), `SELECT tat_us FROM workflow_rate_limits WHERE key = $1`, key).Scan(&tat); err != nil {
		t.Fatal(err)
	}
	return tat
}

// batchInBand appends events as an in-band batch.
func batchInBand(t *testing.T, world *World, runID worlds.RunID, events ...worlds.EventsCreateRequest) (worlds.EventBatchResult, error) {
	t.Helper()
	count := seqInBand(t, world, runID)
	return world.EventsCreateBatch(context.Background(), worlds.EventsCreateBatchInput{RunID: runID, InBand: true, ExpectedSeqInBand: new(count), Events: events})
}

// batchEvent returns an event of data to append in a batch.
func batchEvent(t *testing.T, eventType worlds.EventType, correlationID string, data any) worlds.EventsCreateRequest {
	t.Helper()
	encoded, err := protocol.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	return worlds.EventsCreateRequest{EventType: eventType, CorrelationID: correlationID, Data: encoded}
}

// listed returns page with its items' IDs in their place.
func listed[T any](page worlds.PaginatedResponse[T], id func(T) string) worlds.PaginatedResponse[string] {
	ids := make([]string, len(page.Data))
	for i, item := range page.Data {
		ids[i] = id(item)
	}
	return worlds.PaginatedResponse[string]{Data: ids, HasMore: page.HasMore, Cursor: page.Cursor}
}
