package postgresworld

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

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
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: owner, WorkflowName: "w", StartHook: start}); err != nil {
		t.Fatal(err)
	}
	if conflicting := rejection(t, world, owner); conflicting != "" {
		t.Fatalf("owner refused by %q", conflicting)
	}
	if accepted := count(t, world, `SELECT count(*) FROM workflow_start_hook_admissions WHERE run_id = $1 AND decision = 'accepted' AND token = $2`, owner, start.Token); accepted != 1 {
		t.Fatalf("owner's accepted admissions = %d", accepted)
	}
	for range 2 {
		_, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: refused, WorkflowName: "w", StartHook: start})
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
				result, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "w", StartHook: &worlds.StartHook{Token: "raced"}})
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
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "w"}); err != nil {
		t.Fatal(err)
	}
	for _, event := range []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeHookCreated, CorrelationID: "hook_a", Data: jsonData(worlds.EventTypeHookCreated, `{"token":"finished"}`)},
		{EventType: worlds.EventTypeRunCompleted},
	} {
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: event}); err != nil {
			t.Fatal(err)
		}
	}
	data, _ := worlds.EncodeHookReceived([]byte(`"late"`), "w")
	received := worlds.EventsCreateRequest{EventType: worlds.EventTypeHookReceived, CorrelationID: "hook_a", Data: data}
	_, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: received, ResumeID: "resume_late"})
	if _, ok := errors.AsType[*worlds.HookNotFoundError](err); !ok {
		t.Fatalf("resume of a finished run = %v, want a *HookNotFoundError", err)
	}
	_, err = world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: received})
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
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "w"}); err != nil {
		t.Fatal(err)
	}
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: "hook_a", Data: jsonData(worlds.EventTypeHookCreated, `{"token":"digest"}`)}}); err != nil {
		t.Fatal(err)
	}
	resume := func(payload string) (worlds.EventResult, error) {
		data, _ := worlds.EncodeHookReceived([]byte(payload), "w")
		return world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookReceived, CorrelationID: "hook_a", Data: data}, ResumeID: "resume_a"})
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
		if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "w"}); err != nil {
			t.Fatal(err)
		}
		event := worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: fmt.Sprintf("hook_%d", i), Data: jsonData(worlds.EventTypeHookCreated, `{"token":"chained","force":true}`)}
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: event}); err != nil {
			t.Fatal(err)
		}
	}
	data, _ := worlds.MarshalEventData(worlds.EventTypeHookReceived, worlds.DataHookReceived{Payload: []byte(`"late"`), WorkflowName: "w", Token: "chained"})
	_, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runs[0], Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookReceived, CorrelationID: "hook_0", Data: data}})
	claimed, ok := errors.AsType[*worlds.HookForceClaimedError](err)
	if !ok || claimed.Token != "chained" || claimed.RunID != runs[2] || claimed.HookID != "hook_2" {
		t.Fatalf("delivery to a hook taken over twice = %#v (%v), want token chained held by hook_2 of %s", claimed, err, runs[2])
	}
	// Once the holder disposes its hook, the refusal names the claimant the
	// disposal recorded.
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runs[2], Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookDisposed, CorrelationID: "hook_2"}}); err != nil {
		t.Fatal(err)
	}
	_, err = world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runs[0], Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookReceived, CorrelationID: "hook_0", Data: data}})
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
	run, err := world.RunsGet(context.Background(), worlds.RunsGetParams{RunID: runID})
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
	written, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID,
		Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted, ConsumedThrough: &through}, InBand: true, ExpectedSeqInBand: count})
	if err != nil {
		t.Fatal(err)
	}
	if written.Event == nil || written.Event.ConsumedThrough == nil || *written.Event.ConsumedThrough != through || written.Run == nil || written.Run.Status != worlds.StatusRunning {
		t.Fatalf("in-band answer = %+v", written)
	}
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_out", Data: jsonData(worlds.EventTypeWaitCreated, `{"resumeAt":"2030-01-01T00:00:00Z"}`), ConsumedThrough: &through}}); err != nil {
		t.Fatal(err)
	}
	step := batchEvent(t, worlds.EventTypeStepCreated, "step", worlds.DataStepCreated{StepName: "s", Input: []byte(`"x"`)})
	step.ConsumedThrough = new(uint64(3))
	batch, err := batchInBand(t, world, runID, step, batchEvent(t, worlds.EventTypeWaitCreated, "wait_in", worlds.DataWaitCreated{ResumeAt: time.Now().Add(time.Hour)}))
	if err != nil || batch.Results[0].Err != nil || batch.Results[0].Event == nil || batch.Results[0].Step == nil || batch.Results[1].Wait == nil {
		t.Fatalf("batch = %+v err=%v", batch, err)
	}
	page, err := world.EventsList(ctx, worlds.EventsListParams{RunID: runID})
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
		batchEvent(t, worlds.EventTypeStepCreated, "step_a", worlds.DataStepCreated{StepName: "a", Input: []byte(`"x"`)}),
		batchEvent(t, worlds.EventTypeStepCompleted, "step_missing", worlds.DataStepResult{}),
		batchEvent(t, worlds.EventTypeWaitCreated, "wait", worlds.DataWaitCreated{ResumeAt: time.Now().Add(time.Hour)}),
	}
	barred, err := batchInBand(t, world, runID, events...)
	if err != nil {
		t.Fatal(err)
	}
	if barred.Results[0].Err != nil || !errors.Is(barred.Results[1].Err, worlds.ErrStepNotFound) || !errors.Is(barred.Results[2].Err, worlds.ErrStepNotStartable) || barred.Allocated != 1 {
		t.Fatalf("in-band batch = %+v", barred)
	}
	events[0] = batchEvent(t, worlds.EventTypeStepCreated, "step_b", worlds.DataStepCreated{StepName: "b", Input: []byte(`"x"`)})
	open, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchParams{RunID: runID, Events: events})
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
		if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "bench", Input: []byte(`"in"`)}); err != nil {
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
			data, _ := worlds.MarshalEventData(worlds.EventTypeStepCreated, worlds.DataStepCreated{StepName: "s", Input: []byte(`"x"`)})
			if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCreated, CorrelationID: fmt.Sprintf("step_%d", i), Data: data}}); err != nil {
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
				if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: string(hook), Data: jsonData(worlds.EventTypeHookCreated, fmt.Sprintf(`{"token":"bench-%s"}`, runID))}}); err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
			}
			data, _ := worlds.MarshalEventData(worlds.EventTypeHookReceived, worlds.DataHookReceived{Payload: []byte(`"x"`)})
			if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookReceived, CorrelationID: fmt.Sprintf("hook_bench_%s", runID), Data: data}, ResumeID: fmt.Sprintf("resume_%d", i), ResumePayloadDigest: "00"}); err != nil {
				b.Fatal(err)
			}
			i++
		}
	})
}
