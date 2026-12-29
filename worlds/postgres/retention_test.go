package postgresworld

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// retentionTables are the tables that hold rows of a run.
var retentionTables = []string{"workflow_runs", "workflow_events", "workflow_event_slots", "workflow_steps", "workflow_hooks", "workflow_waits", "workflow_queue", "workflow_stream_chunks", "workflow_stream_writers", "workflow_lock_calls", "workflow_start_hook_admissions"}

// TestExpireRuns checks a finished run's data is deleted once
// Config.DataRetention has passed since it ended, and not before, while its
// rows stay.
func TestExpireRuns(t *testing.T) {
	url, schema := testSchema(t)
	clock := newTestClock()
	world := testWorld(t, testPool(t, url, schema), Config{DataRetention: time.Hour, Now: clock.Now})
	ctx := context.Background()

	done := retentionRun(t, world, "done")
	// The hook's retained token keeps its row past the run's end.
	retained := clock.Now().Add(2 * time.Hour)
	writeEvent(t, world, done, worlds.EventTypeHookCreated, "hook_done", worlds.DataHookCreated{Token: "token_done", Metadata: []byte(`"metadata"`), TokenRetentionUntil: &retained})
	if _, err := world.writeStream(ctx, worlds.StreamsCreateWriteSessionOptions{RunID: done, Name: "out", WriterID: "wrtr_1"}, 0, [][]byte{[]byte("chunk")}); err != nil {
		t.Fatal(err)
	}
	complete(t, world, done)
	alive := retentionRun(t, world, "alive")

	// A finished run's data is kept for the hour.
	run, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: done})
	if err != nil || run.ExpiredAt == nil || run.ExpiredAt.Sub(*run.CompletedAt) != time.Hour || string(run.Output) != `"ok"` {
		t.Fatalf("finished run = %+v, %v", run, err)
	}
	clock.add(time.Hour - time.Millisecond)
	if due := dueRuns(t, world); len(due) != 0 {
		t.Fatalf("runs due before the retention passed = %v", due)
	}
	expired, err := world.expire(ctx, done)
	if err != nil || expired.Purged || expired.Deleted || expired.NextAt == nil || !expired.NextAt.Equal(*run.ExpiredAt) {
		t.Fatalf("expiry before the retention passed = %+v, %v", expired, err)
	}
	if purgedData(t, world, done) {
		t.Fatal("the run was purged before its retention passed")
	}

	// Once the hour has passed, reads hide the run's data before Worker
	// deletes it.
	clock.add(time.Millisecond)
	run, err = world.RunsGet(ctx, worlds.RunsGetParams{RunID: done})
	if err != nil || run.Input != nil || run.Output != nil {
		t.Fatalf("expired run before purge = %+v, %v", run, err)
	}
	if due := dueRuns(t, world); !slices.Equal(due, []worlds.RunID{done}) {
		t.Fatalf("runs due = %v, want the expired run only", due)
	}
	world.expireDue(ctx)
	if !purgedData(t, world, done) {
		t.Fatal("expireDue left the run's data")
	}
	// Its rows stay, and the chunks go.
	counts := rowCounts(t, world, done)
	for _, table := range []string{"workflow_runs", "workflow_events", "workflow_steps", "workflow_hooks", "workflow_stream_chunks"} {
		if counts[table] == 0 {
			t.Errorf("%s lost the expired run's rows", table)
		}
	}
	if chunks := count(t, world, `SELECT count(*) FROM workflow_stream_chunks WHERE run_id = $1 AND NOT eof`, done); chunks != 0 {
		t.Errorf("stream chunks of the expired run = %d", chunks)
	}
	if counts["workflow_stream_writers"] != 0 {
		t.Errorf("stream writers of the expired run = %d", counts["workflow_stream_writers"])
	}
	for _, event := range storedEvents(t, world, done) {
		if payload := worlds.EventPayload(event); payload != nil {
			t.Fatalf("%s of the expired run holds payload %s", event.EventType, payload)
		}
	}
	if run := rowCounts(t, world, alive); run["workflow_runs"] != 1 || purgedData(t, world, alive) {
		t.Error("a running run was expired")
	}
	// Nothing is due again until the hook's retention ends, which deletes
	// the hook and its token.
	if due := dueRuns(t, world); len(due) != 0 {
		t.Fatalf("runs due after the purge = %v", due)
	}
	clock.add(time.Hour)
	world.expireDue(ctx)
	if hooks := count(t, world, `SELECT count(*) FROM workflow_hooks WHERE run_id = $1`, done); hooks != 0 {
		t.Fatalf("%d hooks left once their retention ended", hooks)
	}
	if tokens := count(t, world, `SELECT count(*) FROM workflow_hooks WHERE run_id = $1 AND claims_token`, done); tokens != 0 {
		t.Fatalf("%d tokens left once their retention ended", tokens)
	}
}

// TestMetadataRetentionDeletesFinishedRuns checks a finished run is deleted
// with every row of it once Config.MetadataRetention has passed, a retained
// hook holds its run's deletion until its retention ends, lock keys stay,
// and the deleted run's ID is refused.
func TestMetadataRetentionDeletesFinishedRuns(t *testing.T) {
	url, schema := testSchema(t)
	clock := newTestClock()
	world := testWorld(t, testPool(t, url, schema), Config{MetadataRetention: 25 * time.Hour, Now: clock.Now})
	ctx := context.Background()

	done := retentionRun(t, world, "swept")
	if _, err := writeInBand(t, world, done, worlds.EventTypeLockCreated, "lock_swept", lockCreated("key_swept", 1)); err != nil {
		t.Fatal(err)
	}
	writeEvent(t, world, done, worlds.EventTypeHookCreated, "hook_swept", worlds.DataHookCreated{Token: "token_swept"})
	writeEvent(t, world, done, worlds.EventTypeHookDisposed, "hook_swept", nil)
	if _, err := world.writeStream(ctx, worlds.StreamsCreateWriteSessionOptions{RunID: done, Name: "out", WriterID: "wrtr_1"}, 0, [][]byte{[]byte("chunk")}); err != nil {
		t.Fatal(err)
	}
	complete(t, world, done)
	retainedRun := retentionRun(t, world, "retained")
	retained := clock.Now().Add(26 * time.Hour)
	writeEvent(t, world, retainedRun, worlds.EventTypeHookCreated, "hook_retained", worlds.DataHookCreated{Token: "token_retained", Metadata: []byte(`"m"`), TokenRetentionUntil: &retained})
	complete(t, world, retainedRun)
	alive := retentionRun(t, world, "alive")

	clock.add(25 * time.Hour)
	if due := dueRuns(t, world); len(due) != 0 {
		t.Fatalf("runs due as the retention ends = %v", due)
	}
	clock.add(time.Millisecond)
	world.expireDue(ctx)
	for table, count := range rowCounts(t, world, done) {
		if count != 0 {
			t.Errorf("%s kept %d rows of the deleted run", table, count)
		}
	}
	if state := lockState(t, world, "key_swept"); state.LastToken == 0 || len(state.Entries) != 0 {
		t.Fatalf("lock key of the deleted run = %+v, want it kept with no entry", state)
	}
	if rowCounts(t, world, retainedRun)["workflow_runs"] != 1 || rowCounts(t, world, alive)["workflow_runs"] != 1 {
		t.Fatal("deleted a run with a retained hook or a live run")
	}
	// A late write to the deleted run is refused as one to a finished run
	// (see TestSweptRunRefusals), creating it again is refused as its ID is
	// too old, and its queued start does not create it again.
	_, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: done, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_late", Data: jsonData(worlds.EventTypeStepCreated, `{"stepName":"step","input":"MQ=="}`)}})
	if !errors.Is(err, worlds.ErrEntityConflict) {
		t.Fatalf("write to a deleted run: %v", err)
	}
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: done, WorkflowName: "retention"}); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("creating a deleted run again: %v", err)
	}
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: done, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted, Data: jsonData(worlds.EventTypeRunStarted, `{"workflowName":"retention","input":"MQ=="}`)}}); err == nil {
		t.Fatal("a resilient start created a deleted run again")
	}
	if rowCounts(t, world, done)["workflow_runs"] != 0 {
		t.Fatal("the deleted run was created again")
	}

	// The retained hook holds its run until its retention ends.
	clock.add(time.Hour - 2*time.Millisecond)
	world.expireDue(ctx)
	if rowCounts(t, world, retainedRun)["workflow_runs"] != 1 {
		t.Fatal("deleted a run whose hook still retains its token")
	}
	clock.add(time.Millisecond)
	world.expireDue(ctx)
	for table, count := range rowCounts(t, world, retainedRun) {
		if count != 0 {
			t.Errorf("%s kept %d rows of the run once its hook's retention ended", table, count)
		}
	}
}

// TestSweptRunRefusals checks a run Config.MetadataRetention deleted is
// answered as the Workflow SDK's world-postgres answers it: each event with
// the refusal it gets on a finished run, a *RunExpiredError for a
// run_started, a resilient start, a hook_received and a step_started that
// does not create its step, and ErrEntityConflict alone for every other
// event, and a run_created as one whose ID is too old.
func TestSweptRunRefusals(t *testing.T) {
	t.Parallel()
	world, runID := sweptRun(t)
	ctx := context.Background()
	expired := func(err error) bool {
		_, ok := errors.AsType[*worlds.RunExpiredError](err)
		return ok && !errors.Is(err, worlds.ErrEntityConflict)
	}
	conflict := func(err error) bool {
		_, ok := errors.AsType[*worlds.RunExpiredError](err)
		return errors.Is(err, worlds.ErrEntityConflict) && !ok
	}
	cases := []struct {
		event   worlds.EventsCreateRequest
		inBand  bool
		refused func(error) bool
	}{
		{event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}, refused: expired},
		{event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted, Data: jsonData(worlds.EventTypeRunStarted, `{"deploymentId":"dpl_1","workflowName":"retention","input":"MQ=="}`)}, refused: expired},
		{event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookReceived, CorrelationID: "hook_late", Data: jsonData(worlds.EventTypeHookReceived, `{"payload":"MQ=="}`)}, refused: expired},
		{event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepStarted, CorrelationID: "step_late", Data: jsonData(worlds.EventTypeStepStarted, `{}`)}, refused: expired},
		{event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepStarted, CorrelationID: "step_late", Data: jsonData(worlds.EventTypeStepStarted, `{"stepName":"step","input":"MQ==","inline":true}`)}, refused: conflict},
		{event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_late", Data: jsonData(worlds.EventTypeStepCreated, `{"stepName":"step","input":"MQ=="}`)}, refused: conflict},
		{event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCompleted, CorrelationID: "step_late", Data: jsonData(worlds.EventTypeStepCompleted, `{"result":"MQ=="}`)}, refused: conflict},
		{event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepFailed, CorrelationID: "step_late", Data: jsonData(worlds.EventTypeStepFailed, `{}`)}, refused: conflict},
		{event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepRetrying, CorrelationID: "step_late", Data: jsonData(worlds.EventTypeStepRetrying, `{}`)}, refused: conflict},
		{event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: "hook_late", Data: jsonData(worlds.EventTypeHookCreated, `{"token":"token_late"}`)}, refused: conflict},
		{event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookDisposed, CorrelationID: "hook_late"}, refused: conflict},
		{event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_late", Data: jsonData(worlds.EventTypeWaitCreated, `{"resumeAt":"2030-01-01T00:00:00Z"}`)}, refused: conflict},
		{event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCompleted, CorrelationID: "wait_late"}, refused: conflict},
		{event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCompleted, Data: jsonData(worlds.EventTypeRunCompleted, `{"output":"MQ=="}`)}, refused: conflict},
		{event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunFailed, Data: jsonData(worlds.EventTypeRunFailed, `{}`)}, refused: conflict},
		{event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCancelled}, refused: conflict},
		{event: worlds.EventsCreateRequest{EventType: worlds.EventTypeAttrSet, Data: jsonData(worlds.EventTypeAttrSet, `{"changes":[{"key":"k","value":"v"}],"writer":{"type":"workflow"}}`)}, refused: conflict},
		{event: worlds.EventsCreateRequest{EventType: worlds.EventTypeLockCreated, CorrelationID: "lock_late", Data: mustData(t, worlds.EventTypeLockCreated, lockCreated("key_late", 1))}, inBand: true, refused: conflict},
		{event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRateCreated, CorrelationID: "rate_late", Data: mustData(t, worlds.EventTypeRateCreated, rateCreated("key_late", time.Hour, time.Now().Add(time.Hour)))}, inBand: true, refused: conflict},
	}
	for _, c := range cases {
		_, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: c.event, InBand: c.inBand})
		if !c.refused(err) {
			t.Errorf("%s %s to the deleted run: %v", c.event.EventType, c.event.Data, err)
		}
	}
	// A batch is refused as its first event alone.
	_, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchParams{RunID: runID, Events: []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeStepStarted, CorrelationID: "step_late", Data: jsonData(worlds.EventTypeStepStarted, `{}`)},
		{EventType: worlds.EventTypeStepCompleted, CorrelationID: "step_late", Data: jsonData(worlds.EventTypeStepCompleted, `{"result":"MQ=="}`)},
	}})
	if !expired(err) {
		t.Errorf("batch to the deleted run: %v", err)
	}
	_, err = world.EventsCreateBatch(ctx, worlds.EventsCreateBatchParams{RunID: runID, Events: []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeStepCompleted, CorrelationID: "step_late", Data: jsonData(worlds.EventTypeStepCompleted, `{"result":"MQ=="}`)},
	}})
	if !conflict(err) {
		t.Errorf("step_completed batch to the deleted run: %v", err)
	}
	// Creating it again is refused as its ID is too old.
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "retention"}); !errors.Is(err, worlds.ErrEventInvalid) || errors.Is(err, worlds.ErrRunNotFound) {
		t.Errorf("creating the deleted run again: %v", err)
	}
	for table, count := range rowCounts(t, world, runID) {
		if count != 0 {
			t.Errorf("%s holds %d rows of the deleted run after its late writes", table, count)
		}
	}
	// Reads find it missing.
	if _, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: runID}); !errors.Is(err, worlds.ErrRunNotFound) {
		t.Errorf("reading the deleted run: %v", err)
	}
}

// TestSweptRunStreams checks a stream of a run Config.MetadataRetention
// deleted takes no write, not even a close, reads as a stream with no
// chunks, and serves no data of a chunk that outlived the deletion.
func TestSweptRunStreams(t *testing.T) {
	t.Parallel()
	world, runID := sweptRun(t)
	ctx := context.Background()
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: runID, Name: "late", Chunk: []byte("chunk")}); err != nil {
		t.Fatal(err)
	}
	if err := world.StreamsClose(ctx, worlds.StreamsCloseParams{RunID: runID, Name: "late"}); err != nil {
		t.Fatal(err)
	}
	if chunks := count(t, world, `SELECT count(*) FROM workflow_stream_chunks WHERE run_id = $1`, runID); chunks != 0 {
		t.Fatalf("%d chunks written to the deleted run", chunks)
	}
	for _, name := range []string{"out", "late"} {
		page, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: name})
		if err != nil || len(page.Data) != 0 || page.Done {
			t.Errorf("chunks of the deleted run's stream %s = %+v, %v", name, page, err)
		}
		info, err := world.StreamsGetInfo(ctx, worlds.StreamsGetInfoParams{RunID: runID, Name: name})
		if err != nil || info.TailIndex != -1 || info.Done {
			t.Errorf("info of the deleted run's stream %s = %+v, %v", name, info, err)
		}
	}
	if names, err := world.StreamsList(ctx, worlds.StreamsListParams{RunID: runID}); err != nil || len(names) != 0 {
		t.Errorf("streams of the deleted run = %v, %v", names, err)
	}
	// A chunk that outlived the deletion is served without its data.
	if _, err := world.pool.Exec(ctx, world.q(`INSERT INTO workflow.workflow_stream_chunks (id, stream_id, run_id, data, eof) VALUES ('chnk_01JAAAAAAAAAAAAAAAAAAAAAAA', 'stray', $1, 'secret', false)`), runID); err != nil {
		t.Fatal(err)
	}
	page, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: "stray"})
	if err != nil || len(page.Data) != 1 || len(page.Data[0].Data) != 0 {
		t.Fatalf("stray chunk of the deleted run = %+v, %v", page, err)
	}
}

// TestSweptRunsAreKept checks the records of deleted runs are never
// deleted.
func TestSweptRunsAreKept(t *testing.T) {
	t.Parallel()
	clock := newTestClock()
	url, schema := testSchema(t)
	world := testWorld(t, testPool(t, url, schema), Config{MetadataRetention: 25 * time.Hour, DataRetention: time.Hour, Now: clock.Now})
	runID := retentionRun(t, world, "kept")
	complete(t, world, runID)
	clock.add(25*time.Hour + time.Millisecond)
	world.expireDue(context.Background())
	for range 3 {
		clock.add(365 * 24 * time.Hour)
		world.expireDue(context.Background())
		if err := world.reclaimEndedRuns(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if swept := count(t, world, `SELECT count(*) FROM workflow_swept_runs WHERE run_id = $1`, runID); swept != 1 {
		t.Fatalf("%d records of the deleted run, want it kept", swept)
	}
}

// TestMetadataRetentionReleasesManyLocks checks a run that ended holding
// more lock calls than one decision releases is deleted once its release
// is done through reclaims, handing its slots on.
func TestMetadataRetentionReleasesManyLocks(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	clock := newTestClock()
	world := testWorld(t, testPool(t, url, schema), Config{MetadataRetention: 25 * time.Hour, MaxRunEndRecords: 1, Now: clock.Now})
	holder, waiter := startRun(t, world, "dpl_1"), startRun(t, world, "dpl_1")
	createLocksAndHooks(t, world, holder, 5)
	if _, err := writeInBand(t, world, waiter, worlds.EventTypeLockCreated, "lock_w", lockCreated("key_4", 1)); err != nil {
		t.Fatal(err)
	}
	endAlone(t, world, holder)
	clock.add(25*time.Hour + time.Millisecond)
	expired, err := world.expire(context.Background(), holder)
	if err != nil || !expired.Deleted {
		t.Fatalf("expiry = %+v, %v; want the run deleted", expired, err)
	}
	for table, count := range rowCounts(t, world, holder) {
		if count != 0 {
			t.Errorf("%s kept %d rows of the deleted run", table, count)
		}
	}
	if state := lockState(t, world, "key_4"); len(state.Entries) != 1 || state.Entries[0].RunID != waiter || state.Entries[0].Status != worlds.LockEntryGranted {
		t.Fatalf("key state = %+v, want lock_w granted", state)
	}
	if wakes := count(t, world, `SELECT count(*) FROM workflow_queue WHERE run_id = $1`, waiter); wakes != 1 {
		t.Fatalf("%d wakes of the waiter queued, want 1", wakes)
	}
}

// TestDeleteDataOutcomes checks each outcome of RunsDeleteDataMany: a run
// deleted, deleted again, skipped while it runs, and an ID of no run.
func TestDeleteDataOutcomes(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	world := testWorld(t, testPool(t, url, schema), Config{})
	ctx := context.Background()
	done, alive := retentionRun(t, world, "done"), retentionRun(t, world, "alive")
	complete(t, world, done)
	missing := worlds.NewRunID()
	result, err := world.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyRequest{RunIDs: []worlds.RunID{done, alive, missing, "wrun_a.b"}})
	want := []worlds.RunsDeleteDataResult{
		{RunID: done, Outcome: worlds.DeleteDataDeleted},
		{RunID: alive, Outcome: worlds.DeleteDataSkipped, Reason: worlds.DeleteDataRunNotTerminal, Status: worlds.StatusRunning},
		{RunID: missing, Outcome: worlds.DeleteDataNotFound},
		{RunID: "wrun_a.b", Outcome: worlds.DeleteDataNotFound},
	}
	if err != nil || !slices.Equal(result.Results, want) || result.Summary != (worlds.DeleteDataSummary{Requested: 4, Deleted: 1, Skipped: 1, NotFound: 2}) {
		t.Fatalf("deletion = %+v, %v", result, err)
	}
	if !purgedData(t, world, done) || purgedData(t, world, alive) {
		t.Fatal("data_purged does not follow the deletion")
	}
	again, err := world.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyRequest{RunIDs: []worlds.RunID{done}})
	if err != nil || again.Results[0].Outcome != worlds.DeleteDataAlreadyDeleted {
		t.Fatalf("second deletion = %+v, %v", again, err)
	}
	if _, err := world.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyRequest{}); !errors.Is(err, worlds.ErrDeleteDataInvalid) {
		t.Fatalf("deletion of no run: %v", err)
	}
	// A cancelled request deletes nothing and answers its context's error.
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := world.RunsDeleteDataMany(cancelled, worlds.RunsDeleteDataManyRequest{RunIDs: []worlds.RunID{alive}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled deletion: %v", err)
	}
}

// TestReclaimEndedRunsReleasesWhatAnEndedRunHolds checks the retention loop
// finishes the release of a run whose end committed without the reclaims
// that follow it, and queues a wake of the run its slot handed on to.
func TestReclaimEndedRunsReleasesWhatAnEndedRunHolds(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	world := testWorld(t, testPool(t, url, schema), Config{MaxRunEndRecords: 1})
	holder, waiter := startRun(t, world, "dpl_1"), startRun(t, world, "dpl_1")
	createLocksAndHooks(t, world, holder, 3)
	if _, err := writeInBand(t, world, waiter, worlds.EventTypeLockCreated, "lock_w", lockCreated("key_2", 1)); err != nil {
		t.Fatal(err)
	}
	endAlone(t, world, holder)
	if err := world.reclaimEndedRuns(context.Background()); err != nil {
		t.Fatal(err)
	}
	if open := count(t, world, `SELECT count(*) FROM workflow_lock_calls WHERE run_id = $1 AND closed_reason IS NULL`, holder); open == 0 {
		t.Fatal("a run that just ended was released, want it left to its own process")
	}
	if _, err := world.pool.Exec(context.Background(), `UPDATE workflow_runs SET completed_at = completed_at - interval '2 minutes' WHERE id = $1`, holder); err != nil {
		t.Fatal(err)
	}
	if err := world.reclaimEndedRuns(context.Background()); err != nil {
		t.Fatal(err)
	}
	checkReleased(t, world, holder)
	if state := lockState(t, world, "key_2"); len(state.Entries) != 1 || state.Entries[0].RunID != waiter || state.Entries[0].Status != worlds.LockEntryGranted {
		t.Fatalf("key state = %+v, want lock_w granted", state)
	}
	if wakes := count(t, world, `SELECT count(*) FROM workflow_queue WHERE run_id = $1`, waiter); wakes != 1 {
		t.Fatalf("%d wakes of the waiter queued, want 1", wakes)
	}
}

func TestRetentionSettings(t *testing.T) {
	t.Setenv(dataRetentionEnv, "1.5")
	if got, err := retentionSetting("DataRetention", dataRetentionEnv, 0); err != nil || got != 36*time.Hour {
		t.Fatalf("from the environment = %v, %v", got, err)
	}
	if got, err := retentionSetting("DataRetention", dataRetentionEnv, time.Minute); err != nil || got != time.Minute {
		t.Fatalf("configured = %v, %v", got, err)
	}
	for _, raw := range []string{"0", "-1", "days"} {
		t.Setenv(dataRetentionEnv, raw)
		if _, err := retentionSetting("DataRetention", dataRetentionEnv, 0); err == nil {
			t.Errorf("%q was accepted", raw)
		}
	}
	if _, err := retentionSetting("DataRetention", dataRetentionEnv, -time.Second); err == nil {
		t.Error("a negative retention was accepted")
	}
}

func TestStartedWorldExpiresRuns(t *testing.T) {
	url, schema := testSchema(t)
	world := testWorld(t, testPool(t, url, schema), Config{DataRetention: time.Millisecond})
	done := retentionRun(t, world, "worker")
	complete(t, world, done)
	// Let the retention pass, since a started World checks once at start and
	// then every minute.
	time.Sleep(20 * time.Millisecond)

	if err := world.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for !purgedData(t, world, done) {
		if time.Now().After(deadline) {
			t.Fatal("the started World did not delete the finished run's data")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// testClock is a clock a test moves.
type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func newTestClock() *testClock {
	return &testClock{now: time.Now().UTC().Truncate(time.Millisecond)}
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// dueRuns returns the runs the World's indexes find due.
func dueRuns(t *testing.T, world *World) []worlds.RunID {
	t.Helper()
	ids, err := world.dueRuns(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return ids
}

// purgedData reports whether a run's rows no longer hold its data.
func purgedData(t *testing.T, world *World, runID worlds.RunID) bool {
	t.Helper()
	var purged bool
	if err := world.pool.QueryRow(context.Background(), `SELECT data_purged FROM workflow_runs WHERE id = $1`, runID).Scan(&purged); err != nil {
		t.Fatal(err)
	}
	return purged
}

// retentionRun creates a started run of the retention workflow with a
// completed step.
func retentionRun(t *testing.T, world *World, name string) worlds.RunID {
	t.Helper()
	return retentionRunOf(t, world, name, "retention")
}

func retentionRunOf(t *testing.T, world *World, name, workflow string) worlds.RunID {
	t.Helper()
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(context.Background(), worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: workflow, Input: []byte(`"input"`)}); err != nil {
		t.Fatal(err)
	}
	writeEvent(t, world, runID, worlds.EventTypeRunStarted, "", nil)
	writeEvent(t, world, runID, worlds.EventTypeStepCreated, "step_"+name, worlds.DataStepCreated{StepName: "step", Input: json.RawMessage(`1`)})
	writeEvent(t, world, runID, worlds.EventTypeStepStarted, "step_"+name, worlds.DataStepStarted{})
	writeEvent(t, world, runID, worlds.EventTypeStepCompleted, "step_"+name, worlds.DataStepResult{Result: json.RawMessage(`2`)})
	return runID
}

func complete(t *testing.T, world *World, runID worlds.RunID) {
	t.Helper()
	writeEvent(t, world, runID, worlds.EventTypeRunCompleted, "", worlds.DataRunCompleted{Output: json.RawMessage(`"ok"`)})
}

func writeEvent(t *testing.T, world *World, runID worlds.RunID, eventType worlds.EventType, correlationID string, data any) {
	t.Helper()
	event := worlds.EventsCreateRequest{EventType: eventType, CorrelationID: correlationID}
	if data != nil {
		encoded, err := worlds.MarshalEventData(eventType, data)
		if err != nil {
			t.Fatal(err)
		}
		event.Data = encoded
	}
	if _, err := world.EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: runID, Event: event}); err != nil {
		t.Fatalf("EventsCreate(%s %s): %v", eventType, correlationID, err)
	}
}

// rowCounts returns how many rows of runID each table holds.
func rowCounts(t *testing.T, world *World, runID worlds.RunID) map[string]int {
	t.Helper()
	counts := map[string]int{}
	for _, table := range retentionTables {
		var count int
		column := "run_id"
		if table == "workflow_runs" {
			column = "id"
		}
		if err := world.pool.QueryRow(context.Background(), `SELECT count(*) FROM `+table+` WHERE `+column+` = $1`, string(runID)).Scan(&count); err != nil {
			t.Fatal(err)
		}
		counts[table] = count
	}
	return counts
}

func TestPurgeDeletesStartHookMetadata(t *testing.T) {
	url, schema := testSchema(t)
	world := testWorld(t, testPool(t, url, schema), Config{})
	ctx := context.Background()
	runID := runRetentionStartHook
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "retention", StartHook: &worlds.StartHook{Token: "purged-start", Metadata: []byte(`"metadata"`)}, Attributes: map[string]string{worlds.RetentionAttribute: worlds.RetainNone.String()}, AllowReservedAttributes: true}); err != nil {
		t.Fatal(err)
	}
	writeEvent(t, world, runID, worlds.EventTypeRunCancelled, "", nil)
	created := storedEvents(t, world, runID)[0]
	start := worlds.RunStartHook(created.Data)
	if start == nil || start.Token != "purged-start" || start.Metadata != nil {
		t.Fatalf("run_created start hook after purge = %+v", start)
	}
	_ = ctx
}

// storedEvents returns the run's events as its rows hold them.
func storedEvents(t *testing.T, world *World, runID worlds.RunID) []worlds.Event {
	t.Helper()
	rows, err := world.pool.Query(context.Background(), world.q(`SELECT `+eventColumns+` FROM workflow.workflow_events WHERE run_id = $1 ORDER BY id`), runID)
	if err != nil {
		t.Fatal(err)
	}
	events, err := collect(rows, scanEvent)
	if err != nil {
		t.Fatal(err)
	}
	return events
}

// runRetentionStartHook is a run ID minted when the tests start, as a World requires
// of a new run.
var runRetentionStartHook = worlds.NewRunID()

// sweptRun returns a World and a run of it Config.MetadataRetention
// deleted, which wrote to the stream "out" before it ended.
func sweptRun(t *testing.T) (*World, worlds.RunID) {
	t.Helper()
	clock := newTestClock()
	url, schema := testSchema(t)
	world := testWorld(t, testPool(t, url, schema), Config{MetadataRetention: 25 * time.Hour, Now: clock.Now})
	runID := retentionRun(t, world, "swept")
	if err := world.StreamsWrite(context.Background(), worlds.StreamsWriteParams{RunID: runID, Name: "out", Chunk: []byte("chunk")}); err != nil {
		t.Fatal(err)
	}
	complete(t, world, runID)
	clock.add(25*time.Hour + time.Millisecond)
	world.expireDue(context.Background())
	if rowCounts(t, world, runID)["workflow_runs"] != 0 || count(t, world, `SELECT count(*) FROM workflow_swept_runs WHERE run_id = $1`, runID) != 1 {
		t.Fatal("the run was not deleted")
	}
	return world, runID
}

// mustData returns event Data of eventType holding value.
func mustData(t *testing.T, eventType worlds.EventType, value any) []byte {
	t.Helper()
	data, err := worlds.MarshalEventData(eventType, value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}
