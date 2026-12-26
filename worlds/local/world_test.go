package localworld_test

import (
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/worlds"
	localworld "github.com/eriicafes/go-workflow/worlds/local"
	remoteworld "github.com/eriicafes/go-workflow/worlds/remote"
	testingworld "github.com/eriicafes/go-workflow/worlds/testing"
	"github.com/eriicafes/go-workflow/worlds/worldkit"
	_ "modernc.org/sqlite"
)

func TestConformance(t *testing.T) {
	t.Parallel()
	testingworld.Conformance(t, func(t *testing.T) worlds.World {
		return startWorld(t, localworld.Config{Dir: t.TempDir()}, nil)
	})
}

func TestConformanceDelivery(t *testing.T) {
	t.Parallel()
	testingworld.ConformanceDelivery(t, func(t *testing.T, executor worlds.Executor) worlds.World {
		world, err := localworld.Open(localworld.Config{Dir: t.TempDir(), SkipRecovery: true}, executor)
		if err != nil {
			t.Fatal(err)
		}
		if err := world.Prepare(context.Background()); err != nil {
			_ = world.Close()
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = world.Close() })
		return world
	})
}

// TestConformanceShared runs the concurrency contract against two Worlds on
// one data directory, as two processes would share it.
func TestConformanceShared(t *testing.T) {
	t.Parallel()
	testingworld.ConformanceShared(t, func(t *testing.T) (worlds.World, worlds.World) {
		dir := t.TempDir()
		return startWorld(t, localworld.Config{Dir: dir}, nil), startWorld(t, localworld.Config{Dir: dir}, nil)
	})
}

func TestWorldVectors(t *testing.T) {
	t.Parallel()
	testingworld.WorldVectors(t, func(t *testing.T, now func() time.Time) worlds.World {
		return startWorld(t, localworld.Config{Dir: t.TempDir(), SkipRecovery: true, Now: now}, nil)
	}, nil)
}

func TestRequiresPrepare(t *testing.T) {
	t.Parallel()
	world, err := localworld.Open(localworld.Config{Dir: t.TempDir()}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: runA}); !errors.Is(err, localworld.ErrNotPrepared) {
		t.Fatalf("read before Prepare = %v", err)
	}
	if _, err := world.Queue(ctx, queued(runA, "wf", 0)); !errors.Is(err, localworld.ErrNotPrepared) {
		t.Fatalf("queue before Prepare = %v", err)
	}
	if err := world.Close(); err != nil {
		t.Fatal(err)
	}
	if err := world.Prepare(ctx); !errors.Is(err, localworld.ErrClosed) {
		t.Fatalf("Prepare after Close = %v", err)
	}
	if _, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: runA}); !errors.Is(err, localworld.ErrClosed) {
		t.Fatalf("read after Close = %v", err)
	}
}

func TestDataDirDefaultsToTheEnvironment(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("WORKFLOW_LOCAL_DATA_DIR", dir)
	world := startWorld(t, localworld.Config{}, nil)
	if _, err := world.EventsCreateRun(context.Background(), worlds.EventRunCreatedRequest{RunID: runEnv, WorkflowName: "env"}); err != nil {
		t.Fatal(err)
	}
	if count := queryInt(t, dir, "SELECT count(*) FROM runs"); count != 1 {
		t.Fatalf("runs in %s = %d", dir, count)
	}
}

func TestPersistsAcrossReopen(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	world := startWorld(t, localworld.Config{Dir: dir}, nil)
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runPersist, WorkflowName: "persist", Input: []byte(`"in"`), Attributes: map[string]string{"k": "v"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchParams{RunID: runPersist, Events: []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeRunStarted},
		{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_a", Data: jsonData(worlds.EventTypeStepCreated, `{"stepName":"a"}`)},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runPersist, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: "hook_a", Data: jsonData(worlds.EventTypeHookCreated, `{"token":"Persist/Token"}`)}}); err != nil {
		t.Fatal(err)
	}
	if err := world.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiParams{RunID: runPersist, Name: "out/1", Chunks: [][]byte{[]byte("x"), []byte("y")}}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"held", ""} {
		if err := world.StreamsClose(ctx, worlds.StreamsCloseParams{RunID: runPersist, Name: name}); err != nil {
			t.Fatal(err)
		}
	}
	if err := world.Close(); err != nil {
		t.Fatal(err)
	}

	reopened := startWorld(t, localworld.Config{Dir: dir, SkipRecovery: true}, nil)
	run, err := reopened.RunsGet(ctx, worlds.RunsGetParams{RunID: runPersist})
	if err != nil || run.Status != worlds.StatusRunning || string(run.Input) != `"in"` || run.Attributes["k"] != "v" {
		t.Fatalf("run = %#v err=%v", run, err)
	}
	events, err := reopened.EventsList(ctx, worlds.EventsListParams{RunID: runPersist})
	if err != nil || len(events.Data) != 4 {
		t.Fatalf("events = %#v err=%v", events, err)
	}
	if step, err := reopened.StepsGet(ctx, worlds.StepsGetParams{RunID: runPersist, StepID: "step_a"}); err != nil || step.StepName != "a" {
		t.Fatalf("step = %#v err=%v", step, err)
	}
	if hook, err := reopened.HooksGetByToken(ctx, worlds.HooksGetByTokenParams{Token: "Persist/Token"}); err != nil || hook.HookID != "hook_a" {
		t.Fatalf("hook = %#v err=%v", hook, err)
	}
	_, err = reopened.HooksGetByToken(ctx, worlds.HooksGetByTokenParams{Token: "persist/token"})
	if _, ok := errors.AsType[*worlds.HookNotFoundError](err); !ok {
		t.Fatalf("tokens differing only by case collided: %v", err)
	}
	chunks, err := reopened.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runPersist, Name: "out/1"})
	if err != nil || len(chunks.Data) != 2 || string(chunks.Data[1].Data) != "y" || chunks.Data[1].Index != 1 {
		t.Fatalf("chunks = %#v err=%v", chunks, err)
	}
	names, err := reopened.StreamsList(ctx, worlds.StreamsListParams{RunID: runPersist})
	if err != nil || len(names) != 3 || names[0] != "" || names[1] != "held" || names[2] != "out/1" {
		t.Fatalf("stream names = %q err=%v", names, err)
	}
	for _, name := range []string{"held", ""} {
		if info, err := reopened.StreamsGetInfo(ctx, worlds.StreamsGetInfoParams{RunID: runPersist, Name: name}); err != nil || !info.Done {
			t.Fatalf("closed stream %q after restart = %#v err=%v", name, info, err)
		}
	}
	next, err := reopened.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runPersist, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: "w", Data: jsonData(worlds.EventTypeWaitCreated, `{"resumeAt":"2099-01-01T00:00:00.000Z"}`)}})
	if err != nil || next.EventID != worlds.EventIDForSlot(5) {
		t.Fatalf("append after reopen = %#v err=%v", next, err)
	}
}

func TestViewsHoldNoPayloadsAndEventsHoldCBOR(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	world := startWorld(t, localworld.Config{Dir: dir}, nil)
	runID := runPayloads
	// Payloads are bytes, base64 in event JSON.
	b64 := func(value string) string { return base64.StdEncoding.EncodeToString([]byte(value)) }
	metadata := b64(`"hook-metadata-bytes"`)
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "payloads", Input: []byte(`"run-input-bytes"`)}); err != nil {
		t.Fatal(err)
	}
	for _, event := range []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeRunStarted},
		{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_a", Data: jsonData(worlds.EventTypeStepCreated, `{"stepName":"a","input":"`+b64(`"step-input-bytes"`)+`"}`)},
		{EventType: worlds.EventTypeStepStarted, CorrelationID: "step_a"},
		{EventType: worlds.EventTypeStepRetrying, CorrelationID: "step_a", Data: jsonData(worlds.EventTypeStepRetrying, `{"error":"`+b64(`"step-error-bytes"`)+`"}`)},
		{EventType: worlds.EventTypeStepStarted, CorrelationID: "step_a"},
		{EventType: worlds.EventTypeStepCompleted, CorrelationID: "step_a", Data: jsonData(worlds.EventTypeStepCompleted, `{"result":"`+b64(`"step-output-bytes"`)+`"}`)},
		// The hook's retained token keeps it readable after its run ends.
		{EventType: worlds.EventTypeHookCreated, CorrelationID: "hook_a", Data: jsonData(worlds.EventTypeHookCreated, `{"token":"payload-token","metadata":"`+metadata+`","tokenRetentionUntil":"`+time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano)+`"}`)},
		{EventType: worlds.EventTypeRunCompleted, Data: jsonData(worlds.EventTypeRunCompleted, `{"output":"`+b64(`"run-output-bytes"`)+`"}`)},
	} {
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: event}); err != nil {
			t.Fatalf("%s: %v", event.EventType, err)
		}
	}
	payloads := []string{"run-input-bytes", "run-output-bytes", "step-input-bytes", "step-error-bytes", "step-output-bytes", "hook-metadata-bytes"}
	for _, query := range []string{"SELECT doc FROM runs", "SELECT doc FROM steps", "SELECT doc FROM hooks"} {
		for _, doc := range queryStrings(t, dir, query) {
			for _, payload := range payloads {
				if strings.Contains(doc, payload) || strings.Contains(doc, b64(`"`+payload+`"`)) {
					t.Fatalf("%s holds payload %s: %s", query, payload, doc)
				}
			}
		}
	}
	// Events hold their payloads as raw bytes, not base64.
	docs := strings.Join(queryStrings(t, dir, "SELECT data FROM events"), "")
	for _, payload := range payloads {
		if !strings.Contains(docs, payload) || strings.Contains(docs, b64(`"`+payload+`"`)) {
			t.Fatalf("events do not hold %s as raw bytes", payload)
		}
	}
	run, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: runID})
	if err != nil || string(run.Input) != `"run-input-bytes"` || string(run.Output) != `"run-output-bytes"` || run.Error != nil {
		t.Fatalf("run = %#v err=%v", run, err)
	}
	step, err := world.StepsGet(ctx, worlds.StepsGetParams{RunID: runID, StepID: "step_a"})
	if err != nil || string(step.Input) != `"step-input-bytes"` || string(step.Output) != `"step-output-bytes"` || string(step.Error) != `"step-error-bytes"` || step.Attempt != 2 {
		t.Fatalf("step = %#v err=%v", step, err)
	}
	hook, err := world.HooksGet(ctx, worlds.HooksGetParams{HookID: "hook_a"})
	if err != nil || string(hook.Metadata) != `"hook-metadata-bytes"` {
		t.Fatalf("hook = %#v err=%v", hook, err)
	}
	stripped, err := world.HooksGet(ctx, worlds.HooksGetParams{HookID: "hook_a", ResolveData: worlds.ResolveDataNone})
	if err != nil || stripped.Metadata != nil {
		t.Fatalf("ResolveDataNone hook = %#v err=%v", stripped, err)
	}
}

func TestZeroRetentionPurgesWithTheRunsEnd(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	world := startWorld(t, localworld.Config{Dir: dir}, nil)
	runID := runPurge
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "purge", Input: []byte(`"run-input-bytes"`), Attributes: map[string]string{"$retention": "0"}, AllowReservedAttributes: true}); err != nil {
		t.Fatal(err)
	}
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: runID, Name: "out", Chunk: []byte("chunk-bytes")}); err != nil {
		t.Fatal(err)
	}
	for _, eventType := range []worlds.EventType{worlds.EventTypeRunStarted, worlds.EventTypeRunCancelled} {
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: eventType}}); err != nil {
			t.Fatal(err)
		}
	}
	docs := strings.Join(queryStrings(t, dir, "SELECT data FROM events"), "")
	if strings.Contains(docs, "run-input-bytes") {
		t.Fatal("run_created kept its input")
	}
	if count := queryInt(t, dir, "SELECT count(*) FROM stream_chunks WHERE eof = 0"); count != 0 {
		t.Fatalf("chunks left: %d", count)
	}
	run, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: runID})
	if err != nil || run.ExpiredAt == nil {
		t.Fatalf("run = %#v err=%v", run, err)
	}
	chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: "out"})
	if err != nil || len(chunks.Data) != 0 || !chunks.Done {
		t.Fatalf("chunks = %+v, err=%v", chunks, err)
	}
	// A purged run's new stream is closed as it is first written, and holds
	// nothing.
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: runID, Name: "new", Chunk: []byte("x")}); err != nil {
		t.Fatalf("write to a purged run = %v", err)
	}
	if chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: "new"}); err != nil || len(chunks.Data) != 0 || !chunks.Done {
		t.Fatalf("purged run's new stream = %+v, err=%v", chunks, err)
	}
}

func TestRefusesANewerSchema(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	world := startWorld(t, localworld.Config{Dir: dir}, nil)
	if err := world.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", filepath.Join(dir, "world.db"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("PRAGMA user_version = 1000"); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()
	newer, err := localworld.Open(localworld.Config{Dir: dir}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer newer.Close()
	if err := newer.Prepare(context.Background()); err == nil || !strings.Contains(err.Error(), "is newer than") {
		t.Fatalf("Prepare = %v, want the newer schema refused", err)
	}
}

func TestCapabilitiesReportLocksAndRateLimits(t *testing.T) {
	t.Parallel()
	world := startWorld(t, localworld.Config{Dir: t.TempDir()}, nil)
	capabilities := world.Capabilities()
	if !capabilities.RateLimits || !capabilities.RateEventsInBatch || !capabilities.Locks || !capabilities.LockTicks || !capabilities.ConsumedThrough || !capabilities.BatchOutcomeBarrier {
		t.Fatalf("capabilities = %+v", capabilities)
	}
	if _, ok := any(world).(worlds.Locks); !ok {
		t.Fatal("World does not implement worlds.Locks")
	}
	if version := worlds.MintedSpecVersion(capabilities); version != 11 {
		t.Fatalf("runs are minted at spec %d, want 11", version)
	}
}

func TestTagIsolation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	untagged := startWorld(t, localworld.Config{Dir: dir}, nil)
	a := startWorld(t, localworld.Config{Dir: dir, Tag: "a"}, nil)
	b := startWorld(t, localworld.Config{Dir: dir, Tag: "b"}, nil)
	for world, id := range map[*localworld.World]worlds.RunID{untagged: runShared, a: runA, b: runB} {
		if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: id, WorkflowName: "tags"}); err != nil {
			t.Fatal(err)
		}
		// A stream name carries its run.
		if err := world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: id, Name: worlds.MustUserStreamName(id, "out"), Chunk: []byte("x")}); err != nil {
			t.Fatal(err)
		}
	}
	// A tagged World reads its tag's runs and untagged ones, and an untagged
	// World only untagged ones. A list is not scoped by tag: it holds every
	// run.
	for _, check := range []struct {
		world   *localworld.World
		visible []worlds.RunID
		hidden  []worlds.RunID
	}{
		{untagged, []worlds.RunID{runShared}, []worlds.RunID{runA, runB}},
		{a, []worlds.RunID{runShared, runA}, []worlds.RunID{runB}},
		{b, []worlds.RunID{runShared, runB}, []worlds.RunID{runA}},
	} {
		for _, id := range check.visible {
			if _, err := check.world.RunsGet(ctx, worlds.RunsGetParams{RunID: id}); err != nil {
				t.Fatalf("visible run %s: %v", id, err)
			}
		}
		for _, id := range check.hidden {
			if _, err := check.world.RunsGet(ctx, worlds.RunsGetParams{RunID: id}); !errors.Is(err, worlds.ErrRunNotFound) {
				t.Fatalf("hidden run %s = %v", id, err)
			}
			// A run's events and streams are read whatever its tag.
			if page, err := check.world.EventsList(ctx, worlds.EventsListParams{RunID: id}); err != nil || len(page.Data) != 1 {
				t.Fatalf("hidden run %s events = %+v err=%v", id, page, err)
			}
			if names, err := check.world.StreamsList(ctx, worlds.StreamsListParams{RunID: id}); err != nil || len(names) != 1 {
				t.Fatalf("hidden run %s streams = %q err=%v", id, names, err)
			}
		}
		page, err := check.world.RunsList(ctx, worlds.RunsListParams{})
		if err != nil || len(page.Data) != 3 {
			t.Fatalf("listed %d runs, want every tag's 3: %v", len(page.Data), err)
		}
	}
	// Clearing a tag removes only its data.
	if err := a.Clear(ctx); err != nil {
		t.Fatal(err)
	}
	if count := queryInt(t, dir, "SELECT count(*) FROM runs"); count != 2 {
		t.Fatalf("runs after clearing a tag = %d", count)
	}
	if count := queryInt(t, dir, "SELECT count(*) FROM stream_chunks WHERE tag = 'a'"); count != 0 {
		t.Fatalf("chunks of the cleared tag = %d", count)
	}
	if _, err := b.RunsGet(ctx, worlds.RunsGetParams{RunID: runB}); err != nil {
		t.Fatalf("other tag's run after clear: %v", err)
	}
}

type doubleInput struct{ Value int }
type doubleOutput struct{ Value int }

func (doubleInput) Workflow(doubleOutput) {}

func TestRunsWorkflows(t *testing.T) {
	t.Parallel()
	registry := new(workflow.Registry)
	workflow.Register(registry, double)
	workflow.RegisterStep(registry, doubleStep)
	world := startWorld(t, localworld.Config{Dir: t.TempDir()}, registry)
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 10*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, doubleInput{Value: 21})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if output.Value != 42 {
		t.Fatalf("output = %#v", output)
	}
}

func TestRecoveryQueuesActiveRunsAgain(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	registry := new(workflow.Registry)
	workflow.Register(registry, double)
	workflow.RegisterStep(registry, doubleStep)
	world := startWorld(t, localworld.Config{Dir: dir, Tag: "mine"}, registry)
	input, err := worlds.EncodePayload([1]doubleInput{{Value: 4}}, worlds.PayloadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	// A run whose flow was queued in memory when the process stopped, and
	// one of another tag, which this World leaves alone.
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: worlds.WorkflowName[doubleInput](), Input: input}); err != nil {
		t.Fatal(err)
	}
	if _, err := world.Queue(ctx, queued(runID, worlds.WorkflowName[doubleInput](), time.Hour)); err != nil {
		t.Fatal(err)
	}
	other := startWorld(t, localworld.Config{Dir: dir, Tag: "theirs", SkipRecovery: true}, nil)
	otherID := worlds.NewRunID()
	if _, err := other.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: otherID, WorkflowName: worlds.WorkflowName[doubleInput](), Input: input}); err != nil {
		t.Fatal(err)
	}
	if err := world.Close(); err != nil {
		t.Fatal(err)
	}

	reopened := startWorld(t, localworld.Config{Dir: dir, Tag: "mine"}, registry)
	run, err := reopened.RunsWaitForTerminalStatus(ctx, worlds.RunsWaitForTerminalStatusParams{RunID: runID, Timeout: 10 * time.Second})
	var output doubleInput
	if err != nil || run.Status != worlds.StatusCompleted || worlds.DecodePayload(run.Output, nil, &output) != nil || output.Value != 8 {
		t.Fatalf("run after restart = %#v err=%v", run, err)
	}
	if run, err := other.RunsGet(ctx, worlds.RunsGetParams{RunID: otherID}); err != nil || run.Status != worlds.StatusPending {
		t.Fatalf("other tag's run = %#v err=%v", run, err)
	}
}

func TestClear(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	world := startWorld(t, localworld.Config{Dir: dir}, nil)
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runClear, WorkflowName: "clear"}); err != nil {
		t.Fatal(err)
	}
	if _, err := world.Queue(ctx, queued(runClear, "clear", time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := world.Clear(ctx); err != nil {
		t.Fatal(err)
	}
	if count := queryInt(t, dir, "SELECT count(*) FROM runs") + queryInt(t, dir, "SELECT count(*) FROM events"); count != 0 {
		t.Fatalf("Clear left %d rows", count)
	}
	// The World stays open.
	if _, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: runClear}); !errors.Is(err, worlds.ErrRunNotFound) {
		t.Fatalf("run after Clear = %v", err)
	}
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runAfter, WorkflowName: "clear"}); err != nil {
		t.Fatalf("create after Clear: %v", err)
	}
	if _, err := world.Queue(ctx, queued(runAfter, "clear", 0)); err != nil {
		t.Fatalf("queue after Clear: %v", err)
	}
	if err := world.Clear(ctx); err != nil {
		t.Fatalf("second Clear = %v", err)
	}
	if err := world.Close(); err != nil {
		t.Fatal(err)
	}
	if err := world.Clear(ctx); !errors.Is(err, localworld.ErrClosed) {
		t.Fatalf("Clear after Close = %v", err)
	}

	unprepared, err := localworld.Open(localworld.Config{Dir: t.TempDir()}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer unprepared.Close()
	if err := unprepared.Clear(ctx); !errors.Is(err, localworld.ErrNotPrepared) {
		t.Fatalf("Clear before Prepare = %v", err)
	}
}

// pinnedRun is a workflow a remote app runs.
type pinnedRun struct {
	workflow.Struct[string]
}

func TestDeploymentAffinityDeliversToTheRunsDeployment(t *testing.T) {
	t.Parallel()
	paths := make(chan string, 1)
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case paths <- r.URL.Path:
		default:
		}
		_, _ = io.WriteString(w, `{}`)
	}))
	t.Cleanup(app.Close)
	executor := remoteworld.Executor{FlowURL: remoteworld.FlowURLFunc(func(_ context.Context, deploymentID string) (string, error) {
		return app.URL + "/" + deploymentID, nil
	})}
	world, err := localworld.Open(localworld.Config{Dir: t.TempDir(), DeploymentAffinity: true}, executor)
	if err != nil {
		t.Fatal(err)
	}
	if err := world.Prepare(context.Background()); err != nil {
		_ = world.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = world.Close() })
	if !world.Capabilities().DeploymentAffinity {
		t.Fatal("the World does not report DeploymentAffinity")
	}
	ctx := workflow.NewContext(context.Background(), workflow.NewClient(world))
	if _, err := workflow.Start(ctx, pinnedRun{}, workflow.StartOptions{Deployment: workflow.DeploymentWithID("dpl_1")}); err != nil {
		t.Fatal(err)
	}
	select {
	case path := <-paths:
		if path != "/dpl_1" {
			t.Fatalf("delivered to %s, want /dpl_1", path)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no delivery")
	}
}

func TestHookRetentionIsCapped(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := startWorld(t, localworld.Config{Dir: t.TempDir(), HookRetentionLimit: time.Hour}, nil)
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runRetain, WorkflowName: "retain"}); err != nil {
		t.Fatal(err)
	}
	until := time.Now().Add(2 * time.Hour)
	data, _ := worlds.MarshalEventData(worlds.EventTypeHookCreated, worlds.DataHookCreated{Token: "retained", TokenRetentionUntil: &until})
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runRetain, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: "hook_retained", Data: data}}); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("hook past the retention limit = %v", err)
	}
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: worlds.NewRunID(), WorkflowName: "retain", StartHook: &worlds.StartHook{Token: "start", TokenRetentionUntil: &until}}); !errors.Is(err, worlds.ErrStartHookRejected) {
		t.Fatalf("start hook past the retention limit = %v", err)
	}
}

// startWorld returns a prepared World that executes deliveries with
// registry, nil failing each run as unregistered.
func startWorld(t *testing.T, config localworld.Config, registry worlds.Executor) *localworld.World {
	t.Helper()
	if registry == nil {
		registry = worlds.Functions{}
	}
	world, err := localworld.Open(config, registry)
	if err != nil {
		t.Fatal(err)
	}
	if err := world.Prepare(context.Background()); err != nil {
		_ = world.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = world.Close() })
	return world
}

// queryStrings returns the single column of query's rows in dir's database.
func queryStrings(t *testing.T, dir, query string) []string {
	t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(dir, "world.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query(query)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var values []string
	for rows.Next() {
		var value []byte
		if err := rows.Scan(&value); err != nil {
			t.Fatal(err)
		}
		values = append(values, string(value))
	}
	return values
}

func queryInt(t *testing.T, dir, query string) int {
	t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(dir, "world.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var value int
	if err := db.QueryRow(query).Scan(&value); err != nil {
		t.Fatal(err)
	}
	return value
}

func double(ctx context.Context, input doubleInput) (doubleOutput, error) {
	value, err := workflow.Step(ctx, doubleStep, input.Value)
	return doubleOutput{Value: value}, err
}

func doubleStep(_ context.Context, value int) (int, error) { return value * 2, nil }

// runClear is a run ID minted when the tests start, as a World requires
// of a new run.
var runClear = worlds.NewRunID()

// runEnv is a run ID minted when the tests start, as a World requires
// of a new run.
var runEnv = worlds.NewRunID()

// runPayloads is a run ID minted when the tests start, as a World requires
// of a new run.
var runPayloads = worlds.NewRunID()

// runPersist is a run ID minted when the tests start, as a World requires
// of a new run.
var runPersist = worlds.NewRunID()

// runPurge is a run ID minted when the tests start, as a World requires
// of a new run.
var runPurge = worlds.NewRunID()

// runRetain is a run ID minted when the tests start, as a World requires
// of a new run.
var runRetain = worlds.NewRunID()

// runShared is a run ID minted when the tests start, as a World requires
// of a new run.
var runShared = worlds.NewRunID()

// runA is a run ID minted when the tests start, as a World requires
// of a new run.
var runA = worlds.NewRunID()

// runAfter is a run ID minted when the tests start, as a World requires
// of a new run.
var runAfter = worlds.NewRunID()

// runB is a run ID minted when the tests start, as a World requires
// of a new run.
var runB = worlds.NewRunID()

// queued returns a QueueParams of a flow of runID on its workflow's queue,
// delivered after delay.
func queued(runID worlds.RunID, workflowName string, delay time.Duration) worlds.QueueParams {
	return worlds.QueueParams{
		QueueName: worlds.WorkflowQueueName(workflowName),
		Message:   worlds.QueuePayload{WorkflowInvoke: &worlds.WorkflowInvokePayload{RunID: runID}},
		Opts:      worlds.QueueOptions{Delay: delay},
	}
}

func TestAWorldWithoutAnExecutorDeliversToTheFlowRoute(t *testing.T) {
	dir := t.TempDir()
	delivered := make(chan worlds.QueuePayload, 1)
	app := httptest.NewUnstartedServer(nil)
	world, err := localworld.Open(localworld.Config{Dir: dir, FlowURL: "http://" + app.Listener.Addr().String() + worldkit.FlowPath}, nil)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle(worldkit.FlowPath, localworld.Flow(world, executorFunc(func(_ context.Context, _ worlds.Runtime, message worlds.QueuePayload, _ worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		select {
		case delivered <- message:
		default:
		}
		return worlds.QueueHandlerResult{}, nil
	})))
	app.Config.Handler = mux
	app.Start()
	t.Cleanup(app.Close)
	if err := world.Prepare(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = world.Close() })

	ctx := workflow.NewContext(context.Background(), workflow.NewClient(world))
	run, err := workflow.Start(ctx, pinnedRun{}, workflow.StartOptions{})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case message := <-delivered:
		if message.WorkflowInvoke == nil || string(message.WorkflowInvoke.RunID) != run.ID() {
			t.Fatalf("delivered %+v, want the run's flow", message)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no delivery reached the flow route")
	}
	key, err := os.ReadFile(filepath.Join(dir, "queue-auth-key"))
	if err != nil || len(strings.TrimSpace(string(key))) != 43 {
		t.Fatalf("queue key file = %q, %v", key, err)
	}
	if info, err := os.Stat(filepath.Join(dir, "queue-auth-key")); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("queue key file mode = %v, %v", info.Mode(), err)
	}
}

func TestTheFlowRouteRefusesADeliveryWithoutTheQueueKey(t *testing.T) {
	world := startWorld(t, localworld.Config{Dir: t.TempDir()}, nil)
	flow := localworld.Flow(world, executorFunc(func(context.Context, worlds.Runtime, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		t.Fatal("executed a delivery without the queue key")
		return worlds.QueueHandlerResult{}, nil
	}))
	for _, key := range []string{"", strings.Repeat("a", 43)} {
		request := deliveryRequest()
		if key != "" {
			request.Header.Set("x-workflow-auth", key)
		}
		recorder := httptest.NewRecorder()
		flow.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusUnauthorized || recorder.Header().Get("x-workflow-auth-refused") != "1" || !strings.Contains(recorder.Body.String(), "QUEUE_AUTH_REFUSED") {
			t.Fatalf("key %q: %d %v %s", key, recorder.Code, recorder.Header(), recorder.Body)
		}
	}
	health := httptest.NewRecorder()
	flow.ServeHTTP(health, httptest.NewRequest(http.MethodGet, worldkit.FlowPath+"?__health", nil))
	if health.Code != http.StatusOK || !strings.Contains(health.Body.String(), `"healthy":true`) {
		t.Fatalf("health check = %d %s", health.Code, health.Body)
	}
}

func TestTheFlowRouteAcceptsAKeyAnotherProcessWrote(t *testing.T) {
	dir := t.TempDir()
	world := startWorld(t, localworld.Config{Dir: dir}, nil)
	executed := false
	flow := localworld.Flow(world, executorFunc(func(context.Context, worlds.Runtime, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		executed = true
		return worlds.QueueHandlerResult{}, nil
	}))
	// Another process of the app started later and wrote its own key.
	newer := strings.Repeat("b", 43)
	if err := os.WriteFile(filepath.Join(dir, "queue-auth-key"), []byte(newer+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	request := deliveryRequest()
	request.Header.Set("x-workflow-auth", newer)
	recorder := httptest.NewRecorder()
	flow.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK || !executed {
		t.Fatalf("delivery with the newer key = %d %s", recorder.Code, recorder.Body)
	}
}

func TestQueueAuthOffServesEveryDelivery(t *testing.T) {
	t.Setenv("WORKFLOW_QUEUE_AUTH", "off")
	world := startWorld(t, localworld.Config{Dir: t.TempDir()}, nil)
	flow := localworld.Flow(world, executorFunc(func(context.Context, worlds.Runtime, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		return worlds.QueueHandlerResult{}, nil
	}))
	recorder := httptest.NewRecorder()
	flow.ServeHTTP(recorder, deliveryRequest())
	if recorder.Code != http.StatusOK {
		t.Fatalf("delivery without a key = %d %s", recorder.Code, recorder.Body)
	}
}

// deliveryRequest returns a flow delivery without a queue key.
func deliveryRequest() *http.Request {
	request := httptest.NewRequest(http.MethodPost, worldkit.FlowPath, strings.NewReader(`{"runId":"wrun_1"}`))
	request.Header.Set("x-vqs-queue-name", worlds.WorkflowQueuePrefix+"test")
	request.Header.Set("x-vqs-message-id", "msg_1")
	return request
}

type executorFunc func(context.Context, worlds.Runtime, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error)

func (f executorFunc) Execute(ctx context.Context, runtime worlds.Runtime, message worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
	return f(ctx, runtime, message, meta)
}
