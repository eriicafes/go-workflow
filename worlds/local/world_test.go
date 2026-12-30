package localworld

import (
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/nativecore/nativecoretest"
	"github.com/eriicafes/go-workflow/worlds"
	remoteworld "github.com/eriicafes/go-workflow/worlds/remote"
	testingworld "github.com/eriicafes/go-workflow/worlds/testing"
	"github.com/eriicafes/go-workflow/worlds/worldkit"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	_ "modernc.org/sqlite"
)

func TestConformance(t *testing.T) {
	t.Parallel()
	testingworld.Conformance(t, func(t *testing.T) worlds.World {
		return startWorld(t, Config{DataDir: t.TempDir()}, nil)
	})
}

func TestConformanceDelivery(t *testing.T) {
	t.Parallel()
	testingworld.ConformanceDelivery(t, func(t *testing.T, executor worlds.Executor) worlds.World {
		return startWorld(t, Config{DataDir: t.TempDir(), RecoverActiveRuns: new(false)}, executor)
	})
}

// TestConformanceShared runs the concurrency contract against two Worlds on
// one data directory, as two processes would share it.
func TestConformanceShared(t *testing.T) {
	t.Parallel()
	testingworld.ConformanceShared(t, func(t *testing.T) (worlds.World, worlds.World) {
		dir := t.TempDir()
		return startWorld(t, Config{DataDir: dir}, nil), startWorld(t, Config{DataDir: dir}, nil)
	})
}

func TestWorldVectors(t *testing.T) {
	t.Parallel()
	testingworld.WorldVectors(t, func(t *testing.T, now func() time.Time) worlds.World {
		return startWorld(t, Config{DataDir: t.TempDir(), RecoverActiveRuns: new(false), Now: now}, nil)
	}, nil)
}

func TestClosedWorldRefusesCalls(t *testing.T) {
	t.Parallel()
	world := startWorld(t, Config{DataDir: t.TempDir()}, nil)
	ctx := context.Background()
	for range 2 {
		if err := world.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runA}); !errors.Is(err, ErrClosed) {
		t.Fatalf("read after Close = %v", err)
	}
	if _, err := world.Queue(ctx, queued(runA, "wf", 0)); !errors.Is(err, ErrClosed) {
		t.Fatalf("queue after Close = %v", err)
	}
}

func TestOpenRefusesInvalidURLs(t *testing.T) {
	t.Parallel()
	for _, config := range []Config{{BaseURL: "localhost"}, {PublicURL: "localhost"}} {
		config.DataDir = t.TempDir()
		if _, err := Open(context.Background(), config); err == nil {
			t.Errorf("Open with %+v succeeded", config)
		}
	}
}

// TestWhatDeliversMessages checks a World's messages go to its executor, else
// to the app at BaseURL, WORKFLOW_LOCAL_BASE_URL or localhost and PORT.
func TestWhatDeliversMessages(t *testing.T) {
	app := make(chan string, 100)
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) { app <- request.URL.Path }))
	defer server.Close()
	_, port, _ := strings.Cut(strings.TrimPrefix(server.URL, "http://"), ":")
	for _, test := range []struct {
		name      string
		baseURL   string
		executor  bool
		env, port string
		want      string
	}{
		{name: "executor", executor: true, baseURL: server.URL, want: "executor"},
		{name: "base URL", baseURL: server.URL + "/api", env: "http://127.0.0.1:1", want: "/api" + worldkit.FlowPath},
		{name: "variable", env: server.URL, port: "1", want: worldkit.FlowPath},
		{name: "port", port: port, want: worldkit.FlowPath},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("WORKFLOW_LOCAL_BASE_URL", test.env)
			t.Setenv("PORT", test.port)
			executed := make(chan string, 1)
			config := Config{DataDir: t.TempDir(), BaseURL: test.baseURL}
			if test.executor {
				config.Executor = executorFunc(func(context.Context, worlds.Runtime, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
					executed <- "executor"
					return worlds.QueueHandlerResult{}, nil
				})
			}
			// The context the World opens with bounds only the opening.
			ctx, cancel := context.WithCancel(context.Background())
			world, err := Open(ctx, config)
			cancel()
			if err != nil {
				t.Fatal(err)
			}
			defer world.Close()
			if _, err := world.Queue(context.Background(), queued(runA, "wf", 0)); err != nil {
				t.Fatal(err)
			}
			var got string
			select {
			case got = <-executed:
			case got = <-app:
			case <-time.After(10 * time.Second):
			}
			if got != test.want {
				t.Fatalf("delivered to %q, want %q", got, test.want)
			}
		})
	}
}

func TestDataDirDefaultsToTheEnvironment(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("WORKFLOW_LOCAL_DATA_DIR", dir)
	world := startWorld(t, Config{}, nil)
	if _, err := world.EventsCreateRun(context.Background(), worlds.EventsCreateRunInput{RunID: runEnv, WorkflowName: "env"}); err != nil {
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
	world := startWorld(t, Config{DataDir: dir}, nil)
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runPersist, WorkflowName: "persist", Input: []byte(`"in"`), Attributes: map[string]string{"k": "v"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runPersist, Events: []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeRunStarted},
		{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_a", Data: marshalData(protocol.StepCreatedData{StepName: "a"})},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runPersist, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: "hook_a", Data: marshalData(protocol.HookCreatedData{Token: "Persist/Token", IsWebhook: true})}}); err != nil {
		t.Fatal(err)
	}
	if err := world.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiInput{RunID: runPersist, Name: "out/1", Chunks: [][]byte{[]byte("x"), []byte("y")}}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"held", ""} {
		if err := world.StreamsClose(ctx, worlds.StreamsCloseInput{RunID: runPersist, Name: name}); err != nil {
			t.Fatal(err)
		}
	}
	if err := world.Close(); err != nil {
		t.Fatal(err)
	}

	reopened := startWorld(t, Config{DataDir: dir, RecoverActiveRuns: new(false)}, nil)
	run, err := reopened.RunsGet(ctx, worlds.RunsGetInput{RunID: runPersist})
	if err != nil || run.Status != worlds.StatusRunning || string(run.Input) != `"in"` || run.Attributes["k"] != "v" {
		t.Fatalf("run = %#v err=%v", run, err)
	}
	events, err := reopened.EventsList(ctx, worlds.EventsListInput{RunID: runPersist})
	if err != nil || len(events.Data) != 4 {
		t.Fatalf("events = %#v err=%v", events, err)
	}
	if step, err := reopened.StepsGet(ctx, worlds.StepsGetInput{RunID: runPersist, StepID: "step_a"}); err != nil || step.StepName != "a" {
		t.Fatalf("step = %#v err=%v", step, err)
	}
	if hook, err := reopened.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: "Persist/Token"}); err != nil || hook.HookID != "hook_a" {
		t.Fatalf("hook = %#v err=%v", hook, err)
	}
	_, err = reopened.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: "persist/token"})
	if _, ok := errors.AsType[*worlds.HookNotFoundError](err); !ok {
		t.Fatalf("tokens differing only by case collided: %v", err)
	}
	chunks, err := reopened.StreamsGetChunks(ctx, worlds.StreamsGetChunksInput{RunID: runPersist, Name: "out/1"})
	if err != nil || len(chunks.Data) != 2 || string(chunks.Data[1].Data) != "y" || chunks.Data[1].Index != 1 {
		t.Fatalf("chunks = %#v err=%v", chunks, err)
	}
	names, err := reopened.StreamsList(ctx, worlds.StreamsListInput{RunID: runPersist})
	if err != nil || len(names) != 3 || names[0] != "" || names[1] != "held" || names[2] != "out/1" {
		t.Fatalf("stream names = %q err=%v", names, err)
	}
	for _, name := range []string{"held", ""} {
		if info, err := reopened.StreamsGetInfo(ctx, worlds.StreamsGetInfoInput{RunID: runPersist, Name: name}); err != nil || !info.Done {
			t.Fatalf("closed stream %q after restart = %#v err=%v", name, info, err)
		}
	}
	next, err := reopened.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runPersist, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: "w", Data: marshalData(protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(time.Date(2099, time.January, 1, 0, 0, 0, 0, time.UTC).UnixMilli())})}})
	if err != nil || next.EventID != worlds.EventIDForSlot(5) {
		t.Fatalf("append after reopen = %#v err=%v", next, err)
	}
}

func TestViewsHoldNoPayloadsAndEventsHoldCBOR(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	world := startWorld(t, Config{DataDir: dir}, nil)
	runID := runPayloads
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "payloads", Input: []byte(`"run-input-bytes"`)}); err != nil {
		t.Fatal(err)
	}
	for _, event := range []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeRunStarted},
		{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_a", Data: marshalData(protocol.StepCreatedData{StepName: "a", Input: []byte(`"step-input-bytes"`)})},
		{EventType: worlds.EventTypeStepStarted, CorrelationID: "step_a"},
		{EventType: worlds.EventTypeStepRetrying, CorrelationID: "step_a", Data: marshalData(protocol.StepResultData{Error: []byte(`"step-error-bytes"`)})},
		{EventType: worlds.EventTypeStepStarted, CorrelationID: "step_a"},
		{EventType: worlds.EventTypeStepCompleted, CorrelationID: "step_a", Data: marshalData(protocol.StepResultData{Result: []byte(`"step-output-bytes"`)})},
		// The hook's retained token keeps it readable after its run ends.
		{EventType: worlds.EventTypeHookCreated, CorrelationID: "hook_a", Data: marshalData(protocol.HookCreatedData{Token: "payload-token", Metadata: []byte(`"hook-metadata-bytes"`), IsWebhook: true, TokenRetentionUntil: new(protocol.Timestamp(time.Now().Add(time.Hour).UnixMilli()))})},
		{EventType: worlds.EventTypeRunCompleted, Data: marshalData(protocol.RunCompletedData{Output: []byte(`"run-output-bytes"`)})},
	} {
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: event}); err != nil {
			t.Fatalf("%s: %v", event.EventType, err)
		}
	}
	tagged := func(payload string) string {
		return `{"__type":"Uint8Array","data":"` + base64.StdEncoding.EncodeToString([]byte(`"`+payload+`"`)) + `"}`
	}
	for query, payloads := range map[string][]string{
		"SELECT doc FROM runs":   {"run-input-bytes", "run-output-bytes"},
		"SELECT doc FROM steps":  {"step-input-bytes", "step-error-bytes", "step-output-bytes"},
		"SELECT doc FROM hooks":  {"hook-metadata-bytes"},
		"SELECT doc FROM events": {"run-input-bytes", "run-output-bytes", "step-input-bytes", "step-error-bytes", "step-output-bytes", "hook-metadata-bytes"},
	} {
		docs := strings.Join(queryStrings(t, dir, query), "")
		for _, payload := range payloads {
			if !strings.Contains(docs, tagged(payload)) {
				t.Fatalf("%s does not hold payload %s: %s", query, payload, docs)
			}
		}
	}
	run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID})
	if err != nil || string(run.Input) != `"run-input-bytes"` || string(run.Output) != `"run-output-bytes"` || run.Error != nil {
		t.Fatalf("run = %#v err=%v", run, err)
	}
	step, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: "step_a"})
	if err != nil || string(step.Input) != `"step-input-bytes"` || string(step.Output) != `"step-output-bytes"` || string(step.Error) != `"step-error-bytes"` || step.Attempt != 2 {
		t.Fatalf("step = %#v err=%v", step, err)
	}
	hook, err := world.HooksGet(ctx, worlds.HooksGetInput{HookID: "hook_a"})
	if err != nil || string(hook.Metadata) != `"hook-metadata-bytes"` {
		t.Fatalf("hook = %#v err=%v", hook, err)
	}
	stripped, err := world.HooksGet(ctx, worlds.HooksGetInput{HookID: "hook_a", ResolveData: worlds.ResolveDataNone})
	if err != nil || stripped.Metadata != nil {
		t.Fatalf("ResolveDataNone hook = %#v err=%v", stripped, err)
	}
}

func TestZeroRetentionPurgesWithTheRunsEnd(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	world := startWorld(t, Config{DataDir: dir}, nil)
	runID := runPurge
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "purge", Input: []byte(`"run-input-bytes"`), Attributes: map[string]string{"$retention": "0"}, AllowReservedAttributes: true}); err != nil {
		t.Fatal(err)
	}
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteInput{RunID: runID, Name: "out", Chunk: []byte("chunk-bytes")}); err != nil {
		t.Fatal(err)
	}
	for _, eventType := range []worlds.EventType{worlds.EventTypeRunStarted, worlds.EventTypeRunCancelled} {
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: eventType}}); err != nil {
			t.Fatal(err)
		}
	}
	docs := strings.Join(append(queryStrings(t, dir, "SELECT doc FROM events"), queryStrings(t, dir, "SELECT doc FROM runs")...), "")
	if strings.Contains(docs, "Uint8Array") {
		t.Fatal("run_created kept its input")
	}
	if count := queryInt(t, dir, "SELECT count(*) FROM stream_chunks WHERE eof = 0"); count != 0 {
		t.Fatalf("chunks left: %d", count)
	}
	run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID})
	if err != nil || run.ExpiredAt == nil {
		t.Fatalf("run = %#v err=%v", run, err)
	}
	chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksInput{RunID: runID, Name: "out"})
	if err != nil || len(chunks.Data) != 0 || !chunks.Done {
		t.Fatalf("chunks = %+v, err=%v", chunks, err)
	}
	// A purged run's new stream is closed as it is first written, and holds
	// nothing.
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteInput{RunID: runID, Name: "new", Chunk: []byte("x")}); err != nil {
		t.Fatalf("write to a purged run = %v", err)
	}
	if chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksInput{RunID: runID, Name: "new"}); err != nil || len(chunks.Data) != 0 || !chunks.Done {
		t.Fatalf("purged run's new stream = %+v, err=%v", chunks, err)
	}
}

func TestRefusesANewerSchema(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	world := startWorld(t, Config{DataDir: dir}, nil)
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
	if _, err := Open(context.Background(), Config{DataDir: dir}); err == nil || !strings.Contains(err.Error(), "is newer than") {
		t.Fatalf("Open = %v, want the newer schema refused", err)
	}
}

func TestCapabilitiesReportLocksAndRateLimits(t *testing.T) {
	t.Parallel()
	world := startWorld(t, Config{DataDir: t.TempDir()}, nil)
	capabilities := world.Capabilities()
	if !capabilities.RateLimits || !capabilities.RateEventsInBatch || !capabilities.Locks || capabilities.LockTicks || !capabilities.ConsumedThrough || !capabilities.BatchOutcomeBarrier {
		t.Fatalf("capabilities = %+v", capabilities)
	}
	if version := worlds.MintedSpecVersion(capabilities); version != 11 {
		t.Fatalf("runs are minted at spec %d, want 11", version)
	}
}

func TestTagIsolation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	untagged := startWorld(t, Config{DataDir: dir}, nil)
	a := startWorld(t, Config{DataDir: dir, Tag: "a"}, nil)
	b := startWorld(t, Config{DataDir: dir, Tag: "b"}, nil)
	for world, id := range map[*World]worlds.RunID{untagged: runShared, a: runA, b: runB} {
		if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: id, WorkflowName: "tags"}); err != nil {
			t.Fatal(err)
		}
		// A stream name carries its run.
		if err := world.StreamsWrite(ctx, worlds.StreamsWriteInput{RunID: id, Name: worlds.MustUserStreamName(id, "out"), Chunk: []byte("x")}); err != nil {
			t.Fatal(err)
		}
	}
	// A tagged World reads its tag's runs and untagged ones, and an untagged
	// World only untagged ones. A list is not scoped by tag: it holds every
	// run.
	for _, check := range []struct {
		world   *World
		visible []worlds.RunID
		hidden  []worlds.RunID
	}{
		{untagged, []worlds.RunID{runShared}, []worlds.RunID{runA, runB}},
		{a, []worlds.RunID{runShared, runA}, []worlds.RunID{runB}},
		{b, []worlds.RunID{runShared, runB}, []worlds.RunID{runA}},
	} {
		for _, id := range check.visible {
			if _, err := check.world.RunsGet(ctx, worlds.RunsGetInput{RunID: id}); err != nil {
				t.Fatalf("visible run %s: %v", id, err)
			}
		}
		for _, id := range check.hidden {
			if _, err := check.world.RunsGet(ctx, worlds.RunsGetInput{RunID: id}); !errors.Is(err, worlds.ErrRunNotFound) {
				t.Fatalf("hidden run %s = %v", id, err)
			}
			// A run's events and streams are read whatever its tag.
			if page, err := check.world.EventsList(ctx, worlds.EventsListInput{RunID: id}); err != nil || len(page.Data) != 1 {
				t.Fatalf("hidden run %s events = %+v err=%v", id, page, err)
			}
			if names, err := check.world.StreamsList(ctx, worlds.StreamsListInput{RunID: id}); err != nil || len(names) != 1 {
				t.Fatalf("hidden run %s streams = %q err=%v", id, names, err)
			}
		}
		page, err := check.world.RunsList(ctx, worlds.RunsListInput{})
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
	if _, err := b.RunsGet(ctx, worlds.RunsGetInput{RunID: runB}); err != nil {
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
	world := startWorld(t, Config{DataDir: t.TempDir()}, registry)
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 10*time.Second)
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
	world := startWorld(t, Config{DataDir: dir, Tag: "mine"}, registry)
	input, err := worlds.EncodePayload([1]doubleInput{{Value: 4}}, worlds.PayloadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	// A run whose flow was queued in memory when the process stopped, and
	// one of another tag, which this World leaves alone.
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: worlds.WorkflowName[doubleInput](), Input: input}); err != nil {
		t.Fatal(err)
	}
	if _, err := world.Queue(ctx, queued(runID, worlds.WorkflowName[doubleInput](), time.Hour)); err != nil {
		t.Fatal(err)
	}
	other := startWorld(t, Config{DataDir: dir, Tag: "theirs", RecoverActiveRuns: new(false)}, nil)
	otherID := worlds.NewRunID()
	if _, err := other.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: otherID, WorkflowName: worlds.WorkflowName[doubleInput](), Input: input}); err != nil {
		t.Fatal(err)
	}
	if err := world.Close(); err != nil {
		t.Fatal(err)
	}

	reopened := startWorld(t, Config{DataDir: dir, Tag: "mine"}, registry)
	run, err := reopened.RunsWaitForTerminalStatus(ctx, worlds.RunsWaitForTerminalStatusInput{RunID: runID, Timeout: 10 * time.Second})
	var output doubleInput
	if err != nil || run.Status != worlds.StatusCompleted || worlds.DecodePayload(run.Output, nil, &output) != nil || output.Value != 8 {
		t.Fatalf("run after restart = %#v err=%v", run, err)
	}
	if run, err := other.RunsGet(ctx, worlds.RunsGetInput{RunID: otherID}); err != nil || run.Status != worlds.StatusPending {
		t.Fatalf("other tag's run = %#v err=%v", run, err)
	}
}

func TestRunsOfEverySupportedSpecVersionRunAndRecover(t *testing.T) {
	ctx := context.Background()
	registry := new(workflow.Registry)
	workflow.Register(registry, double)
	workflow.RegisterStep(registry, doubleStep)
	input, err := worlds.EncodePayload([1]doubleInput{{Value: 4}}, worlds.PayloadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, version := range []int{worlds.SpecVersionMinSupported, worlds.SpecVersionMaxSupported} {
		t.Setenv("WORKFLOW_SPEC_VERSION", strconv.Itoa(version))
		dir := t.TempDir()
		world := startWorld(t, Config{DataDir: dir}, registry)
		// The process stops before the run's flow is delivered.
		runID := worlds.NewRunID()
		if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: worlds.WorkflowName[doubleInput](), Input: input}); err != nil {
			t.Fatal(err)
		}
		if err := world.Close(); err != nil {
			t.Fatal(err)
		}
		reopened := startWorld(t, Config{DataDir: dir}, registry)
		run, err := reopened.RunsWaitForTerminalStatus(ctx, worlds.RunsWaitForTerminalStatusInput{RunID: runID, Timeout: 10 * time.Second})
		if err != nil || run.Status != worlds.StatusCompleted || run.SpecVersion != version {
			t.Fatalf("recovered run of spec version %d = %+v, %v", version, run, err)
		}
	}
	t.Setenv("WORKFLOW_SPEC_VERSION", "8")
	if world, err := Open(ctx, Config{DataDir: t.TempDir()}); err == nil {
		world.Close()
		t.Fatal("opened at spec version 8")
	}
}

func TestDeploymentIDNamesTheVersion(t *testing.T) {
	t.Parallel()
	world := startWorld(t, Config{DataDir: t.TempDir()}, nil)
	if version, ok := strings.CutPrefix(world.DeploymentID(), "dpl_local@"); !ok || version == "" {
		t.Fatalf("deployment ID = %q, want dpl_local@<version>", world.DeploymentID())
	}
}

func TestClear(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	world := startWorld(t, Config{DataDir: dir}, nil)
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runClear, WorkflowName: "clear"}); err != nil {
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
	if _, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runClear}); !errors.Is(err, worlds.ErrRunNotFound) {
		t.Fatalf("run after Clear = %v", err)
	}
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runAfter, WorkflowName: "clear"}); err != nil {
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
	if err := world.Clear(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("Clear after Close = %v", err)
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
	world := startWorld(t, Config{DataDir: t.TempDir(), DeploymentAffinity: true}, executor)
	if !world.Capabilities().DeploymentAffinity {
		t.Fatal("the World does not report DeploymentAffinity")
	}
	ctx := workflow.NewContext(context.Background(), world)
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
	world := startWorld(t, Config{DataDir: t.TempDir(), HookRetentionLimit: time.Hour}, nil)
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runRetain, WorkflowName: "retain"}); err != nil {
		t.Fatal(err)
	}
	until := time.Now().Add(2 * time.Hour)
	data, _ := protocol.Marshal(protocol.HookCreatedData{Token: "retained", TokenRetentionUntil: new(protocol.Timestamp(until.UnixMilli()))})
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runRetain, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: "hook_retained", Data: data}}); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("hook past the retention limit = %v", err)
	}
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: worlds.NewRunID(), WorkflowName: "retain", StartHook: &worlds.StartHook{Token: "start", TokenRetentionUntil: &until}}); !errors.Is(err, worlds.ErrStartHookRejected) {
		t.Fatalf("start hook past the retention limit = %v", err)
	}
}

// startWorld returns a World that executes deliveries with
// registry, nil failing each run as unregistered.
func startWorld(t *testing.T, config Config, registry worlds.Executor) *World {
	t.Helper()
	if registry == nil {
		registry = worlds.Functions{}
	}
	config.Executor = registry
	world, err := Open(context.Background(), config)
	if err != nil {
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

// runAfter is a run ID minted when the tests start, as a World requires
// of a new run.
var runAfter = worlds.NewRunID()

// queued returns a QueueInput of a flow of runID on its workflow's queue,
// delivered after delay.
func queued(runID worlds.RunID, workflowName string, delay time.Duration) worlds.QueueInput {
	return worlds.QueueInput{
		QueueName: worlds.WorkflowQueueName(workflowName),
		Message:   worlds.QueuePayload{WorkflowInvoke: &worlds.WorkflowInvokePayload{RunID: runID}},
		Opts:      worlds.QueueOptions{Delay: delay},
	}
}

type executorFunc func(context.Context, worlds.Runtime, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error)

func (f executorFunc) Execute(ctx context.Context, runtime worlds.Runtime, message worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
	return f(ctx, runtime, message, meta)
}

// TestMain compiles the native core before any test's deadline starts.
func TestMain(m *testing.M) { nativecoretest.Main(m) }

// TestEnabled checks the config decides over the variable, and an unknown value
// of the variable leaves the option on.
func TestEnabled(t *testing.T) {
	for _, test := range []struct {
		configured *bool
		env        string
		want       bool
	}{
		{want: true},
		{env: "1", want: true},
		{env: "true", want: true},
		{env: "other", want: true},
		{env: "0"},
		{env: "FALSE"},
		{configured: new(false), env: "1"},
		{configured: new(true), env: "0", want: true},
	} {
		t.Setenv("OPTION", test.env)
		if got := enabled(test.configured, "OPTION"); got != test.want {
			t.Errorf("enabled with %v and %q = %v, want %v", test.configured, test.env, got, test.want)
		}
	}
}

// TestAnalyticsOff checks a World without analytics says so.
func TestAnalyticsOff(t *testing.T) {
	world := startWorld(t, Config{DataDir: t.TempDir(), Analytics: new(false)}, nil)
	if world.Analytics() != nil || world.Features().Analytics {
		t.Errorf("Analytics() = %v, Features().Analytics = %v", world.Analytics(), world.Features().Analytics)
	}
	t.Setenv("WORKFLOW_LOCAL_ANALYTICS", "0")
	if world = startWorld(t, Config{DataDir: t.TempDir()}, nil); world.Analytics() != nil {
		t.Error("the variable left analytics on")
	}
}
