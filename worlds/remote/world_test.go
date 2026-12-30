package remoteworld_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/nativecore/nativecoretest"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	remoteworld "github.com/eriicafes/go-workflow/worlds/remote"
	"github.com/eriicafes/go-workflow/worlds/rpc"
	testingworld "github.com/eriicafes/go-workflow/worlds/testing"
	"github.com/eriicafes/go-workflow/worlds/worldkit"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

const (
	token = "secret"
	// basePath is where the tests mount a served World.
	basePath = "/internal/workflow"
)

type greetInput struct{ Name string }

func (greetInput) Workflow(string) {}

func greet(_ context.Context, name string) (string, error) {
	return "hello " + name, nil
}

var greeter = func() *workflow.Registry {
	r := new(workflow.Registry)
	workflow.Register(r, func(ctx context.Context, input greetInput) (string, error) {
		if err := workflow.Sleep(ctx, 10*time.Millisecond); err != nil {
			return "", err
		}
		return workflow.Step(ctx, greet, input.Name)
	})
	workflow.RegisterStep(r, greet)
	return r
}()

func TestAWorkflowRunsOnARemoteWorld(t *testing.T) {
	app, served := serve(t, nil)
	world, err := remoteworld.Connect(context.Background(), rpc.NewClient(served, rpc.WithToken(token)), remoteworld.Config{PublicURL: "https://app.example.com"})
	if err != nil {
		t.Fatal(err)
	}
	app.Config.Handler = remoteworld.Handler(world, greeter)
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, greetInput{Name: "ada"})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil || output != "hello ada" {
		t.Fatalf("output = %q, err = %v", output, err)
	}
}

func TestTheWorldSendsItsHeader(t *testing.T) {
	session := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("X-Session") != "ok" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
	_, served := serve(t, []remoteworld.ServeOption{remoteworld.WithoutToken(), remoteworld.WithMiddleware(session)})
	if _, err := remoteworld.Connect(context.Background(), rpc.NewClient(served), remoteworld.Config{}); err == nil {
		t.Fatal("connected without the session")
	}
	if _, err := remoteworld.Connect(context.Background(), rpc.NewClient(served, rpc.WithHeader(http.Header{"X-Session": {"ok"}})), remoteworld.Config{}); err != nil {
		t.Fatal(err)
	}
}

func TestRunsRecordTheAppsDeployment(t *testing.T) {
	app, served := serve(t, nil)
	world, err := remoteworld.Connect(context.Background(), rpc.NewClient(served, rpc.WithToken(token)), remoteworld.Config{PublicURL: "https://app.example.com", DeploymentID: "dpl_a"})
	if err != nil {
		t.Fatal(err)
	}
	app.Config.Handler = remoteworld.Flow(world, greeter)
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, greetInput{Name: "bo"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err != nil {
		t.Fatal(err)
	}
	stored, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: worlds.RunID(run.ID())})
	if err != nil || stored.DeploymentID != "dpl_a" {
		t.Fatalf("deployment = %q, err = %v", stored.DeploymentID, err)
	}
}

func TestWorldVectors(t *testing.T) {
	t.Parallel()
	const missing = "a missing record is a 404 over RPC, so it is not_found, where the reference World's error has no status"
	testingworld.WorldVectors(t, func(t *testing.T, now func() time.Time) worlds.World {
		served := testsupport.New(t, nil, testsupport.WithClock(now))
		server := httptest.NewServer(remoteworld.Serve(served, remoteworld.WithoutToken()))
		t.Cleanup(server.Close)
		world, err := remoteworld.Connect(context.Background(), rpc.NewClient(server.URL+basePath), remoteworld.Config{PublicURL: "https://app.example.com"})
		if err != nil {
			t.Fatal(err)
		}
		return world
	}, testingworld.Divergences{
		"a log is read a page at a time":                      {10: missing},
		"a step is created, retried and completed":            {10: missing},
		"a wait is created and completed by its orchestrator": {7: missing},
	})
}

// serve starts the app, whose handler a test sets, and a server of a test
// World that pushes deliveries to the app, and returns the app and the
// server's URL.
func serve(t *testing.T, options []remoteworld.ServeOption) (*httptest.Server, string) {
	t.Helper()
	app := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(app.Close)
	world := testsupport.New(t, remoteworld.Executor{FlowURL: remoteworld.FlowURLString(app.URL + "/.well-known/workflow/v1/flow"), Token: token})
	if options == nil {
		options = []remoteworld.ServeOption{remoteworld.WithToken(token)}
	}
	server := httptest.NewServer(remoteworld.Serve(world, options...))
	t.Cleanup(server.Close)
	return app, server.URL + basePath
}

func TestListedBatchesGoInOneCallAndNotifyEachParentOnce(t *testing.T) {
	ctx := context.Background()
	server := startServer(t, modeBatches)
	world := server.connect(t)
	if features := world.Features(); !features.GetMany || !features.CancelMany {
		t.Fatalf("features = %#v", features)
	}
	child := server.createRun(t, world, "wrun_parent")
	missing := worlds.NewRunID()

	server.take()
	runs, err := worlds.GetRuns(ctx, world, worlds.RunsGetManyInput{RunIDs: []worlds.RunID{child, missing}})
	if err != nil || len(runs) != 2 || runs[0] == nil || runs[0].RunID != child || runs[1] != nil {
		t.Fatalf("runs = %v, err = %v", runs, err)
	}
	if calls := server.take(); !slices.Equal(calls, []string{"runs.getMany"}) {
		t.Fatalf("calls = %v", calls)
	}

	result, err := worlds.CancelRuns(ctx, world, worlds.RunsCancelManyInput{RunIDs: []worlds.RunID{child, missing}})
	if err != nil || result.Results[0].Outcome != worlds.CancelCancelled || result.Results[1].Outcome != worlds.CancelNotFound {
		t.Fatalf("result = %#v, err = %v", result, err)
	}
	calls := server.take()
	if count(calls, "runs.cancelMany") != 1 || count(calls, "events.create") != 0 {
		t.Fatalf("calls = %v", calls)
	}
	// The client resumes the parent's completion hook, once.
	if count(calls, "hooks.getByToken") != 1 {
		t.Fatalf("calls = %v", calls)
	}
}

func TestUnlistedBatchesFallBackWithoutTheirCalls(t *testing.T) {
	ctx := context.Background()
	server := startServer(t, modePlain)
	world := server.connect(t)
	if features := world.Features(); features.GetMany || features.CancelMany || features.EventsFeed {
		t.Fatalf("features = %#v", features)
	}
	one := server.createRun(t, world, "wrun_parent")
	two := server.createRun(t, world, "")

	server.take()
	runs, err := worlds.GetRuns(ctx, world, worlds.RunsGetManyInput{RunIDs: []worlds.RunID{one, two}})
	if err != nil || len(runs) != 2 || runs[0] == nil || runs[1] == nil {
		t.Fatalf("runs = %v, err = %v", runs, err)
	}
	if calls := server.take(); !slices.Equal(calls, []string{"runs.get", "runs.get"}) {
		t.Fatalf("calls = %v", calls)
	}

	result, err := worlds.CancelRuns(ctx, world, worlds.RunsCancelManyInput{RunIDs: []worlds.RunID{one, two}})
	if err != nil || result.Summary.Cancelled != 2 {
		t.Fatalf("result = %#v, err = %v", result, err)
	}
	calls := server.take()
	// Each run's run_cancelled is written on its own, and the parent of the
	// one a workflow started is notified once.
	if count(calls, "runs.cancelMany") != 0 || count(calls, "events.create") != 2 || count(calls, "hooks.getByToken") != 1 {
		t.Fatalf("calls = %v", calls)
	}
}

func TestAListedMemberTheServerRefusesFails(t *testing.T) {
	ctx := context.Background()
	server := startServer(t, modeRefuses)
	world := server.connect(t)
	run := server.createRun(t, world, "")

	server.take()
	if _, err := worlds.GetRuns(ctx, world, worlds.RunsGetManyInput{RunIDs: []worlds.RunID{run}}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("err = %v", err)
	}
	if _, err := worlds.CancelRuns(ctx, world, worlds.RunsCancelManyInput{RunIDs: []worlds.RunID{run}}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("err = %v", err)
	}
	// Neither falls back.
	if calls := server.take(); !slices.Equal(calls, []string{"runs.getMany", "runs.cancelMany"}) {
		t.Fatalf("calls = %v", calls)
	}
}

func TestTheFeedPushesARunsEventsInSlotOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	server := startServer(t, modeFeed)
	world := server.connect(t)
	if !world.Features().EventsFeed {
		t.Fatalf("features = %#v", world.Features())
	}
	run := server.createRun(t, world, "")
	events := make(chan worlds.Event, 8)
	failed := make(chan error, 1)
	unsubscribe := world.EventsSubscribe(ctx, run, 1, func(event worlds.Event) { events <- event }, func(err error) { failed <- err })
	for _, eventType := range []worlds.EventType{worlds.EventTypeRunStarted, worlds.EventTypeRunCancelled} {
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: run, Event: worlds.EventsCreateRequest{EventType: eventType}}); err != nil {
			t.Fatal(err)
		}
	}
	want := []struct {
		id        worlds.EventID
		eventType worlds.EventType
	}{{worlds.EventIDForSlot(2), worlds.EventTypeRunStarted}, {worlds.EventIDForSlot(3), worlds.EventTypeRunCancelled}}
	for _, want := range want {
		select {
		case event := <-events:
			if event.RunID != run || event.EventID != want.id || event.EventType != want.eventType {
				t.Fatalf("event = %#v, want %v %v", event, want.id, want.eventType)
			}
		case err := <-failed:
			t.Fatal(err)
		case <-ctx.Done():
			t.Fatal("no event")
		}
	}
	unsubscribe()
	select {
	case err := <-failed:
		t.Fatalf("onError after unsubscribe: %v", err)
	default:
	}
}

func TestAServerWorldWithoutAFeedListsNone(t *testing.T) {
	server := startServer(t, modePlain)
	world := server.connect(t)
	run := server.createRun(t, world, "")
	server.take()
	failed := make(chan error, 1)
	unsubscribe := world.EventsSubscribe(context.Background(), run, 0, func(worlds.Event) { t.Error("an event") }, func(err error) { failed <- err })
	defer unsubscribe()
	select {
	case err := <-failed:
		if !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("err = %v", err)
		}
	default:
		t.Fatal("onError was not called at once")
	}
	if calls := server.take(); len(calls) != 0 {
		t.Fatalf("calls = %v", calls)
	}
}

// mode is how the served World answers the optional members.
type mode int

const (
	// modePlain has no batches and no feed.
	modePlain mode = iota
	// modeBatches reads and cancels runs in batches.
	modeBatches
	// modeRefuses lists batches and refuses them.
	modeRefuses
	// modeFeed pushes events.
	modeFeed
)

// server is a served World and the RPC methods and routes it was called
// with.
type server struct {
	url   string
	mutex sync.Mutex
	calls []string
}

func startServer(t *testing.T, mode mode) *server {
	t.Helper()
	var world worlds.World
	switch mode {
	case modePlain:
		world = plainWorld{testsupport.New(t, nil)}
	case modeBatches, modeRefuses:
		world = batchWorld{World: testsupport.New(t, nil), refuses: mode == modeRefuses}
	case modeFeed:
		world = testsupport.New(t, nil, testsupport.WithEventsFeed())
	}
	s := &server{}
	record := remoteworld.WithMiddleware(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			call := path.Base(r.URL.Path)
			s.mutex.Lock()
			s.calls = append(s.calls, call)
			s.mutex.Unlock()
			next.ServeHTTP(w, r)
		})
	})
	httpServer := httptest.NewServer(remoteworld.Serve(world, remoteworld.WithoutToken(), record))
	t.Cleanup(httpServer.Close)
	s.url = httpServer.URL + basePath
	return s
}

func (s *server) connect(t *testing.T) *remoteworld.World {
	t.Helper()
	world, err := remoteworld.Connect(context.Background(), rpc.NewClient(s.url), remoteworld.Config{PublicURL: "https://app.example.com"})
	if err != nil {
		t.Fatal(err)
	}
	return world
}

// createRun creates a run, started by parent when it is not empty.
func (s *server) createRun(t *testing.T, world worlds.World, parent worlds.RunID) worlds.RunID {
	t.Helper()
	input := worlds.EventsCreateRunInput{RunID: worlds.NewRunID(), WorkflowName: "wf"}
	if parent != "" {
		input.ExecutionContext = map[string]any{worlds.ExecutionContextCompletionParentRunID: string(parent)}
	}
	if _, err := world.EventsCreateRun(context.Background(), input); err != nil {
		t.Fatal(err)
	}
	return input.RunID
}

// take returns the calls made since the last take.
func (s *server) take() []string {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	calls := s.calls
	s.calls = nil
	return calls
}

func count(calls []string, method string) int {
	n := 0
	for _, call := range calls {
		if call == method {
			n++
		}
	}
	return n
}

// plainWorld is a World with none of the optional members.
type plainWorld struct{ worlds.World }

func (w plainWorld) Features() worlds.Features {
	features := w.World.Features()
	features.GetMany, features.CancelMany, features.EventsFeed = false, false, false
	return features
}

// batchWorld reads and cancels runs in batches, or lists them and refuses
// them.
type batchWorld struct {
	worlds.World
	refuses bool
}

func (w batchWorld) Features() worlds.Features {
	features := w.World.Features()
	features.GetMany, features.CancelMany, features.EventsFeed = true, true, false
	return features
}

func (w batchWorld) RunsGetMany(ctx context.Context, input worlds.RunsGetManyInput) ([]*worlds.Run, error) {
	if w.refuses {
		return nil, errors.ErrUnsupported
	}
	return worlds.GetRunsEach(ctx, w.World, input)
}

// RunsCancelMany writes each run's run_cancelled, and nothing else.
func (w batchWorld) RunsCancelMany(ctx context.Context, input worlds.RunsCancelManyInput) (worlds.RunsCancelManyResult, error) {
	if w.refuses {
		return worlds.RunsCancelManyResult{}, errors.ErrUnsupported
	}
	results := make([]worlds.RunsCancelResult, len(input.RunIDs))
	for i, id := range input.RunIDs {
		results[i] = worlds.RunsCancelResult{RunID: id, Outcome: worlds.CancelCancelled}
		_, err := w.World.EventsCreate(ctx, worlds.EventsCreateInput{RunID: id, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCancelled}})
		if errors.Is(err, worlds.ErrRunNotFound) {
			results[i].Outcome = worlds.CancelNotFound
		} else if err != nil {
			return worlds.RunsCancelManyResult{}, err
		}
	}
	return worlds.NewCancelResult(results), nil
}

// TestMain compiles the native core before any test's deadline starts.
func TestMain(m *testing.M) { nativecoretest.Main(m) }

func TestARemoteWorldExecutesAWorkflow(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(_ context.Context, input clientInput) (clientOutput, error) {
		return clientOutput{Value: input.Value}, nil
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	client := connectWorld(t, world)
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), client), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, clientInput{Value: 7})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if output.Value != 7 {
		t.Fatalf("output = %#v", output)
	}
}

func TestARemoteWorldWritesAndReadsRunStreams(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(_ context.Context, input clientInput) (clientOutput, error) {
		return clientOutput{Value: input.Value}, nil
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	client := connectWorld(t, world)
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), client), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, clientInput{Value: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err != nil {
		t.Fatal(err)
	}
	writer, err := run.Writer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write([]byte("remote")); err != nil {
		t.Fatal(err)
	}
	if err := writer.CloseStream(); err != nil {
		t.Fatal(err)
	}
	reader, err := run.Reader(ctx)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "remote" {
		t.Fatalf("stream = %q", data)
	}
}

// TestARemoteWorldWritesStreamsOverTheSocket checks that a remote client's
// writer reaches the server's stream through its socket.
func TestARemoteWorldWritesStreamsOverTheSocket(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(context.Context, clientInput) (clientOutput, error) {
		return clientOutput{}, nil
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	var upgrades atomic.Int32
	handler := rpc.NewServer(world)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			upgrades.Add(1)
		}
		handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	remote, err := remoteworld.Connect(context.Background(), rpc.NewClient(server.URL+basePath), remoteworld.Config{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), remote), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, clientInput{})
	if err != nil {
		t.Fatal(err)
	}
	writer, err := run.Writer(ctx, workflow.WriterOptions{Name: "remote"})
	if err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(30 * time.Second); upgrades.Load() == 0; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("client never opened a socket")
		}
	}
	for _, chunk := range []string{"one", "two", "three"} {
		if _, err := writer.Write([]byte(chunk)); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.CloseStream(); err != nil {
		t.Fatal(err)
	}
	chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksInput{RunID: worlds.RunID(run.ID()), Name: worlds.MustUserStreamName(worlds.RunID(run.ID()), "remote")})
	var last [][]byte
	if err == nil && len(chunks.Data) == 3 {
		last, err = worlds.DecodeStreamFrames(chunks.Data[2].Data, nil)
	}
	if err != nil || !chunks.Done || len(last) != 1 || string(last[0]) != "three" {
		t.Fatalf("remote stream = %#v err=%v", chunks, err)
	}
}

func TestARemoteWorldReturnsWorldErrors(t *testing.T) {
	world := testsupport.New(t, nil)
	defer world.Close()
	client := connectWorld(t, world)
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), client), 30*time.Second)
	defer cancel()

	if _, err := client.RunsGet(ctx, worlds.RunsGetInput{RunID: "wrun_missing"}); !errors.Is(err, worlds.ErrRunNotFound) {
		t.Fatalf("RunsGet error = %v, want ErrRunNotFound", err)
	}
	// An error type crosses with its fields.
	err := workflow.ResumeHook(ctx, "token-missing", "value")
	if notFound, ok := errors.AsType[*workflow.HookNotFoundError](err); !ok || notFound.Token != "token-missing" {
		t.Fatalf("ResumeHook error = %v, want a *HookNotFoundError for token-missing", err)
	}
	if hook, ok, err := workflow.GetHook[string](ctx, "token-missing"); hook != nil || ok || err != nil {
		t.Fatalf("GetHook = %v, %v, %v, want not found", hook, ok, err)
	}
	run, err := workflow.GetRun[clientOutput](ctx, "wrun_missing")
	if err != nil {
		t.Fatal(err)
	}
	if exists, err := run.Exists(ctx); exists || err != nil {
		t.Fatalf("Exists = %v, %v, want false", exists, err)
	}
}

func TestARemoteWorldCarriesAnUnconfirmedStart(t *testing.T) {
	t.Parallel()
	manual := testsupport.New(t, nil, testsupport.HoldQueue())
	defer manual.Close()
	runID := worlds.NewRunID()
	err := worlds.StartRun(context.Background(), connectWorld(t, undecidedStartWorld{manual}), worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "flow", StartHook: &worlds.StartHook{Token: "token"}})
	var unconfirmed *worlds.StartError
	if !errors.As(err, &unconfirmed) || unconfirmed.RunID != runID || unconfirmed.Stage != worlds.StartStageAdmission {
		t.Fatalf("start error = %v, want a *StartError for the run's admission", err)
	}
}

func TestStaleTokenResumeReturnsTakeoverRaceWithoutRedirectingPayload(t *testing.T) {
	for _, mode := range []string{"direct resume", "HTTP resume", "webhook"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			base := testsupport.New(t, nil, testsupport.HoldQueue())
			defer base.Close()
			world := &hookTakeoverWorld{World: base}
			for _, id := range []worlds.RunID{runOld, runNew} {
				if _, err := base.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: id, WorkflowName: "takeover"}); err != nil {
					t.Fatal(err)
				}
			}
			data := marshalData(protocol.HookCreatedData{Token: "racing-token", IsWebhook: true})
			if mode == "webhook" {
				data = marshalData(protocol.HookCreatedData{Token: "racing-token", IsWebhook: true})
			}
			if _, err := base.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runOld, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: "hook_oldrun", Data: data}}); err != nil {
				t.Fatal(err)
			}
			world.takeover.Store(true)
			if mode == "webhook" {
				response := httptest.NewRecorder()
				worldkit.Webhook(world).ServeHTTP(response, httptest.NewRequest(http.MethodPost, worldkit.WebhookPath+"racing-token", bytes.NewBufferString(`{"value":42}`)))
				if response.Code != http.StatusServiceUnavailable {
					t.Fatalf("takeover response=%d body=%s", response.Code, response.Body.String())
				}
			} else {
				var resumed worlds.World = world
				if mode == "HTTP resume" {
					resumed = connectWorld(t, world)
				}
				hook, err := resumed.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: "racing-token"})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := worlds.ResumeHook(ctx, resumed, hook, []byte(`42`), "resume_1"); err == nil || !strings.Contains(err.Error(), "was force-claimed by another workflow") {
					t.Fatalf("resume race error=%v", err)
				}
			}
			for _, id := range []worlds.RunID{runOld, runNew} {
				page, err := base.EventsList(ctx, worlds.EventsListInput{RunID: id})
				if err != nil {
					t.Fatal(err)
				}
				receives := 0
				for _, event := range page.Data {
					if event.EventType == worlds.EventTypeHookReceived {
						receives++
					}
				}
				want := 0
				if receives != want {
					t.Fatalf("run=%s receives=%d want=%d", id, receives, want)
				}
			}
		})
	}
}

type hookTakeoverWorld struct {
	worlds.World
	takeover atomic.Bool
}

func (w *hookTakeoverWorld) EventsCreate(ctx context.Context, input worlds.EventsCreateInput) (worlds.EventResult, error) {
	if input.Event.EventType == worlds.EventTypeHookReceived && input.RunID == runOld && w.takeover.CompareAndSwap(true, false) {
		if _, err := w.World.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runNew, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: "hook_newrun", Data: marshalData(protocol.HookCreatedData{Token: "racing-token", Force: true, IsWebhook: true})}}); err != nil {
			return worlds.EventResult{}, err
		}
		if _, err := w.World.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runOld, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCompleted}}); err != nil {
			return worlds.EventResult{}, err
		}
	}
	return w.World.EventsCreate(ctx, input)
}

var runOld = worlds.NewRunID()

var runNew = worlds.NewRunID()

// undecidedStartWorld is a World whose start hook admission is switched off.

type undecidedStartWorld struct{ *testsupport.AppendOnlyWorld }

func (undecidedStartWorld) EventsCreateRun(context.Context, worlds.EventsCreateRunInput) (worlds.EventResult, error) {
	return worlds.EventResult{}, fmt.Errorf("%w: off", worlds.ErrStartHookDisabled)
}

type clientInput struct{ Value int }

func (clientInput) Workflow(clientOutput) {}

type clientOutput struct{ Value int }

// connectWorld returns world as another process that Connects to it sees it.
func connectWorld(t *testing.T, world worlds.World) *remoteworld.World {
	t.Helper()
	server := httptest.NewServer(rpc.NewServer(world))
	t.Cleanup(server.Close)
	remote, err := remoteworld.Connect(context.Background(), rpc.NewClient(server.URL+basePath), remoteworld.Config{})
	if err != nil {
		t.Fatal(err)
	}
	return remote
}

// marshalData returns value, an event's data as its protocol type, as a World
// holds it. Data already encoded, or none, is returned as it is.
func marshalData(value any) []byte {
	switch value := value.(type) {
	case nil:
		return nil
	case []byte:
		return value
	}
	data, err := protocol.Marshal(value)
	if err != nil {
		panic(err)
	}
	return data
}
