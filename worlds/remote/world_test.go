package remoteworld_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	workflow "github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	remoteworld "github.com/eriicafes/go-workflow/worlds/remote"
	"github.com/eriicafes/go-workflow/worlds/rpc"
	testingworld "github.com/eriicafes/go-workflow/worlds/testing"
	"github.com/fxamacker/cbor/v2"
)

const token = "secret"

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
	world, err := remoteworld.Connect(context.Background(), remoteworld.Config{BaseURL: "https://app.example.com", URL: served, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	app.Config.Handler = remoteworld.Flow(world, greeter)
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 10*time.Second)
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

func TestTheFlowRouteServesOnlyTheServer(t *testing.T) {
	_, served := serve(t, nil)
	world, err := remoteworld.Connect(context.Background(), remoteworld.Config{BaseURL: "https://app.example.com", URL: served, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	post := func(handler http.Handler, header map[string]string) int {
		request := httptest.NewRequest(http.MethodPost, "/.well-known/workflow/v1/flow", strings.NewReader("{}"))
		for name, value := range header {
			request.Header.Set(name, value)
		}
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)
		return recorder.Code
	}
	// By default a delivery must carry the World's token. One that does gets
	// as far as reading the delivery.
	flow := remoteworld.Flow(world, greeter)
	if code := post(flow, nil); code != http.StatusUnauthorized {
		t.Fatalf("without the token: %d", code)
	}
	if code := post(flow, map[string]string{"Authorization": "Bearer " + token}); code != http.StatusBadRequest {
		t.Fatalf("with the token: %d", code)
	}
	// Middleware decides in its place.
	signed := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("X-Signature") != "ok" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
	flow = remoteworld.Flow(world, greeter, signed)
	if code := post(flow, map[string]string{"Authorization": "Bearer " + token}); code != http.StatusForbidden {
		t.Fatalf("with the token alone: %d", code)
	}
	if code := post(flow, map[string]string{"X-Signature": "ok"}); code != http.StatusBadRequest {
		t.Fatalf("signed: %d", code)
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
	_, served := serve(t, []rpc.Option{rpc.WithClientMiddleware(session)})
	if _, err := remoteworld.Connect(context.Background(), remoteworld.Config{BaseURL: "https://app.example.com", URL: served}); err == nil {
		t.Fatal("connected without the session")
	}
	if _, err := remoteworld.Connect(context.Background(), remoteworld.Config{BaseURL: "https://app.example.com", URL: served, Header: http.Header{"X-Session": {"ok"}}}); err != nil {
		t.Fatal(err)
	}
}

func TestRunsRecordTheAppsDeployment(t *testing.T) {
	app, served := serve(t, nil)
	world, err := remoteworld.Connect(context.Background(), remoteworld.Config{BaseURL: "https://app.example.com", URL: served, Token: token, DeploymentID: "dpl_a"})
	if err != nil {
		t.Fatal(err)
	}
	app.Config.Handler = remoteworld.Flow(world, greeter)
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 10*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, greetInput{Name: "bo"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err != nil {
		t.Fatal(err)
	}
	stored, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: worlds.RunID(run.ID())})
	if err != nil || stored.DeploymentID != "dpl_a" {
		t.Fatalf("deployment = %q, err = %v", stored.DeploymentID, err)
	}
}

func TestWorldVectors(t *testing.T) {
	t.Parallel()
	testingworld.WorldVectors(t, func(t *testing.T, now func() time.Time) worlds.World {
		served := testsupport.New(t, nil, testsupport.WithClock(now))
		server := httptest.NewServer(rpc.Handler(served, "/v1/workflow"))
		t.Cleanup(server.Close)
		world, err := remoteworld.Connect(context.Background(), remoteworld.Config{BaseURL: "https://app.example.com", URL: server.URL + "/v1/workflow"})
		if err != nil {
			t.Fatal(err)
		}
		return world
	}, nil)
}

// serve starts the app, whose handler a test sets, and a server of a test
// World that pushes deliveries to the app, and returns the app and the
// server's URL.
func serve(t *testing.T, options []rpc.Option) (*httptest.Server, string) {
	t.Helper()
	app := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(app.Close)
	world := testsupport.New(t, remoteworld.Executor{FlowURL: remoteworld.FlowURLString(app.URL + "/.well-known/workflow/v1/flow"), Token: token})
	if options == nil {
		options = []rpc.Option{rpc.WithClientToken(token)}
	}
	server := httptest.NewServer(rpc.Handler(world, "/v1/workflow", options...))
	t.Cleanup(server.Close)
	return app, server.URL + "/v1/workflow"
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
	runs, err := worlds.GetRuns(ctx, world, worlds.RunsGetManyParams{RunIDs: []worlds.RunID{child, missing}})
	if err != nil || len(runs) != 2 || runs[0] == nil || runs[0].RunID != child || runs[1] != nil {
		t.Fatalf("runs = %v, err = %v", runs, err)
	}
	if calls := server.take(); !slices.Equal(calls, []string{"runs.getMany"}) {
		t.Fatalf("calls = %v", calls)
	}

	result, err := worlds.CancelRuns(ctx, worlds.NewClient(world), worlds.RunsCancelManyRequest{RunIDs: []worlds.RunID{child, missing}})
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
	runs, err := worlds.GetRuns(ctx, world, worlds.RunsGetManyParams{RunIDs: []worlds.RunID{one, two}})
	if err != nil || len(runs) != 2 || runs[0] == nil || runs[1] == nil {
		t.Fatalf("runs = %v, err = %v", runs, err)
	}
	if calls := server.take(); !slices.Equal(calls, []string{"runs.get", "runs.get"}) {
		t.Fatalf("calls = %v", calls)
	}

	result, err := worlds.CancelRuns(ctx, worlds.NewClient(world), worlds.RunsCancelManyRequest{RunIDs: []worlds.RunID{one, two}})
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
	if _, err := worlds.GetRuns(ctx, world, worlds.RunsGetManyParams{RunIDs: []worlds.RunID{run}}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("err = %v", err)
	}
	if _, err := worlds.CancelRuns(ctx, worlds.NewClient(world), worlds.RunsCancelManyRequest{RunIDs: []worlds.RunID{run}}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("err = %v", err)
	}
	// Neither falls back.
	if calls := server.take(); !slices.Equal(calls, []string{"runs.getMany", "runs.cancelMany"}) {
		t.Fatalf("calls = %v", calls)
	}
}

func TestTheFeedPushesARunsEventsInSlotOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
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
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: run, Event: worlds.EventsCreateRequest{EventType: eventType}}); err != nil {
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
	record := rpc.WithClientMiddleware(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			call := "GET " + r.URL.Path
			if r.Method == http.MethodPost {
				body, _ := io.ReadAll(r.Body)
				r.Body = io.NopCloser(bytes.NewReader(body))
				var envelope struct {
					Method string `cbor:"method"`
				}
				_ = cbor.Unmarshal(body, &envelope)
				call = envelope.Method
			}
			s.mutex.Lock()
			s.calls = append(s.calls, call)
			s.mutex.Unlock()
			next.ServeHTTP(w, r)
		})
	})
	httpServer := httptest.NewServer(rpc.Handler(world, "/v1/workflow", record))
	t.Cleanup(httpServer.Close)
	s.url = httpServer.URL + "/v1/workflow"
	return s
}

func (s *server) connect(t *testing.T) *remoteworld.World {
	t.Helper()
	world, err := remoteworld.Connect(context.Background(), remoteworld.Config{BaseURL: "https://app.example.com", URL: s.url})
	if err != nil {
		t.Fatal(err)
	}
	return world
}

// createRun creates a run, started by parent when it is not empty.
func (s *server) createRun(t *testing.T, world worlds.World, parent worlds.RunID) worlds.RunID {
	t.Helper()
	input := worlds.EventRunCreatedRequest{RunID: worlds.NewRunID(), WorkflowName: "wf"}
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

func (w batchWorld) RunsGetMany(ctx context.Context, input worlds.RunsGetManyParams) ([]*worlds.Run, error) {
	if w.refuses {
		return nil, errors.ErrUnsupported
	}
	return worlds.GetRunsEach(ctx, w.World, input)
}

// RunsCancelMany writes each run's run_cancelled, and nothing else.
func (w batchWorld) RunsCancelMany(ctx context.Context, input worlds.RunsCancelManyRequest) (worlds.RunsCancelManyResult, error) {
	if w.refuses {
		return worlds.RunsCancelManyResult{}, errors.ErrUnsupported
	}
	results := make([]worlds.RunsCancelResult, len(input.RunIDs))
	for i, id := range input.RunIDs {
		results[i] = worlds.RunsCancelResult{RunID: id, Outcome: worlds.CancelCancelled}
		_, err := w.World.EventsCreate(ctx, worlds.EventsCreateParams{RunID: id, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCancelled}})
		if errors.Is(err, worlds.ErrRunNotFound) {
			results[i].Outcome = worlds.CancelNotFound
		} else if err != nil {
			return worlds.RunsCancelManyResult{}, err
		}
	}
	return worlds.NewCancelResult(results), nil
}
