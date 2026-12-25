package remoteworld_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds/rpc"

	workflow "github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	remoteworld "github.com/eriicafes/go-workflow/worlds/remote"
	testingworld "github.com/eriicafes/go-workflow/worlds/testing"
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
