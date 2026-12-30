package remoteworld_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/eriicafes/go-workflow/internal/testsupport"
	remoteworld "github.com/eriicafes/go-workflow/worlds/remote"
	"github.com/eriicafes/go-workflow/worlds/rpc"
)

func TestServeRequiresItsToken(t *testing.T) {
	world := testsupport.New(t, nil)
	session := remoteworld.WithMiddleware(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("X-Session") == "" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			next.ServeHTTP(w, r)
		})
	})
	for name, test := range map[string]struct {
		environment string
		options     []remoteworld.ServeOption
		// want is the status by the Authorization header sent.
		want map[string]int
	}{
		"the environment's token": {"env", nil, map[string]int{"": 401, "Bearer wrong": 401, "env": 401, "Bearer env": 200}},
		"no token":                {"", nil, map[string]int{"": 401, "Bearer ": 401}},
		"an option's token":       {"env", []remoteworld.ServeOption{remoteworld.WithToken("own")}, map[string]int{"Bearer env": 401, "Bearer own": 200}},
		"an empty token":          {"", []remoteworld.ServeOption{remoteworld.WithToken("")}, map[string]int{"": 401, "Bearer ": 401}},
		"without a token":         {"env", []remoteworld.ServeOption{remoteworld.WithoutToken()}, map[string]int{"": 200}},
		"middleware too":          {"env", []remoteworld.ServeOption{session}, map[string]int{"": 401, "Bearer env": 403}},
		"middleware, no token":    {"", []remoteworld.ServeOption{session}, map[string]int{"": 401}},
		"middleware alone":        {"env", []remoteworld.ServeOption{session, remoteworld.WithoutToken()}, map[string]int{"": 403}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("WORKFLOW_REMOTE_TOKEN", test.environment)
			handler := remoteworld.Serve(world, test.options...)
			for authorization, want := range test.want {
				request := httptest.NewRequest(http.MethodPost, basePath+"/rpc/world.spec", nil)
				request.Header.Set("Content-Type", "application/cbor")
				request.Header.Set("Authorization", authorization)
				response := httptest.NewRecorder()
				handler.ServeHTTP(response, request)
				if response.Code != want {
					t.Errorf("Authorization %q: status = %d, want %d", authorization, response.Code, want)
				}
			}
		})
	}
}

func TestServeProtectsTheStreamRoutes(t *testing.T) {
	handler := remoteworld.Serve(testsupport.New(t, nil), remoteworld.WithToken(token))
	for _, method := range []string{"streams.read", "streams.writeSession", "events.subscribe"} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, basePath+"/rpc/"+method+"?runId=wrun_x&name=out", nil))
		if response.Code != http.StatusUnauthorized {
			t.Errorf("%s: status = %d", method, response.Code)
		}
	}
}

func TestServeAndAClientShareTheEnvironmentsToken(t *testing.T) {
	t.Setenv("WORKFLOW_REMOTE_TOKEN", token)
	mux := http.NewServeMux()
	mux.Handle(basePath+"/", remoteworld.Serve(testsupport.New(t, nil)))
	server := httptest.NewServer(mux)
	defer server.Close()
	if _, err := remoteworld.Connect(context.Background(), rpc.NewClient(server.URL+basePath), remoteworld.Config{}); err != nil {
		t.Fatal(err)
	}
	if _, err := remoteworld.Connect(context.Background(), rpc.NewClient(server.URL+basePath, rpc.WithToken("")), remoteworld.Config{}); err == nil {
		t.Fatal("connected without the token")
	}
}

func TestServeMiddlewareWrapsInOrder(t *testing.T) {
	var order []string
	mark := func(name string) func(http.Handler) http.Handler {
		return func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				order = append(order, name)
				next.ServeHTTP(w, r)
			})
		}
	}
	handler := remoteworld.Serve(testsupport.New(t, nil), remoteworld.WithoutToken(), remoteworld.WithMiddleware(mark("first"), mark("second")), remoteworld.WithMiddleware(mark("third")))
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, basePath+"/rpc/world.spec", nil))
	if len(order) != 3 || order[0] != "first" || order[1] != "second" || order[2] != "third" {
		t.Fatalf("order = %v", order)
	}
}
