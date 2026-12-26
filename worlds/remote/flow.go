package remoteworld

import (
	"crypto/subtle"
	"encoding/json"
	"net/http"

	"github.com/eriicafes/go-workflow/internal/flowroute"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/worldkit"
)

// Flow returns the app's flow route, which executes the deliveries the server
// pushes with executor. Mount it at /.well-known/workflow/v1/flow, or where
// the server's Executor posts. It answers a request with a __health query
// parameter as worldkit.WithHealthCheck does.
//
// Without middleware, the route serves only deliveries that carry the
// World's token, or every delivery when the World has none. Middleware
// decides in its place, such as by a signature or the caller's address;
// several wrap the route in order, the first outermost.
//
// It panics with worlds.ErrNoFunctions when executor holds no functions (see
// worlds.CheckExecutor).
func Flow(world *World, executor worlds.Executor, middleware ...func(http.Handler) http.Handler) http.Handler {
	if err := worlds.CheckExecutor(executor); err != nil {
		panic(err)
	}
	bound := worlds.BoundExecutor{Executor: executor, Runtime: worldkit.NewRuntime(world, worldkit.WithBaseURL(world.baseURL))}
	route := flowroute.Handler(worlds.WorkflowQueuePrefix, bound.Execute)
	if len(middleware) == 0 {
		middleware = []func(http.Handler) http.Handler{requireToken(world.token)}
	}
	authorized := route
	for index := len(middleware) - 1; index >= 0; index-- {
		authorized = middleware[index](authorized)
	}
	// The route refuses a request that is not a delivery before it is
	// authorized, as the Workflow SDK's does.
	return worldkit.WithHealthCheck(world, http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodPost {
			route.ServeHTTP(writer, request)
			return
		}
		authorized.ServeHTTP(writer, request)
	}))
}

// Webhook returns the handler of the app's webhook route, worldkit.Webhook,
// authorized by the hook token in its URL. Mount it at
// worldkit.WebhookPath+"{token}".
func Webhook(world *World) http.Handler { return worldkit.Webhook(world) }

// requireToken returns middleware that serves only requests that carry
// token as a bearer token, or every request when token is empty.
func requireToken(token string) func(http.Handler) http.Handler {
	expected := []byte("Bearer " + token)
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			if token != "" && subtle.ConstantTimeCompare([]byte(request.Header.Get("Authorization")), expected) != 1 {
				writer.Header().Set("Content-Type", "application/json")
				writer.WriteHeader(http.StatusUnauthorized)
				_ = json.NewEncoder(writer).Encode(map[string]any{"error": "unauthorized"})
				return
			}
			next.ServeHTTP(writer, request)
		})
	}
}
