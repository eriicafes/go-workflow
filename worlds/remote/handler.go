package remoteworld

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net/http"
	"slices"

	"github.com/eriicafes/go-workflow/internal/flowroute"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/worldkit"
)

// ErrNoPublicURL is what Flow panics with for a World with neither
// Config.PublicURL nor WORKFLOW_PUBLIC_URL.
var ErrNoPublicURL = errors.New("workflow/remote: Config.PublicURL or WORKFLOW_PUBLIC_URL is required to execute workflows")

// FlowOption configures Flow.
type FlowOption func(*flowOptions)

type flowOptions struct {
	// token is the token deliveries must carry, nil when none is required.
	token      *string
	middleware []func(http.Handler) http.Handler
}

// WithFlowToken requires token as a bearer token on every delivery, in place
// of the token of the World's client. An empty token refuses every delivery.
func WithFlowToken(token string) FlowOption {
	return func(o *flowOptions) { o.token = &token }
}

// WithoutFlowToken requires no token, which leaves the route open to whoever
// reaches it past the network and WithFlowMiddleware.
func WithoutFlowToken() FlowOption {
	return func(o *flowOptions) { o.token = nil }
}

// WithFlowMiddleware wraps the route in middleware, such as a signature or
// address check, inside the token check. Several wrap it in order, the first
// outermost. Middleware that decides alone which deliveries are served needs
// WithoutFlowToken.
func WithFlowMiddleware(middleware ...func(http.Handler) http.Handler) FlowOption {
	return func(o *flowOptions) { o.middleware = append(o.middleware, middleware...) }
}

// Flow returns the app's flow route, which executes the deliveries the server
// pushes with executor. Mount it at /.well-known/workflow/v1/flow, or where
// the server's Executor posts. It answers a request with a __health query
// parameter as worldkit.WithHealthCheck does.
//
// By default the route serves only deliveries that carry the token of the
// World's client, and none when it has no token. WithFlowToken and
// WithoutFlowToken change that.
//
// It panics with worlds.ErrNoFunctions when executor holds no functions, and
// with ErrNoPublicURL when the World has no public URL.
func Flow(world *World, executor worlds.Executor, options ...FlowOption) http.Handler {
	if err := worlds.CheckExecutor(executor); err != nil {
		panic(err)
	}
	if world.publicURL == "" {
		panic(ErrNoPublicURL)
	}
	bound := worlds.BoundExecutor{Executor: executor, Runtime: worldkit.NewRuntime(world, worldkit.WithPublicURL(world.publicURL))}
	route := flowroute.Handler(worlds.WorkflowQueuePrefix(""), bound.Execute)
	token := world.Token()
	o := flowOptions{token: &token}
	for _, option := range options {
		option(&o)
	}
	handler := route
	for _, middleware := range slices.Backward(o.middleware) {
		handler = middleware(handler)
	}
	return worldkit.WithHealthCheck(world, http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		// The route refuses a request that is not a delivery before it is
		// authorized, as the Workflow SDK's does.
		if request.Method != http.MethodPost {
			route.ServeHTTP(writer, request)
			return
		}
		if o.token != nil && (*o.token == "" || subtle.ConstantTimeCompare([]byte(request.Header.Get("Authorization")), []byte("Bearer "+*o.token)) != 1) {
			writer.Header().Set("Content-Type", "application/json")
			writer.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(writer).Encode(map[string]any{"error": "unauthorized"})
			return
		}
		handler.ServeHTTP(writer, request)
	}))
}

// Webhook returns the handler of the app's webhook route, worldkit.Webhook,
// authorized by the hook token in its URL. Mount it at
// worldkit.WebhookPath+"{token}".
func Webhook(world *World) http.Handler { return worldkit.Webhook(world) }

// Handler returns the handler of the app's workflow routes: Flow at
// worldkit.FlowPath and Webhook at worldkit.WebhookPath+"{token}". Mount it at
// worldkit.BasePath, which both are under. options configure Flow, and it
// panics as Flow does.
func Handler(world *World, executor worlds.Executor, options ...FlowOption) http.Handler {
	mux := http.NewServeMux()
	mux.Handle(worldkit.FlowPath, Flow(world, executor, options...))
	mux.Handle(worldkit.WebhookPath+"{token}", Webhook(world))
	return mux
}
