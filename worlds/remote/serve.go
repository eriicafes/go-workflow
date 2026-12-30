package remoteworld

import (
	"crypto/subtle"
	"net/http"
	"os"
	"slices"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/rpc"
)

// ServeOption configures Serve.
type ServeOption func(*serveOptions)

type serveOptions struct {
	// token is the token requests must carry, nil when none is required.
	token      *string
	middleware []func(http.Handler) http.Handler
}

// WithToken requires token as a bearer token on every request, in place of
// WORKFLOW_REMOTE_TOKEN's. An empty token refuses every request.
func WithToken(token string) ServeOption {
	return func(o *serveOptions) { o.token = &token }
}

// WithoutToken requires no token, which leaves the World open to whoever
// reaches it past the network and WithMiddleware.
func WithoutToken() ServeOption {
	return func(o *serveOptions) { o.token = nil }
}

// WithMiddleware wraps the routes in middleware, such as a session or address
// check, inside the token check. Several wrap them in order, the first
// outermost. Middleware that decides alone who is served needs WithoutToken.
func WithMiddleware(middleware ...func(http.Handler) http.Handler) ServeOption {
	return func(o *serveOptions) { o.middleware = append(o.middleware, middleware...) }
}

// Serve returns the handler that serves any World to other processes over
// World Remote, such as one that Connects to it. Mount it at a base
// path of the app's choice, which is the clients' URL:
//
//	mux.Handle("/v1/workflow/", remoteworld.Serve(world))
//
// It executes no deliveries. It can read and change every run, so by default
// it serves only requests that carry the token WORKFLOW_REMOTE_TOKEN holds,
// and none when that is unset. WithToken and WithoutToken change that.
func Serve(world worlds.World, options ...ServeOption) http.Handler {
	token := os.Getenv("WORKFLOW_REMOTE_TOKEN")
	o := serveOptions{token: &token}
	for _, option := range options {
		option(&o)
	}
	var handler http.Handler = rpc.NewServer(world)
	for _, middleware := range slices.Backward(o.middleware) {
		handler = middleware(handler)
	}
	if o.token == nil {
		return handler
	}
	want := []byte("Bearer " + *o.token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if *o.token == "" || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), want) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		handler.ServeHTTP(w, r)
	})
}
