// Package rpc carries a World over HTTP: Handler serves a World's RPC and
// stream routes, and Client calls a World served that way, as world-remote
// and the web UI do.
package rpc

import (
	"crypto/subtle"
	"net/http"
	"strings"

	"github.com/eriicafes/go-workflow/worlds"
)

const defaultHTTPPrefix = "/v1/workflow"

// prefixPath returns the path Handler serves under for prefix: a
// leading slash and no trailing slash, /v1/workflow when prefix is empty, or
// "" for the root when prefix is "/".
func prefixPath(prefix string) string {
	if prefix == "" {
		return defaultHTTPPrefix
	}
	if trimmed := strings.Trim(prefix, "/"); trimmed != "" {
		return "/" + trimmed
	}
	return ""
}

// Option configures Handler.
type Option func(*handlerOptions)

type handlerOptions struct {
	client   func(http.Handler) http.Handler
	manifest *worlds.Manifest
}

// WithManifest serves manifest at client.manifest, so the Workflow SDK web UI
// lists the app's workflows and steps. Functions.Manifest builds one.
func WithManifest(manifest worlds.Manifest) Option {
	return func(o *handlerOptions) { o.manifest = &manifest }
}

// WithClientToken makes the client endpoints, RPC, stream reads and the
// stream socket, answer 401 unless a request carries token as a bearer token,
// such as WORKFLOW_REMOTE_TOKEN, which world-remote sends. An empty token refuses every
// client request, so an unset secret never opens them. Webhooks are
// unaffected: the hook token in their URL authorizes them.
func WithClientToken(token string) Option {
	want := []byte("Bearer " + token)
	return WithClientMiddleware(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if token == "" || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), want) != 1 {
				w.Header().Set("WWW-Authenticate", "Bearer")
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			next.ServeHTTP(w, r)
		})
	})
}

// WithClientMiddleware wraps the client endpoints, RPC, stream reads and the
// stream socket, in middleware, such as a session or IP check, and leaves webhooks reachable
// by their callers.
// Several wrap in order, the first outermost.
func WithClientMiddleware(middleware func(http.Handler) http.Handler) Option {
	return func(o *handlerOptions) {
		if o.client == nil {
			o.client = middleware
			return
		}
		outer := o.client
		o.client = func(next http.Handler) http.Handler { return outer(middleware(next)) }
	}
}

// Handler returns the mux that exposes world to clients, such as
// world-remote. It serves the client endpoints, the RPC at
// POST <prefix>/rpc, streamReadHandler at
// GET <prefix>/runs/{runId}/streams/{name}, streamSocketHandler at
// GET <prefix>/websockets/v1/runs/{runId}/streams/{name} and
// eventsFeedHandler at GET <prefix>/runs/{runId}/events. An empty prefix
// uses /v1/workflow. It does not execute deliveries. Worlds can register their own
// routes, such as delivery callbacks, on the returned mux.
//
// The client endpoints can read and change every run and are unauthenticated
// unless options protect them, with WithClientToken or WithClientMiddleware.
func Handler(world worlds.World, prefix string, options ...Option) *http.ServeMux {
	var o handlerOptions
	for _, option := range options {
		option(&o)
	}
	var rpc http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handleRPC(w, r, rpcServer{world: world, manifest: o.manifest, streamRead: true})
	})
	read, socket, feed := streamReadHandler(world), streamSocketHandler(world), eventsFeedHandler(world)
	if o.client != nil {
		rpc, read, socket, feed = o.client(rpc), o.client(read), o.client(socket), o.client(feed)
	}
	mux := http.NewServeMux()
	prefix = prefixPath(prefix)
	mux.Handle("POST "+prefix+"/rpc", rpc)
	mux.Handle("GET "+prefix+streamReadRoute, read)
	mux.Handle("GET "+prefix+streamSocketRoute, socket)
	mux.Handle("GET "+prefix+eventsFeedRoute, feed)
	return mux
}
