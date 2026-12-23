// Package rpc carries a World over HTTP, as the Workflow SDK's Worlds do:
// HTTPHandler serves a World's RPC, webhook and stream routes, HTTPClient
// calls a World served that way, NewQueueHandler and RemoteExecutor deliver
// queue messages over HTTP, and WebhookHandler resumes webhook hooks.
package rpc

import (
	"crypto/subtle"
	"net/http"
	"net/url"
	"strings"

	"github.com/eriicafes/go-workflow/worlds"
)

const defaultHTTPPrefix = "/v1/workflow"

// WebhookPath is the path, under an app's base URL, that webhook URLs are
// made with: the Workflow SDK's /.well-known/workflow/v1/webhook/ followed by
// the hook token.
const WebhookPath = "/.well-known/workflow/v1/webhook/"

// WebhookURL returns the URL of the webhook with token under baseURL, the
// app's base URL a World's BaseURL returns.
func WebhookURL(baseURL, token string) string {
	return strings.TrimRight(baseURL, "/") + WebhookPath + url.PathEscape(token)
}

// HTTPPrefixPath returns the path HTTPHandler serves under for prefix: a
// leading slash and no trailing slash, /v1/workflow when prefix is empty, or
// "" for the root when prefix is "/".
func HTTPPrefixPath(prefix string) string {
	if prefix == "" {
		return defaultHTTPPrefix
	}
	if trimmed := strings.Trim(prefix, "/"); trimmed != "" {
		return "/" + trimmed
	}
	return ""
}

// HTTPOption configures HTTPHandler.
type HTTPOption func(*httpOptions)

type httpOptions struct {
	client   func(http.Handler) http.Handler
	manifest *worlds.Manifest
}

// WithManifest serves manifest at client.manifest, so the Workflow SDK web UI
// lists the app's workflows and steps. Functions.Manifest builds one.
func WithManifest(manifest worlds.Manifest) HTTPOption {
	return func(o *httpOptions) { o.manifest = &manifest }
}

// WithClientToken makes the client endpoints, RPC, stream reads and the
// stream socket, answer 401 unless a request carries token as a bearer token,
// such as WORKFLOW_REMOTE_TOKEN, which world-remote sends. An empty token refuses every
// client request, so an unset secret never opens them. Webhooks are
// unaffected: the hook token in their URL authorizes them.
func WithClientToken(token string) HTTPOption {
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
func WithClientMiddleware(middleware func(http.Handler) http.Handler) HTTPOption {
	return func(o *httpOptions) {
		if o.client == nil {
			o.client = middleware
			return
		}
		outer := o.client
		o.client = func(next http.Handler) http.Handler { return outer(middleware(next)) }
	}
}

// HTTPHandler returns the mux that exposes world to clients, such as
// world-remote, and webhook callers. It serves the client endpoints, the RPC at
// POST <prefix>/rpc, StreamReadHandler at
// GET <prefix>/runs/{runId}/streams/{name} and StreamSocketHandler at
// GET <prefix>/websockets/v1/runs/{runId}/streams/{name}, and WebhookHandler
// at WebhookPath, outside prefix, where webhook URLs point. An empty prefix
// uses /v1/workflow. It does not execute deliveries. Worlds can register their own
// routes, such as delivery callbacks, on the returned mux.
//
// The client endpoints can read and change every run and are unauthenticated
// unless options protect them, with WithClientToken or WithClientMiddleware.
func HTTPHandler(world worlds.World, prefix string, options ...HTTPOption) *http.ServeMux {
	var o httpOptions
	for _, option := range options {
		option(&o)
	}
	var rpc http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handleRPC(w, r, rpcServer{world: world, manifest: o.manifest, streamRead: true})
	})
	read, socket := StreamReadHandler(world), StreamSocketHandler(world)
	if o.client != nil {
		rpc, read, socket = o.client(rpc), o.client(read), o.client(socket)
	}
	mux := http.NewServeMux()
	prefix = HTTPPrefixPath(prefix)
	mux.Handle(WebhookPath+"{token}", WebhookHandler(world))
	mux.Handle("POST "+prefix+"/rpc", rpc)
	mux.Handle("GET "+prefix+streamReadRoute, read)
	mux.Handle("GET "+prefix+streamSocketRoute, socket)
	return mux
}

// RPCHandler returns the RPC endpoint for world. It accepts POST requests
// with RPCContentType bodies holding an wireRequest and does no path routing,
// so mount it at <prefix>/rpc to match the path HTTP clients use.
func RPCHandler(world worlds.World) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		handleRPC(w, r, rpcServer{world: world})
	})
}
