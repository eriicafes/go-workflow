// Package core is the runtime half of the Workflow SDK's @workflow/core: the
// Runtime World packages execute deliveries with, which runs each delivery
// through the Workflow SDK's native core, the handler of the app's webhook
// route, and the health check of its flow route.
package core

import (
	"encoding/json"
	"net/http"

	"github.com/eriicafes/go-workflow/internal/flowroute"
	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
)

// Runtime executes deliveries through the native core. It implements
// worlds.Runtime.
type Runtime = runtime.Runtime

// RuntimeOption configures a Runtime.
type RuntimeOption = runtime.RuntimeOption

// NewRuntime returns a Runtime that executes deliveries for runs recorded in
// world.
func NewRuntime(world worlds.World, options ...RuntimeOption) *Runtime {
	return runtime.NewRuntime(world, options...)
}

// WithBaseURL sets the app's absolute public URL, its origin and any base
// path, which runs make webhook URLs under and report in their metadata.
// World packages pass their own.
func WithBaseURL(baseURL string) RuntimeOption { return runtime.WithBaseURL(baseURL) }

// WithConcurrency sets how many instances of the native core the Runtime's
// deliveries run on at once, which it keeps for reuse. It defaults to twice
// GOMAXPROCS. A delivery beyond them waits for one to be released; one
// runs on an instance of its own once none of them has been called for
// 50 ms, such as while every delivery holding one runs a step that waits
// for another run.
func WithConcurrency(n int) RuntimeOption { return runtime.WithConcurrency(n) }

// FlowPath is the path, under an app's base URL, of the Workflow SDK's flow
// route, where World packages that deliver over HTTP post deliveries by
// default. Mount a World's Flow there.
const FlowPath = flowroute.Path

// WebhookPath is the path, under an app's base URL, that webhook URLs are
// made with: the Workflow SDK's /.well-known/workflow/v1/webhook/ followed by
// the hook token. Mount Webhook at WebhookPath+"{token}".
const WebhookPath = runtime.WebhookPath

// Webhook serves the webhook requests of world's runs. It writes the request
// body to a byte stream of the run, resumes the webhook's hook with a Request
// referring to it, and responds as the webhook's metadata says: 202 Accepted,
// its static Response, or the Response a step writes for the request. It
// responds 404 when no active webhook owns the token and 413 when the body
// exceeds 128 KiB.
//
// The token is read from a {token} path wildcard when the handler is mounted
// with one, otherwise from a path ending in WebhookPath and the token, under
// any prefix.
func Webhook(world worlds.World) http.Handler { return runtime.WebhookHandler(world) }

// WithHealthCheck wraps handler, an app's flow route, to answer a request
// with a __health query parameter as the Workflow SDK's withHealthCheck
// does: 200 with the JSON object {healthy, endpoint, specVersion}, endpoint
// the request's path, with CORS headers that let another origin check, and
// 204 to an OPTIONS preflight. A nil handler answers other requests with 404.
func WithHealthCheck(handler http.Handler) http.Handler {
	if handler == nil {
		handler = http.NotFoundHandler()
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !r.URL.Query().Has("__health") {
			handler.ServeHTTP(w, r)
			return
		}
		header := w.Header()
		header.Set("Access-Control-Allow-Origin", "*")
		header.Set("Access-Control-Allow-Methods", "POST, OPTIONS, GET, HEAD")
		header.Set("Access-Control-Allow-Headers", "Content-Type")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		header.Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"healthy": true, "endpoint": r.URL.Path, "specVersion": worlds.SpecVersion})
	})
}
