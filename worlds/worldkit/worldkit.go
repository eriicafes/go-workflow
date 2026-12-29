// Package worldkit is what a World package is built with: the Runtime it
// executes deliveries with, which runs each delivery through the Workflow
// SDK's native core, the paths of the routes an app mounts, the handler of
// its webhook route, the health check of its flow route, and the probe that
// checks a deployment's health through a World's queue.
package worldkit

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"

	"github.com/eriicafes/go-workflow/internal/flowroute"
	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/internal/stream"
	"github.com/eriicafes/go-workflow/internal/webhook"
	"github.com/eriicafes/go-workflow/worlds"
)

// Runtime executes deliveries through the native core. It implements
// worlds.Runtime.
type Runtime = runtime.Runtime

// RuntimeOption configures a Runtime.
type RuntimeOption = runtime.Option

// NewRuntime returns a Runtime that executes deliveries for runs recorded in
// world.
func NewRuntime(world worlds.World, options ...RuntimeOption) *Runtime {
	return runtime.New(world, options...)
}

// WithPublicURL sets the app's absolute public URL, its origin and any base
// path, which runs make webhook URLs under and report in their metadata.
// World packages pass their own.
func WithPublicURL(publicURL string) RuntimeOption { return runtime.WithPublicURL(publicURL) }

// WithConcurrency sets how many instances of the native core the Runtime's
// deliveries run on at once, which it keeps for reuse. It defaults to twice
// GOMAXPROCS. A delivery beyond them waits for one to be released; one
// runs on an instance of its own once none of them has been called for
// 50 ms, such as while every delivery holding one runs a step that waits
// for another run.
func WithConcurrency(n int) RuntimeOption { return runtime.WithConcurrency(n) }

// BasePath is the path, under an app's public URL, that the Workflow SDK's
// routes are under. Mount a World's Handler there.
const BasePath = flowroute.BasePath

// FlowPath is the path, under an app's public URL, of the Workflow SDK's flow
// route, where World packages that deliver over HTTP post deliveries by
// default. Mount a World's Flow there.
const FlowPath = flowroute.Path

// WebhookPath is the path, under an app's public URL, that webhook URLs are
// made with: the Workflow SDK's /.well-known/workflow/v1/webhook/ followed by
// the hook token. Mount Webhook at WebhookPath+"{token}".
const WebhookPath = webhook.Path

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
func Webhook(world worlds.World) http.Handler { return webhookHandler(world) }

// webhookRequestMaxBytes bounds a webhook request body.
const webhookRequestMaxBytes = 128 << 10

func webhookHandler(world worlds.World) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token := r.PathValue("token")
		if token == "" {
			if i := strings.LastIndex(r.URL.Path, webhook.Path); i >= 0 {
				token = r.URL.Path[i+len(webhook.Path):]
			}
		}
		if token == "" || token == "." || token == ".." || strings.Contains(token, "/") {
			http.Error(w, (&worlds.HookNotFoundError{}).Error(), http.StatusNotFound)
			return
		}
		ctx, span := runtime.StartHookResumeSpan(r.Context(), token)
		var err error
		defer func() { runtime.EndHookResumeSpan(span, err) }()
		hook, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: token})
		if errors.As(err, new(*worlds.HookNotFoundError)) || err == nil && !hook.IsWebhook {
			err = &worlds.HookNotFoundError{Token: token}
			http.Error(w, (&worlds.HookNotFoundError{}).Error(), http.StatusNotFound)
			return
		}
		if err != nil {
			webhookError(ctx, w, token, hook.RunID, err, http.StatusInternalServerError)
			return
		}
		runtime.TraceHookResume(span, hook)
		keys, err := worlds.RunKeysFor(ctx, world, hook.RunID, hook.ResumeContext.DeploymentID)
		if err != nil {
			webhookError(ctx, w, token, hook.RunID, err, http.StatusInternalServerError)
			return
		}
		var metadata webhook.Metadata
		if err := worlds.DecodePayload(hook.Metadata, keys, &metadata); err != nil {
			webhookError(ctx, w, token, hook.RunID, fmt.Errorf("workflow: decode webhook metadata: %w", err), http.StatusInternalServerError)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, webhookRequestMaxBytes))
		if err != nil {
			var maxBytesError *http.MaxBytesError
			if errors.As(err, &maxBytesError) {
				http.Error(w, worlds.ErrWebhookRequestTooLarge.Error(), http.StatusRequestEntityTooLarge)
				return
			}
			webhookError(ctx, w, token, hook.RunID, fmt.Errorf("workflow: read webhook body: %w", err), http.StatusBadRequest)
			return
		}
		request := webhook.Request{Method: r.Method, URL: requestURL(r), Header: r.Header.Clone()}
		// The body is written before the resume, so a step never waits on a
		// body that is not coming. A resume that is refused leaves the
		// stream unreferenced in the run.
		if len(body) > 0 {
			request.Body = &stream.Ref{Name: worlds.NewStreamName(), Type: stream.TypeBytes, Framing: stream.FramedV1}
			if err := stream.WriteBytes(ctx, world, hook.RunID, request.Body.Name, body); err != nil {
				webhookError(ctx, w, token, hook.RunID, err, http.StatusInternalServerError)
				return
			}
		}
		if metadata.Manual {
			request.ResponseWritable = &stream.Ref{Name: worlds.NewStreamName()}
		}
		options, err := worlds.HookPayloadOptions(ctx, world, hook)
		if err != nil {
			webhookError(ctx, w, token, hook.RunID, err, http.StatusInternalServerError)
			return
		}
		payload, err := worlds.EncodePayload(request, options)
		if err != nil {
			webhookError(ctx, w, token, hook.RunID, err, http.StatusInternalServerError)
			return
		}
		if _, err = worlds.ResumeHook(ctx, world, hook, payload, ""); err != nil {
			status := http.StatusInternalServerError
			switch {
			case errors.As(err, new(*worlds.HookForceClaimedError)):
				status = http.StatusServiceUnavailable
			case errors.As(err, new(*worlds.RunExpiredError)), errors.As(err, new(*worlds.HookNotFoundError)), errors.Is(err, worlds.ErrHookNotActive):
				// Another run that took the token over is served by its own
				// requests, so this one is refused rather than redirected.
				status, err = http.StatusNotFound, &worlds.HookNotFoundError{Token: token}
				owner, lookupErr := world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: token})
				switch {
				case lookupErr == nil && owner.HookID != hook.HookID:
					status, err = http.StatusServiceUnavailable, &worlds.HookForceClaimedError{Token: token, RunID: owner.RunID, HookID: owner.HookID}
				case lookupErr != nil && !errors.As(lookupErr, new(*worlds.HookNotFoundError)):
					status, err = http.StatusInternalServerError, lookupErr
				}
			}
			webhookError(ctx, w, token, hook.RunID, err, status)
			return
		}
		switch {
		case metadata.Manual:
			response, err := webhook.ReadResponse(ctx, world, hook.RunID, request.ResponseWritable.Name, keys)
			if err != nil {
				status := http.StatusInternalServerError
				if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
					status = http.StatusGatewayTimeout
				}
				webhookError(ctx, w, token, hook.RunID, err, status)
				return
			}
			writeWebhookResponse(ctx, w, world, hook.RunID, response)
		case metadata.Response != nil:
			writeWebhookResponse(ctx, w, world, hook.RunID, *metadata.Response)
		default:
			w.WriteHeader(http.StatusAccepted)
		}
	})
}

// requestURL returns the absolute URL of a request a server received, whose
// URL holds only its path and query: the scheme of its connection, or of
// X-Forwarded-Proto behind a proxy, and its Host.
func requestURL(r *http.Request) string {
	if r.URL.IsAbs() {
		return r.URL.String()
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	if forwarded, _, _ := strings.Cut(r.Header.Get("X-Forwarded-Proto"), ","); forwarded == "http" || forwarded == "https" {
		scheme = forwarded
	}
	absolute := *r.URL
	absolute.Scheme, absolute.Host = scheme, r.Host
	return absolute.String()
}

func writeWebhookResponse(ctx context.Context, w http.ResponseWriter, world worlds.World, runID worlds.RunID, response webhook.Response) {
	var body []byte
	if response.Body != nil {
		if response.Body.Name == "" {
			body = response.Body.BodyInit
		} else {
			var err error
			if body, err = stream.ReadBytes(ctx, world, runID, *response.Body); err != nil {
				webhookError(ctx, w, "", runID, err, http.StatusInternalServerError)
				return
			}
		}
	}
	for key, values := range response.Header {
		for _, value := range values {
			w.Header().Add(key, value)
		}
	}
	status := response.Status
	if status == 0 {
		status = http.StatusOK
	}
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

// webhookError answers a webhook request that failed with status. A
// refusal the requester can act on, a hook that is not found or was taken
// over, is answered with its message. Any other failure is answered with
// the status's text and logged, so the body holds nothing of the World's
// internals.
func webhookError(ctx context.Context, w http.ResponseWriter, token string, runID worlds.RunID, err error, status int) {
	if status == http.StatusNotFound || status == http.StatusServiceUnavailable {
		http.Error(w, err.Error(), status)
		return
	}
	if status >= http.StatusInternalServerError {
		slog.ErrorContext(ctx, "workflow: webhook request failed", "token", token, "runId", runID, "status", status, "error", err)
	}
	http.Error(w, http.StatusText(status), status)
}
