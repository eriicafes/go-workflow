// Package remote is a World that another process serves over HTTP with
// worlds.HTTPHandler, and the flow route that executes the deliveries that
// process pushes to the app.
//
// A process plays one or more of three roles: the World, which stores runs
// and queues their deliveries; the executor, which runs the deliveries; and
// the client, which starts runs and reads them. An app that can't hold the
// World's credentials or libraries reaches the World through Connect, and
// executes its deliveries with the handler Queue returns, which the
// server's worlds.RemoteExecutor posts to:
//
//	world, err := remote.Connect(ctx, remote.Config{URL: "https://workflows.internal/v1/workflow", Token: token})
//	if err != nil {
//		return err
//	}
//	mux.Handle("POST /.well-known/workflow/v1/flow", remote.Queue(world, worlds.Runners(runners...)))
package remote

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// Config is how Connect reaches the server.
type Config struct {
	// URL is the server's absolute URL followed by the handler's prefix,
	// such as https://workflows.internal/v1/workflow. It defaults to
	// WORKFLOW_REMOTE_URL.
	URL string
	// Token is sent as a bearer token with every request, and the flow
	// route requires it on deliveries unless Queue is given middleware.
	// It defaults to WORKFLOW_REMOTE_TOKEN.
	Token string
	// Header is sent with every request, such as a session cookie or a
	// signature.
	Header http.Header
	// Client sends the requests, such as one with a client certificate. It
	// defaults to http.DefaultClient.
	Client *http.Client
	// DeploymentID is the deployment this process runs, such as its image
	// tag or commit, which the runs it starts record. It defaults to
	// WORKFLOW_REMOTE_DEPLOYMENT_ID, and without either the World reports
	// the server's deployment.
	DeploymentID string
}

// World is a World that a server serves over HTTP.
type World struct {
	worlds.Client
	endpoint     string
	token        string
	http         *http.Client
	spec         worlds.RemoteSpec
	deploymentID string
}

var (
	_ worlds.World          = (*World)(nil)
	_ worlds.EncryptionKeys = (*World)(nil)
)

// Connect connects to the server config names and makes the handshake.
func Connect(ctx context.Context, config Config) (*World, error) {
	config.URL = cmp.Or(config.URL, os.Getenv("WORKFLOW_REMOTE_URL"))
	config.Token = cmp.Or(config.Token, os.Getenv("WORKFLOW_REMOTE_TOKEN"))
	config.DeploymentID = cmp.Or(config.DeploymentID, os.Getenv("WORKFLOW_REMOTE_DEPLOYMENT_ID"))
	parsed, err := url.ParseRequestURI(config.URL)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, errors.New("workflow: the remote World's URL must be an absolute HTTP URL")
	}
	client := config.Client
	if client == nil {
		client = http.DefaultClient
	}
	if config.Token != "" || len(config.Header) > 0 {
		header := config.Header.Clone()
		if header == nil {
			header = http.Header{}
		}
		if config.Token != "" && header.Get("Authorization") == "" {
			header.Set("Authorization", "Bearer "+config.Token)
		}
		authorized := *client
		authorized.Transport = headerTransport{header: header, next: client.Transport}
		client = &authorized
	}
	endpoint := strings.TrimRight(config.URL, "/")
	world := &World{Client: worlds.NewHTTPClient(endpoint, client), endpoint: endpoint, token: config.Token, http: client, deploymentID: config.DeploymentID}
	if err := world.call(ctx, "world.spec", struct{}{}, &world.spec); err != nil {
		return nil, fmt.Errorf("workflow: connect to %s: %w", endpoint, err)
	}
	return world, nil
}

// BaseURL returns the server's URL.
func (w *World) BaseURL() string { return w.endpoint }

// Analytics returns nil: the remote World serves no analytics.
func (w *World) Analytics() worlds.Analytics { return nil }

// Capabilities reports what the server's World implements.
func (w *World) Capabilities() worlds.Capabilities {
	capabilities, features := w.spec.Capabilities, w.spec.Features
	return worlds.Capabilities{
		SetAttributes:      features.SetAttributes,
		DeploymentAffinity: capabilities.DeploymentAffinity,
		DeleteData:         features.DeleteData,
		StartHook:          capabilities.AtomicStartHook != nil && capabilities.AtomicStartHook.Active,
		MaxQueueDelay:      time.Duration(features.MaxQueueDelayMs) * time.Millisecond,
		HookResumeDedup:    capabilities.HookResumeDedup,
	}
}

// DeploymentID returns Config.DeploymentID, or else the server's
// deployment when the handshake was made.
func (w *World) DeploymentID() string {
	if w.deploymentID != "" {
		return w.deploymentID
	}
	return w.spec.DeploymentID
}

// EncryptionKeyForRun returns the key of a run's payloads, which the
// server's World resolves.
func (w *World) EncryptionKeyForRun(ctx context.Context, runID worlds.RunID, deploymentID string) ([]byte, error) {
	var key []byte
	err := w.call(ctx, "runs.encryptionKey", worlds.RunKeysInput{RunID: runID, DeploymentID: deploymentID}, &key)
	return key, err
}

func (w *World) EventsCreateRun(ctx context.Context, input worlds.EventsCreateRunInput) (worlds.EventResult, error) {
	var result worlds.RPCEventResult
	err := w.call(ctx, "events.createRun", input, &result)
	return result.EventResult(), err
}

func (w *World) EventsCreate(ctx context.Context, input worlds.EventsCreateInput) (worlds.EventResult, error) {
	var result worlds.RPCEventResult
	err := w.call(ctx, "events.create", input, &result)
	return result.EventResult(), err
}

func (w *World) EventsCreateBatch(ctx context.Context, input worlds.EventsCreateBatchInput) (worlds.EventBatchResult, error) {
	var result worlds.RPCEventBatchResult
	err := w.call(ctx, "events.createBatch", input, &result)
	return result.EventBatchResult(), err
}

func (w *World) EventsGet(ctx context.Context, input worlds.EventsGetInput) (worlds.Event, error) {
	var event worlds.Event
	err := w.call(ctx, "events.get", input, &event)
	return event, err
}

func (w *World) EventsList(ctx context.Context, input worlds.EventsListInput) (worlds.EventsPage, error) {
	var page worlds.EventsPage
	err := w.call(ctx, "events.list", input, &page)
	return page, err
}

func (w *World) EventsListByCorrelationID(ctx context.Context, input worlds.EventsListByCorrelationIDInput) (worlds.Page[worlds.Event], error) {
	var page worlds.Page[worlds.Event]
	err := w.call(ctx, "events.listByCorrelationId", input, &page)
	return page, err
}

func (w *World) HooksList(ctx context.Context, input worlds.HooksListInput) (worlds.Page[worlds.Hook], error) {
	var page worlds.Page[worlds.Hook]
	err := w.call(ctx, "hooks.list", input, &page)
	return page, err
}

// Queue stores a message, which the server pushes back to the flow route
// of the deployment it is addressed to.
func (w *World) Queue(ctx context.Context, input worlds.QueueInput) (worlds.QueueResult, error) {
	var result worlds.QueueResult
	err := w.call(ctx, "queue.queue", input, &result)
	return result, err
}

func (w *World) QueueBatch(ctx context.Context, input worlds.QueueBatchInput) ([]worlds.QueueBatchResult, error) {
	var answers []worlds.RPCQueueBatchResult
	if err := w.call(ctx, "queue.queueBatch", input, &answers); err != nil {
		return nil, err
	}
	if len(answers) != len(input.Items) {
		return nil, fmt.Errorf("workflow: queued %d messages and got %d results", len(input.Items), len(answers))
	}
	results := make([]worlds.QueueBatchResult, len(answers))
	for index, answer := range answers {
		results[index] = worlds.QueueBatchResult{MessageID: answer.MessageID}
		if answer.Error != "" {
			results[index].Err, results[index].Retryable = errors.New(answer.Error), answer.Retryable
		}
	}
	return results, nil
}

func (w *World) StreamsWrite(ctx context.Context, input worlds.StreamsWriteInput) error {
	return w.call(ctx, "streams.write", input, nil)
}

func (w *World) StreamsWriteMulti(ctx context.Context, input worlds.StreamsWriteMultiInput) error {
	return w.call(ctx, "streams.writeMulti", input, nil)
}

func (w *World) StreamsClose(ctx context.Context, input worlds.StreamsCloseInput) error {
	return w.call(ctx, "streams.close", input, nil)
}

func (w *World) call(ctx context.Context, method string, input, output any) error {
	return worlds.CallRPC(ctx, w.http, w.endpoint, method, input, output)
}

// headerTransport sends header with every request.
type headerTransport struct {
	header http.Header
	next   http.RoundTripper
}

func (t headerTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	request = request.Clone(request.Context())
	for name, values := range t.header {
		request.Header[name] = values
	}
	next := t.next
	if next == nil {
		next = http.DefaultTransport
	}
	return next.RoundTrip(request)
}
