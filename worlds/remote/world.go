// Package remote is a World that another process serves over HTTP with
// rpc.HTTPHandler, and the flow route that executes the deliveries that
// process pushes to the app.
//
// A process plays one or more of three roles: the World, which stores runs
// and queues their deliveries; the executor, which runs the deliveries; and
// the client, which starts runs and reads them. An app that can't hold the
// World's credentials or libraries reaches the World through Connect, and
// executes its deliveries with the handler Queue returns, which the
// server's rpc.RemoteExecutor posts to. The app also serves its webhooks,
// whose URLs are made under Config.BaseURL:
//
//	world, err := remote.Connect(ctx, remote.Config{URL: "https://workflows.internal/v1/workflow", Token: token})
//	if err != nil {
//		return err
//	}
//	mux.Handle("POST /.well-known/workflow/v1/flow", remote.Queue(world, workflow.Registered()))
//	mux.Handle(rpc.WebhookPath+"{token}", rpc.WebhookHandler(world))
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

	"github.com/eriicafes/go-workflow/worlds/rpc"

	"github.com/eriicafes/go-workflow/worlds"
)

// Config is how Connect reaches the server.
type Config struct {
	// URL is the server's absolute URL followed by the handler's prefix,
	// such as https://workflows.internal/v1/workflow. It defaults to
	// WORKFLOW_REMOTE_URL.
	URL string
	// BaseURL is the app's absolute public URL, its origin and any base
	// path, which webhook URLs are made under. Without it, runs cannot
	// create webhooks.
	BaseURL string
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

// World is a World that a server serves over HTTP: the server's
// rpc.HTTPClient, and what the handshake reported of the server's World.
type World struct {
	*rpc.HTTPClient
	endpoint     string
	baseURL      string
	token        string
	spec         worlds.Spec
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
	var baseURL string
	if config.BaseURL != "" {
		if baseURL, err = worlds.NormalizeBaseURL(config.BaseURL); err != nil {
			return nil, err
		}
	}
	endpoint := strings.TrimRight(config.URL, "/")
	world := &World{HTTPClient: rpc.NewHTTPClient(endpoint, client), endpoint: endpoint, baseURL: baseURL, token: config.Token, deploymentID: config.DeploymentID}
	if world.spec, err = world.Spec(ctx); err != nil {
		return nil, fmt.Errorf("workflow: connect to %s: %w", endpoint, err)
	}
	return world, nil
}

// BaseURL returns the app's base URL, Config.BaseURL, or "" without one.
func (w *World) BaseURL() string { return w.baseURL }

// Analytics returns the analytics of the server's World, or nil when the
// server serves none.
func (w *World) Analytics() worlds.Analytics {
	if !w.spec.Features.Analytics {
		return nil
	}
	return w.HTTPClient.Analytics()
}

// Capabilities reports the capabilities of the server's World.
func (w *World) Capabilities() worlds.Capabilities { return w.spec.Capabilities }

// Features reports the optional members of the server's World.
func (w *World) Features() worlds.Features { return w.spec.Features }

// DeploymentID returns Config.DeploymentID, or else the server's
// deployment when the handshake was made.
func (w *World) DeploymentID() string {
	if w.deploymentID != "" {
		return w.deploymentID
	}
	return w.spec.DeploymentID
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
