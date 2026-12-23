package remoteworld

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/eriicafes/go-workflow/internal/flowroute"

	"github.com/eriicafes/go-workflow/worlds"
)

// MaxRedelivery caps the redelivery delay a Workflow SDK app asks for with
// timeoutSeconds. A longer delay, including Infinity, is shortened to it.
const MaxRedelivery = flowroute.MaxRedelivery

// ErrUnauthorized is the error of a delivery the Workflow SDK app refused
// with 401 Unauthorized, which means the Executor's Token is not the one the
// app's World holds.
var ErrUnauthorized = flowroute.ErrUnauthorized

// Executor executes each delivery by sending it to a Workflow SDK app
// whose World is world-remote, at the app's flow route, which serves both flow
// and step deliveries. It lets a Go World back a JavaScript app.
//
// A delivery is sent as the Workflow SDK's local queue sends one: a POST of
// the message as JSON, with its meta in x-vqs-* headers, which the app
// answers with JSON: {"timeoutSeconds": n} asks for the message again after n
// seconds, where 0 is a handoff, and anything else acknowledges it. A response
// that is not 2xx, or a request that fails, is an error the World retries.
//
// A delivery goes to the flow route FlowURL returns for the deployment its
// QueueMeta names. A World that sends each deployment's deliveries to that deployment's app
// declares deployment affinity, which go-workflow's Worlds do with
// Config.DeploymentAffinity.
type Executor struct {
	// FlowURL returns the app's flow route, such as
	// https://app.example.com/.well-known/workflow/v1/flow.
	FlowURL FlowURL
	// Token is sent as a bearer token. It is the token world-remote
	// authenticates RPC requests with, the one passed to rpc.WithClientToken.
	// Empty sends no Authorization header.
	Token string
	// Header is sent with every request, such as the headers a proxy in
	// front of the app needs. The delivery's own headers take precedence.
	Header http.Header
	// Client sends the requests. Nil uses http.DefaultClient.
	Client *http.Client
}

// FlowURL returns the flow route of the app that runs a deployment.
type FlowURL interface {
	// FlowURL returns the flow route of deploymentID. An empty deploymentID
	// is a delivery addressed to no deployment, such as one for a run that
	// recorded none, which normally goes to the latest deployment.
	FlowURL(ctx context.Context, deploymentID string) (string, error)
}

// FlowURLString is a FlowURL that returns the same flow route for every
// deployment.
type FlowURLString string

// FlowURL returns u.
func (u FlowURLString) FlowURL(context.Context, string) (string, error) { return string(u), nil }

// FlowURLFunc is a FlowURL that builds a deployment's flow route.
type FlowURLFunc func(ctx context.Context, deploymentID string) (string, error)

// FlowURL returns f(ctx, deploymentID).
func (f FlowURLFunc) FlowURL(ctx context.Context, deploymentID string) (string, error) {
	return f(ctx, deploymentID)
}

// Execute sends message to the app and returns its answer. It ignores
// runtime.
func (e Executor) Execute(ctx context.Context, _ worlds.Runtime, message worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
	if e.FlowURL == nil {
		return worlds.QueueHandlerResult{}, errors.New("workflow: the Executor has no FlowURL")
	}
	url, err := e.FlowURL.FlowURL(ctx, meta.DeploymentID)
	if err != nil {
		return worlds.QueueHandlerResult{}, fmt.Errorf("workflow: resolve the flow route of deployment %q: %w", meta.DeploymentID, err)
	}
	header := e.Header
	if e.Token != "" {
		header = header.Clone()
		if header == nil {
			header = http.Header{}
		}
		header.Set("Authorization", "Bearer "+e.Token)
	}
	return flowroute.Send(ctx, e.Client, url, header, message, meta)
}
