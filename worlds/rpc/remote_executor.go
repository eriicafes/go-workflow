package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// MaxRemoteRedelivery caps the redelivery delay a Workflow SDK app asks for
// with timeoutSeconds. A longer delay, including Infinity, is shortened to it.
const MaxRemoteRedelivery = 15 * time.Minute

// ErrRemoteUnauthorized is the error of a delivery the Workflow SDK app
// refused with 401 Unauthorized, which means the RemoteExecutor's Token is
// not the one the app's World holds.
var ErrRemoteUnauthorized = errors.New("workflow: the Workflow SDK app refused the delivery's token")

// RemoteExecutor executes each delivery by sending it to a Workflow SDK app
// whose World is world-remote, at the app's flow route, which serves both flow
// and step deliveries. It lets a Go World back a JavaScript app.
//
// A delivery is sent as the Workflow SDK's local queue sends one: a POST of
// the message as JSON, as QueuePayload writes it, and its queue name, message ID,
// attempt, delivery count and creation time in the x-vqs-queue-name,
// x-vqs-message-id, x-vqs-message-attempt, x-vqs-message-delivery-count and
// x-vqs-message-created-at headers. The app answers with JSON:
// {"timeoutSeconds": n} asks for the message again after n seconds, where 0 is
// a handoff, and anything else acknowledges it. A response that is not 2xx,
// or a request that fails, is an error the World retries.
//
// A delivery goes to the flow route FlowURL returns for the deployment its
// QueueMeta names. A
// World that sends each deployment's deliveries to that deployment's app
// declares deployment affinity, which go-workflow's Worlds do with
// Config.DeploymentAffinity.
type RemoteExecutor struct {
	// FlowURL returns the app's flow route, such as
	// https://app.example.com/.well-known/workflow/v1/flow.
	FlowURL FlowURL
	// Token is sent as a bearer token. It is the token world-remote
	// authenticates RPC requests with, the one passed to WithClientToken.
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

// remoteResult is the part of the SDK queue handler's result a
// RemoteExecutor reads.
type remoteResult struct {
	TimeoutSeconds *float64 `json:"timeoutSeconds"`
}

// Execute sends message to the app and returns its answer. It ignores
// runtime.
func (e RemoteExecutor) Execute(ctx context.Context, _ worlds.Runtime, message worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
	body, err := json.Marshal(message)
	if err != nil {
		return worlds.QueueHandlerResult{}, err
	}
	if e.FlowURL == nil {
		return worlds.QueueHandlerResult{}, errors.New("workflow: the RemoteExecutor has no FlowURL")
	}
	url, err := e.FlowURL.FlowURL(ctx, meta.DeploymentID)
	if err != nil {
		return worlds.QueueHandlerResult{}, fmt.Errorf("workflow: resolve the flow route of deployment %q: %w", meta.DeploymentID, err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return worlds.QueueHandlerResult{}, err
	}
	for name, values := range e.Header {
		request.Header[http.CanonicalHeaderKey(name)] = slices.Clone(values)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("x-vqs-queue-name", meta.QueueName)
	request.Header.Set("x-vqs-message-id", meta.MessageID)
	request.Header.Set("x-vqs-message-attempt", strconv.Itoa(max(meta.Attempt, 1)))
	if meta.DeliveryCount > 0 {
		request.Header.Set("x-vqs-message-delivery-count", strconv.Itoa(meta.DeliveryCount))
	}
	if !meta.CreatedAt.IsZero() {
		request.Header.Set("x-vqs-message-created-at", meta.CreatedAt.UTC().Format("2006-01-02T15:04:05.000Z"))
	}
	if e.Token != "" {
		request.Header.Set("Authorization", "Bearer "+e.Token)
	}
	client := e.Client
	if client == nil {
		client = http.DefaultClient
	}
	response, err := client.Do(request)
	if err != nil {
		return worlds.QueueHandlerResult{}, fmt.Errorf("workflow: deliver to %s: %w", url, err)
	}
	defer response.Body.Close()
	data, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return worlds.QueueHandlerResult{}, fmt.Errorf("workflow: read the delivery response from %s: %w", url, err)
	}
	switch {
	case response.StatusCode == http.StatusUnauthorized:
		return worlds.QueueHandlerResult{}, ErrRemoteUnauthorized
	case response.StatusCode < 200 || response.StatusCode > 299:
		return worlds.QueueHandlerResult{}, fmt.Errorf("workflow: deliver to %s: %s: %s", url, response.Status, bytes.TrimSpace(data[:min(len(data), 512)]))
	}
	return remoteOutcome(data), nil
}

// remoteOutcome returns the handler result of the SDK queue handler's JSON
// result.
func remoteOutcome(data []byte) worlds.QueueHandlerResult {
	var result remoteResult
	if json.Unmarshal(data, &result) != nil || result.TimeoutSeconds == nil {
		// A result that is not an object with timeoutSeconds acknowledges.
		return worlds.QueueHandlerResult{}
	}
	seconds := *result.TimeoutSeconds
	if math.IsNaN(seconds) || seconds*float64(time.Second) > float64(MaxRemoteRedelivery) {
		return worlds.RedeliverAfter(MaxRemoteRedelivery)
	}
	return worlds.RedeliverAfter(time.Duration(seconds * float64(time.Second)))
}
