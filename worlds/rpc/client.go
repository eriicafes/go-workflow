package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/fxamacker/cbor/v2"
)

// runs.waitForTerminalStatus or streams.getChunks, so a long wait never holds a
// request open past common proxy and server timeouts. Callers loop until they
// have what they wait for.
const maxHTTPWait = 10 * time.Second

// NewHTTPClient returns an HTTPClient that calls a World served by
// HTTPHandler. endpoint is the server's absolute URL followed by the handler's prefix,
// such as http://worker:8081/v1/workflow. It panics when endpoint is not an
// absolute HTTP URL. Requests use the last of clients, or http.DefaultClient
// when none is given.
func NewHTTPClient(endpoint string, clients ...*http.Client) *HTTPClient {
	parsed, err := url.ParseRequestURI(endpoint)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		panic("workflow: client endpoint must be an absolute HTTP URL")
	}
	client := http.DefaultClient
	if len(clients) != 0 {
		client = clients[len(clients)-1]
	}
	return &HTTPClient{endpoint: strings.TrimRight(endpoint, "/"), client: client}
}

// HTTPClient calls a World served by HTTPHandler over its RPC. It is a
// Client, and calls the World's storage, queue and stream methods, so a World
// served by another process, such as worlds/remote's, is the HTTPClient and
// what the World reports of itself.
type HTTPClient struct {
	endpoint string
	client   *http.Client
	mutex    sync.Mutex
	spec     *worlds.Spec
	// socketDeclinedUntil is when the client next tries a stream socket
	// after the server declined one.
	socketDeclinedUntil time.Time
	// runKeys caches the keys of runs' payloads by run ID.
	runKeys sync.Map
}

func (c *HTTPClient) call(ctx context.Context, method string, input, output any) error {
	return callRPC(ctx, c.client, c.endpoint, method, input, output)
}

// callRPC calls method on the World that HTTPHandler serves at endpoint,
// the server's URL followed by the handler's prefix, with client, and
// decodes the result into output unless it is nil. A failed call returns
// the error the server's World returned, such as a *HookNotFoundError.
func callRPC(ctx context.Context, client *http.Client, endpoint, method string, input, output any) error {
	var raw cbor.RawMessage
	if input != nil {
		encoded, err := marshalRPC(input)
		if err != nil {
			return err
		}
		raw = encoded
	}
	rpcVersion := worlds.RPCVersion
	body, err := rpcEncoding.Marshal(wireRequest{Method: method, Input: raw, RPCVersion: &rpcVersion})
	if err != nil {
		return err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/rpc", bytes.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", RPCContentType)
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("workflow: RPC request failed with %s", response.Status)
	}
	var envelope wireResponse
	if err := cbor.NewDecoder(response.Body).Decode(&envelope); err != nil {
		return fmt.Errorf("workflow: decode RPC response: %w", err)
	}
	if envelope.Error != nil {
		return newRPCClientError(*envelope.Error)
	}
	if output == nil {
		return nil
	}
	// Maps decode with string keys, as JSON encodes them.
	if err := genericDecoding.Unmarshal(envelope.Output, output); err != nil {
		return fmt.Errorf("workflow: decode RPC output: %w", err)
	}
	return nil
}

func (c *HTTPClient) RunsGet(ctx context.Context, input worlds.RunsGetParams) (worlds.Run, error) {
	var output worlds.Run
	err := c.call(ctx, "runs.get", input, &output)
	return output, err
}

func (c *HTTPClient) RunsList(ctx context.Context, input worlds.RunsListParams) (worlds.PaginatedResponse[worlds.Run], error) {
	var output worlds.PaginatedResponse[worlds.Run]
	err := c.call(ctx, "runs.list", input, &output)
	return output, err
}

func (c *HTTPClient) RunsWaitForTerminalStatus(ctx context.Context, input worlds.RunsWaitForTerminalStatusParams) (worlds.Run, error) {
	input.Timeout = min(input.Timeout, maxHTTPWait)
	var output worlds.Run
	err := c.call(ctx, "runs.waitForTerminalStatus", input, &output)
	return output, err
}

func (c *HTTPClient) RunsSetAttributes(ctx context.Context, input worlds.RunsSetAttributesParams) error {
	return c.call(ctx, "runs.setAttributes", input, nil)
}

func (c *HTTPClient) RunsDeleteDataMany(ctx context.Context, input worlds.RunsDeleteDataManyRequest) (worlds.RunsDeleteDataManyResult, error) {
	var output worlds.RunsDeleteDataManyResult
	err := c.call(ctx, "runs.deleteDataMany", input, &output)
	return output, err
}

func (c *HTTPClient) StepsGet(ctx context.Context, input worlds.StepsGetParams) (worlds.Step, error) {
	var output worlds.Step
	err := c.call(ctx, "steps.get", input, &output)
	return output, err
}

func (c *HTTPClient) StepsList(ctx context.Context, input worlds.StepsListParams) (worlds.PaginatedResponse[worlds.Step], error) {
	var output worlds.PaginatedResponse[worlds.Step]
	err := c.call(ctx, "steps.list", input, &output)
	return output, err
}

func (c *HTTPClient) StreamsGetChunks(ctx context.Context, input worlds.StreamsGetChunksOptions) (worlds.StreamChunksResponse, error) {
	input.Wait = min(input.Wait, maxHTTPWait)
	var output worlds.StreamChunksResponse
	err := c.call(ctx, "streams.getChunks", input, &output)
	return output, err
}

func (c *HTTPClient) StreamsGetInfo(ctx context.Context, input worlds.StreamsGetInfoParams) (worlds.StreamInfoResponse, error) {
	var output worlds.StreamInfoResponse
	err := c.call(ctx, "streams.getInfo", input, &output)
	return output, err
}

func (c *HTTPClient) StreamsList(ctx context.Context, input worlds.StreamsListParams) ([]string, error) {
	var output []string
	err := c.call(ctx, "streams.list", input, &output)
	return output, err
}

// streamSocketRetryAfter is how long a client that a server declined a
// stream socket writes through RPC before it tries again.
const streamSocketRetryAfter = 5 * time.Minute

// StreamsCreateWriteSession returns a writer that writes through the server's stream
// socket once it opens, and through RPC calls until then, or when the server
// declines it. A client whose handshake reported that the server serves no
// stream socket (Features.StreamRead) writes through RPC calls only.
func (c *HTTPClient) StreamsCreateWriteSession(ctx context.Context, input worlds.StreamsCreateWriteSessionOptions) (worlds.StreamWriteSession, error) {
	direct := worlds.NewDirectStreamWriteSession(c, input)
	c.mutex.Lock()
	declined := time.Now().Before(c.socketDeclinedUntil)
	unserved := c.spec != nil && !c.spec.Features.StreamRead
	c.mutex.Unlock()
	if declined || unserved || input.WriterID == "" {
		return direct, nil
	}
	target, err := StreamSocketURL(c.endpoint, input.RunID, input.Name, input.WriterID)
	if err != nil {
		return direct, nil
	}
	return OpenStreamSocketWriter(ctx, StreamSocketOptions{
		URL:        target,
		HTTPClient: c.client,
		Fallback:   direct,
		OnDecline: func() {
			c.mutex.Lock()
			c.socketDeclinedUntil = time.Now().Add(streamSocketRetryAfter)
			c.mutex.Unlock()
		},
	}), nil
}

func (c *HTTPClient) HooksGet(ctx context.Context, input worlds.HooksGetParams) (worlds.Hook, error) {
	var hook worlds.Hook
	err := c.call(ctx, "hooks.get", input, &hook)
	return hook, err
}

func (c *HTTPClient) HooksGetByToken(ctx context.Context, input worlds.HooksGetByTokenParams) (worlds.Hook, error) {
	var output worlds.Hook
	err := c.call(ctx, "hooks.getByToken", input, &output)
	return output, err
}

func (c *HTTPClient) Analytics() worlds.Analytics { return httpAnalytics{client: c} }

func (c *HTTPClient) RunsCreate(ctx context.Context, input worlds.ClientRunsCreateParams) (worlds.RunID, error) {
	var output worlds.RunID
	err := c.call(ctx, "client.runs.create", input, &output)
	return output, err
}

func (c *HTTPClient) RunsCancel(ctx context.Context, input worlds.ClientRunsCancelParams) error {
	return c.call(ctx, "client.runs.cancel", input, nil)
}

func (c *HTTPClient) RunsWake(ctx context.Context, input worlds.ClientRunsWakeParams) (int, error) {
	var output int
	err := c.call(ctx, "client.runs.wake", input, &output)
	return output, err
}

func (c *HTTPClient) StreamsWrite(ctx context.Context, input worlds.StreamsWriteParams) error {
	return c.call(ctx, "streams.write", input, nil)
}

func (c *HTTPClient) StreamsWriteMulti(ctx context.Context, input worlds.StreamsWriteMultiParams) error {
	return c.call(ctx, "streams.writeMulti", input, nil)
}

func (c *HTTPClient) StreamsClose(ctx context.Context, input worlds.StreamsCloseParams) error {
	return c.call(ctx, "streams.close", input, nil)
}

func (c *HTTPClient) HooksResume(ctx context.Context, input worlds.ClientHooksResumeParams) error {
	return c.call(ctx, "client.hooks.resume", input, nil)
}

func (c *HTTPClient) RunKeys(ctx context.Context, input worlds.RunKeysParams) (*worlds.RunKeys, error) {
	if cached, ok := c.runKeys.Load(input.RunID); ok {
		return cached.(*worlds.RunKeys), nil
	}
	var key []byte
	if err := c.call(ctx, "runs.getEncryptionKey", input, &key); err != nil {
		return nil, err
	}
	var keys *worlds.RunKeys
	if key != nil {
		var err error
		if keys, err = worlds.NewRunKeys(key); err != nil {
			return nil, err
		}
	}
	c.runKeys.Store(input.RunID, keys)
	return keys, nil
}

func (c *HTTPClient) RunsNewID(ctx context.Context, input worlds.ClientRunsNewIDParams) (worlds.RunID, error) {
	var id worlds.RunID
	err := c.call(ctx, "client.runs.newId", input, &id)
	return id, err
}

func (c *HTTPClient) RunsStartDeployment(ctx context.Context, input worlds.ClientRunsStartDeploymentParams) (string, error) {
	var deploymentID string
	err := c.call(ctx, "client.runs.startDeployment", input, &deploymentID)
	return deploymentID, err
}

// Spec calls world.spec once and returns its result from then on, since a
// World's spec does not change while it serves.
func (c *HTTPClient) Spec(ctx context.Context) (worlds.Spec, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.spec != nil {
		return *c.spec, nil
	}
	var output worlds.Spec
	if err := c.call(ctx, "world.spec", nil, &output); err != nil {
		return worlds.Spec{}, err
	}
	c.spec = &output
	return output, nil
}

// EncryptionKeyForRun returns the key of a run's payloads, which the
// server's World resolves.
func (c *HTTPClient) EncryptionKeyForRun(ctx context.Context, runID worlds.RunID, deploymentID string) ([]byte, error) {
	var key []byte
	err := c.call(ctx, "runs.getEncryptionKey", worlds.RunKeysParams{RunID: runID, DeploymentID: deploymentID}, &key)
	return key, err
}

// EventsCreateRun creates the run with an events.create of its run_created,
// under a new ID when input names none. The server's World records the run's
// start hook under the run's ID.
func (c *HTTPClient) EventsCreateRun(ctx context.Context, input worlds.EventRunCreatedRequest) (worlds.EventResult, error) {
	created := worlds.DataRunCreated{
		WorkflowName: input.WorkflowName, Input: input.Input, Attributes: input.Attributes, DeploymentID: input.DeploymentID,
		EncryptionPublicKey: input.EncryptionPublicKey, ExecutionContext: input.ExecutionContext, StartHook: input.StartHook,
		AllowReservedAttributes: input.AllowReservedAttributes,
	}
	if created.StartHook != nil {
		hook := *created.StartHook
		hook.HookID = ""
		created.StartHook = &hook
	}
	data, err := json.Marshal(created)
	if err != nil {
		return worlds.EventResult{}, err
	}
	event := worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCreated, Data: data, SpecVersion: input.SpecVersion}
	var result wireEventResult
	err = c.call(ctx, "events.create", newWireEventsCreate(worlds.EventsCreateParams{RunID: input.RunID, Event: event}), &result)
	return result.EventResult(), err
}

func (c *HTTPClient) EventsCreate(ctx context.Context, input worlds.EventsCreateParams) (worlds.EventResult, error) {
	var result wireEventResult
	err := c.call(ctx, "events.create", newWireEventsCreate(input), &result)
	return result.EventResult(), err
}

func (c *HTTPClient) EventsCreateBatch(ctx context.Context, input worlds.EventsCreateBatchParams) (worlds.EventBatchResult, error) {
	var result wireEventBatchResult
	err := c.call(ctx, "events.createBatch", input, &result)
	return result.EventBatchResult(), err
}

func (c *HTTPClient) EventsGet(ctx context.Context, input worlds.EventsGetParams) (worlds.Event, error) {
	var event worlds.Event
	err := c.call(ctx, "events.get", input, &event)
	return event, err
}

func (c *HTTPClient) EventsList(ctx context.Context, input worlds.EventsListParams) (worlds.EventsListResponse, error) {
	var page worlds.EventsListResponse
	err := c.call(ctx, "events.list", input, &page)
	return page, err
}

func (c *HTTPClient) EventsListByCorrelationID(ctx context.Context, input worlds.EventsListByCorrelationIDParams) (worlds.PaginatedResponse[worlds.Event], error) {
	var page worlds.PaginatedResponse[worlds.Event]
	err := c.call(ctx, "events.listByCorrelationId", input, &page)
	return page, err
}

func (c *HTTPClient) HooksList(ctx context.Context, input worlds.HooksListParams) (worlds.PaginatedResponse[worlds.Hook], error) {
	var page worlds.PaginatedResponse[worlds.Hook]
	err := c.call(ctx, "hooks.list", input, &page)
	return page, err
}

func (c *HTTPClient) LocksTick(ctx context.Context, input worlds.LocksTickParams) (worlds.LocksTickResult, error) {
	var result worlds.LocksTickResult
	err := c.call(ctx, "locks.tick", input, &result)
	return result, err
}

func (c *HTTPClient) Queue(ctx context.Context, input worlds.QueueParams) (worlds.QueueResult, error) {
	var result worlds.QueueResult
	err := c.call(ctx, "queue.queue", input, &result)
	return result, err
}

func (c *HTTPClient) QueueBatch(ctx context.Context, input worlds.QueueBatchParams) ([]worlds.QueueBatchResult, error) {
	var answers []wireQueueBatchResult
	if err := c.call(ctx, "queue.queueBatch", input, &answers); err != nil {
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

type httpAnalytics struct{ client *HTTPClient }

func (a httpAnalytics) RunsGet(ctx context.Context, input worlds.AnalyticsRunsGetParams) (worlds.AnalyticsRun, error) {
	var output worlds.AnalyticsRun
	err := a.client.call(ctx, "analytics.runs.get", input, &output)
	return output, err
}

func (a httpAnalytics) RunsList(ctx context.Context, input worlds.AnalyticsRunsListParams) (worlds.PaginatedResponse[worlds.AnalyticsRun], error) {
	var output worlds.PaginatedResponse[worlds.AnalyticsRun]
	err := a.client.call(ctx, "analytics.runs.list", input, &output)
	return output, err
}

func (a httpAnalytics) AttributesList(ctx context.Context, input worlds.AnalyticsAttributesListParams) (worlds.PaginatedResponse[worlds.AnalyticsAttribute], error) {
	var output worlds.PaginatedResponse[worlds.AnalyticsAttribute]
	err := a.client.call(ctx, "analytics.attributes.list", input, &output)
	return output, err
}

func (a httpAnalytics) StepsGet(ctx context.Context, input worlds.AnalyticsStepsGetParams) (worlds.AnalyticsStep, error) {
	var output worlds.AnalyticsStep
	err := a.client.call(ctx, "analytics.steps.get", input, &output)
	return output, err
}

func (a httpAnalytics) StepsList(ctx context.Context, input worlds.AnalyticsStepsListParams) (worlds.PaginatedResponse[worlds.AnalyticsStep], error) {
	var output worlds.PaginatedResponse[worlds.AnalyticsStep]
	err := a.client.call(ctx, "analytics.steps.list", input, &output)
	return output, err
}

func (a httpAnalytics) EventsGet(ctx context.Context, input worlds.AnalyticsEventsGetParams) (worlds.AnalyticsEvent, error) {
	var output worlds.AnalyticsEvent
	err := a.client.call(ctx, "analytics.events.get", input, &output)
	return output, err
}

func (a httpAnalytics) EventsGetMany(ctx context.Context, input worlds.AnalyticsEventsGetManyParams) ([]worlds.AnalyticsEvent, error) {
	var output []worlds.AnalyticsEvent
	err := a.client.call(ctx, "analytics.events.getMany", input, &output)
	return output, err
}

func (a httpAnalytics) EventsList(ctx context.Context, input worlds.AnalyticsEventsListParams) (worlds.PaginatedResponse[worlds.AnalyticsEvent], error) {
	var output worlds.PaginatedResponse[worlds.AnalyticsEvent]
	err := a.client.call(ctx, "analytics.events.list", input, &output)
	return output, err
}

func (a httpAnalytics) EventsListByCorrelationID(ctx context.Context, input worlds.AnalyticsEventsListByCorrelationIDParams) (worlds.PaginatedResponse[worlds.AnalyticsEvent], error) {
	var output worlds.PaginatedResponse[worlds.AnalyticsEvent]
	err := a.client.call(ctx, "analytics.events.listByCorrelationId", input, &output)
	return output, err
}

func (a httpAnalytics) HooksGet(ctx context.Context, input worlds.AnalyticsHooksGetParams) (worlds.AnalyticsHook, error) {
	var output worlds.AnalyticsHook
	err := a.client.call(ctx, "analytics.hooks.get", input, &output)
	return output, err
}

func (a httpAnalytics) HooksList(ctx context.Context, input worlds.AnalyticsHooksListParams) (worlds.PaginatedResponse[worlds.AnalyticsHook], error) {
	var output worlds.PaginatedResponse[worlds.AnalyticsHook]
	err := a.client.call(ctx, "analytics.hooks.list", input, &output)
	return output, err
}

func (a httpAnalytics) WaitsGet(ctx context.Context, input worlds.AnalyticsWaitsGetParams) (worlds.AnalyticsWait, error) {
	var output worlds.AnalyticsWait
	err := a.client.call(ctx, "analytics.waits.get", input, &output)
	return output, err
}

func (a httpAnalytics) WaitsList(ctx context.Context, input worlds.AnalyticsWaitsListParams) (worlds.PaginatedResponse[worlds.AnalyticsWait], error) {
	var output worlds.PaginatedResponse[worlds.AnalyticsWait]
	err := a.client.call(ctx, "analytics.waits.list", input, &output)
	return output, err
}

// rpcClientError is a server's RPC failure. It wraps the errors the server
// named, so errors.Is and errors.As match them as they would in-process.
type rpcClientError struct {
	wireError
	named []error
}

func newRPCClientError(failure wireError) error {
	err := rpcClientError{wireError: failure}
	kinds := append([]RPCErrorKind{{Sentinel: failure.Sentinel, Details: failure.Details}}, failure.Also...)
	for _, named := range kinds {
		for _, kind := range rpcErrors {
			if kind.name == named.Sentinel {
				err.named = append(err.named, kind.rebuild(named.Details))
				break
			}
		}
	}
	// A start whose outcome is not known wraps the failure that left it
	// unknown, as it does in-process.
	if len(err.named) > 1 {
		if start, ok := err.named[0].(*worlds.StartError); ok {
			start.Cause = errors.Join(err.named[1:]...)
			err.named = err.named[:1]
		}
	}
	return err
}

func (e rpcClientError) Error() string {
	return fmt.Sprintf("workflow: RPC %s: %s", e.Code, e.Message)
}

func (e rpcClientError) Unwrap() []error { return e.named }
