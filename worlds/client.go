package worlds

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

	"github.com/fxamacker/cbor/v2"
)

type clientContextKey struct{}

// NewClientContext returns a copy of ctx that carries client.
func NewClientContext(ctx context.Context, client Client) context.Context {
	return context.WithValue(ctx, clientContextKey{}, client)
}

// ClientFromContext returns the Client NewClientContext put in ctx.
func ClientFromContext(ctx context.Context) (Client, bool) {
	client, ok := ctx.Value(clientContextKey{}).(Client)
	return client, ok
}

// Client is the API for starting, reading, cancelling, and resuming runs, and
// for reading and writing their streams, from outside a run. It does not
// execute runs.
//
// The methods up to Analytics call the World method of the same name. The
// methods after it are the Client's own.
type Client interface {
	// RunsGet returns a run. It returns ErrRunNotFound when the run does not
	// exist.
	RunsGet(context.Context, RunsGetParams) (Run, error)
	// RunsList returns one page of the runs that match the input filters.
	RunsList(context.Context, RunsListParams) (PaginatedResponse[Run], error)
	// RunsWaitForTerminalStatus waits up to input.Timeout for a run to finish
	// and returns the run as it is when the run finishes or the timeout
	// expires.
	RunsWaitForTerminalStatus(context.Context, RunsWaitForTerminalStatusParams) (Run, error)
	// RunsSetAttributes applies attribute changes to a run.
	RunsSetAttributes(context.Context, RunsSetAttributesParams) error
	// RunsDeleteDataMany deletes the data of finished runs. It returns an
	// error wrapping errors.ErrUnsupported when the World does not delete
	// run data.
	RunsDeleteDataMany(context.Context, RunsDeleteDataManyRequest) (RunsDeleteDataManyResult, error)

	// StepsGet returns a step of a run. It returns ErrStepNotFound when
	// the step does not exist.
	StepsGet(context.Context, StepsGetParams) (Step, error)
	// StepsList returns one page of the steps in a run.
	StepsList(context.Context, StepsListParams) (PaginatedResponse[Step], error)

	// StreamsGetChunks returns the chunks of a stream after input.Cursor. When
	// none are available and the stream is not closed, it waits up to
	// input.Wait for more.
	StreamsGetChunks(context.Context, StreamsGetChunksOptions) (StreamChunksResponse, error)
	// StreamsGetInfo returns a stream's tail index and whether it is closed.
	StreamsGetInfo(context.Context, StreamsGetInfoParams) (StreamInfoResponse, error)
	// StreamsList returns the names of a run's streams.
	StreamsList(context.Context, StreamsListParams) ([]string, error)
	// StreamsCreateWriteSession returns a writer for a stream, which other writers
	// of the stream do not wait for.
	StreamsCreateWriteSession(context.Context, StreamsCreateWriteSessionOptions) (StreamWriteSession, error)

	// HooksGet returns hook metadata by ID. It returns a *HookNotFoundError when
	// the hook does not exist.
	HooksGet(context.Context, HooksGetParams) (Hook, error)
	// HooksGetByToken returns the active or retained hook with a hook token.
	// It returns a *HookNotFoundError when no hook owns the token.
	HooksGetByToken(context.Context, HooksGetByTokenParams) (Hook, error)

	// Analytics returns the World's analytics API. It may be nil when the
	// World has analytics disabled.
	Analytics() Analytics

	// RunsCreate starts a run of the named workflow and queues its first
	// delivery. It generates a run ID when input.RunID is empty and returns
	// the run ID.
	RunsCreate(context.Context, ClientRunsCreateParams) (RunID, error)
	// RunsCancel cancels a run. It returns a *RunExpiredError when the run
	// has already finished.
	RunsCancel(context.Context, ClientRunsCancelParams) error
	// RunsWake settles a run's pending waits early, as Run.WakeUp does, and
	// returns the number of waits it settled.
	RunsWake(context.Context, ClientRunsWakeParams) (int, error)
	// StreamsWrite appends a chunk to a stream. A closed stream drops it, or
	// refuses it with ErrStreamClosed, as Streamer.StreamsWrite does.
	StreamsWrite(context.Context, StreamsWriteParams) error
	// StreamsWriteMulti appends several chunks to a stream, as StreamsWrite
	// does.
	StreamsWriteMulti(context.Context, StreamsWriteMultiParams) error
	// StreamsClose closes a stream for every writer.
	StreamsClose(context.Context, StreamsCloseParams) error
	// HooksResume resumes the hook with input.Token with the payload
	// input.Data, as ResumeHook does. It returns a *HookNotFoundError when no
	// active hook has the token.
	HooksResume(context.Context, ClientHooksResumeParams) error
	// Spec returns the Spec of the World, as world.spec answers it.
	Spec(context.Context) (Spec, error)
	// RunKeys returns the keys of a run's payloads, or nil when they are not
	// encrypted, as the World's EncryptionKeys resolves them.
	RunKeys(context.Context, RunKeysParams) (*RunKeys, error)
	// RunsNewID returns the ID of a new run in input.Region, as the World
	// mints it: tagged with its region by a World that implements
	// RegionalRunIDs, and a plain run ID otherwise.
	RunsNewID(context.Context, ClientRunsNewIDParams) (RunID, error)
	// RunsStartDeployment returns the deployment a new run starts on, as
	// StartDeploymentID does, so its payloads can be encrypted for it
	// before it is created.
	RunsStartDeployment(context.Context, ClientRunsStartDeploymentParams) (string, error)
}

// CreateRun creates a run and queues its first delivery, as StartRun does. It
// fills an empty RunID, and an empty DeploymentID as StartDeploymentID does,
// for LatestDeployment when input.Latest.
func CreateRun(ctx context.Context, world World, input ClientRunsCreateParams) (RunID, error) {
	if input.RunID == "" {
		input.RunID = NewRunID()
	}
	if input.DeploymentID == "" {
		deployment := Deployment{}
		if input.Latest {
			deployment = LatestDeployment
		}
		deploymentID, err := StartDeploymentID(ctx, world, deployment)
		if err != nil {
			return "", err
		}
		input.DeploymentID = deploymentID
	}
	if err := StartRun(ctx, world, input.EventRunCreatedRequest); err != nil {
		return "", err
	}
	return input.RunID, nil
}

// NewClient returns a Client that calls world directly, in the same process.
func NewClient(world World) Client { return worldClient{world: world} }

type worldClient struct{ world World }

func (c worldClient) RunsGet(ctx context.Context, input RunsGetParams) (Run, error) {
	return c.world.RunsGet(ctx, input)
}

func (c worldClient) RunsList(ctx context.Context, input RunsListParams) (PaginatedResponse[Run], error) {
	return c.world.RunsList(ctx, input)
}

func (c worldClient) RunsWaitForTerminalStatus(ctx context.Context, input RunsWaitForTerminalStatusParams) (Run, error) {
	return c.world.RunsWaitForTerminalStatus(ctx, input)
}

func (c worldClient) RunsSetAttributes(ctx context.Context, input RunsSetAttributesParams) error {
	return c.world.RunsSetAttributes(ctx, input)
}

func (c worldClient) RunsDeleteDataMany(ctx context.Context, input RunsDeleteDataManyRequest) (RunsDeleteDataManyResult, error) {
	return c.world.RunsDeleteDataMany(ctx, input)
}

func (c worldClient) StepsGet(ctx context.Context, input StepsGetParams) (Step, error) {
	return c.world.StepsGet(ctx, input)
}

func (c worldClient) StepsList(ctx context.Context, input StepsListParams) (PaginatedResponse[Step], error) {
	return c.world.StepsList(ctx, input)
}

func (c worldClient) StreamsGetChunks(ctx context.Context, input StreamsGetChunksOptions) (StreamChunksResponse, error) {
	return c.world.StreamsGetChunks(ctx, input)
}

func (c worldClient) StreamsGetInfo(ctx context.Context, input StreamsGetInfoParams) (StreamInfoResponse, error) {
	return c.world.StreamsGetInfo(ctx, input)
}

func (c worldClient) StreamsList(ctx context.Context, input StreamsListParams) ([]string, error) {
	return c.world.StreamsList(ctx, input)
}

func (c worldClient) StreamsCreateWriteSession(ctx context.Context, input StreamsCreateWriteSessionOptions) (StreamWriteSession, error) {
	return CreateStreamWriteSession(ctx, c.world, input)
}

func (c worldClient) HooksGet(ctx context.Context, input HooksGetParams) (Hook, error) {
	return c.world.HooksGet(ctx, input)
}

func (c worldClient) HooksGetByToken(ctx context.Context, input HooksGetByTokenParams) (Hook, error) {
	return c.world.HooksGetByToken(ctx, input)
}

func (c worldClient) Analytics() Analytics { return c.world.Analytics() }

func (c worldClient) RunsCreate(ctx context.Context, input ClientRunsCreateParams) (RunID, error) {
	return CreateRun(ctx, c.world, input)
}

func (c worldClient) RunsCancel(ctx context.Context, input ClientRunsCancelParams) error {
	data, err := EncodeRunCancelled(input.Reason)
	if err != nil {
		return err
	}
	if _, err = c.world.EventsCreate(ctx, EventsCreateParams{RunID: input.RunID, Event: EventsCreateRequest{EventType: EventTypeRunCancelled, Data: data}}); err != nil {
		return err
	}
	NotifyRunEnd(ctx, c.world, input.RunID, nil, StatusCancelled)
	return nil
}

func (c worldClient) RunsWake(ctx context.Context, input ClientRunsWakeParams) (int, error) {
	return WakeRun(ctx, c.world, input.RunID, input.CorrelationIDs)
}

func (c worldClient) StreamsWrite(ctx context.Context, input StreamsWriteParams) error {
	return c.world.StreamsWrite(ctx, input)
}

func (c worldClient) StreamsWriteMulti(ctx context.Context, input StreamsWriteMultiParams) error {
	return c.world.StreamsWriteMulti(ctx, input)
}

func (c worldClient) StreamsClose(ctx context.Context, input StreamsCloseParams) error {
	return c.world.StreamsClose(ctx, input)
}

func (c worldClient) HooksResume(ctx context.Context, input ClientHooksResumeParams) error {
	hook, err := c.world.HooksGetByToken(ctx, HooksGetByTokenParams{Token: input.Token})
	if err != nil {
		return err
	}
	_, err = ResumeHook(ctx, c.world, hook, input.Data, input.ResumeID)
	return err
}

func (c worldClient) Spec(context.Context) (Spec, error) {
	return spec(c.world, false, false), nil
}

func (c worldClient) RunKeys(ctx context.Context, input RunKeysParams) (*RunKeys, error) {
	return RunKeysFor(ctx, c.world, input.RunID, input.DeploymentID)
}

func (c worldClient) RunsNewID(_ context.Context, input ClientRunsNewIDParams) (RunID, error) {
	return newRunID(c.world, input), nil
}

func (c worldClient) RunsStartDeployment(ctx context.Context, input ClientRunsStartDeploymentParams) (string, error) {
	return StartDeploymentID(ctx, c.world, input.deployment())
}

// maxHTTPWait caps how long one RPC request may block in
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
	spec     *Spec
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
	rpcVersion := RPCVersion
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
	if err := eventDataGeneric.Unmarshal(envelope.Output, output); err != nil {
		return fmt.Errorf("workflow: decode RPC output: %w", err)
	}
	return nil
}

func (c *HTTPClient) RunsGet(ctx context.Context, input RunsGetParams) (Run, error) {
	var output Run
	err := c.call(ctx, "runs.get", input, &output)
	return output, err
}

func (c *HTTPClient) RunsList(ctx context.Context, input RunsListParams) (PaginatedResponse[Run], error) {
	var output PaginatedResponse[Run]
	err := c.call(ctx, "runs.list", input, &output)
	return output, err
}

func (c *HTTPClient) RunsWaitForTerminalStatus(ctx context.Context, input RunsWaitForTerminalStatusParams) (Run, error) {
	input.Timeout = min(input.Timeout, maxHTTPWait)
	var output Run
	err := c.call(ctx, "runs.waitForTerminalStatus", input, &output)
	return output, err
}

func (c *HTTPClient) RunsSetAttributes(ctx context.Context, input RunsSetAttributesParams) error {
	return c.call(ctx, "runs.setAttributes", input, nil)
}

func (c *HTTPClient) RunsDeleteDataMany(ctx context.Context, input RunsDeleteDataManyRequest) (RunsDeleteDataManyResult, error) {
	var output RunsDeleteDataManyResult
	err := c.call(ctx, "runs.deleteDataMany", input, &output)
	return output, err
}

func (c *HTTPClient) StepsGet(ctx context.Context, input StepsGetParams) (Step, error) {
	var output Step
	err := c.call(ctx, "steps.get", input, &output)
	return output, err
}

func (c *HTTPClient) StepsList(ctx context.Context, input StepsListParams) (PaginatedResponse[Step], error) {
	var output PaginatedResponse[Step]
	err := c.call(ctx, "steps.list", input, &output)
	return output, err
}

func (c *HTTPClient) StreamsGetChunks(ctx context.Context, input StreamsGetChunksOptions) (StreamChunksResponse, error) {
	input.Wait = min(input.Wait, maxHTTPWait)
	var output StreamChunksResponse
	err := c.call(ctx, "streams.getChunks", input, &output)
	return output, err
}

func (c *HTTPClient) StreamsGetInfo(ctx context.Context, input StreamsGetInfoParams) (StreamInfoResponse, error) {
	var output StreamInfoResponse
	err := c.call(ctx, "streams.getInfo", input, &output)
	return output, err
}

func (c *HTTPClient) StreamsList(ctx context.Context, input StreamsListParams) ([]string, error) {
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
func (c *HTTPClient) StreamsCreateWriteSession(ctx context.Context, input StreamsCreateWriteSessionOptions) (StreamWriteSession, error) {
	direct := newDirectStreamWriter(c, input)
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

func (c *HTTPClient) HooksGet(ctx context.Context, input HooksGetParams) (Hook, error) {
	var hook Hook
	err := c.call(ctx, "hooks.get", input, &hook)
	return hook, err
}

func (c *HTTPClient) HooksGetByToken(ctx context.Context, input HooksGetByTokenParams) (Hook, error) {
	var output Hook
	err := c.call(ctx, "hooks.getByToken", input, &output)
	return output, err
}

func (c *HTTPClient) Analytics() Analytics { return httpAnalytics{client: c} }

func (c *HTTPClient) RunsCreate(ctx context.Context, input ClientRunsCreateParams) (RunID, error) {
	var output RunID
	err := c.call(ctx, "client.runs.create", input, &output)
	return output, err
}

func (c *HTTPClient) RunsCancel(ctx context.Context, input ClientRunsCancelParams) error {
	return c.call(ctx, "client.runs.cancel", input, nil)
}

func (c *HTTPClient) RunsWake(ctx context.Context, input ClientRunsWakeParams) (int, error) {
	var output int
	err := c.call(ctx, "client.runs.wake", input, &output)
	return output, err
}

func (c *HTTPClient) StreamsWrite(ctx context.Context, input StreamsWriteParams) error {
	return c.call(ctx, "streams.write", input, nil)
}

func (c *HTTPClient) StreamsWriteMulti(ctx context.Context, input StreamsWriteMultiParams) error {
	return c.call(ctx, "streams.writeMulti", input, nil)
}

func (c *HTTPClient) StreamsClose(ctx context.Context, input StreamsCloseParams) error {
	return c.call(ctx, "streams.close", input, nil)
}

func (c *HTTPClient) HooksResume(ctx context.Context, input ClientHooksResumeParams) error {
	return c.call(ctx, "client.hooks.resume", input, nil)
}

func (c *HTTPClient) RunKeys(ctx context.Context, input RunKeysParams) (*RunKeys, error) {
	if cached, ok := c.runKeys.Load(input.RunID); ok {
		return cached.(*RunKeys), nil
	}
	var key []byte
	if err := c.call(ctx, "runs.getEncryptionKey", input, &key); err != nil {
		return nil, err
	}
	var keys *RunKeys
	if key != nil {
		var err error
		if keys, err = NewRunKeys(key); err != nil {
			return nil, err
		}
	}
	c.runKeys.Store(input.RunID, keys)
	return keys, nil
}

func (c *HTTPClient) RunsNewID(ctx context.Context, input ClientRunsNewIDParams) (RunID, error) {
	var id RunID
	err := c.call(ctx, "client.runs.newId", input, &id)
	return id, err
}

func (c *HTTPClient) RunsStartDeployment(ctx context.Context, input ClientRunsStartDeploymentParams) (string, error) {
	var deploymentID string
	err := c.call(ctx, "client.runs.startDeployment", input, &deploymentID)
	return deploymentID, err
}

// Spec calls world.spec once and returns its result from then on, since a
// World's spec does not change while it serves.
func (c *HTTPClient) Spec(ctx context.Context) (Spec, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.spec != nil {
		return *c.spec, nil
	}
	var output Spec
	if err := c.call(ctx, "world.spec", nil, &output); err != nil {
		return Spec{}, err
	}
	c.spec = &output
	return output, nil
}

// EncryptionKeyForRun returns the key of a run's payloads, which the
// server's World resolves.
func (c *HTTPClient) EncryptionKeyForRun(ctx context.Context, runID RunID, deploymentID string) ([]byte, error) {
	var key []byte
	err := c.call(ctx, "runs.getEncryptionKey", RunKeysParams{RunID: runID, DeploymentID: deploymentID}, &key)
	return key, err
}

// EventsCreateRun creates the run with an events.create of its run_created,
// under a new ID when input names none. The server's World records the run's
// start hook under the run's ID.
func (c *HTTPClient) EventsCreateRun(ctx context.Context, input EventRunCreatedRequest) (EventResult, error) {
	created := DataRunCreated{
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
		return EventResult{}, err
	}
	event := EventsCreateRequest{EventType: EventTypeRunCreated, Data: data, SpecVersion: input.SpecVersion}
	var result wireEventResult
	err = c.call(ctx, "events.create", newWireEventsCreate(EventsCreateParams{RunID: input.RunID, Event: event}), &result)
	return result.EventResult(), err
}

func (c *HTTPClient) EventsCreate(ctx context.Context, input EventsCreateParams) (EventResult, error) {
	var result wireEventResult
	err := c.call(ctx, "events.create", newWireEventsCreate(input), &result)
	return result.EventResult(), err
}

func (c *HTTPClient) EventsCreateBatch(ctx context.Context, input EventsCreateBatchParams) (EventBatchResult, error) {
	var result wireEventBatchResult
	err := c.call(ctx, "events.createBatch", input, &result)
	return result.EventBatchResult(), err
}

func (c *HTTPClient) EventsGet(ctx context.Context, input EventsGetParams) (Event, error) {
	var event Event
	err := c.call(ctx, "events.get", input, &event)
	return event, err
}

func (c *HTTPClient) EventsList(ctx context.Context, input EventsListParams) (EventsListResponse, error) {
	var page EventsListResponse
	err := c.call(ctx, "events.list", input, &page)
	return page, err
}

func (c *HTTPClient) EventsListByCorrelationID(ctx context.Context, input EventsListByCorrelationIDParams) (PaginatedResponse[Event], error) {
	var page PaginatedResponse[Event]
	err := c.call(ctx, "events.listByCorrelationId", input, &page)
	return page, err
}

func (c *HTTPClient) HooksList(ctx context.Context, input HooksListParams) (PaginatedResponse[Hook], error) {
	var page PaginatedResponse[Hook]
	err := c.call(ctx, "hooks.list", input, &page)
	return page, err
}

func (c *HTTPClient) LocksTick(ctx context.Context, input LocksTickParams) (LocksTickResult, error) {
	var result LocksTickResult
	err := c.call(ctx, "locks.tick", input, &result)
	return result, err
}

func (c *HTTPClient) Queue(ctx context.Context, input QueueParams) (QueueResult, error) {
	var result QueueResult
	err := c.call(ctx, "queue.queue", input, &result)
	return result, err
}

func (c *HTTPClient) QueueBatch(ctx context.Context, input QueueBatchParams) ([]QueueBatchResult, error) {
	var answers []wireQueueBatchResult
	if err := c.call(ctx, "queue.queueBatch", input, &answers); err != nil {
		return nil, err
	}
	if len(answers) != len(input.Items) {
		return nil, fmt.Errorf("workflow: queued %d messages and got %d results", len(input.Items), len(answers))
	}
	results := make([]QueueBatchResult, len(answers))
	for index, answer := range answers {
		results[index] = QueueBatchResult{MessageID: answer.MessageID}
		if answer.Error != "" {
			results[index].Err, results[index].Retryable = errors.New(answer.Error), answer.Retryable
		}
	}
	return results, nil
}

type httpAnalytics struct{ client *HTTPClient }

func (a httpAnalytics) RunsGet(ctx context.Context, input AnalyticsRunsGetParams) (AnalyticsRun, error) {
	var output AnalyticsRun
	err := a.client.call(ctx, "analytics.runs.get", input, &output)
	return output, err
}

func (a httpAnalytics) RunsList(ctx context.Context, input AnalyticsRunsListParams) (PaginatedResponse[AnalyticsRun], error) {
	var output PaginatedResponse[AnalyticsRun]
	err := a.client.call(ctx, "analytics.runs.list", input, &output)
	return output, err
}

func (a httpAnalytics) AttributesList(ctx context.Context, input AnalyticsAttributesListParams) (PaginatedResponse[AnalyticsAttribute], error) {
	var output PaginatedResponse[AnalyticsAttribute]
	err := a.client.call(ctx, "analytics.attributes.list", input, &output)
	return output, err
}

func (a httpAnalytics) StepsGet(ctx context.Context, input AnalyticsStepsGetParams) (AnalyticsStep, error) {
	var output AnalyticsStep
	err := a.client.call(ctx, "analytics.steps.get", input, &output)
	return output, err
}

func (a httpAnalytics) StepsList(ctx context.Context, input AnalyticsStepsListParams) (PaginatedResponse[AnalyticsStep], error) {
	var output PaginatedResponse[AnalyticsStep]
	err := a.client.call(ctx, "analytics.steps.list", input, &output)
	return output, err
}

func (a httpAnalytics) EventsGet(ctx context.Context, input AnalyticsEventsGetParams) (AnalyticsEvent, error) {
	var output AnalyticsEvent
	err := a.client.call(ctx, "analytics.events.get", input, &output)
	return output, err
}

func (a httpAnalytics) EventsGetMany(ctx context.Context, input AnalyticsEventsGetManyParams) ([]AnalyticsEvent, error) {
	var output []AnalyticsEvent
	err := a.client.call(ctx, "analytics.events.getMany", input, &output)
	return output, err
}

func (a httpAnalytics) EventsList(ctx context.Context, input AnalyticsEventsListParams) (PaginatedResponse[AnalyticsEvent], error) {
	var output PaginatedResponse[AnalyticsEvent]
	err := a.client.call(ctx, "analytics.events.list", input, &output)
	return output, err
}

func (a httpAnalytics) EventsListByCorrelationID(ctx context.Context, input AnalyticsEventsListByCorrelationIDParams) (PaginatedResponse[AnalyticsEvent], error) {
	var output PaginatedResponse[AnalyticsEvent]
	err := a.client.call(ctx, "analytics.events.listByCorrelationId", input, &output)
	return output, err
}

func (a httpAnalytics) HooksGet(ctx context.Context, input AnalyticsHooksGetParams) (AnalyticsHook, error) {
	var output AnalyticsHook
	err := a.client.call(ctx, "analytics.hooks.get", input, &output)
	return output, err
}

func (a httpAnalytics) HooksList(ctx context.Context, input AnalyticsHooksListParams) (PaginatedResponse[AnalyticsHook], error) {
	var output PaginatedResponse[AnalyticsHook]
	err := a.client.call(ctx, "analytics.hooks.list", input, &output)
	return output, err
}

func (a httpAnalytics) WaitsGet(ctx context.Context, input AnalyticsWaitsGetParams) (AnalyticsWait, error) {
	var output AnalyticsWait
	err := a.client.call(ctx, "analytics.waits.get", input, &output)
	return output, err
}

func (a httpAnalytics) WaitsList(ctx context.Context, input AnalyticsWaitsListParams) (PaginatedResponse[AnalyticsWait], error) {
	var output PaginatedResponse[AnalyticsWait]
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
		if start, ok := err.named[0].(*StartError); ok {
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
