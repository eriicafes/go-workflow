package rpc

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/internal/streamsocket"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/fxamacker/cbor/v2"
)

// maxHTTPWait keeps a long wait from holding a request open past common proxy
// and server timeouts. Callers loop until they have what they wait for.
const maxHTTPWait = 10 * time.Second

// streamSocketRetryAfter is how long a client writes through RPC after a server
// declined its stream socket.
const streamSocketRetryAfter = 5 * time.Minute

// ClientOption configures NewClient.
type ClientOption func(*Client)

// WithToken sends token as a bearer token with every request, in place of
// WORKFLOW_REMOTE_TOKEN's, and requires it of the deliveries remoteworld.Flow
// serves. An empty token sends none.
func WithToken(token string) ClientOption {
	return func(c *Client) { c.token = token }
}

// WithHeader sends header with every request, such as a session cookie or a
// signature. An Authorization header takes the place of the token's.
func WithHeader(header http.Header) ClientOption {
	return func(c *Client) { c.header = header.Clone() }
}

// WithHTTPClient makes requests with client, such as one with a proxy or a
// client certificate, in place of http.DefaultClient.
func WithHTTPClient(client *http.Client) ClientOption {
	return func(c *Client) { c.http = client }
}

// Client calls a World a Server serves. A type that embeds one is a World once
// it reports what the server's Spec does.
type Client struct {
	baseURL string
	token   string
	// header includes the token.
	header http.Header
	http   *http.Client
	// err is why the Client can't make requests.
	err   error
	mutex sync.Mutex
	spec  *worlds.Spec
	// socketDeclinedUntil is when the client next tries a stream socket.
	socketDeclinedUntil time.Time
}

// NewClient returns a Client of the server at baseURL, such as
// https://app.example.com/v1/workflow, or at WORKFLOW_REMOTE_URL when baseURL
// is empty. It sends WORKFLOW_REMOTE_TOKEN's token unless WithToken sets
// another. A Client of an invalid URL fails every call.
func NewClient(baseURL string, options ...ClientOption) *Client {
	client := &Client{
		baseURL: strings.TrimRight(cmp.Or(baseURL, os.Getenv("WORKFLOW_REMOTE_URL")), "/"),
		token:   os.Getenv("WORKFLOW_REMOTE_TOKEN"),
		http:    http.DefaultClient,
	}
	for _, option := range options {
		option(client)
	}
	parsed, err := url.Parse(client.baseURL)
	if err != nil || parsed.Scheme != "http" && parsed.Scheme != "https" || parsed.Host == "" {
		client.err = fmt.Errorf("workflow/rpc: invalid server URL %q", client.baseURL)
	}
	header := http.Header{}
	if client.token != "" {
		header.Set("Authorization", "Bearer "+client.token)
	}
	maps.Copy(header, client.header)
	client.header = header
	return client
}

// BaseURL returns the server's base URL, without a trailing slash.
func (c *Client) BaseURL() string { return c.baseURL }

// Token returns the token the Client sends, or "" without one.
func (c *Client) Token() string { return c.token }

// Spec asks the server for its World's spec once.
func (c *Client) Spec(ctx context.Context) (worlds.Spec, error) {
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

func (c *Client) RunsGet(ctx context.Context, input worlds.RunsGetInput) (worlds.Run, error) {
	var output worlds.Run
	err := c.call(ctx, "runs.get", input, &output)
	return output, err
}

func (c *Client) RunsList(ctx context.Context, input worlds.RunsListInput) (worlds.PaginatedResponse[worlds.Run], error) {
	var output worlds.PaginatedResponse[worlds.Run]
	err := c.call(ctx, "runs.list", input, &output)
	return output, err
}

// RunsGetMany reads the runs one at a time when the server lacks runs.getMany.
func (c *Client) RunsGetMany(ctx context.Context, input worlds.RunsGetManyInput) ([]*worlds.Run, error) {
	spec, err := c.Spec(ctx)
	if err != nil {
		return nil, err
	}
	if !spec.Features.GetMany {
		return worlds.GetRunsEach(ctx, c, input)
	}
	var output []*worlds.Run
	err = c.call(ctx, "runs.getMany", input, &output)
	return output, err
}

// RunsCancelMany returns an error wrapping errors.ErrUnsupported when the server
// lacks runs.cancelMany.
func (c *Client) RunsCancelMany(ctx context.Context, input worlds.RunsCancelManyInput) (worlds.RunsCancelManyResult, error) {
	spec, err := c.Spec(ctx)
	if err != nil {
		return worlds.RunsCancelManyResult{}, err
	}
	if !spec.Features.CancelMany {
		return worlds.RunsCancelManyResult{}, fmt.Errorf("%w: the server does not list runs.cancelMany", errors.ErrUnsupported)
	}
	var output worlds.RunsCancelManyResult
	err = c.call(ctx, "runs.cancelMany", input, &output)
	return output, err
}

func (c *Client) RunsWaitForTerminalStatus(ctx context.Context, input worlds.RunsWaitForTerminalStatusInput) (worlds.Run, error) {
	input.Timeout = min(input.Timeout, maxHTTPWait)
	var output worlds.Run
	err := c.call(ctx, "runs.waitForTerminalStatus", input, &output)
	return output, err
}

func (c *Client) RunsSetAttributes(ctx context.Context, input worlds.RunsSetAttributesInput) (worlds.RunsSetAttributesResult, error) {
	var output worlds.RunsSetAttributesResult
	err := c.call(ctx, "runs.setAttributes", input, &output)
	return output, err
}

func (c *Client) RunsDeleteDataMany(ctx context.Context, input worlds.RunsDeleteDataManyInput) (worlds.RunsDeleteDataManyResult, error) {
	var output worlds.RunsDeleteDataManyResult
	err := c.call(ctx, "runs.deleteDataMany", input, &output)
	return output, err
}

func (c *Client) StepsGet(ctx context.Context, input worlds.StepsGetInput) (worlds.Step, error) {
	var output worlds.Step
	err := c.call(ctx, "steps.get", input, &output)
	return output, err
}

func (c *Client) StepsList(ctx context.Context, input worlds.StepsListInput) (worlds.PaginatedResponse[worlds.Step], error) {
	var output worlds.PaginatedResponse[worlds.Step]
	err := c.call(ctx, "steps.list", input, &output)
	return output, err
}

func (c *Client) EventsCreateRun(ctx context.Context, input worlds.EventsCreateRunInput) (worlds.EventResult, error) {
	if input.StartHook != nil {
		// The World that creates the run names its hook.
		hook := *input.StartHook
		hook.HookID = ""
		input.StartHook = &hook
	}
	data, err := worlds.RunCreatedData(input)
	if err != nil {
		return worlds.EventResult{}, err
	}
	event := worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCreated, Data: data, SpecVersion: input.SpecVersion}
	var result eventsCreateOutput
	err = c.call(ctx, "events.create", newEventsCreateInput(worlds.EventsCreateInput{RunID: input.RunID, Event: event}), &result)
	return result.EventResult(), err
}

func (c *Client) EventsCreate(ctx context.Context, input worlds.EventsCreateInput) (worlds.EventResult, error) {
	var result eventsCreateOutput
	err := c.call(ctx, "events.create", newEventsCreateInput(input), &result)
	return result.EventResult(), err
}

func newEventsCreateInput(params worlds.EventsCreateInput) eventsCreateInput {
	return eventsCreateInput{RunID: params.RunID, Event: params.Event, Options: eventsCreateOptions{
		EventCount: params.EventCount, SinceCursor: params.SinceCursor, ResolveData: params.ResolveData,
		InBand: params.InBand, ExpectedSeqInBand: params.ExpectedSeqInBand, ResumeID: params.ResumeID, ResumePayloadDigest: params.ResumePayloadDigest,
		AfterStepBody: params.AfterStepBody, StepCreatedAt: params.StepCreatedAt, SkipPreload: params.SkipPreload,
		ReplayDivergenceCount: params.ReplayDivergenceCount, ReplayDivergenceEventIDs: params.ReplayDivergenceEventIDs,
	}}
}

func (r eventsCreateOutput) EventResult() worlds.EventResult {
	result := worlds.EventResult{Event: r.Event, Run: r.Run, Step: r.Step, Hook: r.Hook, Wait: r.Wait, StepCreated: r.StepCreated, Events: r.Events, LockHandoffs: r.LockHandoffs, LockTick: r.LockTick, MaxEvents: r.MaxEvents}
	if r.Event != nil {
		result.EventID, result.EventType, result.CreatedAt, result.Data = r.Event.EventID, r.Event.EventType, r.Event.CreatedAt, r.Event.Data
	}
	if r.Allocated != nil {
		result.Allocated = *r.Allocated
	}
	if r.HasMore != nil {
		result.HasMore = *r.HasMore
	}
	return result
}

func (c *Client) EventsCreateBatch(ctx context.Context, input worlds.EventsCreateBatchInput) (worlds.EventBatchResult, error) {
	var result eventsCreateBatchOutput
	err := c.call(ctx, "events.createBatch", input, &result)
	return result.EventBatchResult(), err
}

func (r eventsCreateBatchOutput) EventBatchResult() worlds.EventBatchResult {
	result := worlds.EventBatchResult{Results: make([]worlds.EventBatchItemResult, len(r.Results)), Events: r.Events}
	if r.HasMore != nil {
		result.HasMore = *r.HasMore
	}
	for index, item := range r.Results {
		if item.Failure != nil {
			result.Results[index].Err = newRPCClientError(*item.Failure)
			continue
		}
		result.Results[index].EventResult = eventsCreateOutput{Event: item.Event, Run: item.Run, Step: item.Step, Wait: item.Wait}.EventResult()
		result.Allocated += result.Results[index].Allocated
	}
	if r.Allocated != nil {
		result.Allocated = *r.Allocated
	}
	return result
}

func (c *Client) EventsGet(ctx context.Context, input worlds.EventsGetInput) (worlds.Event, error) {
	var event worlds.Event
	err := c.call(ctx, "events.get", input, &event)
	return event, err
}

func (c *Client) EventsList(ctx context.Context, input worlds.EventsListInput) (worlds.EventsListResponse, error) {
	var page worlds.EventsListResponse
	err := c.call(ctx, "events.list", input, &page)
	return page, err
}

func (c *Client) EventsListByCorrelationID(ctx context.Context, input worlds.EventsListByCorrelationIDInput) (worlds.PaginatedResponse[worlds.Event], error) {
	var page worlds.PaginatedResponse[worlds.Event]
	err := c.call(ctx, "events.listByCorrelationId", input, &page)
	return page, err
}

func (c *Client) HooksGet(ctx context.Context, input worlds.HooksGetInput) (worlds.Hook, error) {
	var hook worlds.Hook
	err := c.call(ctx, "hooks.get", input, &hook)
	return hook, err
}

func (c *Client) HooksGetByToken(ctx context.Context, input worlds.HooksGetByTokenInput) (worlds.Hook, error) {
	var output worlds.Hook
	err := c.call(ctx, "hooks.getByToken", input, &output)
	return output, err
}

func (c *Client) HooksList(ctx context.Context, input worlds.HooksListInput) (worlds.PaginatedResponse[worlds.Hook], error) {
	var page worlds.PaginatedResponse[worlds.Hook]
	err := c.call(ctx, "hooks.list", input, &page)
	return page, err
}

func (c *Client) Queue(ctx context.Context, input worlds.QueueInput) (worlds.QueueResult, error) {
	var result worlds.QueueResult
	err := c.call(ctx, "queue.queue", input, &result)
	return result, err
}

func (c *Client) QueueBatch(ctx context.Context, input worlds.QueueBatchInput) ([]worlds.QueueBatchResult, error) {
	var answers []queueBatchOutput
	if err := c.call(ctx, "queue.queueBatch", input, &answers); err != nil {
		return nil, err
	}
	if len(answers) != len(input.Items) {
		return nil, fmt.Errorf("workflow/rpc: queued %d messages and got %d results", len(input.Items), len(answers))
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

func (c *Client) StreamsWrite(ctx context.Context, input worlds.StreamsWriteInput) error {
	return c.call(ctx, "streams.write", input, nil)
}

func (c *Client) StreamsWriteMulti(ctx context.Context, input worlds.StreamsWriteMultiInput) error {
	return c.call(ctx, "streams.writeMulti", input, nil)
}

func (c *Client) StreamsClose(ctx context.Context, input worlds.StreamsCloseInput) error {
	return c.call(ctx, "streams.close", input, nil)
}

func (c *Client) StreamsGetChunks(ctx context.Context, input worlds.StreamsGetChunksInput) (worlds.StreamChunksResponse, error) {
	input.Wait = min(input.Wait, maxHTTPWait)
	var output worlds.StreamChunksResponse
	err := c.call(ctx, "streams.getChunks", input, &output)
	return output, err
}

func (c *Client) StreamsGetInfo(ctx context.Context, input worlds.StreamsGetInfoInput) (worlds.StreamInfoResponse, error) {
	var output worlds.StreamInfoResponse
	err := c.call(ctx, "streams.getInfo", input, &output)
	return output, err
}

func (c *Client) StreamsList(ctx context.Context, input worlds.StreamsListInput) ([]string, error) {
	var output []string
	err := c.call(ctx, "streams.list", input, &output)
	return output, err
}

// StreamsCreateWriteSession returns a writer that uses a socket, and RPC when
// the server declines it.
func (c *Client) StreamsCreateWriteSession(ctx context.Context, input worlds.StreamsCreateWriteSessionInput) (worlds.StreamWriteSession, error) {
	direct := worlds.NewDirectStreamWriteSession(c, input)
	if input.WriterID == "" {
		return direct, nil
	}
	c.mutex.Lock()
	declined := time.Now().Before(c.socketDeclinedUntil)
	c.mutex.Unlock()
	target, err := streamsocket.URL(c.methodURL("streams.writeSession", url.Values{"runId": {string(input.RunID)}, "name": {input.Name}, "writerId": {input.WriterID}}))
	if declined || err != nil {
		target = ""
	}
	return streamsocket.Open(ctx, streamsocket.Options{
		URL:      target,
		Client:   c.http,
		Header:   func(context.Context) (http.Header, error) { return c.header.Clone(), nil },
		Fallback: &streamWriter{StreamWriteSession: direct, client: c, input: input},
		OnDecline: func() {
			c.mutex.Lock()
			c.socketDeclinedUntil = time.Now().Add(streamSocketRetryAfter)
			c.mutex.Unlock()
		},
	}), nil
}

func (c *Client) Analytics() worlds.Analytics { return httpAnalytics{client: c} }

func (c *Client) LocksTick(ctx context.Context, input worlds.LocksTickInput) (worlds.LocksTickResult, error) {
	var result worlds.LocksTickResult
	err := c.call(ctx, "locks.tick", input, &result)
	return result, err
}

func (c *Client) ResolveLatestDeploymentID(ctx context.Context) (string, error) {
	var output string
	err := c.call(ctx, "world.resolveLatestDeploymentId", nil, &output)
	return output, err
}

func (c *Client) CreateRunID(ctx context.Context, id worlds.RunID, region worlds.Region) (worlds.RunID, error) {
	var output worlds.RunID
	err := c.call(ctx, "world.createRunId", createRunIDInput{Region: region, RunID: id}, &output)
	return output, err
}

func (c *Client) EncryptionKeyForRun(ctx context.Context, runID worlds.RunID, deploymentID string) ([]byte, error) {
	var key []byte
	err := c.call(ctx, "runs.getEncryptionKey", getEncryptionKeyInput{RunID: runID, DeploymentID: deploymentID}, &key)
	return key, err
}

func (c *Client) call(ctx context.Context, method string, input, output any) error {
	var body []byte
	if input != nil {
		var err error
		if body, err = marshalRPC(input); err != nil {
			return err
		}
	}
	request, err := c.request(ctx, http.MethodPost, c.methodURL(method, nil), bytes.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", contentType)
	request.Header.Set(versionHeader, strconv.Itoa(worlds.RPCVersion))
	response, err := c.http.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return statusError{call: "RPC " + method, code: response.StatusCode, status: response.Status}
	}
	var answer wireResponse
	if err := cbor.NewDecoder(response.Body).Decode(&answer); err != nil {
		return fmt.Errorf("workflow/rpc: decode RPC response: %w", err)
	}
	if answer.Error != nil {
		return newRPCClientError(*answer.Error)
	}
	if output == nil {
		return nil
	}
	if err := genericDecoding.Unmarshal(answer.Output, output); err != nil {
		return fmt.Errorf("workflow/rpc: decode RPC output: %w", err)
	}
	return nil
}

func (c *Client) request(ctx context.Context, method, target string, body io.Reader) (*http.Request, error) {
	if c.err != nil {
		return nil, c.err
	}
	request, err := http.NewRequestWithContext(ctx, method, target, body)
	if err != nil {
		return nil, err
	}
	maps.Copy(request.Header, c.header.Clone())
	return request, nil
}

func (c *Client) methodURL(method string, query url.Values) string {
	target := c.baseURL + "/rpc/" + method
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	return target
}

type httpAnalytics struct{ client *Client }

func (a httpAnalytics) RunsGet(ctx context.Context, input worlds.AnalyticsRunsGetInput) (worlds.AnalyticsRun, error) {
	var output worlds.AnalyticsRun
	err := a.client.call(ctx, "analytics.runs.get", input, &output)
	return output, err
}

func (a httpAnalytics) RunsList(ctx context.Context, input worlds.AnalyticsRunsListInput) (worlds.PaginatedResponse[worlds.AnalyticsRun], error) {
	var output worlds.PaginatedResponse[worlds.AnalyticsRun]
	err := a.client.call(ctx, "analytics.runs.list", input, &output)
	return output, err
}

func (a httpAnalytics) AttributesList(ctx context.Context, input worlds.AnalyticsAttributesListInput) (worlds.PaginatedResponse[worlds.AnalyticsAttribute], error) {
	var output worlds.PaginatedResponse[worlds.AnalyticsAttribute]
	err := a.client.call(ctx, "analytics.attributes.list", input, &output)
	return output, err
}

func (a httpAnalytics) StepsGet(ctx context.Context, input worlds.AnalyticsStepsGetInput) (worlds.AnalyticsStep, error) {
	var output worlds.AnalyticsStep
	err := a.client.call(ctx, "analytics.steps.get", input, &output)
	return output, err
}

func (a httpAnalytics) StepsList(ctx context.Context, input worlds.AnalyticsStepsListInput) (worlds.PaginatedResponse[worlds.AnalyticsStep], error) {
	var output worlds.PaginatedResponse[worlds.AnalyticsStep]
	err := a.client.call(ctx, "analytics.steps.list", input, &output)
	return output, err
}

func (a httpAnalytics) EventsGet(ctx context.Context, input worlds.AnalyticsEventsGetInput) (worlds.AnalyticsEvent, error) {
	var output worlds.AnalyticsEvent
	err := a.client.call(ctx, "analytics.events.get", input, &output)
	return output, err
}

func (a httpAnalytics) EventsGetMany(ctx context.Context, input worlds.AnalyticsEventsGetManyInput) ([]worlds.AnalyticsEvent, error) {
	var output []worlds.AnalyticsEvent
	err := a.client.call(ctx, "analytics.events.getMany", input, &output)
	return output, err
}

func (a httpAnalytics) EventsList(ctx context.Context, input worlds.AnalyticsEventsListInput) (worlds.PaginatedResponse[worlds.AnalyticsEvent], error) {
	var output worlds.PaginatedResponse[worlds.AnalyticsEvent]
	err := a.client.call(ctx, "analytics.events.list", input, &output)
	return output, err
}

func (a httpAnalytics) EventsListByCorrelationID(ctx context.Context, input worlds.AnalyticsEventsListByCorrelationIDInput) (worlds.PaginatedResponse[worlds.AnalyticsEvent], error) {
	var output worlds.PaginatedResponse[worlds.AnalyticsEvent]
	err := a.client.call(ctx, "analytics.events.listByCorrelationId", input, &output)
	return output, err
}

func (a httpAnalytics) HooksGet(ctx context.Context, input worlds.AnalyticsHooksGetInput) (worlds.AnalyticsHook, error) {
	var output worlds.AnalyticsHook
	err := a.client.call(ctx, "analytics.hooks.get", input, &output)
	return output, err
}

func (a httpAnalytics) HooksList(ctx context.Context, input worlds.AnalyticsHooksListInput) (worlds.PaginatedResponse[worlds.AnalyticsHook], error) {
	var output worlds.PaginatedResponse[worlds.AnalyticsHook]
	err := a.client.call(ctx, "analytics.hooks.list", input, &output)
	return output, err
}

func (a httpAnalytics) WaitsGet(ctx context.Context, input worlds.AnalyticsWaitsGetInput) (worlds.AnalyticsWait, error) {
	var output worlds.AnalyticsWait
	err := a.client.call(ctx, "analytics.waits.get", input, &output)
	return output, err
}

func (a httpAnalytics) WaitsList(ctx context.Context, input worlds.AnalyticsWaitsListInput) (worlds.PaginatedResponse[worlds.AnalyticsWait], error) {
	var output worlds.PaginatedResponse[worlds.AnalyticsWait]
	err := a.client.call(ctx, "analytics.waits.list", input, &output)
	return output, err
}
