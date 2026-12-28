package worlds

import (
	"context"
	"net/http"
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

// UseRequest gives a request to the app to the World, when it takes them.
func (c worldClient) UseRequest(r *http.Request) {
	if world, ok := c.world.(interface{ UseRequest(*http.Request) }); ok {
		world.UseRequest(r)
	}
}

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
	return SpecOf(c.world), nil
}

func (c worldClient) RunKeys(ctx context.Context, input RunKeysParams) (*RunKeys, error) {
	return RunKeysFor(ctx, c.world, input.RunID, input.DeploymentID)
}

func (c worldClient) RunsNewID(_ context.Context, input ClientRunsNewIDParams) (RunID, error) {
	return newRunID(c.world, input), nil
}

func (c worldClient) RunsStartDeployment(ctx context.Context, input ClientRunsStartDeploymentParams) (string, error) {
	return StartDeploymentID(ctx, c.world, input.Deployment())
}

type (
	// ClientRunsCreateParams holds the arguments to the client.runs.create RPC
	// method, which creates a run and queues its first delivery. An empty
	// RunID is replaced with a new one.
	ClientRunsCreateParams struct {
		EventRunCreatedRequest
		// Latest pins a run with no DeploymentID to the World's latest
		// deployment, as LatestDeployment does.
		Latest bool
	}
	// RunKeysParams holds the arguments to Client.RunKeys and the
	// runs.getEncryptionKey RPC method, which answers with the World's key for
	// the run.
	RunKeysParams struct {
		RunID        RunID
		DeploymentID string
	}
	// ClientRunsStartDeploymentParams holds the arguments to
	// Client.RunsStartDeployment and the client.runs.startDeployment RPC
	// method.
	ClientRunsStartDeploymentParams struct {
		// DeploymentID names the deployment, as DeploymentWithID does, and
		// Latest asks for LatestDeployment.
		DeploymentID string
		Latest       bool
	}
	// ClientRunsNewIDParams holds the arguments to Client.RunsNewID and the
	// client.runs.newId RPC method. Region is a Region's code, or "" to
	// leave it to the World.
	ClientRunsNewIDParams struct {
		Region Region
	}
	// ClientRunsCancelParams holds the arguments to the client.runs.cancel RPC
	// method, which cancels the run. Reason, when set, is recorded as the
	// run_cancelled's CancelReason.
	ClientRunsCancelParams struct {
		RunID  RunID
		Reason string `json:",omitempty"`
	}
	// ClientRunsWakeParams holds the arguments to the client.runs.wake RPC
	// method, which calls WakeRun.
	ClientRunsWakeParams struct {
		RunID          RunID
		CorrelationIDs []string `cbor:"correlationIds"`
	}
	// ClientHooksResumeParams holds the arguments to the client.hooks.resume
	// RPC method, which calls ResumeHook for the hook that owns Token with
	// Data.
	ClientHooksResumeParams struct {
		Token string
		Data  []byte
		// ResumeID names the logical resume, so a retried request records
		// its payload once. Empty starts a new one.
		ResumeID string `cbor:",omitempty"`
	}
)

// NewClientRunsStartDeploymentParams returns the RPC input naming deployment.
func NewClientRunsStartDeploymentParams(deployment Deployment) ClientRunsStartDeploymentParams {
	return ClientRunsStartDeploymentParams{DeploymentID: deployment.id, Latest: deployment.latest}
}

// Deployment returns the deployment input names.
func (input ClientRunsStartDeploymentParams) Deployment() Deployment {
	if input.DeploymentID != "" {
		return DeploymentWithID(input.DeploymentID)
	}
	return Deployment{latest: input.Latest}
}

// newRunID returns the ID of a new run of world in input's region.
func newRunID(world World, input ClientRunsNewIDParams) RunID {
	return CreateRunID(world, NewRunID(), input.Region)
}
