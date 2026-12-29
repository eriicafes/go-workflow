// Package rpc serves a World over HTTP with the World Remote protocol, and calls
// one served that way.
package rpc

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"path"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/fxamacker/cbor/v2"
)

const (
	versionHeader = "X-Workflow-RPC-Version"
	maxBody       = 8 << 20
	// maxRPCWait keeps a caller from holding a connection open indefinitely.
	maxRPCWait = 30 * time.Second
)

// Server serves a World to Clients. It does no authorization, and can read and
// change every run: serve it with remoteworld.Serve, or behind the app's own
// check.
type Server struct {
	world worlds.World
	// plainSessions is set once the World's write sessions are known not to
	// be worlds.StreamWriteDedupers.
	plainSessions atomic.Bool
}

func NewServer(world worlds.World) *Server { return &Server{world: world} }

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if world, ok := s.world.(interface{ UseRequest(*http.Request) }); ok {
		world.UseRequest(r)
	}
	if dir, method := path.Split(r.URL.Path); strings.HasSuffix(dir, "/rpc/") {
		s.rpc(w, r, method)
		return
	}
	http.NotFound(w, r)
}

func (s *Server) rpc(w http.ResponseWriter, r *http.Request, method string) {
	switch r.Method + " " + method {
	case "POST world.spec":
		serve(w, r, func(context.Context, cbor.RawMessage) (worlds.Spec, error) {
			return worlds.SpecOf(s.world), nil
		})
	case "POST world.getDeploymentId":
		serve(w, r, func(context.Context, cbor.RawMessage) (string, error) {
			return s.world.DeploymentID(), nil
		})
	case "POST world.resolveLatestDeploymentId":
		serve(w, r, func(ctx context.Context, _ cbor.RawMessage) (string, error) {
			return worlds.StartDeploymentID(ctx, s.world, worlds.LatestDeployment)
		})
	case "POST world.createRunId":
		serve(w, r, func(ctx context.Context, input createRunIDInput) (worlds.RunID, error) {
			return worlds.CreateRunID(ctx, s.world, cmp.Or(input.RunID, worlds.NewRunID()), input.Region)
		})

	case "POST runs.get":
		serve(w, r, s.world.RunsGet)
	case "POST runs.list":
		serve(w, r, s.world.RunsList)
	case "POST runs.getMany":
		serve(w, r, func(ctx context.Context, input worlds.RunsGetManyParams) ([]*worlds.Run, error) {
			batches, ok := worlds.ReadBatches(s.world)
			if !ok {
				return nil, fmt.Errorf("%w: the World does not read runs in batches", errors.ErrUnsupported)
			}
			return batches.RunsGetMany(ctx, input)
		})
	case "POST runs.cancelMany":
		serve(w, r, func(ctx context.Context, input worlds.RunsCancelManyRequest) (worlds.RunsCancelManyResult, error) {
			batches, ok := worlds.CancelBatches(s.world)
			if !ok {
				return worlds.RunsCancelManyResult{}, fmt.Errorf("%w: the World does not cancel runs in batches", errors.ErrUnsupported)
			}
			return batches.RunsCancelMany(ctx, input)
		})
	case "POST runs.waitForTerminalStatus":
		serve(w, r, func(ctx context.Context, input worlds.RunsWaitForTerminalStatusParams) (worlds.Run, error) {
			input.Timeout = min(input.Timeout, maxRPCWait)
			return s.world.RunsWaitForTerminalStatus(ctx, input)
		})
	case "POST runs.setAttributes":
		serve(w, r, noOutput(s.world.RunsSetAttributes))
	case "POST runs.deleteDataMany":
		serve(w, r, s.world.RunsDeleteDataMany)
	case "POST runs.getEncryptionKey":
		serve(w, r, func(ctx context.Context, input getEncryptionKeyInput) ([]byte, error) {
			keys, ok := s.world.(worlds.EncryptionKeys)
			if !ok {
				return nil, nil
			}
			return keys.EncryptionKeyForRun(ctx, input.RunID, input.DeploymentID)
		})

	case "POST steps.get":
		serve(w, r, s.world.StepsGet)
	case "POST steps.list":
		serve(w, r, s.world.StepsList)

	case "POST events.create":
		serve(w, r, s.eventsCreate)
	case "POST events.createBatch":
		serve(w, r, s.eventsCreateBatch)
	case "POST events.get":
		serve(w, r, s.world.EventsGet)
	case "POST events.list":
		serve(w, r, s.world.EventsList)
	case "POST events.listByCorrelationId":
		serve(w, r, s.world.EventsListByCorrelationID)
	case "GET events.subscribe":
		s.eventsSubscribe(w, r)

	case "POST hooks.get":
		serve(w, r, s.world.HooksGet)
	case "POST hooks.getByToken":
		serve(w, r, s.world.HooksGetByToken)
	case "POST hooks.list":
		serve(w, r, s.world.HooksList)

	case "POST locks.tick":
		serve(w, r, func(ctx context.Context, input worlds.LocksTickParams) (worlds.LocksTickResult, error) {
			locks, ok := s.world.(worlds.Locks)
			if !ok {
				return worlds.LocksTickResult{}, fmt.Errorf("%w: the World does not run lock ticks", errors.ErrUnsupported)
			}
			return locks.LocksTick(ctx, input)
		})

	case "POST queue.queue":
		serve(w, r, s.world.Queue)
	case "POST queue.queueBatch":
		serve(w, r, func(ctx context.Context, input worlds.QueueBatchParams) ([]queueBatchOutput, error) {
			queued, err := s.world.QueueBatch(ctx, input)
			if err != nil {
				return nil, err
			}
			results := make([]queueBatchOutput, len(queued))
			for index, result := range queued {
				results[index] = queueBatchOutput{MessageID: result.MessageID, Retryable: result.Retryable}
				if result.Err != nil {
					results[index].Error = result.Err.Error()
				}
			}
			return results, nil
		})

	case "POST streams.write":
		serve(w, r, noOutput(s.world.StreamsWrite))
	case "POST streams.writeMulti":
		serve(w, r, func(ctx context.Context, input streamsWriteInput) (streamsWriteOutput, error) {
			if input.WriterID != "" && !s.plainSessions.Load() {
				writer, err := worlds.CreateStreamWriteSession(ctx, s.world, worlds.StreamsCreateWriteSessionOptions{RunID: input.RunID, Name: input.Name, WriterID: input.WriterID})
				if err != nil {
					return streamsWriteOutput{}, err
				}
				defer writer.Release(context.WithoutCancel(ctx))
				if deduper, ok := writer.(worlds.StreamWriteDeduper); ok {
					dedupe, err := writeDedupe(ctx, deduper, input.ChunkSeq, input.Chunks)
					return streamsWriteOutput{Dedupe: dedupe}, err
				}
				s.plainSessions.Store(true)
			}
			return streamsWriteOutput{}, s.world.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiParams{RunID: input.RunID, Name: input.Name, Chunks: input.Chunks})
		})
	case "POST streams.close":
		serve(w, r, noOutput(s.world.StreamsClose))
	case "POST streams.getChunks":
		serve(w, r, func(ctx context.Context, input worlds.StreamsGetChunksOptions) (worlds.StreamChunksResponse, error) {
			input.Wait = min(input.Wait, maxRPCWait)
			return s.world.StreamsGetChunks(ctx, input)
		})
	case "POST streams.getInfo":
		serve(w, r, s.world.StreamsGetInfo)
	case "POST streams.list":
		serve(w, r, s.world.StreamsList)
	case "GET streams.read":
		s.streamsRead(w, r)
	case "GET streams.writeSession":
		s.streamsWriteSession(w, r)

	case "POST analytics.runs.get":
		serve(w, r, analytics(s.world, worlds.Analytics.RunsGet))
	case "POST analytics.runs.list":
		serve(w, r, analytics(s.world, worlds.Analytics.RunsList))
	case "POST analytics.attributes.list":
		serve(w, r, analytics(s.world, worlds.Analytics.AttributesList))
	case "POST analytics.steps.get":
		serve(w, r, analytics(s.world, worlds.Analytics.StepsGet))
	case "POST analytics.steps.list":
		serve(w, r, analytics(s.world, worlds.Analytics.StepsList))
	case "POST analytics.events.get":
		serve(w, r, analytics(s.world, worlds.Analytics.EventsGet))
	case "POST analytics.events.getMany":
		serve(w, r, analytics(s.world, worlds.Analytics.EventsGetMany))
	case "POST analytics.events.list":
		serve(w, r, analytics(s.world, worlds.Analytics.EventsList))
	case "POST analytics.events.listByCorrelationId":
		serve(w, r, analytics(s.world, worlds.Analytics.EventsListByCorrelationID))
	case "POST analytics.hooks.get":
		serve(w, r, analytics(s.world, worlds.Analytics.HooksGet))
	case "POST analytics.hooks.list":
		serve(w, r, analytics(s.world, worlds.Analytics.HooksList))
	case "POST analytics.waits.get":
		serve(w, r, analytics(s.world, worlds.Analytics.WaitsGet))
	case "POST analytics.waits.list":
		serve(w, r, analytics(s.world, worlds.Analytics.WaitsList))
	case "POST analytics.usage.getRun":
		serve(w, r, func(ctx context.Context, input worlds.AnalyticsRunsGetParams) (worlds.RunUsageAggregates, error) {
			usage, err := worlds.RunUsage(ctx, s.world, input.RunID)
			if err != nil && !errors.Is(err, worlds.ErrRunNotFound) && !errors.Is(err, worlds.ErrUsageUnavailable) {
				err = fmt.Errorf("%w: %w", worlds.ErrUsageReadFailed, err)
			}
			return usage, err
		})

	default:
		reply(w, wireResponse{Error: newRPCError(fmt.Errorf("%w: unknown method %q", errRPCInvalidInput, method))})
	}
}

type createRunIDInput struct {
	Region worlds.Region
	RunID  worlds.RunID `cbor:"runId,omitempty"`
}

type getEncryptionKeyInput struct {
	RunID        worlds.RunID
	DeploymentID string
}

type streamsWriteInput struct {
	RunID    worlds.RunID
	Name     string
	WriterID string `cbor:"writerId,omitempty"`
	ChunkSeq int    `cbor:"chunkSeq,omitempty"`
	Chunks   [][]byte
}

type streamsWriteOutput struct {
	Dedupe string `cbor:"dedupe,omitempty"`
}

type queueBatchOutput struct {
	MessageID string
	Error     string `cbor:",omitempty"`
	Retryable bool   `cbor:",omitempty"`
}

func serve[In, Out any](w http.ResponseWriter, r *http.Request, run func(context.Context, In) (Out, error)) {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != contentType {
		http.Error(w, "workflow/rpc: Content-Type must be application/cbor", http.StatusUnsupportedMediaType)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		if isError[*http.MaxBytesError](err) {
			http.Error(w, "workflow/rpc: the RPC request body is too large", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "workflow/rpc: could not read the RPC request", http.StatusBadRequest)
		return
	}
	var (
		input  In
		output Out
		answer wireResponse
	)
	if version := r.Header.Get(versionHeader); version != "" && version != strconv.Itoa(worlds.RPCVersion) {
		err = fmt.Errorf("%w: RPC version does not match server: client=%s server=%d", errRPCInvalidInput, version, worlds.RPCVersion)
	} else if err = decodeInput(body, &input); err == nil {
		output, err = run(r.Context(), input)
	}
	if err == nil {
		answer.Output, err = encodeOutput(&output)
	}
	if err != nil {
		answer = wireResponse{Error: newRPCError(err)}
	}
	reply(w, answer)
}

func reply(w http.ResponseWriter, answer wireResponse) {
	encoded, err := rpcEncoding.Marshal(answer)
	if err != nil {
		http.Error(w, "workflow/rpc: could not encode RPC response", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", contentType)
	_, _ = w.Write(encoded)
}

func noOutput[In any](run func(context.Context, In) error) func(context.Context, In) (struct{}, error) {
	return func(ctx context.Context, input In) (struct{}, error) { return struct{}{}, run(ctx, input) }
}

func analytics[In, Out any](world worlds.World, read func(worlds.Analytics, context.Context, In) (Out, error)) func(context.Context, In) (Out, error) {
	return func(ctx context.Context, input In) (Out, error) {
		reader := world.Analytics()
		if reader == nil {
			var none Out
			return none, fmt.Errorf("%w: the World has no analytics", errors.ErrUnsupported)
		}
		return read(reader, ctx, input)
	}
}
