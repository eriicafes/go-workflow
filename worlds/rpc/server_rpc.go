package rpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"reflect"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/fxamacker/cbor/v2"
)

// RPCContentType is the content type accepted and returned by Handler's
// RPC endpoint.
const RPCContentType = "application/cbor"

// wireRequest is the CBOR envelope sent to an Handler RPC endpoint.
type wireRequest struct {
	// Method names the operation, such as "runs.get".
	Method string `cbor:"method"`
	// Input is the CBOR-encoded input of the operation.
	Input cbor.RawMessage `cbor:"input"`
	// RPCVersion is the client's RPC protocol version. When set and
	// different from RPCVersion, the request fails with invalid_argument.
	RPCVersion *int `cbor:"rpcVersion,omitempty"`
}

// wireResponse is the CBOR envelope returned by an Handler RPC endpoint.
type wireResponse struct {
	Output cbor.RawMessage `cbor:"output,omitempty"`
	Error  *wireError      `cbor:"error,omitempty"`
}

// wireError describes a failed RPC request.
type wireError struct {
	// Code classifies the error as not_found, invalid_argument, conflict,
	// cancelled, deadline_exceeded, or internal.
	Code    string `cbor:"code"`
	Message string `cbor:"message"`
	// Sentinel names the error the failure matches, such as run_not_found,
	// so a client can return that error.
	Sentinel string `cbor:"sentinel,omitempty"`
	// Details is the CBOR encoding of the error Sentinel names when it is an
	// error type, such as a *HookNotFoundError, so a Go client returns one
	// with the same fields.
	Details cbor.RawMessage `cbor:"details,omitempty"`
	// ConflictingRunID names the run holding a hook token, for a
	// hook_conflict failure of a *HookConflictError.
	ConflictingRunID worlds.RunID `cbor:"conflictingRunId,omitempty"`
	// RetryAfter is how long a throttled failure of a *ThrottleError, or a
	// too_early failure of a *TooEarlyError, asks the caller to wait, or
	// zero when the World did not say.
	RetryAfter time.Duration `cbor:"retryAfter,omitempty"`
	// Also names the other errors in the failure's chain, after the one
	// Sentinel names, so a Go client matches each of them too.
	Also []rpcFailureKind `cbor:"also,omitempty"`
}

// rpcFailureKind names one error of an RPC failure's chain, with the CBOR
// encoding of its fields when it is an error type.
type rpcFailureKind struct {
	Sentinel string          `cbor:"sentinel"`
	Details  cbor.RawMessage `cbor:"details,omitempty"`
}

// maxRPCWait caps how long one RPC request may block in a World wait, so a
// caller cannot hold a server connection open indefinitely.
const maxRPCWait = 30 * time.Second

// errRPCInvalidInput reports a request the server cannot decode or route.
var errRPCInvalidInput = errors.New("workflow: invalid RPC request")

// rpcErrors names the errors an RPC failure carries to clients, with the
// code each is reported under. A failure takes the code and Sentinel of the
// first entry it matches, and lists the others it matches in Also.
var rpcErrors = []rpcErrorKind{
	// A start whose outcome is not known comes first: its cause is the
	// failure of one of the kinds below.
	rpcType[*worlds.StartError]("start_unconfirmed", "internal"),
	rpcSentinel("workflow_not_registered", "not_found", worlds.ErrWorkflowNotRegistered),
	rpcSentinel("run_not_found", "not_found", worlds.ErrRunNotFound),
	rpcSentinel("step_not_found", "not_found", worlds.ErrStepNotFound),
	rpcSentinel("event_not_found", "not_found", worlds.ErrEventNotFound),
	rpcType[*worlds.HookNotFoundError]("hook_not_found", "not_found"),
	rpcLockRefusal(worlds.LockRequestMismatch),
	rpcLockRefusal(worlds.LockAcquiredWithoutCreated),
	rpcLockRefusal(worlds.LockNotHeld),
	rpcLockRefusal(worlds.LockCallUnknown),
	rpcSentinel("event_invalid", "invalid_argument", worlds.ErrEventInvalid),
	rpcSentinel("invalid_argument", "invalid_argument", worlds.ErrInvalidArgument),
	rpcSentinel("entity_conflict", "conflict", worlds.ErrEntityConflict),
	rpcSentinel("wait_completion_out_of_band", "conflict", worlds.ErrWaitCompletionOutOfBand),
	rpcType[*worlds.RunNotSupportedError]("run_not_supported", "invalid_argument"),
	rpcSentinel("attribute_invalid", "invalid_argument", worlds.ErrAttributeInvalid),
	rpcType[*worlds.TooEarlyError]("too_early", "too_early"),
	rpcSentinel("run_already_exists", "conflict", worlds.ErrRunAlreadyExists),
	rpcType[*worlds.RunExpiredError]("run_expired", "conflict"),
	rpcSentinel("step_not_startable", "conflict", worlds.ErrStepNotStartable),
	rpcSentinel("stream_closed", "conflict", worlds.ErrStreamClosed),
	rpcType[*worlds.StreamExpiredError]("stream_expired", "not_found"),
	rpcType[*worlds.HookConflictError]("hook_conflict", "conflict"),
	rpcSentinel("start_hook_rejected", "invalid_argument", worlds.ErrStartHookRejected),
	rpcSentinel("start_hook_disabled", "invalid_argument", worlds.ErrStartHookDisabled),
	rpcSentinel("hook_not_active", "conflict", worlds.ErrHookNotActive),
	rpcType[*worlds.HookForceClaimedError]("hook_force_claimed", "conflict"),
	rpcType[*worlds.InBandSupersededError]("in_band_superseded", "conflict"),
	rpcSentinel("run_cancelled", "conflict", worlds.ErrRunCancelled),
	rpcSentinel("resume_not_queued", "internal", worlds.ErrResumeNotQueued),
	rpcSentinel("webhook_request_too_large", "invalid_argument", worlds.ErrWebhookRequestTooLarge),
	rpcSentinel("deployment_unavailable", "internal", worlds.ErrDeploymentUnavailable),
	rpcSentinel("deployment_mismatch", "internal", worlds.ErrDeploymentMismatch),
	rpcSentinel("corrupted_event_log", "internal", worlds.ErrCorruptedEventLog),
	rpcSentinel("delete_data_invalid", "invalid_argument", worlds.ErrDeleteDataInvalid),
	rpcSentinel("usage_unavailable", "unimplemented", worlds.ErrUsageUnavailable),
	rpcSentinel("usage_read_failed", "internal", worlds.ErrUsageReadFailed),
	rpcSentinel("unsupported", "unimplemented", errors.ErrUnsupported),
	rpcType[*worlds.ThrottleError]("throttled", "resource_exhausted"),
	rpcSentinel("cancelled", "cancelled", context.Canceled),
	rpcSentinel("deadline_exceeded", "deadline_exceeded", context.DeadlineExceeded),
}

// rpcErrorKind is an error an RPC failure carries: a sentinel error, or an
// error type whose fields travel as the failure's Details.
type rpcErrorKind struct {
	name, code string
	// find returns the error of the kind in err's chain, and its Details.
	find func(err error) (cbor.RawMessage, bool)
	// rebuild returns the error of the kind a failure carries.
	rebuild func(details cbor.RawMessage) error
}

func rpcSentinel(name, code string, sentinel error) rpcErrorKind {
	return rpcErrorKind{
		name: name, code: code,
		find:    func(err error) (cbor.RawMessage, bool) { return nil, errors.Is(err, sentinel) },
		rebuild: func(cbor.RawMessage) error { return sentinel },
	}
}

// rpcType is an rpcErrorKind of the error type E, a pointer to a struct.
func rpcType[E error](name, code string) rpcErrorKind {
	return rpcErrorKind{
		name: name, code: code,
		find: func(err error) (cbor.RawMessage, bool) {
			found, ok := errors.AsType[E](err)
			if !ok {
				return nil, false
			}
			details, _ := marshalRPC(found)
			return details, true
		},
		rebuild: func(details cbor.RawMessage) error {
			value := reflect.New(reflect.TypeFor[E]().Elem())
			if len(details) > 0 {
				_ = cbor.Unmarshal(details, value.Interface())
			}
			return value.Interface().(E)
		},
	}
}

// rpcLockRefusal is the rpcErrorKind of a *LockRefusedError with code, which
// the failure names by that code, as the Workflow SDK does.
func rpcLockRefusal(code string) rpcErrorKind {
	return rpcErrorKind{
		name: code, code: "invalid_argument",
		find: func(err error) (cbor.RawMessage, bool) {
			refused, ok := errors.AsType[*worlds.LockRefusedError](err)
			if !ok || refused.Code != code {
				return nil, false
			}
			details, _ := marshalRPC(refused)
			return details, true
		},
		rebuild: func(details cbor.RawMessage) error {
			refused := &worlds.LockRefusedError{}
			if len(details) > 0 {
				_ = cbor.Unmarshal(details, refused)
			}
			refused.Code = code
			return refused
		},
	}
}

// rpcVersionMismatchError reports incompatible RPC protocol versions.
type rpcVersionMismatchError struct {
	client int
	server int
}

func (e rpcVersionMismatchError) Error() string {
	return fmt.Sprintf("workflow: RPC version does not match server: client=%d server=%d", e.client, e.server)
}

// rpcServer is what an RPC endpoint serves: a World, and the optional parts
// of the RPC its Handler offers.
type rpcServer struct {
	world      worlds.World
	manifest   *worlds.Manifest
	streamRead bool
}

func handleRPC(writer http.ResponseWriter, request *http.Request, server rpcServer) {
	mediaType, _, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if err != nil || mediaType != RPCContentType {
		http.Error(writer, "workflow: Content-Type must be application/cbor", http.StatusUnsupportedMediaType)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(writer, request.Body, 8<<20))
	if err != nil {
		writeRPC(writer, wireResponse{Error: newRPCError(fmt.Errorf("%w: %w", errRPCInvalidInput, err))})
		return
	}
	var envelope wireRequest
	if err := cbor.Unmarshal(body, &envelope); err != nil || envelope.Method == "" {
		if err == nil {
			err = errors.New("missing method")
		}
		writeRPC(writer, wireResponse{Error: newRPCError(fmt.Errorf("%w: %w", errRPCInvalidInput, err))})
		return
	}
	output, err := dispatchRPC(request.Context(), server, envelope)
	if err != nil {
		writeRPC(writer, wireResponse{Error: newRPCError(err)})
		return
	}
	writeRPC(writer, wireResponse{Output: output})
}

func writeRPC(writer http.ResponseWriter, response wireResponse) {
	body, err := rpcEncoding.Marshal(response)
	if err != nil {
		http.Error(writer, "workflow: could not encode RPC response", http.StatusInternalServerError)
		return
	}
	writer.Header().Set("Content-Type", RPCContentType)
	writer.WriteHeader(http.StatusOK)
	_, _ = writer.Write(body)
}

func dispatchRPC(ctx context.Context, server rpcServer, request wireRequest) (cbor.RawMessage, error) {
	if request.RPCVersion != nil && *request.RPCVersion != worlds.RPCVersion {
		return nil, rpcVersionMismatchError{client: *request.RPCVersion, server: worlds.RPCVersion}
	}
	world := server.world
	switch request.Method {
	case "world.spec":
		spec := worlds.SpecOf(world)
		spec.Features.Manifest, spec.Features.StreamRead = server.manifest != nil, server.streamRead
		// The event feed is served beside the stream read.
		spec.Features.EventsFeed = spec.Features.EventsFeed && server.streamRead
		return encodeRPC(spec)
	case "world.getDeploymentId":
		return encodeRPC(world.DeploymentID())
	case "runs.get":
		input, err := decodeRPC[worlds.RunsGetParams](request.Input)
		if err != nil {
			return nil, err
		}
		value, err := world.RunsGet(ctx, input)
		if err != nil {
			return nil, err
		}
		return encodeRPC(value)
	case "runs.list":
		input, err := decodeRPC[worlds.RunsListParams](request.Input)
		if err != nil {
			return nil, err
		}
		value, err := world.RunsList(ctx, input)
		if err != nil {
			return nil, err
		}
		return encodeRPC(value)
	case "runs.getMany":
		batch, ok := worlds.ReadBatches(world)
		if !ok {
			return nil, unknownMethod(request.Method)
		}
		input, err := decodeRPC[worlds.RunsGetManyParams](request.Input)
		if err != nil {
			return nil, err
		}
		value, err := batch.RunsGetMany(ctx, input)
		if err != nil {
			return nil, err
		}
		return encodeRPC(value)
	case "runs.cancelMany":
		batch, ok := worlds.CancelBatches(world)
		if !ok {
			return nil, unknownMethod(request.Method)
		}
		input, err := decodeRPC[worlds.RunsCancelManyRequest](request.Input)
		if err != nil {
			return nil, err
		}
		value, err := batch.RunsCancelMany(ctx, input)
		if err != nil {
			return nil, err
		}
		return encodeRPC(value)
	case "runs.waitForTerminalStatus":
		input, err := decodeRPC[worlds.RunsWaitForTerminalStatusParams](request.Input)
		if err != nil {
			return nil, err
		}
		input.Timeout = min(input.Timeout, maxRPCWait)
		value, err := world.RunsWaitForTerminalStatus(ctx, input)
		if err != nil {
			return nil, err
		}
		return encodeRPC(value)
	case "runs.setAttributes":
		input, err := decodeRPC[worlds.RunsSetAttributesParams](request.Input)
		if err != nil {
			return nil, err
		}
		err = world.RunsSetAttributes(ctx, input)
		if err != nil {
			return nil, err
		}
		return encodeRPC(struct{}{})
	case "runs.deleteDataMany":
		input, err := decodeRPC[worlds.RunsDeleteDataManyRequest](request.Input)
		if err != nil {
			return nil, err
		}
		value, err := world.RunsDeleteDataMany(ctx, input)
		if err != nil {
			return nil, err
		}
		return encodeRPC(value)
	case "steps.get":
		input, err := decodeRPC[worlds.StepsGetParams](request.Input)
		if err != nil {
			return nil, err
		}
		value, err := world.StepsGet(ctx, input)
		if err != nil {
			return nil, err
		}
		return encodeRPC(value)
	case "steps.list":
		input, err := decodeRPC[worlds.StepsListParams](request.Input)
		if err != nil {
			return nil, err
		}
		value, err := world.StepsList(ctx, input)
		if err != nil {
			return nil, err
		}
		return encodeRPC(value)
	case "events.create":
		wire, err := decodeRPC[wireEventsCreate](request.Input)
		if err != nil {
			return nil, err
		}
		if err := fromWireEvents(&wire); err != nil {
			return nil, err
		}
		input := wire.params()
		if input.Event.EventType == worlds.EventTypeRunCreated {
			return rpcCreateRun(ctx, world, input)
		}
		value, err := world.EventsCreate(ctx, input)
		if err != nil {
			return nil, err
		}
		// ResolveData selects the replay events only. The created event is
		// always returned with its data.
		result, err := rpcEventResult(ctx, world, input.RunID, input.Event.CorrelationID, value)
		if err != nil {
			return nil, err
		}
		return encodeEventsRPC(&result)
	case "events.createBatch":
		input, err := decodeRPC[worlds.EventsCreateBatchParams](request.Input)
		if err != nil {
			return nil, err
		}
		if err := fromWireEvents(&input); err != nil {
			return nil, err
		}
		result, err := rpcEventBatch(ctx, world, input)
		if err != nil {
			return nil, err
		}
		return encodeEventsRPC(&result)
	case "events.get":
		input, err := decodeRPC[worlds.EventsGetParams](request.Input)
		if err != nil {
			return nil, err
		}
		value, err := world.EventsGet(ctx, input)
		if err != nil {
			return nil, err
		}
		return encodeEventsRPC(&value)
	case "events.list":
		input, err := decodeRPC[worlds.EventsListParams](request.Input)
		if err != nil {
			return nil, err
		}
		value, err := world.EventsList(ctx, input)
		if err != nil {
			return nil, err
		}
		return encodeEventsRPC(&value)
	case "events.listByCorrelationId":
		input, err := decodeRPC[worlds.EventsListByCorrelationIDParams](request.Input)
		if err != nil {
			return nil, err
		}
		value, err := world.EventsListByCorrelationID(ctx, input)
		if err != nil {
			return nil, err
		}
		return encodeEventsRPC(&value)
	case "hooks.get":
		input, err := decodeRPC[worlds.HooksGetParams](request.Input)
		if err != nil {
			return nil, err
		}
		value, err := world.HooksGet(ctx, input)
		if err != nil {
			return nil, err
		}
		return encodeRPC(value)
	case "hooks.getByToken":
		input, err := decodeRPC[worlds.HooksGetByTokenParams](request.Input)
		if err != nil {
			return nil, err
		}
		value, err := world.HooksGetByToken(ctx, input)
		if err != nil {
			return nil, err
		}
		return encodeRPC(value)
	case "hooks.list":
		input, err := decodeRPC[worlds.HooksListParams](request.Input)
		if err != nil {
			return nil, err
		}
		value, err := world.HooksList(ctx, input)
		if err != nil {
			return nil, err
		}
		return encodeRPC(value)
	case "locks.tick":
		input, err := decodeRPC[worlds.LocksTickParams](request.Input)
		if err != nil {
			return nil, err
		}
		locks, ok := world.(worlds.Locks)
		if !ok {
			return nil, fmt.Errorf("%w: the World does not run lock ticks", errors.ErrUnsupported)
		}
		value, err := locks.LocksTick(ctx, input)
		if err != nil {
			return nil, err
		}
		return encodeRPC(value)
	case "queue.queue":
		input, err := decodeRPC[worlds.QueueParams](request.Input)
		if err != nil {
			return nil, err
		}
		value, err := world.Queue(ctx, input)
		if err != nil {
			return nil, err
		}
		return encodeRPC(value)
	case "queue.queueBatch":
		input, err := decodeRPC[worlds.QueueBatchParams](request.Input)
		if err != nil {
			return nil, err
		}
		value, err := world.QueueBatch(ctx, input)
		if err != nil {
			return nil, err
		}
		results := make([]wireQueueBatchResult, len(value))
		for index, result := range value {
			results[index] = wireQueueBatchResult{MessageID: result.MessageID, Retryable: result.Retryable}
			if result.Err != nil {
				results[index].Error = result.Err.Error()
			}
		}
		return encodeRPC(results)
	case "streams.write":
		input, err := decodeRPC[worlds.StreamsWriteParams](request.Input)
		if err != nil {
			return nil, err
		}
		err = world.StreamsWrite(ctx, input)
		if err != nil {
			return nil, err
		}
		return encodeRPC(struct{}{})
	case "streams.writeMulti":
		input, err := decodeRPC[worlds.StreamsWriteMultiParams](request.Input)
		if err != nil {
			return nil, err
		}
		err = world.StreamsWriteMulti(ctx, input)
		if err != nil {
			return nil, err
		}
		return encodeRPC(struct{}{})
	case "streams.close":
		input, err := decodeRPC[worlds.StreamsCloseParams](request.Input)
		if err != nil {
			return nil, err
		}
		err = world.StreamsClose(ctx, input)
		if err != nil {
			return nil, err
		}
		return encodeRPC(struct{}{})
	case "streams.getChunks":
		input, err := decodeRPC[worlds.StreamsGetChunksOptions](request.Input)
		if err != nil {
			return nil, err
		}
		input.Wait = min(input.Wait, maxRPCWait)
		value, err := world.StreamsGetChunks(ctx, input)
		if err != nil {
			return nil, err
		}
		return encodeRPC(value)
	case "streams.getInfo":
		input, err := decodeRPC[worlds.StreamsGetInfoParams](request.Input)
		if err != nil {
			return nil, err
		}
		value, err := world.StreamsGetInfo(ctx, input)
		if err != nil {
			return nil, err
		}
		return encodeRPC(value)
	case "streams.list":
		input, err := decodeRPC[worlds.StreamsListParams](request.Input)
		if err != nil {
			return nil, err
		}
		value, err := world.StreamsList(ctx, input)
		if err != nil {
			return nil, err
		}
		return encodeRPC(value)
	case "analytics.runs.get", "analytics.runs.list", "analytics.attributes.list",
		"analytics.steps.get", "analytics.steps.list",
		"analytics.events.get", "analytics.events.getMany", "analytics.events.list", "analytics.events.listByCorrelationId",
		"analytics.hooks.get", "analytics.hooks.list",
		"analytics.waits.get", "analytics.waits.list":
		analytics := world.Analytics()
		if analytics == nil {
			return nil, errors.New("workflow: analytics capability is unavailable")
		}
		switch request.Method {
		case "analytics.runs.get":
			input, err := decodeRPC[worlds.AnalyticsRunsGetParams](request.Input)
			if err != nil {
				return nil, err
			}
			value, err := analytics.RunsGet(ctx, input)
			if err != nil {
				return nil, err
			}
			return encodeRPC(value)
		case "analytics.runs.list":
			input, err := decodeRPC[worlds.AnalyticsRunsListParams](request.Input)
			if err != nil {
				return nil, err
			}
			value, err := analytics.RunsList(ctx, input)
			if err != nil {
				return nil, err
			}
			return encodeRPC(value)
		case "analytics.attributes.list":
			input, err := decodeRPC[worlds.AnalyticsAttributesListParams](request.Input)
			if err != nil {
				return nil, err
			}
			value, err := analytics.AttributesList(ctx, input)
			if err != nil {
				return nil, err
			}
			return encodeRPC(value)
		case "analytics.steps.get":
			return analyticsRPC(ctx, request.Input, analytics.StepsGet)
		case "analytics.steps.list":
			return analyticsRPC(ctx, request.Input, analytics.StepsList)
		case "analytics.events.get":
			return analyticsRPC(ctx, request.Input, analytics.EventsGet)
		case "analytics.events.getMany":
			return analyticsRPC(ctx, request.Input, analytics.EventsGetMany)
		case "analytics.events.list":
			return analyticsRPC(ctx, request.Input, analytics.EventsList)
		case "analytics.events.listByCorrelationId":
			return analyticsRPC(ctx, request.Input, analytics.EventsListByCorrelationID)
		case "analytics.hooks.get":
			return analyticsRPC(ctx, request.Input, analytics.HooksGet)
		case "analytics.hooks.list":
			return analyticsRPC(ctx, request.Input, analytics.HooksList)
		case "analytics.waits.get":
			input, err := decodeRPC[worlds.AnalyticsWaitsGetParams](request.Input)
			if err != nil {
				return nil, err
			}
			value, err := analytics.WaitsGet(ctx, input)
			if err != nil {
				return nil, err
			}
			return encodeRPC(value)
		case "analytics.waits.list":
			input, err := decodeRPC[worlds.AnalyticsWaitsListParams](request.Input)
			if err != nil {
				return nil, err
			}
			value, err := analytics.WaitsList(ctx, input)
			if err != nil {
				return nil, err
			}
			return encodeRPC(value)
		default:
			return nil, fmt.Errorf("%w: unknown analytics method %q", errRPCInvalidInput, request.Method)
		}
	case "analytics.usage.getRun":
		input, err := decodeRPC[worlds.AnalyticsRunsGetParams](request.Input)
		if err != nil {
			return nil, err
		}
		usage, err := worlds.RunUsage(ctx, world, input.RunID)
		if err != nil {
			if errors.Is(err, worlds.ErrRunNotFound) || errors.Is(err, worlds.ErrUsageUnavailable) {
				return nil, err
			}
			return nil, fmt.Errorf("%w: %w", worlds.ErrUsageReadFailed, err)
		}
		return encodeRPC(usage)
	case "runs.getEncryptionKey":
		input, err := decodeRPC[worlds.RunKeysParams](request.Input)
		if err != nil {
			return nil, err
		}
		var key []byte
		if provider, ok := world.(worlds.EncryptionKeys); ok {
			if key, err = provider.EncryptionKeyForRun(ctx, input.RunID, input.DeploymentID); err != nil {
				return nil, err
			}
		}
		return encodeRPC(key)
	case "client.runs.newId":
		input, err := decodeRPC[worlds.ClientRunsNewIDParams](request.Input)
		if err != nil {
			return nil, err
		}
		return encodeRPC(worlds.CreateRunID(world, worlds.NewRunID(), input.Region))
	case "client.runs.startDeployment":
		input, err := decodeRPC[worlds.ClientRunsStartDeploymentParams](request.Input)
		if err != nil {
			return nil, err
		}
		deploymentID, err := worlds.StartDeploymentID(ctx, world, input.Deployment())
		if err != nil {
			return nil, err
		}
		return encodeRPC(deploymentID)
	case "client.manifest":
		if server.manifest == nil {
			return nil, fmt.Errorf("%w: the server has no manifest", errors.ErrUnsupported)
		}
		return encodeRPC(server.manifest)
	case "client.runs.create":
		input, err := decodeRPC[worlds.ClientRunsCreateParams](request.Input)
		if err != nil {
			return nil, err
		}
		runID, err := worlds.CreateRun(ctx, world, input)
		if err != nil {
			return nil, err
		}
		return encodeRPC(runID)
	case "client.runs.cancel":
		input, err := decodeRPC[worlds.ClientRunsCancelParams](request.Input)
		if err != nil {
			return nil, err
		}
		data, err := worlds.EncodeRunCancelled(input.Reason)
		if err != nil {
			return nil, err
		}
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: input.RunID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCancelled, Data: data}}); err != nil {
			return nil, err
		}
		worlds.NotifyRunEnd(ctx, world, input.RunID, nil, worlds.StatusCancelled)
		return encodeRPC(struct{}{})
	case "client.runs.wake":
		input, err := decodeRPC[worlds.ClientRunsWakeParams](request.Input)
		if err != nil {
			return nil, err
		}
		value, err := worlds.WakeRun(ctx, world, input.RunID, input.CorrelationIDs)
		if err != nil {
			return nil, err
		}
		return encodeRPC(value)
	case "client.streams.write":
		input, err := decodeRPC[worlds.StreamsWriteParams](request.Input)
		if err != nil {
			return nil, err
		}
		if err := world.StreamsWrite(ctx, input); err != nil {
			return nil, err
		}
		return encodeRPC(struct{}{})
	case "client.streams.writeMulti":
		input, err := decodeRPC[worlds.StreamsWriteMultiParams](request.Input)
		if err != nil {
			return nil, err
		}
		if err := world.StreamsWriteMulti(ctx, input); err != nil {
			return nil, err
		}
		return encodeRPC(struct{}{})
	case "client.streams.close":
		input, err := decodeRPC[worlds.StreamsCloseParams](request.Input)
		if err != nil {
			return nil, err
		}
		if err := world.StreamsClose(ctx, input); err != nil {
			return nil, err
		}
		return encodeRPC(struct{}{})
	case "client.hooks.resume":
		input, err := decodeRPC[worlds.ClientHooksResumeParams](request.Input)
		if err != nil {
			return nil, err
		}
		hook, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenParams{Token: input.Token})
		if err != nil {
			return nil, err
		}
		if _, err := worlds.ResumeHook(ctx, world, hook, input.Data, input.ResumeID); err != nil {
			return nil, err
		}
		return encodeRPC(struct{}{})
	default:
		return nil, unknownMethod(request.Method)
	}
}

// unknownMethod is the error of a method the server does not serve,
// including an optional one its World does not have.
func unknownMethod(method string) error {
	return fmt.Errorf("%w: unknown method %q", errRPCInvalidInput, method)
}

// wireEventsCreate is the input of the events.create RPC method: the event
// and, apart from it, the options that select the events returned with it
// and fence the write.
type wireEventsCreate struct {
	RunID   worlds.RunID
	Event   worlds.EventsCreateRequest
	Options wireEventsCreateOptions
}

// wireEventsCreateOptions holds the options of an events.create call.
type wireEventsCreateOptions struct {
	EventCount          *int
	SinceCursor         string
	ResolveData         worlds.EventsResolveData
	InBand              bool `cbor:",omitempty"`
	ExpectedSeqInBand   int  `cbor:",omitempty"`
	ResumeID            string
	ResumePayloadDigest string
	AfterStepBody       bool
	StepCreatedAt       time.Time
	SkipPreload         bool `cbor:",omitempty"`
}

// newWireEventsCreate returns params as the events.create RPC method takes
// them.
func newWireEventsCreate(params worlds.EventsCreateParams) wireEventsCreate {
	return wireEventsCreate{RunID: params.RunID, Event: params.Event, Options: wireEventsCreateOptions{
		EventCount: params.EventCount, SinceCursor: params.SinceCursor, ResolveData: params.ResolveData,
		InBand: params.InBand, ExpectedSeqInBand: params.ExpectedSeqInBand, ResumeID: params.ResumeID, ResumePayloadDigest: params.ResumePayloadDigest,
		AfterStepBody: params.AfterStepBody, StepCreatedAt: params.StepCreatedAt, SkipPreload: params.SkipPreload,
	}}
}

// params returns w as EventsCreate takes it.
func (w wireEventsCreate) params() worlds.EventsCreateParams {
	return worlds.EventsCreateParams{
		RunID: w.RunID, Event: w.Event,
		EventCount: w.Options.EventCount, SinceCursor: w.Options.SinceCursor, ResolveData: w.Options.ResolveData,
		InBand: w.Options.InBand, ExpectedSeqInBand: w.Options.ExpectedSeqInBand, ResumeID: w.Options.ResumeID, ResumePayloadDigest: w.Options.ResumePayloadDigest,
		AfterStepBody: w.Options.AfterStepBody, StepCreatedAt: w.Options.StepCreatedAt, SkipPreload: w.Options.SkipPreload,
	}
}

// wireEventResult is the output of the events.create RPC method: the
// committed Event and the run, step, or hook it created or changed. Event is
// nil for an event accepted without appending, such as a run_started of a
// running run.
type wireEventResult struct {
	Event       *worlds.Event `cbor:",omitempty"`
	Run         *worlds.Run   `cbor:",omitempty"`
	Step        *worlds.Step  `cbor:",omitempty"`
	Hook        *worlds.Hook  `cbor:",omitempty"`
	Wait        *worlds.Wait  `cbor:",omitempty"`
	StepCreated bool          `cbor:",omitempty"`
	// Allocated is the number of positions the write allocated in the log.
	// A server that leaves it out lets the caller infer it.
	Allocated *int `cbor:",omitempty"`
	// Events holds the events EventsCreateParams selected. HasMore is set
	// with them, since they are never paged.
	Events       []worlds.Event       `cbor:",omitempty"`
	HasMore      *bool                `cbor:",omitempty"`
	LockHandoffs []worlds.LockHandoff `cbor:",omitempty"`
	LockTick     *worlds.LockTickRef  `cbor:",omitempty"`
	MaxEvents    *int                 `cbor:",omitempty"`
}

// wireEventBatchResult is the output of the events.createBatch RPC method, with
// one outcome per event.
type wireEventBatchResult struct {
	Results []wireBatchEventResult
	// Allocated is the number of positions the batch allocated. A server
	// that leaves it out lets the caller infer it.
	Allocated *int `cbor:",omitempty"`
	// Events is the skipped-slot report of an in-band batch, and HasMore
	// reports that it is incomplete.
	Events  []worlds.Event `cbor:",omitempty"`
	HasMore *bool          `cbor:",omitempty"`
}

// wireBatchEventResult is one event's outcome in a wireEventBatchResult: Status
// 200 with the committed Event and the entity it changed, or the status and
// error code a single events.create would have failed with.
type wireBatchEventResult struct {
	Status  int
	Error   string        `cbor:",omitempty"`
	Message string        `cbor:",omitempty"`
	Event   *worlds.Event `cbor:",omitempty"`
	Run     *worlds.Run   `cbor:",omitempty"`
	Step    *worlds.Step  `cbor:",omitempty"`
	Wait    *worlds.Wait  `cbor:",omitempty"`
}

// wireQueueBatchResult is one item's outcome in the output of the
// queue.queueBatch RPC method: the stored message's ID, or the Error the item
// was refused with, Retryable when sending the batch again may store it.
type wireQueueBatchResult struct {
	MessageID string
	Error     string `cbor:",omitempty"`
	Retryable bool   `cbor:",omitempty"`
}

// EventResult returns r as a World returns it.
func (r wireEventResult) EventResult() worlds.EventResult {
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

// EventBatchResult returns r as a World returns it.
func (r wireEventBatchResult) EventBatchResult() worlds.EventBatchResult {
	result := worlds.EventBatchResult{Results: make([]worlds.EventBatchItemResult, len(r.Results)), Events: r.Events}
	if r.HasMore != nil {
		result.HasMore = *r.HasMore
	}
	for index, item := range r.Results {
		if item.Error != "" {
			result.Results[index].Err = newRPCClientError(wireError{Code: item.Error, Message: item.Message})
			continue
		}
		result.Results[index].EventResult = wireEventResult{Event: item.Event, Run: item.Run, Step: item.Step, Wait: item.Wait}.EventResult()
		result.Allocated += result.Results[index].Allocated
	}
	if r.Allocated != nil {
		result.Allocated = *r.Allocated
	}
	return result
}

// rpcCreateRun answers an events.create of a run_created: it creates the run
// the event's data describes, under a new ID when input names none.
func rpcCreateRun(ctx context.Context, world worlds.World, input worlds.EventsCreateParams) ([]byte, error) {
	run, err := worlds.NewEventRunCreatedRequest(input.RunID, input.Event)
	if err != nil {
		return nil, err
	}
	if run.RunID == "" {
		run.RunID = worlds.NewRunID()
	}
	value, err := world.EventsCreateRun(ctx, run)
	if err != nil {
		return nil, err
	}
	result, err := rpcEventResult(ctx, world, run.RunID, "", value)
	if err != nil {
		return nil, err
	}
	return encodeEventsRPC(&result)
}

// encodeEventsRPC encodes the output value points to, with its events'
// data as the RPC carries it.
func encodeEventsRPC(value any) ([]byte, error) {
	if err := toWireEvents(value); err != nil {
		return nil, err
	}
	return encodeRPC(value)
}

// rpcEventResult reads the committed event of result and the entity it
// created or changed.
func rpcEventResult(ctx context.Context, world worlds.World, runID worlds.RunID, correlationID string, result worlds.EventResult) (wireEventResult, error) {
	if result.EventID == "" {
		// An event accepted without appending, such as a run_started of a
		// running run, is answered with the run alone.
		value := wireEventResult{Allocated: &result.Allocated, LockHandoffs: result.LockHandoffs, LockTick: result.LockTick, MaxEvents: result.MaxEvents}
		run, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: runID})
		if err != nil {
			return wireEventResult{}, err
		}
		value.Run = &run
		if result.Events != nil {
			hasMore := result.HasMore
			value.Events, value.HasMore = result.Events, &hasMore
		}
		return value, nil
	}
	value := wireEventResult{Event: result.Event, Run: result.Run, Step: result.Step, Hook: result.Hook, Wait: result.Wait, StepCreated: result.StepCreated, Allocated: &result.Allocated, LockHandoffs: result.LockHandoffs, LockTick: result.LockTick, MaxEvents: result.MaxEvents}
	if result.Event == nil {
		// The World answered with the event's ID alone, so the event and the
		// entity it changed are read.
		event, err := world.EventsGet(ctx, worlds.EventsGetParams{RunID: runID, EventID: result.EventID})
		if err != nil {
			return wireEventResult{}, err
		}
		value.Event = &event
		if value.Run, value.Step, err = eventEntity(ctx, world, event, correlationID, result.Step); err != nil {
			return wireEventResult{}, err
		}
	}
	if result.Events != nil {
		hasMore := result.HasMore
		value.Events, value.HasMore = result.Events, &hasMore
	}
	return value, nil
}

// eventEntity reads the run that a run event changed, or the step that a step
// event changed. step, when set, is the step the World already returned.
func eventEntity(ctx context.Context, world worlds.World, event worlds.Event, correlationID string, step *worlds.Step) (*worlds.Run, *worlds.Step, error) {
	switch event.EventType {
	case worlds.EventTypeRunCreated, worlds.EventTypeRunStarted, worlds.EventTypeRunCompleted, worlds.EventTypeRunFailed, worlds.EventTypeRunCancelled, worlds.EventTypeAttrSet:
		run, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: event.RunID})
		if err != nil {
			return nil, nil, err
		}
		return &run, nil, nil
	case worlds.EventTypeStepCreated, worlds.EventTypeStepStarted, worlds.EventTypeStepCompleted, worlds.EventTypeStepFailed, worlds.EventTypeStepRetrying:
		if step != nil {
			return nil, step, nil
		}
		value, err := world.StepsGet(ctx, worlds.StepsGetParams{RunID: event.RunID, StepID: worlds.StepID(correlationID)})
		if err != nil {
			return nil, nil, err
		}
		return nil, &value, nil
	}
	return nil, nil, nil
}

// rpcEventBatch appends a batch and reports each event's outcome: the
// committed event and the entity it changed, or the status and error code a
// single events.create would have failed with.
func rpcEventBatch(ctx context.Context, world worlds.World, input worlds.EventsCreateBatchParams) (wireEventBatchResult, error) {
	batch, err := world.EventsCreateBatch(ctx, input)
	if err != nil {
		return wireEventBatchResult{}, err
	}
	value := wireEventBatchResult{Results: make([]wireBatchEventResult, len(batch.Results)), Allocated: &batch.Allocated}
	if batch.Events != nil {
		more := batch.HasMore
		value.Events, value.HasMore = batch.Events, &more
	}
	for index, item := range batch.Results {
		if item.Err != nil {
			failure := newRPCError(item.Err)
			value.Results[index] = wireBatchEventResult{Status: rpcErrorStatus(failure.Code), Error: failure.Code, Message: failure.Message}
			continue
		}
		event, err := rpcEventResult(ctx, world, input.RunID, input.Events[index].CorrelationID, item.EventResult)
		if err != nil {
			return wireEventBatchResult{}, err
		}
		value.Results[index] = wireBatchEventResult{Status: http.StatusOK, Event: event.Event, Run: event.Run, Step: event.Step, Wait: event.Wait}
	}
	return value, nil
}

// rpcErrorStatus returns the HTTP status reported for an RPC error code.
func rpcErrorStatus(code string) int {
	switch code {
	case "not_found":
		return http.StatusNotFound
	case "invalid_argument":
		return http.StatusBadRequest
	case "conflict":
		return http.StatusConflict
	case "unimplemented":
		return http.StatusNotImplemented
	case "resource_exhausted":
		return http.StatusTooManyRequests
	case "too_early":
		return http.StatusTooEarly
	}
	return http.StatusInternalServerError
}

func newRPCError(err error) *wireError {
	for index, kind := range rpcErrors {
		details, ok := kind.find(err)
		if !ok {
			continue
		}
		failure := &wireError{Code: kind.code, Message: err.Error(), Sentinel: kind.name, Details: details}
		for _, other := range rpcErrors[index+1:] {
			if details, ok := other.find(err); ok {
				failure.Also = append(failure.Also, rpcFailureKind{Sentinel: other.name, Details: details})
			}
		}
		if conflict, ok := errors.AsType[*worlds.HookConflictError](err); ok {
			failure.ConflictingRunID = conflict.RunID
		}
		if throttle, ok := errors.AsType[*worlds.ThrottleError](err); ok {
			failure.RetryAfter = throttle.After
		}
		if early, ok := errors.AsType[*worlds.TooEarlyError](err); ok {
			failure.RetryAfter = early.RetryAfter
		}
		return failure
	}
	var rpcVersionMismatch rpcVersionMismatchError
	if errors.Is(err, errRPCInvalidInput) || errors.As(err, &rpcVersionMismatch) {
		return &wireError{Code: "invalid_argument", Message: err.Error()}
	}
	return &wireError{Code: "internal", Message: err.Error()}
}

func decodeRPC[T any](raw cbor.RawMessage) (T, error) {
	var value T
	if len(raw) == 0 {
		return value, fmt.Errorf("%w: missing input", errRPCInvalidInput)
	}
	// Maps decode with string keys, as JSON encodes them.
	if err := genericDecoding.Unmarshal(raw, &value); err != nil {
		return value, fmt.Errorf("%w: decode input: %w", errRPCInvalidInput, err)
	}
	return value, nil
}

// rpcEncoding writes times as tagged RFC 3339 strings with nanoseconds, so
// JavaScript clients decode them as Dates and Go clients keep full precision.
var rpcEncoding = func() cbor.EncMode {
	mode, err := cbor.EncOptions{Time: cbor.TimeRFC3339Nano, TimeTag: cbor.EncTagRequired}.EncMode()
	if err != nil {
		panic(err)
	}
	return mode
}()

// analyticsRPC decodes an analytics call's input, calls read, and encodes
// its result.
func analyticsRPC[In, Out any](ctx context.Context, raw cbor.RawMessage, read func(context.Context, In) (Out, error)) (cbor.RawMessage, error) {
	input, err := decodeRPC[In](raw)
	if err != nil {
		return nil, err
	}
	value, err := read(ctx, input)
	if err != nil {
		return nil, err
	}
	return encodeRPC(value)
}

func encodeRPC(value any) (cbor.RawMessage, error) {
	encoded, err := marshalRPC(value)
	return cbor.RawMessage(encoded), err
}
