package core

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/internal/devalue"
	"github.com/eriicafes/go-workflow/worlds"
)

type cancelContextKey struct{}

type cancellationContext struct {
	context.Context
	refs   []cancellationReference
	cancel context.CancelCauseFunc
}

// cancellationReference is the durable identity of a cancellation context:
// its system hook, and the hook's token, abrt_ and an ID, which names the
// stream that notifies running steps. Steps receive it in their input's
// closureVars, not as an argument.
type cancellationReference struct {
	HookID    worlds.HookID `json:"hookId"`
	Token     string        `json:"token"`
	CanCancel bool          `json:"canCancel,omitempty"`
}

// stream returns the name of the stream that notifies running steps of the
// cancellation: strm_, the token's ID, and _system_abort.
func (r cancellationReference) stream() string {
	return "strm_" + strings.TrimPrefix(r.Token, "abrt_") + "_system_abort"
}

// cancellationData is a cancellation's hook payload and stream chunk:
// its cause, as an Error.
type cancellationData struct {
	Cause error `json:"cause,omitempty"`
}

type cancelContextInput struct {
	Reference cancellationReference `json:"reference"`
	Cause     error                 `json:"cause"`
}

// cancelStepName is the name the built-in step that cancels a context runs
// under. Every Runtime registers it.
var cancelStepName = worlds.StepName(CancelContext)

// cancelStepRunner is the built-in step that cancels a context.
var cancelStepRunner = worlds.NewStepRunner(cancelStepName, 3, func(ctx context.Context, input []byte) ([]byte, error) {
	var args StepArgs[cancelContextInput]
	if err := devalue.Unmarshal(input, &args); err != nil {
		return nil, worlds.FatalError{Cause: fmt.Errorf("workflow: decode step input: %w", err)}
	}
	data, err := CancelContext(ctx, args.Args[0].Reference, args.Args[0].Cause)
	if err != nil {
		return nil, err
	}
	return devalue.Marshal(data)
})

// NewCancelContext creates a durable workflow cancellation context with hook
// and stream backing. It draws an ID from the run's seed for the hook's token,
// abrt_ and the ID, and then the hook's ID, as the SDK's AbortController does.
func NewCancelContext(ctx context.Context, execution *Execution) (context.Context, func(error) error, error) {
	token := "abrt_" + execution.ULID()
	hook := DurableHook(DurableHookOptions{Execution: execution, Token: token, System: true})
	if hook.Err != nil {
		return nil, nil, hook.Err
	}
	local, cancel := context.WithCancelCause(ctx)
	refs := CancellationReferences(ctx)
	for i := range refs {
		refs[i].CanCancel = false
	}
	ref := cancellationReference{HookID: hook.HookID, Token: token, CanCancel: true}
	refs = append(refs, ref)
	execution.OnAdvance(func() {
		for _, payload := range execution.Hook(ref.HookID).Payloads {
			var data cancellationData
			if execution.DecodePayload(payload, &data) == nil && data.Cause != nil {
				cancel(data.Cause)
				return
			}
		}
	})

	state := &cancellationContext{Context: local, refs: refs, cancel: cancel}
	cancelCtx := context.WithValue(state, cancelContextKey{}, state)
	return cancelCtx, func(cause error) error {
		if cause == nil {
			cause = context.Canceled
		}
		input := cancelContextInput{Reference: ref, Cause: worlds.NewError(cause)}
		// The step is declared outside the context it cancels.
		stepCtx := context.WithValue(execution.Context(), cancelContextKey{}, (*cancellationContext)(nil))
		outcome := DurableInlineStep[cancelContextInput, cancellationData](stepCtx, DurableInlineStepOptions{
			Execution: execution,
			Name:      cancelStepName,
		}, input)
		if outcome.Err != nil {
			return outcome.Err
		}
		for !execution.Settled(string(outcome.StepID)) {
			execution.Wait()
		}
		data, err := StepOutcome[cancellationData](execution, outcome.StepID)
		if err != nil {
			return err
		}
		cancel(data.Cause)
		execution.advanced()
		return nil
	}, nil
}

// CancelContext persists an idempotent cancellation and notifies running
// steps. It runs in a step.
func CancelContext(ctx context.Context, ref cancellationReference, cause error) (cancellationData, error) {
	execution, ok := ExecutionFromContext(ctx)
	if !ok {
		return cancellationData{}, fmt.Errorf("workflow: CancelContext runs in a step")
	}
	world := execution.World()
	run := execution.Run()
	stream := ref.stream()
	keys, err := execution.Keys()
	if err != nil {
		return cancellationData{}, err
	}

	data, err := readCancellation(ctx, execution, keys, ref)
	if err != nil {
		return cancellationData{}, err
	}
	if data.Cause == nil {
		payload, err := worlds.EncodePayload(cancellationData{Cause: worlds.NewError(cause)}, worlds.PayloadOptions{Keys: keys})
		if err != nil {
			return cancellationData{}, err
		}
		encoded, err := worlds.EncodeHookReceived(payload, run.WorkflowName)
		if err != nil {
			return cancellationData{}, err
		}
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: run.RunID, Event: worlds.EventsCreateEvent{EventType: worlds.EventTypeHookReceived, CorrelationID: string(ref.HookID), Data: encoded}}); err != nil {
			return cancellationData{}, err
		}
		// Concurrent requests may both append, but the earliest committed
		// cause wins. Read after the append before publishing anything to
		// the stream.
		data, err = readCancellation(ctx, execution, keys, ref)
		if err != nil {
			return cancellationData{}, err
		}
	}
	if state, ok := ctx.Value(cancelContextKey{}).(*cancellationContext); ok && state != nil && state.cancel != nil {
		state.cancel(data.Cause)
	}
	frame, err := worlds.EncodeStreamFrame(data, keys, nil)
	if err != nil {
		return cancellationData{}, err
	}
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteInput{RunID: run.RunID, Name: stream, Chunk: frame}); err != nil {
		info, infoErr := world.StreamsGetInfo(ctx, worlds.StreamsGetInfoInput{RunID: run.RunID, Name: stream})
		if infoErr != nil || !info.Done {
			return cancellationData{}, err
		}
	}
	if err := world.StreamsClose(ctx, worlds.StreamsCloseInput{RunID: run.RunID, Name: stream}); err != nil {
		return cancellationData{}, err
	}
	queue, err := worlds.RunDelivery(ctx, world, run.RunID)
	if err != nil {
		return cancellationData{}, err
	}
	_, err = worlds.QueueMessage(ctx, world, queue)
	return data, err
}

// streamCancellation returns the cause a cancellation stream chunk holds, or
// nil.
func streamCancellation(keys *worlds.RunKeys, chunk []byte) error {
	payloads, err := worlds.SplitStreamFrames(chunk)
	if err != nil {
		return nil
	}
	for _, payload := range payloads {
		var data cancellationData
		if worlds.DecodePayload(payload, keys, &data) == nil && data.Cause != nil {
			return data.Cause
		}
	}
	return nil
}

// CancellationReferences copies the cancellation context identities carried by ctx.
func CancellationReferences(ctx context.Context) []cancellationReference {
	state, _ := ctx.Value(cancelContextKey{}).(*cancellationContext)
	if state == nil {
		return nil
	}
	return append([]cancellationReference(nil), state.refs...)
}

// CombineCancelContexts keeps ctx's values and combines its cancellation with
// sources. Workflow cancellation is delivered as the replay applies jobs.
func CombineCancelContexts(ctx context.Context, execution *Execution, sources ...context.Context) context.Context {
	if len(sources) == 0 {
		return ctx
	}
	local, cancel := context.WithCancelCause(ctx)
	refs := CancellationReferences(ctx)
	for _, source := range sources {
		refs = append(refs, CancellationReferences(source)...)
	}
	for i := range refs {
		refs[i].CanCancel = false
	}
	execution.OnAdvance(func() {
		for _, source := range sources {
			if source.Err() != nil {
				cancel(context.Cause(source))
				return
			}
		}
	})

	state := &cancellationContext{Context: local, refs: refs, cancel: cancel}
	return context.WithValue(state, cancelContextKey{}, state)
}

// readCancellation returns the first committed cancellation cause.
func readCancellation(ctx context.Context, execution *Execution, keys *worlds.RunKeys, ref cancellationReference) (cancellationData, error) {
	cursor := ""
	for {
		page, err := execution.World().EventsListByCorrelationID(ctx, worlds.EventsListByCorrelationIDInput{RunID: execution.Run().RunID, CorrelationID: string(ref.HookID), Pagination: worlds.Pagination{Cursor: cursor}})
		if err != nil {
			return cancellationData{}, err
		}
		for _, event := range page.Data {
			if event.EventType != worlds.EventTypeHookReceived {
				continue
			}
			var data cancellationData
			if worlds.DecodePayload(worlds.DecodeHookReceived(event.Data), keys, &data) == nil && data.Cause != nil {
				return data, nil
			}
		}
		if !page.HasMore {
			return cancellationData{}, nil
		}
		cursor = page.Cursor
	}
}

// stepCancellations returns the cancellation contexts a step's input names
// in its closureVars.
func stepCancellations(input []byte) []cancellationReference {
	var args struct {
		ClosureVars *stepClosure `json:"closureVars"`
	}
	if devalue.Unmarshal(input, &args) != nil || args.ClosureVars == nil {
		return nil
	}
	return args.ClosureVars.Cancellations
}

// stepCancelContext subscribes a running attempt to its cancellation
// streams. stop releases the readers without cancelling the workflow's
// cancellation contexts.
func stepCancelContext(ctx context.Context, execution *Execution, refs []cancellationReference) (context.Context, func(), error) {
	if len(refs) == 0 {
		return ctx, func() {}, nil
	}
	keys, err := execution.Keys()
	if err != nil {
		return nil, nil, err
	}
	local, cancel := context.WithCancelCause(ctx)
	state := &cancellationContext{Context: local, refs: refs, cancel: cancel}
	cancelCtx := context.WithValue(state, cancelContextKey{}, state)
	readerCtx, stop := context.WithCancel(execution.Context())
	runID := execution.Run().RunID

	var wg sync.WaitGroup
	for _, ref := range refs {
		stream := ref.stream()
		page, err := execution.World().StreamsGetChunks(readerCtx, worlds.StreamsGetChunksInput{RunID: runID, Name: stream})
		if err != nil {
			stop()
			wg.Wait()
			return nil, nil, err
		}
		for _, chunk := range page.Data {
			if cause := streamCancellation(keys, chunk.Data); cause != nil {
				cancel(cause)
			}
		}
		if page.Done {
			cancel(context.Canceled)
			continue
		}
		cursor := page.Cursor
		wg.Go(func() {
			for readerCtx.Err() == nil {
				page, err := execution.World().StreamsGetChunks(readerCtx, worlds.StreamsGetChunksInput{RunID: runID, Name: stream, Cursor: cursor, Wait: time.Second})
				if err != nil {
					if readerCtx.Err() != nil {
						return
					}
					timer := time.NewTimer(time.Second)
					select {
					case <-readerCtx.Done():
						return
					case <-timer.C:
					}
					continue
				}
				for _, chunk := range page.Data {
					if cause := streamCancellation(keys, chunk.Data); cause != nil {
						cancel(cause)
						return
					}
				}
				if page.Done {
					cancel(context.Canceled)
					return
				}
				cursor = page.Cursor
				if page.RetryAfter > 0 {
					timer := time.NewTimer(page.RetryAfter)
					select {
					case <-readerCtx.Done():
						return
					case <-timer.C:
					}
				}
			}
		})
	}
	return cancelCtx, func() { stop(); wg.Wait() }, nil
}
