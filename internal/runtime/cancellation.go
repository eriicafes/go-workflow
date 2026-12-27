package runtime

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/internal/devalue"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

type cancelContextKey struct{}

type cancellationContext struct {
	context.Context
	refs   []cancellationReference
	cancel context.CancelCauseFunc
}

// cancellationReference identifies a cancellation context by its abort
// controller: its system hook, the hook's token and the stream that tells
// running steps of the abort. Steps receive it in their input's
// closureVars.
type cancellationReference struct {
	HookID    worlds.HookID `json:"hookId"`
	Token     string        `json:"token"`
	Stream    string        `json:"stream"`
	CanCancel bool          `json:"canCancel,omitempty"`
}

// abortPayload is an abort's hook payload and stream frame, as the Workflow
// SDK's AbortController records it. A Reason of nil reads as
// context.Canceled.
type abortPayload struct {
	Aborted bool  `json:"aborted"`
	Reason  error `json:"reason,omitempty"`
}

// NewCancelContext creates a durable workflow cancellation context: an abort
// controller of the native core, which creates its system hook and records
// its cancellation, as the SDK's AbortController does. The first cause
// wins, whether the workflow cancels the context or a step that holds it
// does.
func NewCancelContext(ctx context.Context, execution *Execution) (context.Context, func(error) error, error) {
	reply := execution.command(protocol.Command{CreateAbortController: &protocol.CommandCreateAbortController{}})
	if reply.Rejected != nil {
		return nil, nil, worlds.FatalError{Cause: fmt.Errorf("%s", reply.Rejected.Message)}
	}
	created := reply.AbortControllerCreated
	if created == nil {
		panic(execution.exit(deliveryError{cause: fmt.Errorf("%w: native core created no abort controller", worlds.ErrInternal)}))
	}
	local, cancel := context.WithCancelCause(ctx)
	refs := CancellationReferences(ctx)
	for i := range refs {
		refs[i].CanCancel = false
	}
	ref := cancellationReference{HookID: worlds.HookID(created.HookID), Token: created.Token, Stream: created.StreamName, CanCancel: true}
	refs = append(refs, ref)
	execution.OnAdvance(func() {
		if reason, ok := execution.aborts[string(ref.HookID)]; ok {
			cancel(execution.abortReason(reason))
		}
	})

	state := &cancellationContext{Context: local, refs: refs, cancel: cancel}
	cancelCtx := context.WithValue(state, cancelContextKey{}, state)
	return cancelCtx, func(cause error) error {
		if cause == nil {
			cause = context.Canceled
		}
		reply := execution.command(protocol.Command{Abort: &protocol.CommandAbort{Token: ref.Token, Reason: abortReason(cause)}})
		if reply.Rejected != nil {
			return worlds.FatalError{Cause: fmt.Errorf("%s", reply.Rejected.Message)}
		}
		cancel(cause)
		execution.advanced()
		return nil
	}, nil
}

// CancelContext cancels the cancellation context ref names from step code,
// as the Workflow SDK's step aborts an AbortController it was handed: the
// native core gives the payload, and the step records it before its
// outcome, resuming the controller's hook, then writing the payload to its
// stream and closing it. The step's own context and the steps of this
// process that follow the stream are cancelled at once.
func CancelContext(ctx context.Context, ref cancellationReference, cause error) error {
	execution, ok := ExecutionFromContext(ctx)
	if !ok || execution.step == "" {
		return errors.New("workflow: CancelContext can only be called in a step")
	}
	if cause == nil {
		cause = context.Canceled
	}
	reply := execution.command(protocol.Command{Abort: &protocol.CommandAbort{Token: ref.Token, Reason: abortReason(cause)}})
	if reply.Rejected != nil {
		return worlds.FatalError{Cause: fmt.Errorf("%s", reply.Rejected.Message)}
	}
	record := reply.AbortRecord
	if record == nil {
		return fmt.Errorf("%w: native core did not answer the abort", worlds.ErrInternal)
	}
	if state, ok := ctx.Value(cancelContextKey{}).(*cancellationContext); ok && state != nil && state.cancel != nil {
		state.cancel(cause)
	}
	return recordAbort(ctx, execution, ref.HookID, record)
}

// recordAbort records the abort step code made.
func recordAbort(ctx context.Context, execution *Execution, hookID worlds.HookID, record *protocol.CommandReplyAbortRecord) error {
	execution.wroteToRun.Store(true)
	world := execution.World()
	run := execution.Run()
	keys, err := execution.Keys()
	if err != nil {
		return err
	}
	text, ok := record.Payload.Devalue()
	if !ok {
		return fmt.Errorf("%w: malformed abort payload", worlds.ErrInternal)
	}
	payload, err := worlds.EncodeDevaluePayload(text, worlds.PayloadOptions{Keys: keys})
	if err != nil {
		return err
	}
	data, err := protocol.Marshal(protocol.HookReceivedData{Payload: payload, WorkflowName: run.WorkflowName, Token: record.Token})
	if err != nil {
		return err
	}
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: run.RunID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookReceived, CorrelationID: string(hookID), Data: data}}); err != nil {
		return err
	}
	if record.Wake {
		queue, err := worlds.RunDelivery(ctx, world, run.RunID)
		if err != nil {
			return err
		}
		if _, err := worlds.QueueMessage(ctx, world, queue); err != nil {
			return err
		}
	}
	frame, err := worlds.EncodeDevalueStreamFrame(text, keys, nil)
	if err != nil {
		return err
	}
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: run.RunID, Name: record.StreamName, Chunk: frame}); err != nil {
		// A retry finds the stream closed by the attempt before it.
		info, infoErr := world.StreamsGetInfo(ctx, worlds.StreamsGetInfoParams{RunID: run.RunID, Name: record.StreamName})
		if infoErr != nil || !info.Done {
			return err
		}
		return nil
	}
	return world.StreamsClose(ctx, worlds.StreamsCloseParams{RunID: run.RunID, Name: record.StreamName})
}

// abortReason returns cause as an abort's reason: none for
// context.Canceled, which reads as the SDK's AbortError.
func abortReason(cause error) protocol.EncodedValue {
	if cause == context.Canceled {
		return nil
	}
	return protocol.DevalueValue(EncodeError(worlds.NewError(cause)))
}

// abortReason returns the cause a recorded abort's reason holds.
func (e *Execution) abortReason(reason protocol.EncodedValue) error {
	if len(reason) == 0 {
		return context.Canceled
	}
	var cause error
	if err := e.DecodePayload(reason, &cause); err != nil || cause == nil {
		return context.Canceled
	}
	return cause
}

// streamCancellation returns the cause a cancellation stream chunk holds, or
// nil.
func streamCancellation(keys *worlds.RunKeys, chunk []byte) error {
	payloads, err := worlds.SplitStreamFrames(chunk)
	if err != nil {
		return nil
	}
	for _, payload := range payloads {
		var data abortPayload
		if worlds.DecodePayload(payload, keys, &data) == nil && data.Aborted {
			if data.Reason == nil {
				return context.Canceled
			}
			return data.Reason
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
		stream := ref.Stream
		page, err := execution.World().StreamsGetChunks(readerCtx, worlds.StreamsGetChunksOptions{RunID: runID, Name: stream})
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
				page, err := execution.World().StreamsGetChunks(readerCtx, worlds.StreamsGetChunksOptions{RunID: runID, Name: stream, Cursor: cursor, Wait: time.Second})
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
