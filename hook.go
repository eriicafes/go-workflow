package workflow

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"time"

	"github.com/eriicafes/go-workflow/internal/devalue"
	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
	"go.opentelemetry.io/otel/attribute"
)

// HookOptions holds the options to DefineHook and CreateHook.
type HookOptions struct {
	// Token is the hook token callers pass to ResumeHook. When empty, a
	// token is generated at creation and kept across replays.
	Token string
	// MinRetention reserves the token until creation time plus this duration,
	// including after run completion. Explicit Dispose releases it immediately.
	MinRetention time.Duration
	// Force takes the token over from another run's active hook instead of
	// failing with a *HookConflictError. Awaiting the displaced hook returns
	// a *HookForceClaimedError.
	Force bool
	// Metadata is recorded with the hook, encoded as a payload, for callers
	// that look the hook up by its token. A nil Metadata records none.
	Metadata any
}

// HookDefinition is a hook declared with DefineHook but not yet created in a
// run.
type HookDefinition[T any] struct {
	token        string
	minRetention time.Duration
	force        bool
	metadata     any
}

// DefineHook declares a hook that receives a payload of type T. The last of
// options applies. An empty token is generated when the handle is created.
func DefineHook[T any](options ...HookOptions) HookDefinition[T] {
	option := HookOptions{}
	if len(options) != 0 {
		option = options[len(options)-1]
	}
	return HookDefinition[T]{token: option.Token, minRetention: option.MinRetention, force: option.Force, metadata: option.Metadata}
}

// Create creates a hook in workflow context, as the Workflow SDK's
// createHook does: the run records it when the workflow next waits, and its
// payloads arrive in log order. Use GetConflict to wait for its token before
// starting work that depends on it. Outside workflow context, the handle
// reports ErrNoWorkflow when used.
func (d HookDefinition[T]) Create(ctx context.Context) *Hook[T] {
	execution, ok := workflowExecutionFromContext(ctx)
	if !ok {
		return &Hook[T]{err: noWorkflow("HookDefinition.Create", inWorkflowCode)}
	}
	hook := &Hook[T]{token: d.token, force: d.force, executionState: execution}
	var metadata []byte
	if d.metadata != nil {
		encoded, err := execution.EncodePayload(d.metadata)
		if err != nil {
			hook.err = fmt.Errorf("workflow: encode hook metadata: %w", err)
			return hook
		}
		metadata = encoded
	}
	hook.create(runtime.DurableHookOptions{Execution: execution, Token: d.token, Metadata: metadata, MinRetention: d.minRetention, Force: d.force})
	return hook
}

// CreateHook creates a hook for payloads of type T. It is DefineHook
// followed by Create.
func CreateHook[T any](ctx context.Context, options ...HookOptions) *Hook[T] {
	return DefineHook[T](options...).Create(ctx)
}

// Hook receives repeated typed payloads addressed by its token.
type Hook[T any] struct {
	token string
	id    worlds.HookID
	// force reports that the hook asked for a forced claim.
	force bool
	// consumed counts the payloads Next has taken.
	consumed       int
	disposed       bool
	executionState *runtime.Execution
	err            error
	// ClaimedFrom identifies the previous owner of a force-claimed token,
	// when the World reported it.
	ClaimedFrom *worlds.HookClaimedFrom
}

func (h *Hook[T]) create(options runtime.DurableHookOptions) {
	result := runtime.DurableHook(options)
	h.id, h.token, h.err = result.HookID, result.Token, result.Err
}

// ID returns the hook ID.
func (h *Hook[T]) ID() string {
	return string(h.id)
}

// Token returns the hook token.
func (h *Hook[T]) Token() string {
	return h.token
}

// settlementID returns the ID of the job that settles the hook's next
// outcome: its conflict, its next payload, or the loss of its token.
func (h *Hook[T]) settlementID() (string, bool) {
	if h.executionState == nil || h.err != nil || h.id == "" {
		return "", false
	}
	state := h.executionState.Hook(h.id)
	switch {
	case state.Conflict != "":
		return runtime.HookCreationID(h.id), true
	case len(state.Payloads) > h.consumed:
		return runtime.HookPayloadID(h.id, h.consumed+1), true
	case state.ClaimedBy != nil:
		return runtime.HookClaimedID(h.id), true
	}
	return "", false
}

// outcome returns whether the hook's next outcome has arrived, and its
// error when it is not a payload.
func (h *Hook[T]) outcome() (bool, error) {
	state := h.executionState.Hook(h.id)
	switch {
	case state.Conflict != "" && h.force && state.ForceUnsupported != "":
		return true, FatalError(errors.New(state.ForceUnsupported))
	case state.Conflict != "":
		return true, &worlds.HookConflictError{Token: h.token, RunID: state.Conflict}
	case len(state.Payloads) > h.consumed:
		return true, nil
	case state.ClaimedBy != nil:
		return true, &worlds.HookForceClaimedError{Token: h.token, RunID: state.ClaimedBy.RunID, HookID: state.ClaimedBy.HookID}
	}
	return false, nil
}

func (h *Hook[T]) done(ctx context.Context) (bool, error, error) {
	execution, ok := workflowExecutionFromContext(ctx)
	if !ok {
		return false, nil, noWorkflow("Hook.Next", inWorkflowCode)
	}
	if h.executionState != execution {
		if h.err != nil {
			return false, nil, h.err
		}
		return false, nil, ErrHookNotRegistered
	}
	if h.disposed {
		return true, ErrHookNotActive, nil
	}
	if h.err != nil {
		return true, h.err, nil
	}
	settled, err := h.outcome()
	return settled, err, nil
}

// Next waits for and consumes one payload. A disposed or displaced hook
// returns an error, after the payloads received before takeover.
// A conflicting token returns a *HookConflictError.
func (h *Hook[T]) Next(ctx context.Context) (T, error) {
	var zero T
	if _, err := Select(ctx, h); err != nil {
		return zero, err
	}
	payloads := h.executionState.Hook(h.id).Payloads
	payload := payloads[h.consumed]
	// A payload that fails to decode is still consumed, so the next call
	// moves on to the payload after it.
	h.consumed++
	var value T
	if err := h.executionState.DecodePayload(payload, &value); err != nil {
		return zero, fmt.Errorf("workflow: decode hook value: %w", err)
	}
	return value, nil
}

// Values yields successive payloads, stopping after an error or a range break.
// Ending iteration does not dispose the hook.
func (h *Hook[T]) Values(ctx context.Context) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		for {
			value, err := h.Next(ctx)
			if !yield(value, err) || err != nil {
				return
			}
		}
	}
}

// GetConflict waits until the run records the hook's claim of its token,
// without waiting for a payload. It returns the conflicting owner, or nil on
// success.
func (h *Hook[T]) GetConflict(ctx context.Context) (*Run[any], error) {
	execution, ok := workflowExecutionFromContext(ctx)
	if !ok {
		return nil, noWorkflow("Hook.GetConflict", inWorkflowCode)
	}
	if h.executionState != execution {
		if h.err != nil {
			return nil, h.err
		}
		return nil, ErrHookNotRegistered
	}
	if h.disposed {
		return nil, ErrHookNotActive
	}
	if h.err != nil {
		return nil, h.err
	}
	if !execution.Hook(h.id).Created {
		runtime.AwaitHookCreation(execution, h.id)
		for !execution.Hook(h.id).Created {
			execution.Wait()
		}
	}
	conflict := execution.Hook(h.id).Conflict
	if conflict == "" {
		return nil, nil
	}
	return GetRun[any](ctx, string(conflict))
}

// Dispose durably deactivates the hook and releases its token.
// It may be deferred and panics on failure.
func (h *Hook[T]) Dispose(ctx context.Context) {
	execution, ok := workflowExecutionFromContext(ctx)
	if !ok {
		panic(noWorkflow("Hook.Dispose", inWorkflowCode))
	}
	if h.executionState != execution {
		if h.err != nil {
			panic(h.err)
		}
		panic(ErrHookNotRegistered)
	}
	if execution.IsSuspended() || h.disposed || h.err != nil {
		return
	}
	runtime.DurableDisposeHook(execution, h.id)
	h.disposed = true
}

// GetHook looks up the active hook with token using the Client in ctx. It
// returns false when no active hook has the token. The returned Hook only
// reports identity and claim metadata, and it cannot be awaited. In workflow
// context it returns ErrNotInStep.
func GetHook[T any](ctx context.Context, token string) (*Hook[T], bool, error) {
	if _, ok := workflowExecutionFromContext(ctx); ok {
		return nil, false, inWorkflow("GetHook")
	}
	client, err := clientFromContext(ctx)
	if err != nil {
		return nil, false, err
	}
	hook, err := client.HooksGetByToken(ctx, worlds.HooksGetByTokenParams{Token: token})
	if err != nil {
		if _, ok := errors.AsType[*worlds.HookNotFoundError](err); ok {
			return nil, false, nil
		}
		return nil, false, err
	}
	return &Hook[T]{token: token, id: hook.HookID, ClaimedFrom: hook.ClaimedFrom}, true, nil
}

// ResumeHook resumes the active hook with token, sending value as its
// payload, and queues a delivery so its run resumes. The payload is sealed
// to the run's public key when its payloads are encrypted, so the caller
// cannot read the run back. It uses the Client in ctx and returns
// a *HookNotFoundError when no active hook has the token.
// In workflow context it returns ErrNotInStep.
//
// A reader of another run's stream in value names a copy of the stream in
// the hook's run, and a reader made with ReaderFrom or ReaderFromBytes a
// stream its source is piped into, as the Workflow SDK's resumeHook pipes a
// ReadableStream: ResumeHook waits until each is copied or piped, so until
// a copied stream is closed, before it sends the payload. A reader of the
// hook's run keeps naming its stream.
func ResumeHook[T any](ctx context.Context, token string, value T) error {
	return resumeHook(ctx, token, value, worlds.NewResumeID())
}

// resumeHook resumes the hook with token as one logical resume, resumeID,
// in a hook.resume span that links to the trace the hook's run was started
// in.
func resumeHook[T any](ctx context.Context, token string, value T, resumeID string) (err error) {
	if _, ok := workflowExecutionFromContext(ctx); ok {
		return inWorkflow("ResumeHook")
	}
	client, err := clientFromContext(ctx)
	if err != nil {
		return err
	}
	ctx, span := runtime.StartHookResumeSpan(ctx, token)
	defer func() { runtime.EndHookResumeSpan(span, err) }()
	span.SetAttributes(attribute.String("workflow.hook.resume_id", resumeID))
	hook, err := client.HooksGetByToken(ctx, worlds.HooksGetByTokenParams{Token: token})
	if err != nil {
		return err
	}
	runtime.TraceHookResume(span, hook)
	options, err := worlds.HookPayloadOptions(ctx, client, hook)
	if err != nil {
		return err
	}
	// Readers of other runs' streams, and readers made of sources, name new
	// streams of the hook's run, piped before the payload is sent, as the
	// Workflow SDK's resumeHook finishes its stream uploads before it
	// records the payload.
	streams := &payloadStreams{runID: hook.RunID}
	text, err := devalue.MarshalContext(withPayloadStreams(ctx, streams), value)
	if err != nil {
		streams.notPiped()
		return fmt.Errorf("workflow: encode hook payload: %w", err)
	}
	payload, err := worlds.EncodeDevaluePayload(text, options)
	if err != nil {
		streams.notPiped()
		return fmt.Errorf("workflow: encode hook payload: %w", err)
	}
	publicKey := options.SealTo
	if publicKey == nil && options.Keys != nil {
		publicKey = options.Keys.PublicKey
	}
	if err := streams.pipe(ctx, client, hook.RunID, publicKey); err != nil {
		return fmt.Errorf("workflow: pipe hook payload streams: %w", err)
	}
	runtime.ResumesHookOf(ctx, hook.RunID)
	return client.HooksResume(ctx, worlds.ClientHooksResumeParams{Token: token, Data: payload, ResumeID: resumeID})
}

// ResumeHookWithRetries attempts ResumeHook up to attempts times, waiting
// interval between attempts while it returns a *HookNotFoundError. The first attempt
// is immediate. Use it when a run may not have registered its hook yet, such as
// right after Start. It stops when ctx is done and rejects workflow context
// with ErrNotInStep.
func ResumeHookWithRetries[T any](ctx context.Context, token string, value T, attempts int, interval time.Duration) error {
	if _, ok := workflowExecutionFromContext(ctx); ok {
		return inWorkflow("ResumeHookWithRetries")
	}
	if attempts <= 0 {
		return &HookNotFoundError{Token: token}
	}
	// Every attempt is the same resume, so one that recorded its payload
	// without answering records nothing more.
	resumeID := worlds.NewResumeID()
	for attempt := range attempts {
		err := resumeHook(ctx, token, value, resumeID)
		if _, ok := errors.AsType[*HookNotFoundError](err); !ok {
			return err
		}
		if attempt == attempts-1 {
			return err
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
	}
	return &HookNotFoundError{Token: token}
}

// NewHookToken returns a random 21-character hook token.
func NewHookToken() string { return worlds.NewHookToken() }
