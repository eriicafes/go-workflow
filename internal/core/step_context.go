package core

import (
	"context"
	"errors"
	"sync"

	"github.com/eriicafes/go-workflow/worlds/rpc"

	"github.com/eriicafes/go-workflow/worlds"
)

// Keys returns the run's payload keys, which step code writes streams and
// webhook responses with, or nil when the run's payloads are not encrypted.
// The native core seals the payloads it writes itself.
func (e *Execution) Keys() (*worlds.RunKeys, error) {
	e.keysOnce.Do(func() {
		e.keys, e.keysErr = worlds.RunKeysFor(e.ctx, e.world, worlds.RunID(e.run.RunID), e.run.DeploymentID)
	})
	return e.keys, e.keysErr
}

// StreamFrame returns value as a frame of the run's stream, encrypted when
// the run's payloads are. A chunk of bytes is a []byte.
func (e *Execution) StreamFrame(value any) ([]byte, error) {
	keys, err := e.Keys()
	if err != nil {
		return nil, err
	}
	return worlds.EncodeStreamFrame(value, keys, nil)
}

// WriteWebhookResponse writes response as the response to request, a manual
// webhook's request to the run.
func (e *Execution) WriteWebhookResponse(ctx context.Context, request rpc.WebhookRequest, response rpc.WebhookResponse) error {
	keys, err := e.Keys()
	if err != nil {
		return err
	}
	return rpc.WriteWebhookResponse(ctx, e.world, worlds.RunID(e.run.RunID), request, response, keys)
}

type stepReturnKey struct{}

// stepReturn holds the functions to run when a step function returns.
type stepReturn struct {
	mu    sync.Mutex
	funcs []func() error
	done  bool
}

func (r *stepReturn) run() error {
	r.mu.Lock()
	funcs := r.funcs
	r.funcs, r.done = nil, true
	r.mu.Unlock()
	var errs []error
	for _, fn := range funcs {
		if err := fn(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// OnStepReturn registers fn to run when the step function ctx belongs to
// returns, in registration order and before its outcome goes to the native
// core. An error from fn fails a step that would otherwise succeed. It
// reports false, and does not register fn, when ctx is not a running step
// function's context.
func OnStepReturn(ctx context.Context, fn func() error) bool {
	returned, ok := ctx.Value(stepReturnKey{}).(*stepReturn)
	if !ok {
		return false
	}
	returned.mu.Lock()
	defer returned.mu.Unlock()
	if returned.done {
		return false
	}
	returned.funcs = append(returned.funcs, fn)
	return true
}
