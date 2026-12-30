package runtime

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/internal/webhook"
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
func (e *Execution) WriteWebhookResponse(ctx context.Context, request webhook.Request, response webhook.Response) error {
	keys, err := e.Keys()
	if err != nil {
		return err
	}
	return webhook.WriteResponse(ctx, e.world, worlds.RunID(e.run.RunID), request, response, keys)
}

type stepReturnKey struct{}

// stepReturn holds the functions to run when a step function returns.
type stepReturn struct {
	mu    sync.Mutex
	funcs []func() error
	done  bool
}

// run runs the functions registered to run when the step returns, which
// store what its writers buffered, within the drain timeout, as the Workflow
// SDK's settleReleasedStepStreams: past it, it returns the SDK's
// WorkflowRuntimeError and leaves them to finish in the background.
func (r *stepReturn) run() error {
	r.mu.Lock()
	funcs := r.funcs
	r.funcs, r.done = nil, true
	r.mu.Unlock()
	if len(funcs) == 0 {
		return nil
	}
	done := make(chan error, 1)
	go func() {
		var errs []error
		for _, fn := range funcs {
			if err := fn(); err != nil {
				errs = append(errs, err)
			}
		}
		done <- errors.Join(errs...)
	}()
	timeout := stepStreamDrainTimeout()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case err := <-done:
		return err
	case <-timer.C:
		return &worlds.Error{Name: "WorkflowRuntimeError", Message: fmt.Sprintf("Timed out draining step stream writes after %dms", timeout.Milliseconds())}
	}
}

// stepStreamDrainTimeout is how long a step waits for what its writers
// buffered to be stored when it returns: the integer milliseconds, at least
// 1, WORKFLOW_STEP_STREAM_DRAIN_TIMEOUT_MS sets, as the Workflow SDK's
// envNumber reads it, else 30 seconds, the SDK's
// STEP_STREAM_DRAIN_TIMEOUT_MS.
func stepStreamDrainTimeout() time.Duration {
	const fallback = 30 * time.Second
	raw := strings.TrimSpace(os.Getenv("WORKFLOW_STEP_STREAM_DRAIN_TIMEOUT_MS"))
	if raw == "" {
		return fallback
	}
	ms, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsInf(ms, 0) || math.IsNaN(ms) || ms != math.Trunc(ms) {
		return fallback
	}
	return time.Duration(math.Min(math.Max(ms, 1), float64(math.MaxInt64/int64(time.Millisecond)))) * time.Millisecond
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
