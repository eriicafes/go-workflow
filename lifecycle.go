package workflow

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
)

// LifecycleHooks are handlers of runs finishing, registered with
// RegisterLifecycleHooks. Either may be nil.
type LifecycleHooks struct {
	// OnRunCompleted is called when a run completes.
	OnRunCompleted func(ctx context.Context, params RunCompletedHookParams)
	// OnRunFailed is called when a run fails, after any retries.
	OnRunFailed func(ctx context.Context, params RunFailedHookParams)
}

// RunCompletedHookParams describes a run that completed.
type RunCompletedHookParams struct {
	// WorkflowName is the run's workflow.
	WorkflowName string
	// Run is the run. Its methods read the World only when called.
	Run *Run[any]
}

// RunFailedHookParams describes a run that failed.
type RunFailedHookParams struct {
	// WorkflowName is the run's workflow.
	WorkflowName string
	// Run is the run. Its methods read the World only when called.
	Run *Run[any]
	// Error is the run's failure: its ErrorCode, such as USER_ERROR, and
	// the error it failed with as its Cause, as Run.Value returns it.
	Error *RunFailedError
}

// lifecycleHooks holds the registered hooks, in registration order.
var lifecycleHooks struct {
	sync.Mutex
	list []*LifecycleHooks
}

// RegisterLifecycleHooks registers hooks for every run that finishes in
// this process, and returns a function that unregisters them. Register them
// at startup, before the process executes deliveries, and never in a
// workflow or step.
//
// A hook is called only by the process whose delivery recorded the run's
// end: a run cancelled elsewhere, or one that ended in another process, calls
// none. Hooks run after the delivery, in their own goroutine, one after the
// other in registration order, and cannot change the run's outcome. A hook
// that panics is logged, and the next one runs. They are not retried, so the
// run's events remain its record. Registering the same hooks twice calls
// them twice.
func RegisterLifecycleHooks(hooks LifecycleHooks) (unregister func()) {
	registered := &hooks
	lifecycleHooks.Lock()
	lifecycleHooks.list = append(lifecycleHooks.list, registered)
	lifecycleHooks.Unlock()
	return func() {
		lifecycleHooks.Lock()
		defer lifecycleHooks.Unlock()
		for index, value := range lifecycleHooks.list {
			if value == registered {
				lifecycleHooks.list = append(lifecycleHooks.list[:index:index], lifecycleHooks.list[index+1:]...)
				return
			}
		}
	}
}

func init() {
	runtime.RunEnded = runEnded
}

// runEnded calls the registered hooks of end's kind in a goroutine.
func runEnded(ctx context.Context, world worlds.World, end runtime.RunEnd) {
	lifecycleHooks.Lock()
	var handlers []*LifecycleHooks
	for _, hooks := range lifecycleHooks.list {
		if (end.Status == StatusCompleted && hooks.OnRunCompleted != nil) || (end.Status == StatusFailed && hooks.OnRunFailed != nil) {
			handlers = append(handlers, hooks)
		}
	}
	lifecycleHooks.Unlock()
	if len(handlers) == 0 {
		return
	}
	go func() {
		client := NewClient(world)
		run := &Run[any]{id: end.RunID, client: client}
		var failure *RunFailedError
		if end.Status == StatusFailed {
			failure = &RunFailedError{RunID: end.RunID, ErrorCode: end.ErrorCode, Cause: runEndCause(ctx, client, end)}
		}
		for _, hooks := range handlers {
			callLifecycleHook(ctx, end, func() {
				if failure != nil {
					hooks.OnRunFailed(ctx, RunFailedHookParams{WorkflowName: end.WorkflowName, Run: run, Error: failure})
				} else {
					hooks.OnRunCompleted(ctx, RunCompletedHookParams{WorkflowName: end.WorkflowName, Run: run})
				}
			})
		}
	}()
}

// runEndCause returns the error a failed run recorded, decrypted with its
// key.
func runEndCause(ctx context.Context, client Client, end runtime.RunEnd) error {
	run, err := client.RunsGet(ctx, worlds.RunsGetParams{RunID: end.RunID, ResolveData: worlds.ResolveDataNone})
	if err != nil {
		return fmt.Errorf("workflow: read error of run %s: %w", end.RunID, err)
	}
	keys, err := client.RunKeys(ctx, worlds.RunKeysParams{RunID: end.RunID, DeploymentID: run.DeploymentID})
	if err != nil {
		return fmt.Errorf("workflow: read keys of run %s: %w", end.RunID, err)
	}
	return worlds.DecodeErrorPayload(end.Error, keys)
}

// callLifecycleHook calls hook, logging a panic.
func callLifecycleHook(ctx context.Context, end runtime.RunEnd, hook func()) {
	defer func() {
		if recovered := recover(); recovered != nil {
			slog.ErrorContext(ctx, "workflow: lifecycle hook panicked", "runId", end.RunID, "workflowName", end.WorkflowName, "status", end.Status, "panic", recovered)
		}
	}()
	hook()
}
