package workflow

import (
	"context"
	"fmt"
	"maps"
	"sync"
	"sync/atomic"

	"github.com/eriicafes/go-workflow/worlds"
)

// Registry holds the workflows and steps a World executes. Register adds a
// workflow and RegisterStep a step. A Registry is a worlds.Executor: pass it to
// a World, or to a worker, to execute deliveries with its workflows. The zero
// value is an empty Registry ready to use.
//
// Registered returns the default Registry, the one Register and RegisterStep
// add to when given a nil Registry, and the one the functions marked with
// //workflow: directives register into in a build with the workflow overlay.
type Registry struct {
	runners atomic.Pointer[worlds.RunnerSet]
	// mu serializes changes to runners.
	mu sync.Mutex
}

// defaultRegistry is the Registry Registered returns.
var defaultRegistry = new(Registry)

// Registered returns the default Registry: the workflows and steps registered
// with a nil Registry, including, in a build with the workflow overlay, the
// functions every package of the build marks with //workflow: directives.
func Registered() *Registry {
	return defaultRegistry
}

// Register registers fn as the runner of workflow In in r, or in the default
// Registry when r is nil. fn replays on every delivery, so it must be
// deterministic: it does side effects only through steps and reads time only
// through Now. Register panics when r already holds workflow In.
func Register[In worlds.Workflow[Out], Out any](r *Registry, fn func(context.Context, In) (Out, error)) {
	registryOf(r).add(workflowRunner(fn))
}

// RegisterStep registers fn as a step in r, or in the default Registry when r
// is nil. Every step a workflow calls must be registered
// in the Registry of each World that executes it. The step is named by fn's
// function name, and the last of options sets its retries. RegisterStep
// panics when r already holds a step with fn's name.
func RegisterStep[In, Out any](r *Registry, fn func(context.Context, In) (Out, error), options ...StepOptions) {
	registryOf(r).add(stepRunner(fn, options...))
}

// RegisterRollback registers fn as a compensation in r, or in the default
// Registry when r is nil. Every compensation a workflow passes to Rollback
// must be registered in the Registry of each World that executes it. It is
// named and retried like a step registered with RegisterStep, and panics when
// r already holds a step with fn's name.
func RegisterRollback[In any](r *Registry, fn func(context.Context, In) error, options ...StepOptions) {
	registryOf(r).add(rollbackRunner(fn, options...))
}

// Runners returns the workflows and steps r holds.
func (r *Registry) Runners() worlds.RunnerSet {
	if runners := r.runners.Load(); runners != nil {
		return *runners
	}
	return worlds.RunnerSet{}
}

// Execute executes message with the workflows and steps r holds on runtime.
// A run whose workflow r does not hold fails with
// worlds.ErrWorkflowNotRegistered.
func (r *Registry) Execute(ctx context.Context, runtime worlds.Runtime, message worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
	return r.Runners().Execute(ctx, runtime, message, meta)
}

// add adds runner to r. The RunnerSet a reader holds is never changed: add
// replaces it with a copy.
func (r *Registry) add(runner worlds.Runner) {
	r.mu.Lock()
	defer r.mu.Unlock()
	runners := worlds.RunnerSet{}
	if current := r.runners.Load(); current != nil {
		if _, ok := (*current)[runner.Name()]; ok {
			panic(fmt.Sprintf("workflow: %s is registered twice", runner.Name()))
		}
		runners = maps.Clone(*current)
	}
	runners[runner.Name()] = runner
	r.runners.Store(&runners)
}

func registryOf(r *Registry) *Registry {
	if r == nil {
		return defaultRegistry
	}
	return r
}
