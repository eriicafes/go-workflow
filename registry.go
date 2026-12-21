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
// add to when given a nil Registry, and the one the files workflowgen writes
// register into.
type Registry struct {
	runners atomic.Pointer[worlds.RunnerSet]
	// mu serializes changes to runners.
	mu sync.Mutex
	// resolving serializes the calls of pending registrations, which add to
	// the Registry themselves.
	resolving sync.Mutex
	pending   []Registration
}

// Registration adds runners to a Registry when the Registry is first read,
// rather than when it is registered. The files workflowgen writes register
// one from package initialization, so that a binary that never executes
// deliveries does not link the runners' code.
type Registration interface {
	Register(r *Registry)
}

// defaultRegistry is the Registry Registered returns.
var defaultRegistry = new(Registry)

// Registered returns the default Registry: the workflows and steps registered
// with a nil Registry, including those of every package whose
// workflow_gen.go is linked into the binary.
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

// RegisterLazy adds registration to r, or to the default Registry when r is
// nil. Its Register method is called the first time r is read, by Runners or
// Execute.
func RegisterLazy(r *Registry, registration Registration) {
	r = registryOf(r)
	r.resolving.Lock()
	defer r.resolving.Unlock()
	r.pending = append(r.pending, registration)
}

// Runners returns the workflows and steps r holds.
func (r *Registry) Runners() worlds.RunnerSet {
	r.resolve()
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

// resolve calls the pending registrations. A reader that finds another
// resolving waits for it, so it reads every runner.
func (r *Registry) resolve() {
	r.resolving.Lock()
	defer r.resolving.Unlock()
	for len(r.pending) > 0 {
		registration := r.pending[0]
		r.pending = r.pending[1:]
		registration.Register(r)
	}
}

func registryOf(r *Registry) *Registry {
	if r == nil {
		return defaultRegistry
	}
	return r
}
