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
// //use: directives register into in a build with the workflow overlay.
type Registry struct {
	functions atomic.Pointer[worlds.Functions]
	// mu serializes changes to functions.
	mu sync.Mutex
}

// defaultRegistry is the Registry Registered returns.
var defaultRegistry = new(Registry)

// Registered returns the default Registry: the workflows and steps registered
// with a nil Registry, including, in a build with the workflow overlay, the
// functions every package of the build marks with //use: directives.
func Registered() *Registry {
	return defaultRegistry
}

// Register registers fn as the workflow function of workflow In in r, or in the default
// Registry when r is nil. fn replays on every delivery, so it must be
// deterministic: it does side effects only through steps and reads time only
// through Now. Register panics when r already holds workflow In.
func Register[In worlds.Workflow[Out], Out any](r *Registry, fn func(context.Context, In) (Out, error)) {
	if r == nil {
		r = defaultRegistry
	}
	r.addWorkflow(workflowFunction(fn))
}

// RegisterStep registers fn as a step in r, or in the default Registry when r
// is nil. Every step a workflow calls must be registered
// in the Registry of each World that executes it. The step is named by fn's
// function name, and the last of options sets its retries. RegisterStep
// panics when r already holds a step with fn's name.
func RegisterStep[In, Out any](r *Registry, fn func(context.Context, In) (Out, error), options ...StepOptions) {
	if r == nil {
		r = defaultRegistry
	}
	r.addStep(worlds.NewStepFunction(worlds.StepName(fn), stepOptions(options).MaxRetries, stepFunction(fn)))
}

// Functions returns the workflow and step functions r holds.
func (r *Registry) Functions() worlds.Functions {
	if functions := r.functions.Load(); functions != nil {
		return *functions
	}
	return worlds.Functions{}
}

// Execute executes message with the workflows and steps r holds on runtime.
// A run whose workflow r does not hold fails with
// worlds.ErrWorkflowNotRegistered.
func (r *Registry) Execute(ctx context.Context, runtime worlds.Runtime, message worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
	return r.Functions().Execute(ctx, runtime, message, meta)
}

// addWorkflow adds function to r.
func (r *Registry) addWorkflow(function worlds.WorkflowFunction) {
	r.update(function.Name(), func(functions *worlds.Functions) {
		functions.Workflows = maps.Clone(functions.Workflows)
		if functions.Workflows == nil {
			functions.Workflows = map[string]worlds.WorkflowFunction{}
		}
		functions.Workflows[function.Name()] = function
	})
}

// addStep adds function to r.
func (r *Registry) addStep(function worlds.StepFunction) {
	r.update(function.Name(), func(functions *worlds.Functions) {
		functions.Steps = maps.Clone(functions.Steps)
		if functions.Steps == nil {
			functions.Steps = map[string]worlds.StepFunction{}
		}
		functions.Steps[function.Name()] = function
	})
}

// update adds the function named name to r with add, which replaces the
// map it changes with a copy, so the Functions a reader holds never changes.
func (r *Registry) update(name string, add func(*worlds.Functions)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var functions worlds.Functions
	if current := r.functions.Load(); current != nil {
		functions = *current
	}
	_, workflow := functions.Workflows[name]
	_, step := functions.Steps[name]
	if workflow || step {
		panic(fmt.Sprintf("workflow: %s is registered twice", name))
	}
	add(&functions)
	r.functions.Store(&functions)
}
