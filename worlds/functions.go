package worlds

import (
	"context"
	"errors"
	"reflect"
)

// WorkflowFunction is a registered workflow function: its name and the
// function that executes it.
type WorkflowFunction struct {
	name string
	call func(context.Context, []byte) ([]byte, error)
}

// NewWorkflowFunction returns the WorkflowFunction that executes the workflow
// named name with call. call receives the workflow's argument list and
// returns its output.
func NewWorkflowFunction(name string, call func(context.Context, []byte) ([]byte, error)) WorkflowFunction {
	return WorkflowFunction{name: name, call: call}
}

// Name returns the workflow's name.
func (f WorkflowFunction) Name() string { return f.name }

// Call calls the workflow function with input.
func (f WorkflowFunction) Call(ctx context.Context, input []byte) ([]byte, error) {
	return f.call(ctx, input)
}

// StepFunction is a registered step function: its name, its retries and the
// function that executes it.
type StepFunction struct {
	name       string
	maxRetries int
	call       func(context.Context, []byte) ([]byte, error)
}

// NewStepFunction returns the StepFunction that executes the step named name
// with call, retrying a failed attempt up to maxRetries times. call receives
// the step's recorded input and returns its output.
func NewStepFunction(name string, maxRetries int, call func(context.Context, []byte) ([]byte, error)) StepFunction {
	return StepFunction{name: name, maxRetries: max(maxRetries, 0), call: call}
}

// Name returns the step's name.
func (f StepFunction) Name() string { return f.name }

// MaxRetries returns how many times a failed attempt of the step is retried.
func (f StepFunction) MaxRetries() int { return f.maxRetries }

// Call calls the step function with input.
func (f StepFunction) Call(ctx context.Context, input []byte) ([]byte, error) {
	return f.call(ctx, input)
}

// Functions holds an app's workflow and step functions, keyed by name. The
// zero value holds none.
type Functions struct {
	Workflows map[string]WorkflowFunction
	Steps     map[string]StepFunction
}

// Len returns how many workflow and step functions f holds.
func (f Functions) Len() int { return len(f.Workflows) + len(f.Steps) }

// Runtime executes a delivery by replaying the workflow function of the
// message's run from functions.
type Runtime interface {
	Execute(ctx context.Context, functions Functions, message QueuePayload, meta QueueMeta) (QueueHandlerResult, error)
}

// Executor executes each delivery a World's queue makes, as the Workflow
// SDK's queue handler does. Functions executes it with Go workflows on
// runtime, and a remoteworld.Executor sends it to a Workflow SDK app instead.
//
// Execute's result is the delivery's outcome: a result without a Timeout
// acknowledges the message, one with a Timeout asks for it again, and an
// error makes the World retry it as its queue retries failures.
type Executor interface {
	Execute(ctx context.Context, runtime Runtime, message QueuePayload, meta QueueMeta) (QueueHandlerResult, error)
}

// Execute executes message with the functions in f on runtime. A run whose
// workflow f does not hold fails with ErrWorkflowNotRegistered.
func (f Functions) Execute(ctx context.Context, runtime Runtime, message QueuePayload, meta QueueMeta) (QueueHandlerResult, error) {
	return runtime.Execute(ctx, f, message, meta)
}

// BoundExecutor is an Executor with the Runtime it executes on. A nil
// Executor executes as an empty Functions.
type BoundExecutor struct {
	Executor Executor
	Runtime  Runtime
}

// Execute executes message with b.Executor on b.Runtime.
func (b BoundExecutor) Execute(ctx context.Context, message QueuePayload, meta QueueMeta) (QueueHandlerResult, error) {
	if b.Executor == nil {
		return Functions{}.Execute(ctx, b.Runtime, message, meta)
	}
	return b.Executor.Execute(ctx, b.Runtime, message, meta)
}

// ErrNoFunctions is the error CheckExecutor returns for an executor that holds
// no workflows or steps. Build with the workflow command, so the functions
// //use: directives mark register, or register them with workflow.Register
// before the World starts.
var ErrNoFunctions = errors.New("workflow: no workflows or steps are registered")

// CheckExecutor returns ErrNoFunctions when executor is a registry, a value
// with a Functions method such as a workflow.Registry, that holds no
// functions. A worker built without the workflow overlay has an empty
// workflow.Registered, and would fail every run it receives. Other executors
// pass, including a nil one and a Functions, which a caller builds with the
// functions it means to hold.
func CheckExecutor(executor Executor) error {
	registry, ok := executor.(interface{ Functions() Functions })
	if !ok {
		return nil
	}
	if value := reflect.ValueOf(registry); value.Kind() == reflect.Pointer && value.IsNil() {
		return nil
	}
	if registry.Functions().Len() == 0 {
		return ErrNoFunctions
	}
	return nil
}
