package worlds

import (
	"context"
	"fmt"
	"slices"
	"sync"
)

// Runner is a registered workflow or step: its name and the function that
// executes it.
type Runner struct {
	name       string
	step       bool
	maxRetries int
	run        func(context.Context, []byte) ([]byte, error)
}

// NewRunner returns a Runner that executes the workflow named name with run.
// run receives the workflow's argument list and returns its output.
func NewRunner(name string, run func(context.Context, []byte) ([]byte, error)) Runner {
	return Runner{name: name, run: run}
}

// NewStepRunner returns a Runner that executes the step named name with run,
// retrying a failed attempt up to maxRetries times. run receives the step's
// recorded input and returns its output.
func NewStepRunner(name string, maxRetries int, run func(context.Context, []byte) ([]byte, error)) Runner {
	return Runner{name: name, step: true, maxRetries: max(maxRetries, 0), run: run}
}

// Name returns the workflow's or step's name.
func (r Runner) Name() string { return r.name }

// IsStep reports whether the Runner executes a step.
func (r Runner) IsStep() bool { return r.step }

// MaxRetries returns how many times a step's failed attempt is retried.
func (r Runner) MaxRetries() int { return r.maxRetries }

// Run calls the runner's function with input.
func (r Runner) Run(ctx context.Context, input []byte) ([]byte, error) {
	return r.run(ctx, input)
}

// RunnerSet maps workflow names to Runners.
type RunnerSet map[string]Runner

// Runners returns a RunnerSet holding values. A Runner with an empty name is
// skipped, and a later Runner replaces an earlier one with the same name.
func Runners(values ...Runner) RunnerSet {
	set := make(RunnerSet, len(values))
	for _, runner := range values {
		if runner.Name() != "" {
			set[runner.Name()] = runner
		}
	}
	return set
}

// Registration supplies runners to Linked. The files workflowgen writes
// register one from package initialization. Its Runners method is only linked
// into binaries that call Linked, so a binary that only starts and reads runs
// does not link the runners' code, unless it looks up methods by name with
// reflection, as text/template does.
type Registration interface {
	Runners() []Runner
}

// Register adds registration to the registrations Linked holds. It is called
// from package initialization, so a package's runners are linked into every
// binary that imports it and calls Linked.
func Register(registration Registration) {
	registry.Lock()
	defer registry.Unlock()
	registry.registrations = append(registry.registrations, registration)
}

// Linked returns a RunnerSet holding the runners of every Registration and
// values, as Runners does: a value replaces a registered runner with its name.
// Pass the runners a Registration cannot hold, such as methods whose receiver
// holds their dependencies. Linked panics when two registered runners have
// one name.
func Linked(values ...Runner) RunnerSet {
	registry.Lock()
	registrations := slices.Clone(registry.registrations)
	registry.Unlock()
	set := RunnerSet{}
	for _, registration := range registrations {
		for _, runner := range registration.Runners() {
			if _, ok := set[runner.Name()]; ok {
				panic(fmt.Sprintf("worlds: %s is registered twice", runner.Name()))
			}
			if runner.Name() != "" {
				set[runner.Name()] = runner
			}
		}
	}
	for name, runner := range Runners(values...) {
		set[name] = runner
	}
	return set
}

// registry holds the registrations Register adds.
var registry struct {
	sync.Mutex
	registrations []Registration
}

// Runtime executes a delivery by replaying the Runner of the message's run
// from runners.
type Runtime interface {
	Execute(ctx context.Context, runners RunnerSet, message QueuePayload, meta QueueMeta) (QueueHandlerResult, error)
}

// Executor executes each delivery a World's queue makes, as the Workflow
// SDK's queue handler does. A RunnerSet executes it with Go workflows on
// runtime, and a RemoteExecutor sends it to a Workflow SDK app instead.
//
// Execute's result is the delivery's outcome: a result without a Timeout
// acknowledges the message, one with a Timeout asks for it again, and an
// error makes the World retry it as its queue retries failures.
type Executor interface {
	Execute(ctx context.Context, runtime Runtime, message QueuePayload, meta QueueMeta) (QueueHandlerResult, error)
}

// Execute executes message with the runners in s on runtime. A run whose
// workflow s does not hold fails with ErrWorkflowNotRegistered.
func (s RunnerSet) Execute(ctx context.Context, runtime Runtime, message QueuePayload, meta QueueMeta) (QueueHandlerResult, error) {
	return runtime.Execute(ctx, s, message, meta)
}

// BoundExecutor is an Executor with the Runtime it executes on. A nil
// Executor executes as an empty RunnerSet.
type BoundExecutor struct {
	Executor Executor
	Runtime  Runtime
}

// Execute executes message with b.Executor on b.Runtime.
func (b BoundExecutor) Execute(ctx context.Context, message QueuePayload, meta QueueMeta) (QueueHandlerResult, error) {
	if b.Executor == nil {
		return RunnerSet(nil).Execute(ctx, b.Runtime, message, meta)
	}
	return b.Executor.Execute(ctx, b.Runtime, message, meta)
}
