// Package core builds the Runtime World packages execute deliveries with. A
// Runtime runs each delivery through the Workflow SDK's native core
// (github.com/eriicafes/workflow-sdk-native/go/core): the native core reads
// the run, decides, and records events, and the Runtime makes the World calls
// it asks for, runs registered steps, and replays registered workflows.
//
// World packages build one Runtime and hand each delivery their queue
// receives to their worlds.Executor with it. A worlds.RunnerSet executor
// calls Runtime.Execute with its runners.
package core

import (
	"github.com/eriicafes/go-workflow/internal/core"
	"github.com/eriicafes/go-workflow/worlds"
)

// Runtime executes deliveries through the native core. It implements
// worlds.Runtime.
type Runtime = core.Runtime

// RuntimeOption configures a Runtime.
type RuntimeOption = core.RuntimeOption

// NewRuntime returns a Runtime that executes deliveries for runs recorded in
// world.
func NewRuntime(world worlds.World, options ...RuntimeOption) *Runtime {
	return core.NewRuntime(world, options...)
}

// WithConcurrency sets how many instances of the native core the Runtime
// keeps for reuse.
func WithConcurrency(n int) RuntimeOption { return core.WithConcurrency(n) }
