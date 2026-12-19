// Package core builds the Runtime World packages execute deliveries with. A
// Runtime runs each delivery through the Workflow SDK's native core.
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
