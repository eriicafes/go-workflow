// Package names declares the names of the generated file's imports.
package names

import (
	"context"

	"github.com/eriicafes/go-workflow"
)

var worlds = 1

// Job is a workflow's input.
type Job struct{ workflow.Struct[int] }

// Run is a workflow.
//
//workflow:workflow
func Run(ctx context.Context, input Job) (int, error) { return worlds, nil }
