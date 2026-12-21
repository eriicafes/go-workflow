// Package names declares the names the generated file would use.
package names

import (
	"context"

	wf "github.com/eriicafes/go-workflow"
)

var workflow, r = 1, 2

// Job is a workflow's input.
type Job struct{ wf.Struct[int] }

// Run is a workflow.
//
//workflow:workflow
func Run(ctx context.Context, input Job) (int, error) { return workflow + r, nil }
