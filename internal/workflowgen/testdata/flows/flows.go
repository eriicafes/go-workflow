// Package flows holds marked workflows and steps for workflowgen tests.
package flows

import (
	"context"

	"github.com/eriicafes/go-workflow"
)

// Report is a workflow's input.
type Report struct {
	workflow.Struct[string]
	Name string
}

// Generate is a workflow.
//
//workflow:workflow
func Generate(ctx context.Context, input Report) (string, error) {
	return workflow.Step(ctx, Render, input.Name)
}

// Render is a step with the default retries.
//
//workflow:step
func Render(ctx context.Context, name string) (string, error) { return name, nil }

// Upload is a step with its own retries.
//
//workflow:step maxRetries=5
func Upload(ctx context.Context, name string) (string, error) { return name, nil }

// Notify is a step that is never retried.
//
//workflow:step maxRetries=0
func Notify(ctx context.Context, name string) (string, error) { return name, nil }

// helper is not marked.
func helper(ctx context.Context, name string) (string, error) { return name, nil }
