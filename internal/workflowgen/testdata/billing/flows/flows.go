// Package flows is a second package named flows, which workflowgen imports
// with another name.
package flows

import (
	"context"

	"github.com/eriicafes/go-workflow"
)

// Invoice is a workflow's input.
type Invoice struct{ workflow.Struct[int] }

// Bill is a workflow.
//
//workflow:workflow
func Bill(ctx context.Context, input Invoice) (int, error) { return 0, nil }
