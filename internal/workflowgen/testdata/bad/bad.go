// Package bad holds directives workflowgen refuses.
package bad

import "context"

//use:step retries=1
func Retries(ctx context.Context, name string) (string, error) { return name, nil }

//use:workflow
func Flow(ctx context.Context, name string) (string, error) { return name, nil }
