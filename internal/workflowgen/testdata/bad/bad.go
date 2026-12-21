// Package bad holds directives workflowgen refuses.
package bad

import "context"

//workflow:step retries=1
func Retries(ctx context.Context, name string) (string, error) { return name, nil }

//workflow:workflow
func Flow(ctx context.Context, name string) (string, error) { return name, nil }
