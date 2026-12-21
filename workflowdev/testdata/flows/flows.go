// Package flows marks a step for the Generate hook's test.
package flows

import "context"

//workflow:step
func Render(ctx context.Context, name string) (string, error) { return name, nil }
