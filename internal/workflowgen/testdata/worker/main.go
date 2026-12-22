// Command worker executes the runners of the packages it imports, and prints
// their names.
package main

import (
	"fmt"
	"slices"

	"github.com/eriicafes/go-workflow"
	_ "github.com/eriicafes/go-workflow/internal/workflowgen/testdata/billing/flows"
	_ "github.com/eriicafes/go-workflow/internal/workflowgen/testdata/flows"
	_ "github.com/eriicafes/go-workflow/internal/workflowgen/testdata/names"
)

func main() {
	var names []string
	for name, runner := range workflow.Registered().Runners() {
		names = append(names, fmt.Sprintf("%s retries=%d", name, runner.MaxRetries()))
	}
	slices.Sort(names)
	for _, name := range names {
		fmt.Println(name)
	}
}
