// Command worker executes the workflow functions of the packages it imports, and prints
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
	functions := workflow.Registered().Functions()
	for name := range functions.Workflows {
		names = append(names, name)
	}
	for name, step := range functions.Steps {
		names = append(names, fmt.Sprintf("%s retries=%d", name, step.MaxRetries()))
	}
	slices.Sort(names)
	for _, name := range names {
		fmt.Println(name)
	}
}
