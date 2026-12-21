// Command worker executes the flows package's runners.
package main

import (
	"fmt"

	"github.com/eriicafes/go-workflow"
	_ "github.com/eriicafes/go-workflow/internal/workflowgen/testdata/flows"
)

func main() { fmt.Println(len(workflow.Registered().Runners())) }
