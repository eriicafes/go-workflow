// Command client starts runs of the flows package without executing them.
package main

import (
	"fmt"

	"github.com/eriicafes/go-workflow/internal/workflowgen/testdata/flows"
)

func main() { fmt.Println(flows.Report{Name: "report"}) }
