// Command workflowcheck runs the workflowcheck analyzer as a go vet tool.
// Run it with the command below.
//
//	go vet -vettool=$(which workflowcheck) ./...
package main

import (
	"github.com/eriicafes/go-workflow/workflowcheck"
	"golang.org/x/tools/go/analysis/singlechecker"
)

func main() { singlechecker.Main(workflowcheck.Analyzer) }
