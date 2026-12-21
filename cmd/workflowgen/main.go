// Command workflowgen writes the registration of the workflows and steps
// marked with //workflow: directives. Run it with go generate from a package
// with marked functions:
//
//	//go:generate go run github.com/eriicafes/go-workflow/cmd/workflowgen
//
// It scans the named packages, the current one by default, for functions
// marked //workflow:workflow or //workflow:step [maxRetries=N], and writes
// workflow_gen.go in each package that has them. The file's init registers
// them in workflow.Registered, so it holds them in every binary that imports
// the package. A binary that never reads workflow.Registered does not link
// their code. A file is
// rewritten only when its content changes, and removed from a package that no
// longer marks any function.
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/eriicafes/go-workflow/internal/workflowgen"
)

func main() {
	flag.Usage = func() {
		fmt.Fprintln(flag.CommandLine.Output(), "usage: workflowgen [packages]")
	}
	flag.Parse()
	files, err := workflowgen.Generate("", flag.Args()...)
	if err == nil {
		_, err = workflowgen.Write(files)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
