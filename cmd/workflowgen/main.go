// Command workflowgen writes the registration of the workflows and steps
// marked with //workflow: directives. Run it with go generate from the
// package that registers them, such as a worker's main package:
//
//	//go:generate go run github.com/eriicafes/go-workflow/cmd/workflowgen ./flows
//
// It scans the named packages for functions marked //workflow:workflow or
// //workflow:step [maxRetries=N] and writes a file with a function that
// returns their runners, as worlds.Runners(workflow.Use(...),
// workflow.UseStep(...)) would by hand. The file is rewritten only when its
// content changes.
//
// Flags:
//
//	-o file     the file to write, runners_gen.go by default
//	-func name  the generated function's name, Runners by default
package main

import (
	"bytes"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/eriicafes/go-workflow/internal/workflowgen"
)

func main() {
	output := flag.String("o", "runners_gen.go", "the file to write")
	name := flag.String("func", "Runners", "the generated function's name")
	flag.Usage = func() {
		fmt.Fprintln(flag.CommandLine.Output(), "usage: workflowgen [-o file] [-func name] packages...")
		flag.PrintDefaults()
	}
	flag.Parse()
	if flag.NArg() == 0 {
		flag.Usage()
		os.Exit(2)
	}
	if err := run(*output, *name, flag.Args()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(output, name string, patterns []string) error {
	source, err := workflowgen.Generate(workflowgen.Config{Dir: filepath.Dir(output), Patterns: patterns, Func: name})
	if err != nil {
		return err
	}
	if current, err := os.ReadFile(output); err == nil && bytes.Equal(current, source) {
		return nil
	}
	return os.WriteFile(output, source, 0o644)
}
