package workflowdev

import (
	"cmp"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"

	"github.com/eriicafes/go-dev"
	"github.com/eriicafes/go-workflow/internal/workflowgen"
)

// Package builds and starts a Go package, as dev.Package does, with the
// registration of the functions its build's //workflow: directives mark, as
// the workflow command builds it. Use it for a process that executes
// workflows:
//
//	dev.New(dev.Cmd{
//		Run:     workflowdev.Package("./cmd/worker"),
//		Prepare: dev.Hooks(workflowdev.Check()),
//		Watch:   dev.Values("."),
//	})
//
// The registration is generated again for every start and reload, so it
// follows the directives, and it is never written to the packages.
type Package string

// Cmd builds path with the registration and prepares its binary to run.
func (path Package) Cmd(config dev.Cmd) (*exec.Cmd, func(), error) {
	dir, err := os.MkdirTemp("", "go-workflow-dev-")
	if err != nil {
		return nil, nil, fmt.Errorf("workflowdev: create process directory: %w", err)
	}
	cleanup := func() { _ = os.RemoveAll(dir) }
	env := append(os.Environ(), config.BuildEnv...)
	packagePath := cmp.Or(string(path), ".")
	files, err := workflowgen.Generate(workflowgen.Config{Dir: config.Dir, Env: env}, packagePath)
	if err != nil {
		cleanup()
		return nil, nil, fmt.Errorf("workflowdev: generate workflow registration: %w", err)
	}
	overlay, err := workflowgen.Overlay(filepath.Join(dir, "overlay"), files)
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	binary := filepath.Join(dir, "app")
	build := exec.Command("go", "build", "-overlay="+overlay, "-o", binary, packagePath)
	build.Dir = config.Dir
	build.Env = env
	build.Stdout, build.Stderr = os.Stdout, os.Stderr
	if err := build.Run(); err != nil {
		cleanup()
		return nil, nil, fmt.Errorf("workflowdev: build process: %w", err)
	}
	return exec.Command(binary), cleanup, nil
}
