package workflowdev

import (
	"cmp"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/eriicafes/go-dev"
)

// LocalConfig configures Local.
type LocalConfig struct {
	// Packages are the packages whose marked workflows and steps the World
	// executes, with their dependencies, as patterns relative to Dir such as
	// ./internal/orders. A change in their directories reloads the World.
	// Empty is ./...
	Packages []string
	// Addr is the address the World is served at. Empty is localhost:9100.
	Addr string
	// PublicURL is the public URL that webhook URLs are made under. Empty is
	// WORKFLOW_PUBLIC_URL, or http:// and Addr.
	PublicURL string
	// DataDir is the World's data directory, relative to Dir. Empty uses
	// WORKFLOW_LOCAL_DATA_DIR, or .workflow-data.
	DataDir string
	// Watch reloads the World when one of its paths changes too, such as a
	// package that Packages import.
	Watch []string

	// Dir is the dev.Cmd's Dir.
	Dir string
	// WatchExclude is added to the paths the dev.Cmd does not watch.
	WatchExclude []string
	// Prepare is the dev.Cmd's Prepare.
	Prepare []dev.Hook
	// Env is the dev.Cmd's Env.
	Env []string
	// BuildEnv is the dev.Cmd's BuildEnv.
	BuildEnv []string
	// Commands are the dev.Cmd's Commands.
	Commands []dev.Cmd
	// Phase is the dev.Cmd's Phase.
	Phase dev.Phase
}

// Local returns a go-dev command that executes an app's workflows on a Local
// World in a process of its own, for an app that does not open a World
// itself, such as one of API functions. The app connects to the World with
// remoteworld.Connect, at /v1/workflow under Addr, which is
// http://localhost:9100/v1/workflow by default.
//
// Run it with the app's own dev server:
//
//	session.Run(workflowdev.Local(workflowdev.LocalConfig{
//		Packages: dev.Values("./internal/orders"),
//		Commands: dev.Commands(dev.Cmd{
//			Run:  dev.Binary("pnpm"),
//			Args: dev.Values("exec", "next", "dev"),
//		}),
//	}))
//
// The process is what the workflow local command builds, from the go-workflow
// module that Dir's module requires. A reload builds the new process, stops
// the old one and then starts the new one, which resumes the active runs. A
// failed build leaves the old one running. Hidden files are not watched.
func Local(config LocalConfig) dev.Cmd {
	packages := config.Packages
	if len(packages) == 0 {
		packages = []string{"./..."}
	}
	exclude := []string{".*"}
	if dataDir := cmp.Or(config.DataDir, os.Getenv("WORKFLOW_LOCAL_DATA_DIR")); dataDir != "" {
		exclude = append(exclude, dataDir)
	}
	return dev.Cmd{
		Run:          local{packages: packages, addr: config.Addr, publicURL: config.PublicURL, dataDir: config.DataDir},
		Dir:          config.Dir,
		Watch:        slices.Concat(packageDirs(packages), config.Watch),
		WatchExclude: slices.Concat(exclude, config.WatchExclude),
		Prepare:      config.Prepare,
		Env:          config.Env,
		BuildEnv:     config.BuildEnv,
		Commands:     config.Commands,
		Phase:        config.Phase,
	}
}

// packageDirs returns the directories of the patterns that are relative
// paths. ./orders/... is in orders.
func packageDirs(patterns []string) []string {
	var dirs []string
	for _, pattern := range patterns {
		if pattern != "." && !strings.HasPrefix(pattern, "./") && !strings.HasPrefix(pattern, "../") && !filepath.IsAbs(pattern) {
			continue
		}
		if prefix, _, ok := strings.Cut(pattern, "..."); ok {
			pattern = prefix[:strings.LastIndex(prefix, "/")+1]
		}
		dirs = append(dirs, filepath.Clean(pattern))
	}
	return dirs
}

// local is the target of Local.
type local struct {
	packages                 []string
	addr, publicURL, dataDir string
}

// Cmd builds the World's process and prepares its binary to run.
func (local local) Cmd(config dev.Cmd) (*exec.Cmd, func(), error) {
	tool, err := buildTool(context.Background(), config, "workflow")
	if err != nil {
		return nil, nil, err
	}
	dir, err := os.MkdirTemp("", "go-workflow-dev-")
	if err != nil {
		return nil, nil, fmt.Errorf("workflowdev: create process directory: %w", err)
	}
	cleanup := func() { _ = os.RemoveAll(dir) }
	binary := filepath.Join(dir, "local")
	args := []string{"local", "-o=" + binary, "-public-url=" + local.publicURL, "-data-dir=" + local.dataDir}
	if local.addr != "" {
		args = append(args, "-addr="+local.addr)
	}
	build := exec.Command(tool, append(args, local.packages...)...)
	build.Dir = config.Dir
	build.Env = append(os.Environ(), config.BuildEnv...)
	build.Stdout, build.Stderr = os.Stdout, os.Stderr
	if err := build.Run(); err != nil {
		cleanup()
		return nil, nil, fmt.Errorf("workflowdev: build the Local World: %w", err)
	}
	return exec.Command(binary), cleanup, nil
}
