// Command workflow runs the go command with the registration of the
// functions marked with //use: directives:
//
//	go run github.com/eriicafes/go-workflow/cmd/workflow build -o worker ./cmd/worker
//
// The build, install, run, test, vet and list commands generate a file for
// each package of the build that marks functions, whose init registers them in
// workflow.Registered, and run the same go command with -overlay, which adds
// the files to that one build without writing them to the packages. Every
// other argument is passed to go unchanged. A binary built with plain go build
// registers nothing, and the World entry points that execute deliveries
// refuse to start with an empty workflow.Registered.
//
// The overlay command writes the overlay and prints its path, for other tools
// to pass to -overlay:
//
//	workflow overlay [-o dir] [-test] [-tags tags] [packages]
//
// The vercel command builds a Vercel deployment's workflow functions into its
// Build Output API directory, after the app's own build: flow.func, the Vercel
// Queues consumer that executes the workflows and steps marked in packages
// (./... by default) and their dependencies, and webhook/[token].func, which
// resumes webhooks, at the Workflow SDK's routes. They are built for
// linux/amd64 without cgo, from main packages the overlay adds, and with
// copies of go.mod and go.sum, so nothing in the module changes. Both serve a
// vercelworld.World with -public-url as its PublicURL, publishing to the
// Workflow SDK's topics, through Vercel's Go bridge
// (github.com/vercel/go-bridge), which the copied go.mod requires when the
// module does not. It writes config.json when the app's build wrote none. The
// project's config rewrites the webhook route,
// /.well-known/workflow/v1/webhook/:token, to the webhook function:
//
//	workflow vercel [-project dir] [-output dir] [-max-duration seconds|max] [-public-url url] [-tags tags] [packages]
//
// The local command runs the workflows and steps marked in packages (./... by
// default) and their dependencies on a Local World during development, for an
// app that does not open a World itself. It builds the process from a main
// package the overlay adds, as the vercel command does, and serves the World
// at http://<addr>/v1/workflow, localhost:9100 by default, for the app to
// connect to, and its webhooks. A WORKFLOW_REMOTE_TOKEN in the environment is
// required of the app, and an -addr other machines reach serves only requests
// with one. With -o it writes the process's binary and does not run it:
//
//	workflow local [-o file] [-addr host:port] [-public-url url] [-data-dir dir] [-tags tags] [packages]
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/eriicafes/go-workflow/internal/workflowgen"
)

func main() {
	code, err := run(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	os.Exit(code)
}

func run(args []string) (int, error) {
	if len(args) == 0 {
		return 2, errors.New(usage)
	}
	switch args[0] {
	case "overlay":
		return overlayCommand(args[1:])
	case "vercel":
		return vercelCommand(args[1:])
	case "local":
		return localCommand(args[1:])
	}
	if !goCommands[args[0]] {
		return 2, fmt.Errorf("workflow: unknown command %q\n%s", args[0], usage)
	}
	command := parseGoArgs(args[0], args[1:])
	if command.overlay {
		return 2, errors.New("workflow: -overlay is set by the workflow command")
	}
	files, err := workflowgen.Generate(workflowgen.Config{Dir: command.dir, Tests: command.tests, BuildFlags: command.buildFlags}, command.packages...)
	if err != nil {
		return 1, err
	}
	dir, err := os.MkdirTemp("", "go-workflow-")
	if err != nil {
		return 1, err
	}
	defer os.RemoveAll(dir)
	overlay, err := workflowgen.Overlay(filepath.Join(dir, "overlay"), files)
	if err != nil {
		return 1, err
	}
	goArgs := append([]string{args[0], "-overlay=" + overlay}, args[1:]...)
	cmd := exec.Command("go", goArgs...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		if exit, ok := errors.AsType[*exec.ExitError](err); ok {
			return exit.ExitCode(), nil
		}
		return 1, err
	}
	return 0, nil
}

const usage = `usage: workflow <build|install|run|test|vet|list> [go arguments]
       workflow overlay [-o dir] [-test] [-tags tags] [packages]
       workflow vercel [-project dir] [-output dir] [-max-duration seconds|max] [-public-url url] [-tags tags] [packages]
       workflow local [-o file] [-addr host:port] [-public-url url] [-data-dir dir] [-tags tags] [packages]`

// goCommands are the go commands that take -overlay.
var goCommands = map[string]bool{"build": true, "install": true, "run": true, "test": true, "vet": true, "list": true}

// overlayCommand writes the overlay of packages and prints its path.
func overlayCommand(args []string) (int, error) {
	flags := flag.NewFlagSet("overlay", flag.ContinueOnError)
	out := flags.String("o", "", "the directory to write the overlay to; empty is one in the user cache directory")
	tests := flags.Bool("test", false, "include the packages' test dependencies")
	tags := flags.String("tags", "", "the build tags to select files with")
	if err := flags.Parse(args); err != nil {
		return 2, nil
	}
	patterns := flags.Args()
	if len(patterns) == 0 {
		patterns = []string{"."}
	}
	config := workflowgen.Config{Tests: *tests}
	if *tags != "" {
		config.BuildFlags = []string{"-tags=" + *tags}
	}
	files, err := workflowgen.Generate(config, patterns...)
	if err != nil {
		return 1, err
	}
	dir := *out
	if dir == "" {
		if dir, err = defaultOverlayDir(patterns); err != nil {
			return 1, err
		}
	}
	path, err := workflowgen.Overlay(dir, files)
	if err != nil {
		return 1, err
	}
	fmt.Println(path)
	return 0, nil
}

// timedBuild runs build and prints how long it took to build name.
func timedBuild(name string, build func() error) error {
	started := time.Now()
	if err := build(); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "workflow: built %s in %.1fs\n", name, time.Since(started).Seconds())
	return nil
}

// defaultOverlayDir returns a directory in the user cache directory for the
// overlay of patterns resolved from the current directory.
func defaultOverlayDir(patterns []string) (string, error) {
	cache, err := os.UserCacheDir()
	if err != nil {
		return "", err
	}
	wd, err := os.Getwd()
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte(wd + "\x00" + strings.Join(patterns, "\x00")))
	return filepath.Join(cache, "go-workflow", "overlay", hex.EncodeToString(sum[:8])), nil
}

// goArgs is what the workflow command reads from a go command's arguments.
type goArgs struct {
	// packages are the package patterns or files the command builds.
	packages []string
	// buildFlags are the flags that select files, which loading the packages
	// needs.
	buildFlags []string
	// tests reports whether the command builds the packages' tests.
	tests bool
	// overlay reports whether -overlay is already set.
	overlay bool
	// dir is the directory -C changes to.
	dir string
}

// valueFlags are the go command flags that take a value, which follows them
// as the next argument unless written with =.
var valueFlags = map[string]bool{
	"C": true, "asmflags": true, "bench": true, "benchtime": true, "blockprofile": true, "blockprofilerate": true,
	"count": true, "coverpkg": true, "covermode": true, "coverprofile": true, "cpu": true, "cpuprofile": true,
	"exec": true, "fuzz": true, "fuzzcachedir": true, "fuzzminimizetime": true, "fuzztime": true,
	"gccgoflags": true, "gcflags": true, "installsuffix": true, "ldflags": true, "list": true, "memprofile": true,
	"memprofilerate": true, "mod": true, "modfile": true, "mutexprofile": true, "mutexprofilefraction": true, "o": true,
	"outputdir": true, "overlay": true, "p": true, "parallel": true, "pgo": true, "pkgdir": true, "run": true,
	"shuffle": true, "skip": true, "tags": true, "timeout": true, "toolexec": true, "trace": true, "vet": true,
	"vettool": true, "f": true, "reuse": true,
}

// parseGoArgs reads the arguments of go command name. go run's package is its
// first positional argument, and what follows is the program's.
func parseGoArgs(name string, args []string) goArgs {
	parsed := goArgs{tests: name == "test" || name == "vet"}
	for index := 0; index < len(args); index++ {
		arg := args[index]
		if arg == "-args" || arg == "--" {
			break
		}
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			goFile := strings.HasSuffix(arg, ".go")
			if name == "run" && len(parsed.packages) > 0 && !goFile {
				break
			}
			parsed.packages = append(parsed.packages, arg)
			if name == "run" && !goFile {
				break
			}
			continue
		}
		flagName, value, hasValue := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		if !hasValue && valueFlags[flagName] && index+1 < len(args) {
			index++
			value, hasValue = args[index], true
		}
		switch flagName {
		case "overlay":
			parsed.overlay = true
		case "C":
			parsed.dir = value
		case "tags":
			parsed.buildFlags = append(parsed.buildFlags, "-tags="+value)
		}
	}
	return parsed
}
