package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/eriicafes/go-workflow/internal/workflowgen"
	"github.com/eriicafes/go-workflow/worlds"
	vercelworld "github.com/eriicafes/go-workflow/worlds/vercel"
)

// vercelFunctionsPath is the directory, under a Build Output API directory,
// of the functions the vercel command writes: the Workflow SDK's routes.
const vercelFunctionsPath = "functions/.well-known/workflow/v1"

// vercelMainDir is the directory, under the module root, that the overlay adds
// the functions' main packages in. It begins with _, so ./... leaves it out.
const vercelMainDir = "_workflow/vercel"

// vercelCommand builds the functions that serve the World of a Vercel
// deployment into its Build Output API directory, after the app's own build,
// as the Workflow SDK's Vercel builder does: flow.func, the Vercel Queues
// consumer that executes the marked workflows and steps of packages, and
// webhook/[token].func, which resumes webhooks. It writes only those two
// functions, and config.json when the app's build wrote none; the project's
// config rewrites the webhook route to the webhook function.
func vercelCommand(args []string) (int, error) {
	flags := flag.NewFlagSet("vercel", flag.ContinueOnError)
	project := flags.String("project", ".", "the directory of the Vercel project")
	output := flags.String("output", "", "the Build Output API directory, relative to the project; empty is .next/output when Next.js wrote one, else .vercel/output")
	maxDuration := flags.String("max-duration", "max", "the flow function's maxDuration, in seconds or max")
	tags := flags.String("tags", "", "the build tags to build the functions with")
	publicURL := flags.String("public-url", "", "the app's public URL that webhook URLs are made under; empty is the functions' $WORKFLOW_PUBLIC_URL, else https://$VERCEL_URL, the deployment's URL")
	if err := flags.Parse(args); err != nil {
		return 2, nil
	}
	patterns := flags.Args()
	if len(patterns) == 0 {
		patterns = []string{"./..."}
	}
	duration, err := vercelMaxDuration(*maxDuration)
	if err != nil {
		return 2, err
	}
	outputDir := *output
	if outputDir == "" {
		outputDir = defaultVercelOutput(*project)
	} else if !filepath.IsAbs(outputDir) {
		outputDir = filepath.Join(*project, outputDir)
	}
	if *publicURL != "" {
		if _, err := worlds.NormalizeBaseURL(*publicURL); err != nil {
			return 2, fmt.Errorf("workflow: -public-url: %w", err)
		}
	}
	build := vercelBuild{Patterns: patterns, Output: outputDir, MaxDuration: duration, PublicURL: *publicURL}
	if *tags != "" {
		build.BuildFlags = []string{"-tags=" + *tags}
	}
	if err := build.run(); err != nil {
		return 1, err
	}
	return 0, nil
}

// vercelBuild is a build of a deployment's workflow functions.
type vercelBuild struct {
	// Patterns are the packages whose marked functions the flow function
	// executes, with their dependencies.
	Patterns []string
	// BuildFlags select the files of the build, such as -tags.
	BuildFlags []string
	// Output is the Build Output API directory.
	Output string
	// MaxDuration is the flow function's maxDuration.
	MaxDuration any
	// PublicURL is the functions' vercelworld.Config.PublicURL.
	PublicURL string
}

func (b vercelBuild) run() error {
	fmt.Fprintf(os.Stderr, "workflow: building the Vercel functions of %s\n", strings.Join(b.Patterns, " "))
	if err := worlds.CheckQueueNamespace(worlds.QueueNamespace("")); err != nil {
		return err
	}
	env := append(os.Environ(), "GOOS=linux", "GOARCH=amd64", "CGO_ENABLED=0")
	root, err := moduleRoot(env)
	if err != nil {
		return err
	}
	if _, err := os.Stat(filepath.Join(root, vercelMainDir)); err == nil {
		return fmt.Errorf("workflow: %s already exists; the vercel build adds its functions there", filepath.Join(root, vercelMainDir))
	}
	files, imports, err := markedFiles(workflowgen.Config{BuildFlags: b.BuildFlags, Env: env}, b.Patterns, "the flow function")
	if err != nil {
		return err
	}
	work, err := os.MkdirTemp("", "go-workflow-vercel-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(work)
	flowMain, webhookMain := filepath.Join(root, vercelMainDir, "flow", "main.go"), filepath.Join(root, vercelMainDir, "webhook", "main.go")
	files = append(files,
		workflowgen.File{Path: flowMain, Source: vercelFlowMain(imports, b.PublicURL)},
		workflowgen.File{Path: webhookMain, Source: vercelWebhookMain(b.PublicURL)},
	)
	overlay, err := workflowgen.Overlay(filepath.Join(work, "overlay"), files)
	if err != nil {
		return err
	}
	goFlags, err := moduleFileFlags(root, work, env, goBridge, goBridgeVersion)
	if err != nil {
		return err
	}

	functions := filepath.Join(b.Output, filepath.FromSlash(vercelFunctionsPath))
	flow := vercelFunction{
		Dir: filepath.Join(functions, "flow.func"),
		Config: map[string]any{
			"runtime": "provided.al2023", "runtimeLanguage": "go", "handler": "bootstrap", "architecture": "x86_64",
			"maxDuration": b.MaxDuration,
			"experimentalTriggers": []map[string]any{{
				"type": "queue/v2beta", "topic": vercelworld.TriggerTopic(""), "consumer": "default",
				"retryAfterSeconds": 5, "initialDelaySeconds": 0,
			}},
		},
	}
	webhook := vercelFunction{
		Dir:    filepath.Join(functions, "webhook", "[token].func"),
		Config: map[string]any{"runtime": "provided.al2023", "runtimeLanguage": "go", "handler": "bootstrap", "architecture": "x86_64"},
	}
	for _, function := range []struct {
		vercelFunction
		pkg string
	}{{flow, "./" + vercelMainDir + "/flow"}, {webhook, "./" + vercelMainDir + "/webhook"}} {
		build := func(bootstrap string) error {
			args := append([]string{"build", "-overlay=" + overlay, "-trimpath", "-ldflags=-s -w", "-o", bootstrap}, goFlags...)
			args = append(append(args, b.BuildFlags...), function.pkg)
			cmd := exec.Command("go", args...)
			cmd.Dir, cmd.Env, cmd.Stdout, cmd.Stderr = root, env, os.Stdout, os.Stderr
			if err := cmd.Run(); err != nil {
				return fmt.Errorf("workflow: build %s: %w", function.Dir, err)
			}
			return nil
		}
		if err := timedBuild(function.Dir, func() error { return function.write(build) }); err != nil {
			return err
		}
	}
	return writeVercelConfig(b.Output)
}

// writeVercelConfig writes a config.json that holds only the Build Output API
// version to output when it has none, so Vercel takes the directory as the
// build's output, and leaves one the app's build wrote as it is. Vercel adds
// the project's rewrites and its builders' routes to it.
func writeVercelConfig(output string) error {
	file, err := os.OpenFile(filepath.Join(output, "config.json"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if errors.Is(err, fs.ErrExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if _, err := file.WriteString("{\n  \"version\": 3\n}\n"); err != nil {
		file.Close()
		return err
	}
	return file.Close()
}

// vercelFunction is a function of the Build Output API.
type vercelFunction struct {
	// Dir is the function's directory, <name>.func.
	Dir string
	// Config is its .vc-config.json.
	Config map[string]any
}

// write writes the function to a directory beside Dir, with build writing its
// bootstrap, and then puts it in Dir's place, so a failed build leaves the
// function that was there.
func (f vercelFunction) write(build func(bootstrap string) error) error {
	if err := os.MkdirAll(filepath.Dir(f.Dir), 0o755); err != nil {
		return err
	}
	staging, err := os.MkdirTemp(filepath.Dir(f.Dir), "."+filepath.Base(f.Dir)+"-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(staging)
	if err := build(filepath.Join(staging, "bootstrap")); err != nil {
		return err
	}
	config, err := json.MarshalIndent(f.Config, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(staging, ".vc-config.json"), append(config, '\n'), 0o644); err != nil {
		return err
	}
	if err := os.Chmod(staging, 0o755); err != nil {
		return err
	}
	if err := os.RemoveAll(f.Dir); err != nil {
		return err
	}
	return os.Rename(staging, f.Dir)
}

// vercelFlowMain returns the flow function's main package, which imports the
// packages whose marked functions it executes, on a World with publicURL.
func vercelFlowMain(imports []string, publicURL string) []byte {
	var source bytes.Buffer
	source.WriteString(`// Code generated by go-workflow. DO NOT EDIT.

// Command flow is the Vercel Queues consumer that executes the deployment's
// workflows and steps.
package main

import (
	"log"

	"github.com/eriicafes/go-workflow"
	vercelworld "github.com/eriicafes/go-workflow/worlds/vercel"
	"github.com/vercel/go-bridge/go/bridge"
`)
	if len(imports) > 0 {
		source.WriteString("\n")
	}
	for _, path := range imports {
		fmt.Fprintf(&source, "\t_ %s\n", strconv.Quote(path))
	}
	fmt.Fprintf(&source, `)

func main() {
	world, err := vercelworld.New(vercelworld.Config{PublicURL: %s})
	if err != nil {
		log.Fatal(err)
	}
	bridge.Start(vercelworld.Flow(world, workflow.Registered()))
}
`, strconv.Quote(publicURL))
	return source.Bytes()
}

// vercelWebhookMain returns the webhook function's main package, on a World
// with publicURL.
func vercelWebhookMain(publicURL string) []byte {
	return fmt.Appendf(nil, `// Code generated by go-workflow. DO NOT EDIT.

// Command webhook resumes the deployment's webhooks.
package main

import (
	"log"

	vercelworld "github.com/eriicafes/go-workflow/worlds/vercel"
	"github.com/vercel/go-bridge/go/bridge"
)

func main() {
	world, err := vercelworld.New(vercelworld.Config{PublicURL: %s})
	if err != nil {
		log.Fatal(err)
	}
	bridge.Start(vercelworld.Webhook(world))
}
`, strconv.Quote(publicURL))
}

// defaultVercelOutput returns the Build Output API directory of the project
// in dir: the one the Next.js adapter wrote, or .vercel/output.
func defaultVercelOutput(dir string) string {
	if _, err := os.Stat(filepath.Join(dir, ".next", "output", "config.json")); err == nil {
		return filepath.Join(dir, ".next", "output")
	}
	return filepath.Join(dir, ".vercel", "output")
}

// vercelMaxDuration returns the maxDuration value s names.
func vercelMaxDuration(s string) (any, error) {
	if s == "max" {
		return s, nil
	}
	seconds, err := strconv.Atoi(s)
	if err != nil || seconds <= 0 {
		return nil, fmt.Errorf("workflow: -max-duration must be a positive number of seconds or max, not %q", s)
	}
	return seconds, nil
}

// moduleRoot returns the directory of the main module's go.mod.
func moduleRoot(env []string) (string, error) {
	cmd := exec.Command("go", "env", "GOMOD")
	cmd.Env = env
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("workflow: go env GOMOD: %w", err)
	}
	gomod := strings.TrimSpace(string(out))
	if gomod == "" || gomod == os.DevNull {
		return "", errors.New("workflow: the build runs in a Go module; no go.mod was found")
	}
	return filepath.Dir(gomod), nil
}

// goBridge is Vercel's Go bridge, which the functions' main packages serve
// their handlers through, and goBridgeVersion the version a build adds when
// the module does not require it.
const (
	goBridge        = "github.com/vercel/go-bridge"
	goBridgeVersion = "v0.0.0-20260827232521-cfc76d26d554"
)

// markedFiles returns the registration files of the packages patterns name and
// the packages' import paths, for a generated main package to import. The
// packages must mark functions and be importable; importer names the main
// package in the error otherwise.
func markedFiles(config workflowgen.Config, patterns []string, importer string) ([]workflowgen.File, []string, error) {
	files, err := workflowgen.Generate(config, patterns...)
	if err != nil {
		return nil, nil, err
	}
	if len(files) == 0 {
		return nil, nil, fmt.Errorf("workflow: no functions in %s are marked with //use: directives", strings.Join(patterns, " "))
	}
	var imports []string
	for _, file := range files {
		if file.Name == "main" {
			return nil, nil, fmt.Errorf("workflow: %s is a command, which %s cannot import; move its marked functions to another package", file.Package, importer)
		}
		imports = append(imports, file.Package)
	}
	return files, imports, nil
}

// moduleFileFlags returns the go flags that build with copies of the
// module's go.mod and go.sum in work, which take the go.sum entries the build
// misses, so it never changes the module's own. The copy requires the module
// required, at version unless the module already requires it; empty is none.
// A workspace, which has no such flags, must require it itself, and it
// returns none.
func moduleFileFlags(root, work string, env []string, required, version string) ([]string, error) {
	goCommand := func(args ...string) ([]byte, error) {
		cmd := exec.Command("go", args...)
		cmd.Dir, cmd.Env = root, env
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		if err != nil {
			return nil, fmt.Errorf("workflow: go %s: %w\n%s", strings.Join(args, " "), err, stderr.Bytes())
		}
		return out, nil
	}
	out, err := goCommand("env", "GOWORK")
	if err != nil {
		return nil, err
	}
	if gowork := strings.TrimSpace(string(out)); gowork != "" && gowork != "off" {
		if required == "" {
			return nil, nil
		}
		if _, err := goCommand("list", "-m", required); err != nil {
			return nil, fmt.Errorf("workflow: the workspace %s does not require %s, which the build imports; add it with go get %s@%s", gowork, required, required, version)
		}
		return nil, nil
	}
	for _, name := range []string{"go.mod", "go.sum"} {
		content, err := os.ReadFile(filepath.Join(root, name))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if err := os.WriteFile(filepath.Join(work, name), content, 0o644); err != nil {
			return nil, err
		}
	}
	modfile := "-modfile=" + filepath.Join(work, "go.mod")
	if required != "" {
		if _, err := goCommand("list", modfile, "-m", required); err != nil {
			if _, err := goCommand("get", modfile, required+"@"+version); err != nil {
				return nil, err
			}
		}
	}
	return []string{modfile, "-mod=mod"}, nil
}
