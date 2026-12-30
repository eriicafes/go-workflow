package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/eriicafes/go-workflow/internal/workflowgen"
	"github.com/eriicafes/go-workflow/worlds"
)

// localMainDir is the directory, under the module root, that the overlay adds
// the Local World's main package in. It begins with _, so ./... leaves it out.
const localMainDir = "_workflow/local"

// localCommand builds a process that executes the marked workflows and steps
// of packages on a Local World and serves the World to the app, and runs it
// until it exits, or writes it to -o.
func localCommand(args []string) (int, error) {
	flags := flag.NewFlagSet("local", flag.ContinueOnError)
	output := flags.String("o", "", "the file to write the process's binary to, in place of running it")
	addr := flags.String("addr", "localhost:9100", "the address the World is served at")
	publicURL := flags.String("public-url", "", "the public URL that webhook URLs are made under; empty is $WORKFLOW_PUBLIC_URL, else http:// and the address")
	dataDir := flags.String("data-dir", "", "the World's data directory; empty is $WORKFLOW_LOCAL_DATA_DIR, else .workflow-data")
	tags := flags.String("tags", "", "the build tags to build the process with")
	if err := flags.Parse(args); err != nil {
		return 2, nil
	}
	host, port, err := net.SplitHostPort(*addr)
	if err != nil {
		return 2, fmt.Errorf("workflow: -addr: %w", err)
	}
	build := localBuild{Patterns: flags.Args(), Addr: *addr, PublicURL: *publicURL, DataDir: *dataDir, Loopback: isLoopback(host)}
	if len(build.Patterns) == 0 {
		build.Patterns = []string{"./..."}
	}
	if ip := net.ParseIP(host); host == "" || ip != nil && ip.IsUnspecified() {
		host = "localhost"
	}
	build.LocalURL = "http://" + net.JoinHostPort(host, port)
	if *publicURL != "" {
		if _, err := worlds.NormalizeBaseURL(*publicURL); err != nil {
			return 2, fmt.Errorf("workflow: -public-url: %w", err)
		}
	}
	if *tags != "" {
		build.BuildFlags = []string{"-tags=" + *tags}
	}
	if *output != "" {
		binary, err := filepath.Abs(*output)
		if err != nil {
			return 1, err
		}
		if err := build.run(binary); err != nil {
			return 1, err
		}
		return 0, nil
	}
	dir, err := os.MkdirTemp("", "go-workflow-local-")
	if err != nil {
		return 1, err
	}
	defer os.RemoveAll(dir)
	binary := filepath.Join(dir, "local")
	if err := build.run(binary); err != nil {
		return 1, err
	}
	return runProcess(exec.Command(binary))
}

// isLoopback reports whether only this machine reaches host.
func isLoopback(host string) bool {
	ip := net.ParseIP(host)
	return host == "localhost" || ip != nil && ip.IsLoopback()
}

// runProcess runs cmd and returns its exit code. It outlives an interrupt,
// which the terminal sends to cmd too, so cmd can stop first.
func runProcess(cmd *exec.Cmd) (int, error) {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(signals)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		return 1, err
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	for {
		select {
		case received := <-signals:
			if received == syscall.SIGTERM {
				_ = cmd.Process.Signal(received)
			}
		case err := <-exited:
			if exit, ok := errors.AsType[*exec.ExitError](err); ok {
				return max(exit.ExitCode(), 1), nil
			}
			if err != nil {
				return 1, err
			}
			return 0, nil
		}
	}
}

// localBuild is a build of a process that serves a Local World.
type localBuild struct {
	// Patterns are the packages whose marked functions the World executes,
	// with their dependencies.
	Patterns []string
	// BuildFlags select the files of the build, such as -tags.
	BuildFlags []string
	// Addr is the address the World is served at.
	Addr string
	// PublicURL is the World's localworld.Config.PublicURL. Empty uses the
	// process's WORKFLOW_PUBLIC_URL, or LocalURL.
	PublicURL string
	// LocalURL is the URL this machine reaches Addr at.
	LocalURL string
	// DataDir is the World's localworld.Config.DataDir.
	DataDir string
	// Loopback reports whether only this machine reaches Addr.
	Loopback bool
}

// run writes the process to binary.
func (b localBuild) run(binary string) error {
	fmt.Fprintf(os.Stderr, "workflow: building the Local World of %s\n", strings.Join(b.Patterns, " "))
	return timedBuild("the Local World", func() error { return b.write(binary) })
}

func (b localBuild) write(binary string) error {
	env := os.Environ()
	root, err := moduleRoot(env)
	if err != nil {
		return err
	}
	if _, err := os.Stat(filepath.Join(root, localMainDir)); err == nil {
		return fmt.Errorf("workflow: %s already exists; the local build adds its main package there", filepath.Join(root, localMainDir))
	}
	files, imports, err := markedFiles(workflowgen.Config{BuildFlags: b.BuildFlags, Env: env}, b.Patterns, "the Local World's process")
	if err != nil {
		return err
	}
	work, err := os.MkdirTemp("", "go-workflow-local-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(work)
	files = append(files, workflowgen.File{Path: filepath.Join(root, localMainDir, "main.go"), Source: b.main(imports)})
	overlay, err := workflowgen.Overlay(filepath.Join(work, "overlay"), files)
	if err != nil {
		return err
	}
	goFlags, err := moduleFileFlags(root, work, env, "", "")
	if err != nil {
		return err
	}
	args := append([]string{"build", "-overlay=" + overlay, "-o", binary}, goFlags...)
	args = append(append(args, b.BuildFlags...), "./"+localMainDir)
	cmd := exec.Command("go", args...)
	cmd.Dir, cmd.Env, cmd.Stdout, cmd.Stderr = root, env, os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("workflow: build the Local World: %w", err)
	}
	return nil
}

// main returns the process's main package, which imports the packages whose
// marked functions it executes. It takes its address before it opens the
// World, so a second process on the address fails before it resumes runs.
func (b localBuild) main(imports []string) []byte {
	var source bytes.Buffer
	source.WriteString(`// Code generated by go-workflow. DO NOT EDIT.

// Command local executes the app's workflows and steps on a Local World and
// serves the World to the app.
package main

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/eriicafes/go-workflow"
	localworld "github.com/eriicafes/go-workflow/worlds/local"
	remoteworld "github.com/eriicafes/go-workflow/worlds/remote"
	"github.com/eriicafes/go-workflow/worlds/worldkit"

`)
	for _, path := range imports {
		fmt.Fprintf(&source, "\t_ %s\n", strconv.Quote(path))
	}
	fmt.Fprintf(&source, `)

const (
	addr      = %s
	publicURL = %s
	localURL  = %s
	dataDir   = %s
	loopback  = %t
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	defer listener.Close()
	config := localworld.Config{Executor: workflow.Registered(), DataDir: dataDir, PublicURL: publicURL}
	// The World's own default is the app's port, but this process serves the webhooks.
	if publicURL == "" && os.Getenv("WORKFLOW_PUBLIC_URL") == "" {
		config.PublicURL = localURL
	}
	world, err := localworld.Open(ctx, config)
	if err != nil {
		return err
	}
	defer world.Close()

	rpc := remoteworld.Serve(world)
	if loopback && os.Getenv("WORKFLOW_REMOTE_TOKEN") == "" {
		// Only this machine reaches the World, so it needs no token.
		rpc = remoteworld.Serve(world, remoteworld.WithoutToken())
	}
	mux := http.NewServeMux()
	mux.Handle("/v1/workflow/", rpc)
	mux.Handle(worldkit.WebhookPath+"{token}", localworld.Webhook(world))
	server := &http.Server{Handler: mux}
	// Close ends open streams too, which would otherwise hold up a reload.
	context.AfterFunc(ctx, func() { server.Close() })
	log.Printf("workflow: Local World at http://%%s/v1/workflow", addr)
	if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	// Closed here to report its error; the deferred Close is for early returns.
	return world.Close()
}
`, strconv.Quote(b.Addr), strconv.Quote(b.PublicURL), strconv.Quote(b.LocalURL), strconv.Quote(b.DataDir), b.Loopback)
	return source.Bytes()
}
