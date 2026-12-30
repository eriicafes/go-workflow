package workflowdev_test

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-dev"
	"github.com/eriicafes/go-workflow/workflowdev"
)

func TestLocalConfiguresTheCommand(t *testing.T) {
	t.Setenv("WORKFLOW_LOCAL_DATA_DIR", "")
	command := workflowdev.Local(workflowdev.LocalConfig{
		Packages:     dev.Values("./internal/orders", "./billing/...", "example.com/shared"),
		DataDir:      "data",
		Watch:        dev.Values("prices"),
		Dir:          "app",
		WatchExclude: dev.Values("*.md"),
		Commands:     dev.Commands(dev.Cmd{}),
	})
	if want := []string{"internal/orders", "billing", "prices"}; !slices.Equal(command.Watch, want) {
		t.Errorf("Watch = %q, want %q", command.Watch, want)
	}
	if want := []string{".*", "data", "*.md"}; !slices.Equal(command.WatchExclude, want) {
		t.Errorf("WatchExclude = %q, want %q", command.WatchExclude, want)
	}
	if command.Run == nil || command.Dir != "app" || len(command.Commands) != 1 {
		t.Errorf("command = %+v", command)
	}
	if watch := workflowdev.Local(workflowdev.LocalConfig{}).Watch; !slices.Equal(watch, []string{"."}) {
		t.Errorf("default Watch = %q", watch)
	}
}

func TestLocalReloads(t *testing.T) {
	if testing.Short() {
		t.Skip("builds binaries")
	}
	t.Setenv("WORKFLOW_REMOTE_TOKEN", "")
	t.Setenv("WORKFLOW_PUBLIC_URL", "https://build.example.com")
	app := newApp(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	session := dev.New()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = session.Close(ctx)
	})
	if err := session.Run(workflowdev.Local(workflowdev.LocalConfig{
		Packages: dev.Values("./flows"),
		Addr:     addr,
		Dir:      app,
		Env:      dev.OsEnv("WORKFLOW_PUBLIC_URL=https://app.example.com"),
	})); err != nil {
		t.Fatal(err)
	}
	baseURL := "http://" + addr + "/v1/workflow"

	// Reload while the step runs. The old process stops with it, and the new
	// one resumes the run and executes the step again.
	log := filepath.Join(t.TempDir(), "log")
	start := exec.CommandContext(t.Context(), "go", "run", "./start", baseURL, log)
	start.Dir = app
	var output strings.Builder
	start.Stdout, start.Stderr = &output, os.Stderr
	if err := start.Start(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the step", func() bool { return strings.Contains(read(log), "start v1") })
	writeFlows(t, app, "v2")
	waitFor(t, "the reload", func() bool { return strings.Contains(read(log), "end v2") })
	if got, want := read(log), "start v1\nstart v2\nend v2\n"; got != want {
		t.Fatalf("log:\n%s", got)
	}
	if err := start.Wait(); err != nil || output.String() != "v2 https://app.example.com" {
		t.Fatalf("output = %q, %v", output.String(), err)
	}

	// A failed build leaves the process running.
	if err := os.WriteFile(filepath.Join(app, "flows", "broken.go"), []byte("package flows\n\nfunc broken() {"), 0o644); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		response, err := http.Get(baseURL + "/rpc/world.spec")
		if err != nil {
			t.Fatalf("the World stopped for a failed build: %v", err)
		}
		response.Body.Close()
	}

	if mod := read(filepath.Join(app, "go.mod")) + read(filepath.Join(app, "go.sum")); strings.Contains(mod, "modernc.org") {
		t.Fatal("the build changed the app's go.mod or go.sum")
	}
}

// newApp writes an app that requires this module but not SQLite, as one that
// does not import the Local World does.
func newApp(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	app := t.TempDir()
	sqlite := regexp.MustCompile(`(?m)^.*modernc\.org/.*\n`)
	mod := regexp.MustCompile(`(?m)^module .*$`).ReplaceAllString(read(filepath.Join(root, "go.mod")), "module example.com/app")
	mod += fmt.Sprintf("\nrequire %s v0.0.0\n\nreplace %[1]s => %q\n", "github.com/eriicafes/go-workflow", root)
	for name, content := range map[string]string{"go.mod": mod, "go.sum": read(filepath.Join(root, "go.sum"))} {
		if err := os.WriteFile(filepath.Join(app, name), []byte(sqlite.ReplaceAllString(content, "")), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for _, dir := range []string{"flows", "start"} {
		if err := os.Mkdir(filepath.Join(app, dir), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(app, "start", "main.go"), []byte(startMain), 0o644); err != nil {
		t.Fatal(err)
	}
	writeFlows(t, app, "v1")
	return app
}

// startMain is the app's command that starts the workflow on the World at its
// first argument and prints the output. It asks again while a reload has the
// World down.
const startMain = `package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"example.com/app/flows"
	"github.com/eriicafes/go-workflow"
	remoteworld "github.com/eriicafes/go-workflow/worlds/remote"
	"github.com/eriicafes/go-workflow/worlds/rpc"
)

func main() {
	world, err := remoteworld.Connect(context.Background(), rpc.NewClient(os.Args[1]), remoteworld.Config{})
	if err != nil {
		log.Fatal(err)
	}
	ctx := workflow.NewContext(context.Background(), world)
	run, err := workflow.Start(ctx, flows.Slow{Log: os.Args[2]})
	if err != nil {
		log.Fatal(err)
	}
	for deadline := time.Now().Add(40 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		output, err := run.Value(ctx)
		if err == nil {
			fmt.Print(output)
			return
		}
		if time.Now().After(deadline) {
			log.Fatal(err)
		}
	}
}
`

// writeFlows writes the app's package. Its workflow runs a step that logs
// its start and its end with version and returns it, and that outlasts the
// test in v1.
func writeFlows(t *testing.T, app, version string) {
	t.Helper()
	source := fmt.Sprintf(`package flows

import (
	"context"
	"os"
	"time"

	"github.com/eriicafes/go-workflow"
)

type Slow struct {
	workflow.Struct[string]
	Log string
}

//use:workflow
func Run(ctx context.Context, input Slow) (string, error) {
	version, err := workflow.Step(ctx, Work, input.Log)
	return version + " " + workflow.GetWorkflowMetadata(ctx).URL, err
}

//use:step
func Work(ctx context.Context, path string) (string, error) {
	log("start", path)
	if %[1]q == "v1" {
		time.Sleep(time.Minute)
	}
	log("end", path)
	return %[1]q, nil
}

func log(event, path string) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		panic(err)
	}
	defer file.Close()
	file.WriteString(event + " " + %[1]q + "\n")
}
`, version)
	if err := os.WriteFile(filepath.Join(app, "flows", "flows.go"), []byte(source), 0o644); err != nil {
		t.Fatal(err)
	}
}

func read(path string) string {
	content, _ := os.ReadFile(path)
	return string(content)
}

// waitFor waits for what, which done reports.
func waitFor(t *testing.T, what string, done func() bool) {
	t.Helper()
	for deadline := time.Now().Add(40 * time.Second); !done(); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}
