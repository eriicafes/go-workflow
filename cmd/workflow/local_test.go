package main

import (
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/workflowgen/testdata/flows"
	remoteworld "github.com/eriicafes/go-workflow/worlds/remote"
	"github.com/eriicafes/go-workflow/worlds/rpc"
)

func TestLocalServesAWorldThatExecutesTheWorkflows(t *testing.T) {
	if testing.Short() {
		t.Skip("builds binaries")
	}
	t.Setenv("WORKFLOW_REMOTE_TOKEN", "")
	wd, _ := os.Getwd()
	module := moduleFiles(t, filepath.Join(wd, "..", ".."))
	t.Chdir(filepath.Join(wd, "..", "..", "internal", "workflowgen", "testdata"))
	addr, binary := freeAddr(t), filepath.Join(t.TempDir(), "local")
	if code, err := run([]string{"local", "-o", binary, "-addr", addr, "-data-dir", t.TempDir(), "./flows"}); code != 0 || err != nil {
		t.Fatalf("local = %d, %v", code, err)
	}
	if moduleFiles(t, filepath.Join(wd, "..", "..")) != module {
		t.Fatal("the build changed the module's go.mod or go.sum")
	}

	process := exec.Command(binary)
	process.Stderr = os.Stderr
	if err := process.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- process.Wait() }()
	t.Cleanup(func() { _ = process.Process.Kill() })

	world := connect(t, "http://"+addr+"/v1/workflow")
	started, err := workflow.Start(workflow.NewContext(t.Context(), world), flows.Report{Name: "report"})
	if err != nil {
		t.Fatal(err)
	}
	if output, err := started.Value(t.Context()); err != nil || output != "report" {
		t.Fatalf("output = %q, %v", output, err)
	}

	// The address is taken, so another process fails before it opens a World.
	other := exec.Command(binary)
	if output, err := other.CombinedOutput(); err == nil || !strings.Contains(string(output), "listen") {
		t.Fatalf("a second process: %v\n%s", err, output)
	}

	if err := process.Process.Signal(os.Interrupt); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-exited:
		if err != nil {
			t.Fatalf("interrupted process: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the process outlived its interrupt")
	}
}

func TestLocalRequiresATokenFromOtherMachines(t *testing.T) {
	if testing.Short() {
		t.Skip("builds binaries")
	}
	wd, _ := os.Getwd()
	t.Chdir(filepath.Join(wd, "..", "..", "internal", "workflowgen", "testdata"))
	_, port, _ := net.SplitHostPort(freeAddr(t))
	binary := filepath.Join(t.TempDir(), "local")
	if code, err := run([]string{"local", "-o", binary, "-addr", "0.0.0.0:" + port, "-data-dir", t.TempDir(), "./flows"}); code != 0 || err != nil {
		t.Fatalf("local = %d, %v", code, err)
	}
	process := exec.Command(binary)
	process.Env = append(os.Environ(), "WORKFLOW_REMOTE_TOKEN=")
	if err := process.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = process.Process.Kill(); _ = process.Wait() })
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		response, err := http.Post("http://127.0.0.1:"+port+"/v1/workflow/rpc/world.spec", "application/cbor", nil)
		if err == nil {
			response.Body.Close()
			if response.StatusCode != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401", response.StatusCode)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
	}
}

func TestLocalRefusesBadArguments(t *testing.T) {
	wd, _ := os.Getwd()
	t.Chdir(filepath.Join(wd, "..", "..", "internal", "workflowgen", "testdata"))
	if code, err := run([]string{"local", "github.com/eriicafes/go-workflow/worlds"}); code != 1 || err == nil || !strings.Contains(err.Error(), "no functions") {
		t.Fatalf("local without directives = %d, %v", code, err)
	}
	if code, err := run([]string{"local", "-addr", "9000", "./flows"}); code != 2 || err == nil {
		t.Fatalf("local -addr 9000 = %d, %v", code, err)
	}
	if code, err := run([]string{"local", "-public-url", "app", "./flows"}); code != 2 || err == nil {
		t.Fatalf("local -public-url app = %d, %v", code, err)
	}
}

// freeAddr returns a loopback address nothing listens on.
func freeAddr(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	return listener.Addr().String()
}

// connect connects to the World at baseURL once it answers.
func connect(t *testing.T, baseURL string) *remoteworld.World {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		world, err := remoteworld.Connect(t.Context(), rpc.NewClient(baseURL), remoteworld.Config{})
		if err == nil {
			return world
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
	}
}
