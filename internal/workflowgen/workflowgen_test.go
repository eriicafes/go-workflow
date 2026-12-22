package workflowgen_test

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/eriicafes/go-workflow/internal/workflowgen"
)

func TestGenerateWritesAFileForEachMarkedPackageOfTheBuild(t *testing.T) {
	files, err := workflowgen.Generate(workflowgen.Config{Dir: "testdata"}, "./worker")
	if err != nil {
		t.Fatal(err)
	}
	wantDirs := []string{"billing/flows", "flows", "names"}
	if len(files) != len(wantDirs) {
		t.Fatalf("generated %d files, want %d", len(files), len(wantDirs))
	}
	for index, file := range files {
		want, _ := filepath.Abs(filepath.Join("testdata", wantDirs[index], workflowgen.FileName))
		if file.Path != want {
			t.Fatalf("file %d is %s, want %s", index, file.Path, want)
		}
	}
	flows := string(files[1].Source)
	for _, want := range []string{
		"package flows\n",
		"func init() {\n",
		"workflow.Register(nil, Generate)\n",
		"workflow.RegisterStep(nil, notify, workflow.StepOptions{MaxRetries: 0})\n",
		"workflow.RegisterStep(nil, Upload, workflow.StepOptions{MaxRetries: 5})\n",
		"workflow.RegisterStep(nil, Revert)\n",
	} {
		if !strings.Contains(flows, want) {
			t.Fatalf("generated file lacks %q:\n%s", want, flows)
		}
	}
	if strings.Contains(flows, "helper") {
		t.Fatalf("generated file registers an unmarked function:\n%s", flows)
	}
	names := string(files[2].Source)
	if !strings.Contains(names, `import workflow2 "github.com/eriicafes/go-workflow"`) || !strings.Contains(names, "workflow2.Register(nil, Run)") {
		t.Fatalf("generated file does not rename an import the package declares:\n%s", names)
	}
}

func TestGenerateReportsEveryProblem(t *testing.T) {
	_, err := workflowgen.Generate(workflowgen.Config{Dir: "testdata"}, "./bad", "./handwritten")
	if err == nil {
		t.Fatal("Generate accepted malformed directives")
	}
	lines := strings.Split(err.Error(), "\n")
	want := []string{
		"handwritten/workflow_gen.go: remove it",
		`bad.go:6:1: unknown step option "retries=1", the only option is maxRetries=N`,
		"bad.go:9:1: workflow input must be a named package type",
	}
	if len(lines) != len(want) {
		t.Fatalf("got errors:\n%s", err)
	}
	for index, line := range lines {
		if !strings.Contains(line, want[index]) {
			t.Fatalf("error %d is %q, want it to contain %q", index, line, want[index])
		}
	}
}

func TestOverlayAddsTheFilesToTheirPackages(t *testing.T) {
	files := []workflowgen.File{{Path: "/app/flows/workflow_gen.go", Source: []byte("package flows\n")}}
	dir := filepath.Join(t.TempDir(), "overlay")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "stale.go"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	path, err := workflowgen.Overlay(dir, files)
	if err != nil {
		t.Fatal(err)
	}
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var overlay struct{ Replace map[string]string }
	if err := json.Unmarshal(content, &overlay); err != nil {
		t.Fatal(err)
	}
	source, err := os.ReadFile(overlay.Replace["/app/flows/workflow_gen.go"])
	if err != nil || string(source) != "package flows\n" {
		t.Fatalf("overlay %s adds %q, %v", content, source, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "stale.go")); !os.IsNotExist(err) {
		t.Fatal("Overlay kept a file the directory held")
	}
}

func TestOnlyBuildsWithTheOverlayLinkTheWorkflowFunctions(t *testing.T) {
	if testing.Short() {
		t.Skip("builds binaries")
	}
	files, err := workflowgen.Generate(workflowgen.Config{Dir: "testdata"}, "./worker")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	overlay, err := workflowgen.Overlay(filepath.Join(dir, "overlay"), files)
	if err != nil {
		t.Fatal(err)
	}
	build := func(pkg, name string, flags ...string) []byte {
		binary := filepath.Join(dir, name)
		args := append(append([]string{"build"}, flags...), "-o", binary, "./testdata/"+pkg)
		if output, err := exec.Command("go", args...).CombinedOutput(); err != nil {
			t.Fatalf("build %s: %v\n%s", pkg, err, output)
		}
		content, err := os.ReadFile(binary)
		if err != nil {
			t.Fatal(err)
		}
		return content
	}
	if bytes.Contains(build("client", "client"), []byte("linked-workflow-marker")) {
		t.Fatal("a client links the workflow functions")
	}
	if bytes.Contains(build("worker", "plain-worker"), []byte("linked-workflow-marker")) {
		t.Fatal("a worker built without the overlay links the workflow functions")
	}
	build("worker", "worker", "-overlay="+overlay)
	output, err := exec.Command(filepath.Join(dir, "worker")).Output()
	if err != nil {
		t.Fatal(err)
	}
	want := strings.Join([]string{
		"step//github.com/eriicafes/go-workflow/internal/workflowgen/testdata/flows//Render retries=3",
		"step//github.com/eriicafes/go-workflow/internal/workflowgen/testdata/flows//Revert retries=3",
		"step//github.com/eriicafes/go-workflow/internal/workflowgen/testdata/flows//Upload retries=5",
		"step//github.com/eriicafes/go-workflow/internal/workflowgen/testdata/flows//notify retries=0",
	}, "\n")
	if !strings.Contains(string(output), want) || strings.Count(string(output), "workflow//") != 3 {
		t.Fatalf("worker registers:\n%s", output)
	}
}
