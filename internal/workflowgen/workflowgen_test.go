package workflowgen_test

import (
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/workflowgen"
	billing "github.com/eriicafes/go-workflow/internal/workflowgen/testdata/billing/flows"
	"github.com/eriicafes/go-workflow/internal/workflowgen/testdata/flows"
	"github.com/eriicafes/go-workflow/internal/workflowgen/testdata/worker"
	"github.com/eriicafes/go-workflow/worlds"
)

var update = flag.Bool("update", false, "rewrite the generated testdata file")

func TestGenerate(t *testing.T) {
	config := workflowgen.Config{
		Dir:      "testdata/worker",
		WorkDir:  "testdata/worker",
		Patterns: []string{"../flows", "../billing/flows"},
		Func:     "Runners",
	}
	source, err := workflowgen.Generate(config)
	if err != nil {
		t.Fatal(err)
	}
	golden := filepath.Join("testdata", "worker", "runners_gen.go")
	if *update {
		if err := os.WriteFile(golden, source, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(golden)
	if err != nil {
		t.Fatal(err)
	}
	if string(source) != string(want) {
		t.Fatalf("generated file differs from %s, run go test -update:\n%s", golden, source)
	}
	again, err := workflowgen.Generate(config)
	if err != nil {
		t.Fatal(err)
	}
	if string(again) != string(source) {
		t.Fatal("generating again changed the file")
	}
}

func TestGeneratedRunnersMatchManualRegistration(t *testing.T) {
	manual := worlds.Runners(
		workflow.Use(billing.Bill),
		workflow.Use(flows.Generate),
		workflow.UseStep(flows.Notify, workflow.StepOptions{MaxRetries: 0}),
		workflow.UseStep(flows.Render),
		workflow.UseStep(flows.Upload, workflow.StepOptions{MaxRetries: 5}),
	)
	generated := worker.Runners()
	if len(generated) != len(manual) {
		t.Fatalf("generated %d runners, want %d", len(generated), len(manual))
	}
	for name, want := range manual {
		got, ok := generated[name]
		if !ok {
			t.Fatalf("runner %s was not generated", name)
		}
		if got.IsStep() != want.IsStep() || got.MaxRetries() != want.MaxRetries() {
			t.Fatalf("runner %s: step %v retries %d, want step %v retries %d", name, got.IsStep(), got.MaxRetries(), want.IsStep(), want.MaxRetries())
		}
	}
}

func TestGenerateInTheScannedPackage(t *testing.T) {
	source, err := workflowgen.Generate(workflowgen.Config{Dir: "testdata/flows", WorkDir: "testdata/flows", Patterns: []string{"."}, Func: "runners"})
	if err != nil {
		t.Fatal(err)
	}
	text := string(source)
	if !strings.Contains(text, "package flows\n") || !strings.Contains(text, "workflow.Use(Generate)") || strings.Contains(text, "testdata/flows\"") {
		t.Fatalf("generated file does not register the package's own functions unqualified:\n%s", text)
	}
}

func TestGenerateReportsEveryProblem(t *testing.T) {
	_, err := workflowgen.Generate(workflowgen.Config{Dir: "testdata/worker", WorkDir: "testdata", Patterns: []string{"./bad"}, Func: "Runners"})
	if err == nil {
		t.Fatal("Generate accepted malformed directives")
	}
	lines := strings.Split(err.Error(), "\n")
	want := []string{
		"bad.go:6:1: unexported must be exported to be registered from",
		`bad.go:9:1: unknown step option "retries=1", the only option is maxRetries=N`,
		"bad.go:12:1: workflow input must be a named package type",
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

func TestGenerateWithoutDirectives(t *testing.T) {
	_, err := workflowgen.Generate(workflowgen.Config{Dir: "testdata/worker", WorkDir: "testdata/worker", Patterns: []string{"."}, Func: "Runners"})
	if err == nil || !strings.Contains(err.Error(), "no //workflow: directives") {
		t.Fatalf("got %v, want an error for packages without directives", err)
	}
}

func TestGenerateRejectsAnInvalidFunctionName(t *testing.T) {
	_, err := workflowgen.Generate(workflowgen.Config{Dir: "testdata/worker", Patterns: []string{"../flows"}, Func: "run ners"})
	if err == nil {
		t.Fatal("Generate accepted an invalid function name")
	}
}
