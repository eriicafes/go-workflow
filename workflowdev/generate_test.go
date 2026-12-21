package workflowdev_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/eriicafes/go-dev"
	"github.com/eriicafes/go-workflow/workflowdev"
)

func TestGenerateWritesRegistration(t *testing.T) {
	path := filepath.Join("testdata", "flows", "workflow_gen.go")
	t.Cleanup(func() { os.Remove(path) })
	if err := workflowdev.Generate().Prepare(context.Background(), dev.Cmd{Dir: "testdata"}); err != nil {
		t.Fatal(err)
	}
	source, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(source), "workflow.RegisterStep(r, Render)") {
		t.Fatalf("generated file does not register Render:\n%s", source)
	}
}
