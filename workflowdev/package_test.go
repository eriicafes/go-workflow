package workflowdev_test

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/eriicafes/go-dev"
	"github.com/eriicafes/go-workflow/workflowdev"
)

func TestPackageBuildsWithTheRegistration(t *testing.T) {
	if testing.Short() {
		t.Skip("builds binaries")
	}
	cmd, cleanup, err := workflowdev.Package("./worker").Cmd(dev.Cmd{Dir: filepath.Join("..", "internal", "workflowgen", "testdata")})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	output, err := cmd.Output()
	if err != nil || strings.Count(string(output), "\n") != 7 {
		t.Fatalf("worker registers:\n%s %v", output, err)
	}
}
