package runtime_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/eriicafes/go-workflow/internal/nativecore/nativecoretest"
	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
)

// A World call the core asks for alone runs on the delivery's goroutine, and
// its panic still ends the process, as a call on a goroutine of its own
// does, even when the delivery's caller recovers panics.
func TestALoneWorldCallThatPanicsEndsTheProcess(t *testing.T) {
	if os.Getenv("WORKFLOW_TEST_PANICKING_WORLD") != "" {
		world := panickingWorld{testsupport.New(t, nil)}
		defer func() {
			if recover() != nil {
				os.Exit(3)
			}
		}()
		message := worlds.QueuePayload{WorkflowInvoke: &worlds.WorkflowInvokePayload{RunID: "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX"}}
		meta := worlds.QueueMeta{QueueName: "__wkf_workflow_order", MessageID: "msg_1", Attempt: 1}
		runtime.New(world).Execute(context.Background(), worlds.Functions{}, message, meta)
		os.Exit(4)
	}
	command := exec.Command(os.Args[0], "-test.run=^TestALoneWorldCallThatPanicsEndsTheProcess$")
	command.Env = append(os.Environ(), "WORKFLOW_TEST_PANICKING_WORLD=1")
	output, err := command.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 2 || !strings.Contains(string(output), "panic: the World panicked") || !strings.Contains(string(output), "RunsGet") {
		t.Fatalf("the process ended with %v:\n%s", err, output)
	}
}

// panickingWorld panics when a run is read.
type panickingWorld struct{ worlds.World }

func (panickingWorld) RunsGet(context.Context, worlds.RunsGetParams) (worlds.Run, error) {
	panic("the World panicked")
}

// TestMain compiles the native core before any test's deadline starts.
func TestMain(m *testing.M) { nativecoretest.Main(m) }
