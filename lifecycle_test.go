package workflow_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
)

type lifecycleInput struct{ Fail bool }
type lifecycleOutput struct{ Value int }

func (lifecycleInput) Workflow(lifecycleOutput) {}

func TestLifecycleHooks(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(_ context.Context, input lifecycleInput) (lifecycleOutput, error) {
		if input.Fail {
			return lifecycleOutput{}, errors.New("lifecycle failure")
		}
		return lifecycleOutput{Value: 7}, nil
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 10*time.Second)
	defer cancel()

	// Hooks see every run in the process, so they keep to this test's
	// workflow.
	name := worlds.WorkflowName[lifecycleInput, lifecycleOutput]()
	completed := make(chan workflow.RunCompletedHookParams, 4)
	failed := make(chan workflow.RunFailedHookParams, 4)
	order := make(chan int, 12)
	unregister := workflow.RegisterLifecycleHooks(workflow.LifecycleHooks{
		OnRunCompleted: func(_ context.Context, params workflow.RunCompletedHookParams) {
			if params.WorkflowName == name {
				order <- 1
				completed <- params
			}
		},
		OnRunFailed: func(_ context.Context, params workflow.RunFailedHookParams) {
			if params.WorkflowName == name {
				failed <- params
			}
		},
	})
	// A hook that panics leaves the next one to run.
	unregisterPanic := workflow.RegisterLifecycleHooks(workflow.LifecycleHooks{
		OnRunCompleted: func(_ context.Context, params workflow.RunCompletedHookParams) {
			if params.WorkflowName == name {
				order <- 2
				panic("hook")
			}
		},
	})
	last := workflow.RegisterLifecycleHooks(workflow.LifecycleHooks{
		OnRunCompleted: func(_ context.Context, params workflow.RunCompletedHookParams) {
			if params.WorkflowName == name {
				order <- 3
			}
		},
	})
	defer unregister()
	defer unregisterPanic()
	defer last()

	run, err := workflow.Start(ctx, lifecycleInput{})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case params := <-completed:
		if params.Run.ID() != run.ID() || params.WorkflowName != name {
			t.Fatalf("completed params = %+v", params)
		}
		if output, err := params.Run.Value(ctx); err != nil || output == nil {
			t.Fatalf("completed run value = %v, %v", output, err)
		}
	case <-ctx.Done():
		t.Fatal("OnRunCompleted was not called")
	}
	for want := 1; want <= 3; want++ {
		select {
		case got := <-order:
			if got != want {
				t.Fatalf("hook %d ran, want %d", got, want)
			}
		case <-ctx.Done():
			t.Fatalf("hook %d did not run", want)
		}
	}

	failing, err := workflow.Start(ctx, lifecycleInput{Fail: true})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case params := <-failed:
		if params.Run.ID() != failing.ID() || params.Error == nil || params.Error.ErrorCode == "" || params.Error.Cause == nil || params.Error.Cause.Error() != "lifecycle failure" {
			t.Fatalf("failed params = %+v, error %+v", params, params.Error)
		}
	case <-ctx.Done():
		t.Fatal("OnRunFailed was not called")
	}

	// Unregistered hooks are not called.
	unregister()
	unregisterPanic()
	last()
	other, err := workflow.Start(ctx, lifecycleInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.Value(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-completed:
		t.Fatal("an unregistered hook was called")
	case <-time.After(50 * time.Millisecond):
	}
}
