package workflow_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/testworld"
)

func TestRegistryExecutesRegisteredWorkflowsAndSteps(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input registryInput) (string, error) {
		return workflow.Step(ctx, registryShout, input.Name)
	})
	workflow.RegisterStep(registry, registryShout, workflow.StepOptions{MaxRetries: 1})
	runners := registry.Runners()
	if len(runners) != 2 {
		t.Fatalf("Runners holds %d runners, want 2", len(runners))
	}
	if step := runners[worlds.StepName(registryShout)]; !step.IsStep() || step.MaxRetries() != 1 {
		t.Fatalf("step runner = %+v", step)
	}
	world := testworld.New(registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 5*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, registryInput{Name: "ada"})
	if err != nil {
		t.Fatal(err)
	}
	if out, err := run.Value(ctx); err != nil || out != "ADA" {
		t.Fatalf("Value = %q, %v", out, err)
	}
}

func TestRegisterWithNilRegistryAddsToRegistered(t *testing.T) {
	workflow.RegisterStep(nil, registryDefaultStep)
	if _, ok := workflow.Registered().Runners()[worlds.StepName(registryDefaultStep)]; !ok {
		t.Fatal("Registered does not hold a step registered with a nil Registry")
	}
}

func TestRegisterPanicsOnARepeatedName(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.RegisterStep(registry, registryShout)
	defer func() {
		if recovered := recover(); recovered == nil || !strings.Contains(recovered.(string), "registered twice") {
			t.Fatalf("recovered %v, want a repeated registration panic", recovered)
		}
	}()
	workflow.RegisterStep(registry, registryShout)
}

type registryInput struct{ Name string }

func (registryInput) Workflow(string) {}

func registryShout(_ context.Context, name string) (string, error) {
	return strings.ToUpper(name), nil
}

func registryDefaultStep(context.Context, struct{}) (struct{}, error) {
	return struct{}{}, nil
}

func TestWorldsRefuseAnEmptyRegistry(t *testing.T) {
	if err := worlds.CheckExecutor(new(workflow.Registry)); !errors.Is(err, worlds.ErrNoRunners) {
		t.Fatalf("CheckExecutor(empty Registry) = %v, want ErrNoRunners", err)
	}
	registry := new(workflow.Registry)
	workflow.RegisterStep(registry, registryShout)
	for _, executor := range []worlds.Executor{nil, (*workflow.Registry)(nil), worlds.Runners(), registry} {
		if err := worlds.CheckExecutor(executor); err != nil {
			t.Fatalf("CheckExecutor(%T) = %v", executor, err)
		}
	}
}
