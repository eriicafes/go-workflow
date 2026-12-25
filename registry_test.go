package workflow_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
)

func TestRegistryExecutesRegisteredWorkflowsAndSteps(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input registryInput) (string, error) {
		return workflow.Step(ctx, registryShout, input.Name)
	})
	workflow.RegisterStep(registry, registryShout, workflow.StepOptions{MaxRetries: 1})
	functions := registry.Functions()
	if len(functions.Workflows) != 1 || len(functions.Steps) != 1 {
		t.Fatalf("Functions = %+v, want one workflow and one step", functions)
	}
	if step, ok := functions.Steps[worlds.StepName(registryShout)]; !ok || step.MaxRetries() != 1 {
		t.Fatalf("step function = %+v", step)
	}
	world := testsupport.New(t, registry)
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
	if _, ok := workflow.Registered().Functions().Steps[worlds.StepName(registryDefaultStep)]; !ok {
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
	if err := worlds.CheckExecutor(new(workflow.Registry)); !errors.Is(err, worlds.ErrNoFunctions) {
		t.Fatalf("CheckExecutor(empty Registry) = %v, want ErrNoFunctions", err)
	}
	registry := new(workflow.Registry)
	workflow.RegisterStep(registry, registryShout)
	for _, executor := range []worlds.Executor{nil, (*workflow.Registry)(nil), worlds.Functions{}, registry} {
		if err := worlds.CheckExecutor(executor); err != nil {
			t.Fatalf("CheckExecutor(%T) = %v", executor, err)
		}
	}
}
