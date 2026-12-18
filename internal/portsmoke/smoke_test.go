package portsmoke

import (
	"context"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/testworld"
)

type smokeInput struct {
	workflow.Struct[int]
	N int
}


func smokeDouble(_ context.Context, n int) (int, error) { return n * 2, nil }

func TestPortSmoke(t *testing.T) {
	world := testworld.New(worlds.Runners(
		workflow.Use(func(ctx context.Context, input smokeInput) (int, error) {
			a, err := workflow.Step(ctx, smokeDouble, input.N)
			if err != nil {
				return 0, err
			}
			if err := workflow.Sleep(ctx, 10*time.Millisecond); err != nil {
				return 0, err
			}
			return workflow.InlineStep(ctx, smokeDouble, a)
		}),
		workflow.UseStep(smokeDouble),
	))
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 5*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, smokeInput{N: 3})
	if err != nil {
		t.Fatal(err)
	}
	if out, err := run.Value(ctx); err != nil || out != 12 {
		t.Fatalf("out = %d, %v", out, err)
	}
}

type hookInput struct {
	workflow.Struct[string]
	Token string
}

type cancelInput struct {
	workflow.Struct[string]
}

type parentInput struct {
	workflow.Struct[int]
}

func smokeBlock(ctx context.Context, _ struct{}) (string, error) {
	select {
	case <-ctx.Done():
		return "cancelled: " + context.Cause(ctx).Error(), nil
	case <-time.After(3 * time.Second):
		return "not cancelled", nil
	}
}

func newSmokeWorld() *testworld.World {
	return testworld.New(worlds.Runners(
		workflow.Use(func(ctx context.Context, input hookInput) (string, error) {
			hook := workflow.CreateHook[string](ctx, workflow.HookOption{Token: input.Token})
			a, err := hook.Next(ctx)
			if err != nil {
				return "", err
			}
			b, err := hook.Next(ctx)
			return a + b, err
		}),
		workflow.Use(func(ctx context.Context, _ cancelInput) (string, error) {
			cctx, cancel, err := workflow.WithTimeout(ctx, 200*time.Millisecond)
			if err != nil {
				return "", err
			}
			defer cancel()
			return workflow.Step(workflow.SetMaxInlineSteps(cctx, 0), smokeBlock, struct{}{})
		}),
		workflow.Use(func(ctx context.Context, _ parentInput) (int, error) {
			child, err := workflow.Start(ctx, smokeInput{N: 5})
			if err != nil {
				return 0, err
			}
			return child.Value(ctx)
		}),
		workflow.Use(func(ctx context.Context, input smokeInput) (int, error) {
			return workflow.Step(ctx, smokeDouble, input.N)
		}),
		workflow.UseStep(smokeDouble),
		workflow.UseStep(smokeBlock),
	))
}

func TestPortSmokeHook(t *testing.T) {
	world := newSmokeWorld()
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 5*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, hookInput{Token: "tok-smoke"})
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range []string{"a", "b"} {
		if err := workflow.ResumeHookWithRetries(ctx, "tok-smoke", v, 50, 20*time.Millisecond); err != nil {
			t.Fatal(err)
		}
	}
	if out, err := run.Value(ctx); err != nil || out != "ab" {
		t.Fatalf("out = %q, %v", out, err)
	}
}

func TestPortSmokeCancel(t *testing.T) {
	world := newSmokeWorld()
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 5*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, cancelInput{})
	if err != nil {
		t.Fatal(err)
	}
	if out, err := run.Value(ctx); err != nil || out != "cancelled: context deadline exceeded" {
		t.Fatalf("out = %q, %v", out, err)
	}
}

func TestPortSmokeChild(t *testing.T) {
	world := newSmokeWorld()
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 5*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, parentInput{})
	if err != nil {
		t.Fatal(err)
	}
	if out, err := run.Value(ctx); err != nil || out != 10 {
		t.Fatalf("out = %d, %v", out, err)
	}
}
