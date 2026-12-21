package worlds_test

import (
	"context"
	"testing"

	"github.com/eriicafes/go-workflow/worlds"
)

func TestLinked(t *testing.T) {
	run := func(context.Context, []byte) ([]byte, error) { return nil, nil }
	worlds.Register(worlds.NewRunner("workflow//linked//Flow", run), worlds.NewStepRunner("step//linked//step", 3, run))

	linked := worlds.Linked(worlds.NewStepRunner("step//linked//step", 1, run), worlds.NewStepRunner("step//linked//extra", 0, run))
	if _, ok := linked["workflow//linked//Flow"]; !ok {
		t.Fatal("Linked does not hold a registered workflow")
	}
	if step := linked["step//linked//step"]; step.MaxRetries() != 1 {
		t.Fatalf("a value does not replace the registered runner with its name: retries %d", step.MaxRetries())
	}
	if _, ok := linked["step//linked//extra"]; !ok {
		t.Fatal("Linked does not hold a value")
	}
	if step := worlds.Linked()["step//linked//step"]; step.MaxRetries() != 3 {
		t.Fatal("a value Linked was given changed the registered runners")
	}

	defer func() {
		if recover() == nil {
			t.Fatal("registering a name twice did not panic")
		}
	}()
	worlds.Register(worlds.NewRunner("workflow//linked//Flow", run))
}
