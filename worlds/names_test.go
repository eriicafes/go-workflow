package worlds_test

import (
	"context"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

type namedFlow struct{}

func (namedFlow) Workflow(struct{}) {}

func (namedFlow) report(context.Context, int) (int, error) { return 0, nil }

func (*namedFlow) publish(context.Context, int) (int, error) { return 0, nil }

// nested is not inlined, so its closure keeps the name it is compiled under.
//
//go:noinline
func (namedFlow) nested() func(context.Context, int) (int, error) {
	return func(context.Context, int) (int, error) { return 0, nil }
}

func plainStep(context.Context, int) (int, error) { return 0, nil }

func genericStep[T any](context.Context, T) (T, error) {
	var zero T
	return zero, nil
}

// Workflows and steps are named in the Workflow SDK's form, with a step's
// Go name after its package path, without a method value's -fm suffix.
func TestNamesTakeTheWorkflowSDKsForm(t *testing.T) {
	const pkg = "github.com/eriicafes/go-workflow/worlds_test"
	if got := worlds.WorkflowName[namedFlow](); got != "workflow//"+pkg+"//namedFlow" {
		t.Errorf("WorkflowName = %q", got)
	}
	closure := func(context.Context, int) (int, error) { return 0, nil }
	for _, test := range []struct {
		fn   any
		want string
	}{
		{plainStep, "step//" + pkg + "//plainStep"},
		{closure, "step//" + pkg + "//TestNamesTakeTheWorkflowSDKsForm.func1"},
		{namedFlow{}.report, "step//" + pkg + "//namedFlow.report"},
		{(&namedFlow{}).publish, "step//" + pkg + "//(*namedFlow).publish"},
		{namedFlow{}.nested(), "step//" + pkg + "//namedFlow.nested.func1"},
		{genericStep[time.Duration], "step//" + pkg + "//genericStep[...]"},
	} {
		if got := worlds.StepName(test.fn); got != test.want {
			t.Errorf("StepName = %q, want %q", got, test.want)
		}
	}
}
