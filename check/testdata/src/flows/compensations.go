package flows

import (
	"context"
	"errors"

	"github.com/eriicafes/go-workflow"
)

func reserve(ctx context.Context, in Input) (string, error) { return in.Name, nil }

func release(ctx context.Context, id string) (struct{}, error) { return struct{}{}, nil }

// A compensation that checks the named error result sees the workflow's error.
func NamedResult(ctx context.Context, in Input) (_ Output, err error) {
	id, err := workflow.Step(ctx, reserve, in)
	if err != nil {
		return Output{}, err
	}
	defer func() {
		if err != nil {
			workflow.Step(ctx, release, id)
		}
	}()
	defer func() {
		if errors.Is(err, context.Canceled) {
			return
		} else if err != nil {
			workflow.Step(ctx, release, id)
		}
	}()
	return Output{Name: id}, nil
}

// Another error variable is not the named result.
func OtherVariable(ctx context.Context, in Input) (_ Output, err error) {
	id, stepErr := workflow.Step(ctx, reserve, in)
	defer func() {
		if stepErr != nil { // want `deferred compensation checks stepErr, not the error the workflow returns; check the workflow's error result err`
			workflow.Step(ctx, release, id)
		}
	}()
	return Output{}, nil
}

// An unnamed error result can't be read by a deferred function.
func UnnamedResult(ctx context.Context, in Input) (Output, error) {
	id, err := workflow.Step(ctx, reserve, in)
	if err != nil {
		return Output{}, err
	}
	defer func() {
		if err != nil { // want `deferred compensation checks err, not the error the workflow returns; name the workflow's error result, as in \(_ Output, err error\), and check it`
			workflow.Step(ctx, release, id)
		}
	}()
	return Output{}, errors.New("declined")
}

// A blank error result can't be read either.
func BlankResult(ctx context.Context, in Input) (out Output, _ error) {
	id, err := workflow.Step(ctx, reserve, in)
	defer func() {
		if err != nil { // want `deferred compensation checks err, not the error the workflow returns; name the workflow's error result, as in \(_ Output, err error\), and check it`
			workflow.Step(ctx, release, id)
		}
	}()
	return out, err
}

// A shadowed err is not the named result.
func ShadowedResult(ctx context.Context, in Input) (_ Output, err error) {
	if id, err := workflow.Step(ctx, reserve, in); err == nil {
		defer func() {
			if err != nil { // want `deferred compensation checks a shadowed err, not the workflow's error result; check the result itself`
				workflow.Step(ctx, release, id)
			}
		}()
	}
	return Output{}, nil
}

// A deferred function that compensates nothing, or always runs its step, is
// not a compensation the check reads.
func OtherDefers(ctx context.Context, in Input) (Output, error) {
	id, stepErr := workflow.Step(ctx, reserve, in)
	defer func() {
		if stepErr != nil {
			_ = id
		}
	}()
	defer workflow.Step(ctx, release, id)
	return Output{}, nil
}
