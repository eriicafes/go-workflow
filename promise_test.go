package workflow_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
)

type composedInput struct{}
type composedOutput struct {
	Value int
	Name  string
}

func (composedInput) Workflow(composedOutput) {}

type decodeInput struct{ Children bool }
type decodeChildInput struct{ Value int }

func (decodeInput) Workflow(int)                {}
func (decodeChildInput) Workflow(countedOutput) {}

// countedOutputs counts how often a countedOutput was decoded.
var countedOutputs atomic.Int32

type countedOutput struct{ Value int }

func (o countedOutput) MarshalPayload() (any, error) { return o.Value, nil }

func (o *countedOutput) UnmarshalPayload(decode func(any) error) error {
	countedOutputs.Add(1)
	return decode(&o.Value)
}

func TestSettledResultsDecodeOncePerReplayWhileAGroupWaits(t *testing.T) {
	const members = 20
	for name, input := range map[string]decodeInput{"steps": {}, "child runs": {Children: true}} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var replays atomic.Int32
				countedOutputs.Store(0)
				work := func(_ context.Context, value int) (countedOutput, error) {
					time.Sleep(time.Duration(value) * time.Minute)
					return countedOutput{Value: value}, nil
				}
				registry := new(workflow.Registry)
				workflow.Register(registry, func(ctx context.Context, input decodeInput) (int, error) {
					replays.Add(1)
					var group workflow.WaitGroup
					for value := range members {
						if !input.Children {
							workflow.Go(ctx, &group, work, value)
							continue
						}
						child, err := workflow.Start(ctx, decodeChildInput{Value: value})
						if err != nil {
							return 0, err
						}
						group.Add(child.ReturnValue(ctx))
					}
					return members, group.Wait(ctx)
				})
				workflow.Register(registry, func(ctx context.Context, input decodeChildInput) (countedOutput, error) {
					err := workflow.Sleep(ctx, time.Duration(input.Value)*time.Minute)
					return countedOutput(input), err
				})
				workflow.RegisterStep(registry, work)
				world := testsupport.New(t, registry)
				defer world.Close()
				ctx := workflow.NewContext(t.Context(), world)
				run, err := workflow.Start(ctx, input)
				if err != nil {
					t.Fatal(err)
				}
				if value, err := run.Value(ctx); err != nil || value != members {
					t.Fatalf("result = %d, %v", value, err)
				}
				if got, most := countedOutputs.Load(), members*replays.Load(); got > most {
					t.Fatalf("decoded %d outputs %d times in %d replays, want at most %d", members, got, replays.Load(), most)
				}
			})
		})
	}
}

func TestThenRecoversAndRunsDependentStepsAcrossReplay(t *testing.T) {
	var sourceCalls, dependentCalls atomic.Int32
	missing := func(context.Context, struct{}) (string, error) {
		sourceCalls.Add(1)
		return "", workflow.FatalError(errors.New("missing"))
	}
	length := func(_ context.Context, name string) (int, error) {
		dependentCalls.Add(1)
		return len(name), nil
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ composedInput) (composedOutput, error) {
		source := workflow.Background(ctx, missing, struct{}{})
		recovered := workflow.Then(ctx, source, func(value string, err error) *workflow.Result[string] {
			if err != nil {
				return workflow.NewResult("Guest", nil)
			}
			return workflow.NewResult(value, nil)
		})
		calls := 0
		lengthOf := workflow.Then(ctx, recovered, func(value string, err error) *workflow.Result[int] {
			calls++
			if err != nil {
				return workflow.NewResult(0, err)
			}
			return workflow.Background(ctx, length, value)
		})
		if err := workflow.JoinOk(ctx, recovered, lengthOf); err != nil {
			return composedOutput{}, err
		}
		value, err := lengthOf.Value(ctx)
		if err != nil {
			return composedOutput{}, err
		}
		if _, err := lengthOf.Value(ctx); err != nil {
			return composedOutput{}, err
		}
		if calls != 1 {
			return composedOutput{}, errors.New("completed callback ran again")
		}
		return composedOutput{Value: value, Name: recovered.Unwrap(ctx)}, nil
	})
	workflow.RegisterStep(registry, missing)
	workflow.RegisterStep(registry, length)
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, composedInput{})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil || output.Value != 5 || output.Name != "Guest" || sourceCalls.Load() != 1 || dependentCalls.Load() != 1 {
		t.Fatalf("output=%#v err=%v calls=%d/%d", output, err, sourceCalls.Load(), dependentCalls.Load())
	}
}

func TestThenAllowsOtherSelectWinnerWhileReturnedStepIsPending(t *testing.T) {
	started := make(chan struct{})
	blocks := func(ctx context.Context, value int) (int, error) {
		close(started)
		<-ctx.Done()
		return 0, ctx.Err()
	}
	waits := func(ctx context.Context, _ struct{}) (string, error) {
		select {
		case <-started:
			return "other", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	// The two steps wait on each other, so they run inline at once.
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ composedInput) (composedOutput, error) {
		source := workflow.Background(ctx, increment, 1)
		chained := workflow.Then(ctx, source, func(value int, err error) *workflow.Result[int] {
			if err != nil {
				return workflow.NewResult(0, err)
			}
			return workflow.Background(ctx, blocks, value)
		})
		other := workflow.Background(ctx, waits, struct{}{})
		winner, err := workflow.Select(ctx, chained, other)
		if err != nil {
			return composedOutput{}, err
		}
		if winner != other {
			return composedOutput{}, errors.New("chain settled before its returned step")
		}
		return composedOutput{Name: other.Unwrap(ctx)}, nil
	})
	workflow.RegisterStep(registry, increment)
	workflow.RegisterStep(registry, blocks)
	workflow.RegisterStep(registry, waits)
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, composedInput{})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil || output.Name != "other" {
		t.Fatalf("output=%#v err=%v", output, err)
	}
}

func TestThenFollowsNestedChainWithoutAnotherEvent(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ composedInput) (composedOutput, error) {
		source := workflow.Background(ctx, increment, 1)
		outer := workflow.Then(ctx, source, func(value int, err error) *workflow.Result[int] {
			if err != nil {
				return workflow.NewResult(0, err)
			}
			inner := workflow.Background(ctx, increment, value)
			return workflow.Then(ctx, inner, func(value int, err error) *workflow.Result[int] {
				return workflow.NewResult(value*2, err)
			})
		})
		dependent := workflow.Then(ctx, outer, func(value int, err error) *workflow.Result[int] {
			return workflow.NewResult(value+4, err)
		})
		value, err := dependent.Value(ctx)
		return composedOutput{Value: value}, err
	})
	workflow.RegisterStep(registry, increment)
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, composedInput{})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil || output.Value != 10 {
		t.Fatalf("output=%#v err=%v", output, err)
	}
}

func TestThenAdoptsReturnedResultFailure(t *testing.T) {
	for _, background := range []bool{false, true} {
		t.Run(map[bool]string{false: "immediate", true: "background"}[background], func(t *testing.T) {
			failure := errors.New("returned result failed")
			fails := func(context.Context, int) (int, error) {
				return 0, workflow.FatalError(failure)
			}
			registry := new(workflow.Registry)
			workflow.Register(registry, func(ctx context.Context, _ composedInput) (composedOutput, error) {
				chained := workflow.Then(ctx, workflow.NewResult(1, nil), func(value int, err error) *workflow.Result[int] {
					if background {
						return workflow.Background(ctx, fails, value)
					}
					return workflow.NewResult(0, failure)
				})
				winner, err := workflow.Select(ctx, chained)
				if winner != chained || !errors.Is(err, failure) {
					return composedOutput{}, errors.New("chain did not adopt its returned result's failure")
				}
				if _, err := chained.Value(ctx); !errors.Is(err, failure) {
					return composedOutput{}, errors.New("chain lost its returned result's failure")
				}
				return composedOutput{Name: "failed"}, nil
			})
			workflow.RegisterStep(registry, fails)
			world := testsupport.New(t, registry)
			defer world.Close()
			ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
			defer cancel()
			run, err := workflow.Start(ctx, composedInput{})
			if err != nil {
				t.Fatal(err)
			}
			output, err := run.Value(ctx)
			if err != nil || output.Name != "failed" {
				t.Fatalf("output=%#v err=%v", output, err)
			}
		})
	}
}

func TestThenPreservesRecordedSettlementOrder(t *testing.T) {
	for _, test := range []struct {
		name    string
		later   bool
		failure bool
	}{
		{name: "earlier returned result"},
		{name: "later returned result", later: true},
		{name: "immediate failure", failure: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			world := testsupport.New(t, nil, testsupport.HoldQueue())
			defer world.Close()
			fn := func(ctx context.Context, _ composedInput) (composedOutput, error) {
				first := workflow.Background(ctx, increment, 0)
				middle := workflow.Background(ctx, increment, 1)
				last := workflow.Background(ctx, increment, 2)
				source, returned := last, first
				if test.later {
					source, returned = first, last
				}
				chained := workflow.Then(ctx, source, func(value int, err error) *workflow.Result[int] {
					if test.failure {
						return workflow.NewResult(0, errors.New("chain failed"))
					}
					return returned
				})
				if err := workflow.JoinOk(ctx, first, middle, last); err != nil {
					return composedOutput{}, err
				}
				winner, err := workflow.Select(ctx, chained, middle)
				if err != nil {
					return composedOutput{}, err
				}
				if winner != middle {
					return composedOutput{}, errors.New("chain won before it could settle")
				}
				return composedOutput{Value: middle.Unwrap(ctx)}, nil
			}
			// Steps are queued, so the manual queue decides the order they settle in.
			t.Setenv("WORKFLOW_MAX_INLINE_STEPS", "0")
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			clientCtx := workflow.NewContext(ctx, world)
			run, err := workflow.Start(clientCtx, composedInput{})
			if err != nil {
				t.Fatal(err)
			}
			registry := new(workflow.Registry)
			workflow.Register(registry, fn)
			workflow.RegisterStep(registry, increment)
			bound := worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(world)}
			// The manual queue executes first, middle, then last before replaying
			// the flow, so every result is visible when Select compares them.
			for len(world.Held()) != 0 {
				message := world.Held()[0]
				if err := execute(ctx, bound, message); err != nil {
					t.Fatal(err)
				}
				if err := world.Acknowledge(ctx, message.ID); err != nil {
					t.Fatal(err)
				}
			}
			output, err := run.Value(clientCtx)
			if err != nil || output.Value != 2 {
				t.Fatalf("output=%#v err=%v", output, err)
			}
		})
	}
}
