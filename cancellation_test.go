package workflow_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

type cancellationInput struct{}
type cancellationOutput struct {
	Cause     string
	Cancelled bool
}

func (cancellationInput) Workflow(cancellationOutput) {}

func TestCancellationConstructorsReturnErrorsOutsideWorkflowContext(t *testing.T) {
	ctx, cancel, err := workflow.WithCancel(context.Background())
	if ctx != nil || cancel != nil || !errors.Is(err, workflow.ErrNoWorkflow) {
		t.Fatalf("WithCancel: ctx=%v cancelNil=%t err=%v", ctx, cancel == nil, err)
	}
	ctx, cancelCause, err := workflow.WithCancelCause(context.Background())
	if ctx != nil || cancelCause != nil || !errors.Is(err, workflow.ErrNoWorkflow) {
		t.Fatalf("WithCancelCause: ctx=%v cancelNil=%t err=%v", ctx, cancelCause == nil, err)
	}
}

func TestCancellationConstructorsReturnErrorsInStepContext(t *testing.T) {
	step := func(ctx context.Context, _ struct{}) (cancellationOutput, error) {
		cancelCtx, cancel, err := workflow.WithCancel(ctx)
		if cancelCtx != nil || cancel != nil || !errors.Is(err, workflow.ErrNoWorkflow) {
			return cancellationOutput{}, errors.New("WithCancel did not return ErrNoWorkflow in step context")
		}
		cancelCtx, cancelCause, err := workflow.WithCancelCause(ctx)
		if cancelCtx != nil || cancelCause != nil || !errors.Is(err, workflow.ErrNoWorkflow) {
			return cancellationOutput{}, errors.New("WithCancelCause did not return ErrNoWorkflow in step context")
		}
		return cancellationOutput{}, nil
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ cancellationInput) (cancellationOutput, error) {
		return workflow.Step(ctx, step, struct{}{})
	})
	workflow.RegisterStep(registry, step)
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, stop := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer stop()
	run, err := workflow.Start(ctx, cancellationInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestCancelledStepRecordsItsOwnResultAndAbortsWithoutRetry(t *testing.T) {
	// One step returns a value once it sees the cancellation, the other gives
	// up with the context's error.
	sawStep := func(ctx context.Context, _ struct{}) (string, error) {
		<-ctx.Done()
		return context.Cause(ctx).Error(), nil
	}
	gaveUpStep := func(ctx context.Context, _ struct{}) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	}
	// A step that returns the cause is retried as any other error.
	threwStep := func(ctx context.Context, _ struct{}) (string, error) {
		<-ctx.Done()
		return "", context.Cause(ctx)
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ cancellationInput) (cancellationOutput, error) {
		cancelCtx, cancel, err := workflow.WithCancelCause(ctx)
		if err != nil {
			return cancellationOutput{}, err
		}
		saw := workflow.Background(cancelCtx, sawStep, struct{}{})
		gaveUp := workflow.Background(cancelCtx, gaveUpStep, struct{}{})
		threw := workflow.Background(cancelCtx, threwStep, struct{}{})
		if err := cancel(errors.New("stop work")); err != nil {
			return cancellationOutput{}, err
		}
		if err := cancel(errors.New("ignored")); err != nil {
			return cancellationOutput{}, err
		}
		cause, err := saw.Value(ctx)
		if err != nil {
			return cancellationOutput{}, err
		}
		_, err = gaveUp.Value(ctx)
		_, threwErr := threw.Value(ctx)
		retried := threwErr != nil && strings.HasSuffix(threwErr.Error(), "failed after 1 retry: stop work")
		return cancellationOutput{Cause: cause, Cancelled: aborted(err) && retried}, nil
	})
	workflow.RegisterStep(registry, sawStep)
	workflow.RegisterStep(registry, gaveUpStep)
	workflow.RegisterStep(registry, threwStep, workflow.StepOptions{MaxRetries: 1})
	// The steps run inline, at once, while the flow cancels them.
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, cancellationInput{})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil || !output.Cancelled || output.Cause != "stop work" {
		t.Fatalf("output=%#v err=%v", output, err)
	}
	// Only the step that returned its cause is retried.
	events, err := world.EventsList(ctx, worlds.EventsListInput{RunID: worlds.RunID(run.ID())})
	if err != nil {
		t.Fatal(err)
	}
	retried := map[string]int{}
	for _, event := range events.Data {
		if event.EventType == worlds.EventTypeStepRetrying {
			retried[event.CorrelationID]++
		}
	}
	if len(retried) != 1 {
		t.Fatalf("retried steps = %v, want only the one that returned its cause", retried)
	}
}

func TestStepCanCancelItsDurableContext(t *testing.T) {
	step := func(ctx context.Context, _ struct{}) (struct{}, error) {
		cancel, ok := workflow.CancelFunc(ctx)
		if !ok {
			return struct{}{}, errors.New("missing controller")
		}
		if err := cancel(); err != nil {
			return struct{}{}, err
		}
		<-ctx.Done()
		return struct{}{}, ctx.Err()
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ cancellationInput) (cancellationOutput, error) {
		cancelCtx, _, err := workflow.WithCancel(ctx)
		if err != nil {
			return cancellationOutput{}, err
		}
		_, err = workflow.Step(cancelCtx, step, struct{}{})
		return cancellationOutput{Cancelled: aborted(err)}, nil
	})
	workflow.RegisterStep(registry, step)
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, cancellationInput{})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil || !output.Cancelled {
		t.Fatalf("output=%#v err=%v", output, err)
	}
}

func TestCancelAnyPreservesBaseValuesAndObservesEverySource(t *testing.T) {
	for sourceIndex := range 3 {
		t.Run([]string{"base", "left", "right"}[sourceIndex], func(t *testing.T) {
			type valueKey struct{}
			observed := make(chan bool, 1)
			// Values the workflow sets on ctx don't reach a step, which runs
			// without replaying the workflow, so the step checks metadata and
			// the cause.
			step := func(ctx context.Context, _ struct{}) (struct{}, error) {
				_, controller := workflow.CancelFunc(ctx)
				observed <- !controller && workflow.GetWorkflowMetadata(ctx).RunID != "" && context.Cause(ctx).Error() == "chosen source"
				return struct{}{}, nil
			}
			registry := new(workflow.Registry)
			workflow.Register(registry, func(ctx context.Context, _ cancellationInput) (cancellationOutput, error) {
				base, cancelBase, err := workflow.WithCancelCause(context.WithValue(ctx, valueKey{}, "base value"))
				if err != nil {
					return cancellationOutput{}, err
				}
				left, cancelLeft, err := workflow.WithCancelCause(context.WithValue(ctx, valueKey{}, "left value"))
				if err != nil {
					return cancellationOutput{}, err
				}
				right, cancelRight, err := workflow.WithCancelCause(ctx)
				if err != nil {
					return cancellationOutput{}, err
				}
				combined := workflow.CancelAny(base, left, right)
				if workflow.CancelAny(base) != base {
					return cancellationOutput{}, errors.New("empty combination changed base")
				}
				if err := []func(error) error{cancelBase, cancelLeft, cancelRight}[sourceIndex](errors.New("chosen source")); err != nil {
					return cancellationOutput{}, err
				}
				if combined.Err() == nil {
					return cancellationOutput{}, errors.New("combination missed cancellation")
				}
				for i, source := range []context.Context{base, left, right} {
					if i != sourceIndex && source.Err() != nil {
						return cancellationOutput{}, errors.New("combination cancelled another source")
					}
				}
				if combined.Value(valueKey{}) != "base value" {
					return cancellationOutput{}, errors.New("combination lost base value")
				}
				_, err = workflow.Step(combined, step, struct{}{})
				return cancellationOutput{Cause: context.Cause(combined).Error(), Cancelled: err == nil}, nil
			})
			workflow.RegisterStep(registry, step)
			world := testsupport.New(t, registry)
			defer world.Close()
			ctx, stop := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
			defer stop()
			run, err := workflow.Start(ctx, cancellationInput{})
			if err != nil {
				t.Fatal(err)
			}
			output, err := run.Value(ctx)
			if err != nil || !output.Cancelled || output.Cause != "chosen source" {
				t.Fatalf("output=%#v err=%v", output, err)
			}
			select {
			case valid := <-observed:
				if !valid {
					t.Fatal("step lost base metadata, values, or cause")
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		})
	}
}

func TestDeadlineConstructorsReturnWorkflowContextErrors(t *testing.T) {
	for name, constructor := range map[string]func(context.Context) (context.Context, func() error, error){
		"WithTimeout": func(ctx context.Context) (context.Context, func() error, error) {
			return workflow.WithTimeout(ctx, time.Second)
		},
		"WithDeadline": func(ctx context.Context) (context.Context, func() error, error) {
			return workflow.WithDeadline(ctx, time.Now().Add(30*time.Second))
		},
		"WithTimeoutCause": func(ctx context.Context) (context.Context, func() error, error) {
			return workflow.WithTimeoutCause(ctx, time.Second, errors.New("expired"))
		},
		"WithDeadlineCause": func(ctx context.Context) (context.Context, func() error, error) {
			return workflow.WithDeadlineCause(ctx, time.Now().Add(30*time.Second), errors.New("expired"))
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel, err := constructor(context.Background())
			if ctx != nil || cancel != nil || !errors.Is(err, workflow.ErrNoWorkflow) {
				t.Fatalf("ctx=%v cancelNil=%t err=%v", ctx, cancel == nil, err)
			}
		})
	}
}

func TestDeadlineCancellationStopsWorkWithoutCancellingRun(t *testing.T) {
	for _, test := range []struct {
		name        string
		deadline    bool
		sleep       bool
		duration    time.Duration
		withCause   bool
		cause       error
		cancelEarly bool
	}{
		{name: "timeout", duration: time.Hour},
		{name: "deadline", deadline: true, duration: time.Hour},
		{name: "deadline stops sleep", deadline: true, sleep: true, duration: time.Hour},
		{name: "zero timeout"},
		{name: "past deadline", deadline: true, duration: -time.Hour},
		{name: "timeout cause", withCause: true, cause: errors.New("job timed out"), duration: time.Hour},
		{name: "deadline cause", deadline: true, withCause: true, cause: errors.New("approval expired"), duration: time.Hour},
		{name: "nil timeout cause", withCause: true, duration: time.Hour},
		{name: "nil deadline cause", deadline: true, withCause: true, duration: time.Hour},
		{name: "manual timeout cause", withCause: true, cause: errors.New("unused expiry cause"), duration: time.Hour, cancelEarly: true},
		{name: "manual deadline cause", deadline: true, withCause: true, cause: errors.New("unused expiry cause"), duration: time.Hour, cancelEarly: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			var wantCause error = context.DeadlineExceeded
			if test.cause != nil {
				wantCause = test.cause
			}
			if test.cancelEarly {
				wantCause = context.Canceled
			}
			synctest.Test(t, func(t *testing.T) {
				step := func(ctx context.Context, _ struct{}) (struct{}, error) {
					<-ctx.Done()
					if !errors.Is(context.Cause(ctx), wantCause) {
						t.Errorf("step cancellation cause=%v", context.Cause(ctx))
					}
					return struct{}{}, ctx.Err()
				}
				registry := new(workflow.Registry)
				workflow.Register(registry, func(ctx context.Context, _ cancellationInput) (cancellationOutput, error) {
					var cancelCtx context.Context
					var cancel func() error
					var err error
					if test.deadline {
						now := workflow.Now(ctx)
						if test.withCause {
							cancelCtx, cancel, err = workflow.WithDeadlineCause(ctx, now.Add(test.duration), test.cause)
						} else {
							cancelCtx, cancel, err = workflow.WithDeadline(ctx, now.Add(test.duration))
						}
					} else if test.withCause {
						cancelCtx, cancel, err = workflow.WithTimeoutCause(ctx, test.duration, test.cause)
					} else {
						cancelCtx, cancel, err = workflow.WithTimeout(ctx, test.duration)
					}
					if err != nil {
						return cancellationOutput{}, err
					}
					if test.cancelEarly {
						if err := cancel(); err != nil {
							return cancellationOutput{}, err
						}
					}
					if test.sleep {
						err = workflow.Sleep(cancelCtx, 2*time.Hour)
					} else {
						_, err = workflow.Step(cancelCtx, step, struct{}{})
					}
					if err := cancel(); err != nil {
						return cancellationOutput{}, err
					}
					return cancellationOutput{
						Cause: context.Cause(cancelCtx).Error(),
						Cancelled: (test.sleep && errors.Is(err, workflow.FatalError(context.Canceled)) || aborted(err)) &&
							errors.Is(context.Cause(cancelCtx), wantCause),
					}, nil
				})
				workflow.RegisterStep(registry, step)
				// The step runs inline, and the flow sees the deadline pass
				// while it runs.
				world := testsupport.New(t, registry)
				defer world.Close()
				ctx := workflow.NewContext(context.Background(), world)
				run, err := workflow.Start(ctx, cancellationInput{})
				if err != nil {
					t.Fatal(err)
				}
				output, err := run.Value(ctx)
				if err != nil || !output.Cancelled || output.Cause != wantCause.Error() {
					t.Fatalf("output=%#v err=%v", output, err)
				}
				events, err := world.EventsList(ctx, worlds.EventsListInput{RunID: worlds.RunID(run.ID())})
				if err != nil {
					t.Fatal(err)
				}
				for _, event := range events.Data {
					if event.EventType == worlds.EventTypeRunCancelled {
						t.Fatal("deadline cancelled the run")
					}
				}
			})
		})
	}
}

// A deadline's timer is due at the deadline, however far the replay clock is
// behind the time the workflow runs at.
func TestDeadlineTimerIsDueAtTheDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var deadline time.Time
		registry := new(workflow.Registry)
		workflow.Register(registry, func(ctx context.Context, _ cancellationInput) (cancellationOutput, error) {
			deadline = workflow.Now(ctx).Add(time.Hour)
			time.Sleep(time.Minute)
			_, cancel, err := workflow.WithDeadline(ctx, deadline)
			if err != nil {
				return cancellationOutput{}, err
			}
			if err := workflow.Sleep(ctx, time.Second); err != nil {
				return cancellationOutput{}, err
			}
			return cancellationOutput{}, cancel()
		})
		world := testsupport.New(t, registry)
		defer world.Close()
		ctx := workflow.NewContext(context.Background(), world)
		run, err := workflow.Start(ctx, cancellationInput{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := run.Value(ctx); err != nil {
			t.Fatal(err)
		}
		events, err := world.EventsList(ctx, worlds.EventsListInput{RunID: worlds.RunID(run.ID())})
		if err != nil {
			t.Fatal(err)
		}
		for _, event := range events.Data {
			if event.EventType != worlds.EventTypeWaitCreated {
				continue
			}
			var wait protocol.WaitCreatedData
			if err := protocol.Unmarshal(event.Data, &wait); err != nil {
				t.Fatal(err)
			}
			if due := time.UnixMilli(int64(wait.ResumeAt)); !due.Equal(deadline.Truncate(time.Millisecond)) {
				t.Fatalf("the timer is due at %v, the deadline is %v", due, deadline)
			}
			return
		}
		t.Fatal("the deadline created no timer")
	})
}

// aborted reports whether err is the FatalError of a step that returned its
// cancelled context's error.
func aborted(err error) bool {
	var recorded *workflow.Error
	fatal := errors.As(err, new(worlds.FatalError)) || errors.As(err, &recorded) && recorded.Type == "FatalError"
	return fatal && errors.Is(err, context.Canceled) && err.Error() == "Aborted: context canceled"
}

func TestWorkflowAbortIsRecordedOnceOnItsControllerHook(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ cancellationInput) (cancellationOutput, error) {
		cancelCtx, cancel, err := workflow.WithCancelCause(ctx)
		if err != nil {
			return cancellationOutput{}, err
		}
		if err := cancel(errors.New("stop work")); err != nil {
			return cancellationOutput{}, err
		}
		if err := cancel(errors.New("ignored")); err != nil {
			return cancellationOutput{}, err
		}
		if err := workflow.Sleep(ctx, time.Millisecond); err != nil {
			return cancellationOutput{}, err
		}
		return cancellationOutput{Cancelled: cancelCtx.Err() != nil, Cause: context.Cause(cancelCtx).Error()}, nil
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, cancellationInput{})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil || !output.Cancelled || output.Cause != "stop work" {
		t.Fatalf("output=%#v err=%v", output, err)
	}
	events, err := world.EventsList(ctx, worlds.EventsListInput{RunID: worlds.RunID(run.ID())})
	if err != nil {
		t.Fatal(err)
	}
	controllers := map[string]bool{}
	received := 0
	for _, event := range events.Data {
		switch event.EventType {
		case worlds.EventTypeHookCreated:
			var data protocol.HookCreatedData
			if err := protocol.Unmarshal(event.Data, &data); err != nil {
				t.Fatal(err)
			}
			if !strings.HasPrefix(data.Token, "abrt_") || !data.IsSystem {
				t.Fatalf("hook = %#v, want a system abort controller hook", data)
			}
			controllers[event.CorrelationID] = true
		case worlds.EventTypeHookReceived:
			if controllers[event.CorrelationID] {
				received++
			}
		}
	}
	if len(controllers) != 1 || received != 1 {
		t.Fatalf("controllers=%d aborts=%d, want one abort recorded on one controller", len(controllers), received)
	}
}
