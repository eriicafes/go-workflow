package runtime_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
)

// refusal is the error of a World whose queue reaches an hour, as the AWS
// World's without Config.Scheduler.
var refusal = fmt.Errorf("%w: due more than 1h ahead", worlds.ErrQueueDelayUnsupported)

// hourQueue hops waits every 15 minutes and refuses a message due more than
// an hour ahead, or a hop of a wait due later, as the AWS World does without
// Config.Scheduler.
type hourQueue struct{ *testsupport.AppendOnlyWorld }

func (w hourQueue) Features() worlds.Features {
	features := w.AppendOnlyWorld.Features()
	features.MaxQueueDelay = 15 * time.Minute
	return features
}

func (w hourQueue) Queue(ctx context.Context, input worlds.QueueParams) (worlds.QueueResult, error) {
	beyond := input.Message.Intermediate() && time.Until(*input.Message.WorkflowInvoke.WaitContinuation.ResumeAt) > time.Hour
	if input.Opts.Delay > time.Hour || beyond {
		return worlds.QueueResult{}, refusal
	}
	return w.AppendOnlyWorld.Queue(ctx, input)
}

func (w hourQueue) QueueBatch(ctx context.Context, input worlds.QueueBatchParams) ([]worlds.QueueBatchResult, error) {
	return worlds.QueueEach(ctx, w.Queue, input), nil
}

type refusedSleepInput struct{ Sleep time.Duration }
type refusedSleepOutput struct{}

func (refusedSleepInput) Workflow(refusedSleepOutput) {}

type refusedRateInput struct{ Period time.Duration }
type refusedRateOutput struct{}

func (refusedRateInput) Workflow(refusedRateOutput) {}

type refusedRetryInput struct{ After time.Duration }
type refusedRetryOutput struct{}

func (refusedRetryInput) Workflow(refusedRetryOutput) {}

// A timer the World's queue refuses as due beyond what it reaches fails the
// run with the refusal, where any other queue failure retries the delivery:
// no retry brings the timer closer.
func TestQueueRefusalOfALongTimerFailsTheRun(t *testing.T) {
	flaky := func(ctx context.Context, after time.Duration) (struct{}, error) {
		return struct{}{}, workflow.RetryableError(errors.New("not yet"), after)
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input refusedSleepInput) (refusedSleepOutput, error) {
		return refusedSleepOutput{}, workflow.Sleep(ctx, input.Sleep)
	})
	workflow.Register(registry, func(ctx context.Context, input refusedRetryInput) (refusedRetryOutput, error) {
		_, err := workflow.Step(ctx, flaky, input.After)
		return refusedRetryOutput{}, err
	})
	workflow.Register(registry, func(ctx context.Context, input refusedRateInput) (refusedRateOutput, error) {
		// The second call's slot is a period after the first's.
		for range 2 {
			if _, err := workflow.CreateRateLimit(ctx, workflow.RateLimitOptions{Key: "refused", Limit: 1, Period: input.Period}).Value(ctx); err != nil {
				return refusedRateOutput{}, err
			}
		}
		return refusedRateOutput{}, nil
	})
	workflow.RegisterStep(registry, flaky)

	for _, test := range []struct {
		name  string
		start func(ctx context.Context) (status func(context.Context) (workflow.Status, error), value func(context.Context) error, err error)
		fails bool
	}{
		{"a sleep within an hour", started(refusedSleepInput{Sleep: 30 * time.Minute}), false},
		{"a sleep beyond an hour", started(refusedSleepInput{Sleep: 2 * time.Hour}), true},
		{"a step retry beyond an hour", started(refusedRetryInput{After: 2 * time.Hour}), true},
		{"a rate limit wait beyond an hour", started(refusedRateInput{Period: 2 * time.Hour}), true},
	} {
		t.Run(test.name, func(t *testing.T) {
			base := testsupport.New(t, nil, testsupport.HoldQueue())
			defer base.Close()
			world := hourQueue{base}
			ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 30*time.Second)
			defer cancel()
			status, value, err := test.start(ctx)
			if err != nil {
				t.Fatal(err)
			}
			executor := worlds.BoundExecutor{Executor: registry, Runtime: runtime.NewRuntime(world)}
			// Deliver what is due now, as the queue would, until nothing is.
			for executed := 0; executed < len(base.Held()); executed++ {
				message := base.Held()[executed]
				if message.Input.Opts.Delay > 0 {
					continue
				}
				if _, err := executor.Execute(ctx, message.Message, message.Meta); err != nil {
					t.Fatalf("delivery %d: %v", executed, err)
				}
			}
			got, err := status(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if !test.fails {
				if got != workflow.StatusRunning {
					t.Fatalf("status = %s, want running", got)
				}
				return
			}
			if got != workflow.StatusFailed {
				t.Fatalf("status = %s, want failed", got)
			}
			if err := value(ctx); err == nil || !strings.Contains(err.Error(), "queue.queue failed World validation: "+refusal.Error()) {
				t.Fatalf("run error = %v, want the queue's refusal", err)
			}
		})
	}
}

// started returns a start of a run of input, and its status and error.
func started[In worlds.Workflow[Out], Out any](input In) func(ctx context.Context) (func(context.Context) (workflow.Status, error), func(context.Context) error, error) {
	return func(ctx context.Context) (func(context.Context) (workflow.Status, error), func(context.Context) error, error) {
		run, err := workflow.Start(ctx, input)
		if err != nil {
			return nil, nil, err
		}
		value := func(ctx context.Context) error {
			_, err := run.Value(ctx)
			return err
		}
		return run.Status, value, nil
	}
}
