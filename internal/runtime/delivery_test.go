package runtime_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
)

type feedInput struct{ Token string }
type feedOutput struct{ Payload string }

func (feedInput) Workflow(feedOutput) {}

// feedRegistry's workflow waits for its hook's payload while a step it runs inline
// waits for the workflow to have it.
func feedRegistry() *workflow.Registry {
	release := make(chan struct{})
	var once sync.Once
	wait := func(ctx context.Context, _ struct{}) (struct{}, error) {
		select {
		case <-release:
		case <-ctx.Done():
		}
		return struct{}{}, nil
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input feedInput) (feedOutput, error) {
		hook := workflow.CreateHook[string](ctx, workflow.HookOptions{Token: input.Token})
		step := workflow.Background(ctx, wait, struct{}{})
		payload, err := hook.Next(ctx)
		if err != nil {
			return feedOutput{}, err
		}
		once.Do(func() { close(release) })
		if _, err := step.Value(ctx); err != nil {
			return feedOutput{}, err
		}
		return feedOutput{Payload: payload}, nil
	})
	workflow.RegisterStep(registry, wait)
	return registry
}

func TestDeliveryWaitingOnAnInlineStepTakesAPushedPayloadBeforeItReadsTheLog(t *testing.T) {
	// The delivery would read the log only after an hour, so the payload can
	// only reach it through the World's push.
	t.Setenv("WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS", "3600000")
	t.Setenv("WORKFLOW_ORCHESTRATOR_FEED_POLL_INTERVAL_MS", "3600000")

	world := testsupport.New(t, feedRegistry(), testsupport.WithEventsFeed())
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, feedInput{Token: "feed"})
	if err != nil {
		t.Fatal(err)
	}
	if err := workflow.ResumeHookWithRetries(ctx, "feed", "pushed", 1000, 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if output, err := run.Value(ctx); err != nil || output.Payload != "pushed" {
		t.Fatalf("output = %+v err = %v", output, err)
	}
}

// pollOnly hides the World's push.
type pollOnly struct{ worlds.World }

func TestDeliveryWaitingOnAnInlineStepPollsTheLogWithoutAPush(t *testing.T) {
	t.Setenv("WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS", "20")
	t.Setenv("WORKFLOW_ORCHESTRATOR_FEED_POLL_INTERVAL_MS", "3600000")

	registry := feedRegistry()
	base := testsupport.New(t, nil, testsupport.HoldQueue())
	defer base.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(base)), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, feedInput{Token: "poll"})
	if err != nil {
		t.Fatal(err)
	}
	resumed := make(chan error, 1)
	go func() { resumed <- workflow.ResumeHookWithRetries(ctx, "poll", "polled", 1000, 20*time.Millisecond) }()
	// The delivery waits on its inline step until the poll brings it the
	// payload.
	message := base.Held()[0]
	if _, err := (worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(pollOnly{base})}).Execute(ctx, message.Message, message.Meta); err != nil {
		select {
		case resumeErr := <-resumed:
			t.Fatalf("delivery: %v; resume: %v", err, resumeErr)
		default:
			t.Fatalf("delivery: %v; resume still retrying", err)
		}
	}
	if err := <-resumed; err != nil {
		t.Fatal(err)
	}
	if output, err := run.Value(ctx); err != nil || output.Payload != "polled" {
		t.Fatalf("output = %+v err = %v", output, err)
	}
}

// resumeFirst resumes the hook token with payload, through the World it
// wraps, before the first write of a step_started it passes on.
type resumeFirst struct {
	worlds.World
	token, payload string
	once           sync.Once
}

func (w *resumeFirst) EventsCreate(ctx context.Context, params worlds.EventsCreateParams) (worlds.EventResult, error) {
	if err := w.resume(ctx, params.Event.EventType); err != nil {
		return worlds.EventResult{}, err
	}
	return w.World.EventsCreate(ctx, params)
}

func (w *resumeFirst) EventsCreateBatch(ctx context.Context, params worlds.EventsCreateBatchParams) (worlds.EventBatchResult, error) {
	if err := w.resume(ctx, params.Events[0].EventType); err != nil {
		return worlds.EventBatchResult{}, err
	}
	return w.World.EventsCreateBatch(ctx, params)
}

func (w *resumeFirst) resume(ctx context.Context, first worlds.EventType) error {
	var err error
	if first == worlds.EventTypeStepStarted {
		w.once.Do(func() {
			err = workflow.ResumeHook(workflow.NewContext(ctx, workflow.NewClient(w.World)), w.token, w.payload)
		})
	}
	return err
}

func TestDeliveryWaitingOnAnInlineStepReadsAnEventItsStepStartSkipped(t *testing.T) {
	t.Setenv("WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS", "20")
	t.Setenv("WORKFLOW_ORCHESTRATOR_FEED_POLL_INTERVAL_MS", "3600000")

	registry := feedRegistry()
	base := testsupport.New(t, nil, testsupport.HoldQueue())
	defer base.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(base)), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, feedInput{Token: "skipped"})
	if err != nil {
		t.Fatal(err)
	}
	// The hook's payload lands in the slot before the inline step's start,
	// which the start's write skips over.
	world := &resumeFirst{World: base, token: "skipped", payload: "skipped"}
	message := base.Held()[0]
	if _, err := (worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(pollOnly{world})}).Execute(ctx, message.Message, message.Meta); err != nil {
		t.Fatalf("delivery: %v", err)
	}
	if output, err := run.Value(ctx); err != nil || output.Payload != "skipped" {
		t.Fatalf("output = %+v err = %v", output, err)
	}
}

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
			executor := worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(world)}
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

// worldDown is the error failingWorld's calls fail with.
type worldDown struct{ call string }

func (e *worldDown) Error() string { return "the World is down: " + e.call }

// failingWorld fails the event reads and writes of the World it wraps.
type failingWorld struct{ worlds.World }

func (w failingWorld) EventsList(context.Context, worlds.EventsListParams) (worlds.EventsListResponse, error) {
	return worlds.EventsListResponse{}, &worldDown{call: "events.list"}
}

func (w failingWorld) EventsCreate(context.Context, worlds.EventsCreateParams) (worlds.EventResult, error) {
	return worlds.EventResult{}, &worldDown{call: "events.create"}
}

func (w failingWorld) EventsCreateBatch(context.Context, worlds.EventsCreateBatchParams) (worlds.EventBatchResult, error) {
	return worlds.EventBatchResult{}, &worldDown{call: "events.createBatch"}
}

func TestDeliveryRetriedForAFailedWorldCallReturnsTheWorldsError(t *testing.T) {
	registry := feedRegistry()
	base := testsupport.New(t, nil, testsupport.HoldQueue())
	defer base.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(base)), 30*time.Second)
	defer cancel()
	if _, err := workflow.Start(ctx, feedInput{Token: "down"}); err != nil {
		t.Fatal(err)
	}
	message := base.Held()[0]
	_, err := (worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(failingWorld{base})}).Execute(ctx, message.Message, message.Meta)
	var down *worldDown
	if !errors.As(err, &down) {
		t.Fatalf("err = %#v, want the World's *worldDown", err)
	}
}
