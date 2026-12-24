package runtime_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/localtest"
	"github.com/eriicafes/go-workflow/internal/runtime"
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
	logPoll, feedPoll := runtime.LogPollInterval, runtime.FeedPollInterval
	runtime.LogPollInterval, runtime.FeedPollInterval = time.Hour, time.Hour
	defer func() { runtime.LogPollInterval, runtime.FeedPollInterval = logPoll, feedPoll }()

	world := localtest.NewPushing(t, feedRegistry())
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
	logPoll, feedPoll := runtime.LogPollInterval, runtime.FeedPollInterval
	runtime.LogPollInterval, runtime.FeedPollInterval = 20*time.Millisecond, time.Hour
	defer func() { runtime.LogPollInterval, runtime.FeedPollInterval = logPoll, feedPoll }()

	registry := feedRegistry()
	base := localtest.NewManual(t)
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
	message := base.QueuedMessages()[0]
	if _, err := (worlds.BoundExecutor{Executor: registry, Runtime: runtime.NewRuntime(pollOnly{base})}).Execute(ctx, message.Message, message.Meta); err != nil {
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

func (w *resumeFirst) EventsCreateBatch(ctx context.Context, params worlds.EventsCreateBatchParams) (worlds.EventBatchResult, error) {
	if params.Events[0].EventType == worlds.EventTypeStepStarted {
		var err error
		w.once.Do(func() {
			err = workflow.ResumeHook(workflow.NewContext(ctx, workflow.NewClient(w.World)), w.token, w.payload)
		})
		if err != nil {
			return worlds.EventBatchResult{}, err
		}
	}
	return w.World.EventsCreateBatch(ctx, params)
}

func TestDeliveryWaitingOnAnInlineStepReadsAnEventItsStepStartSkipped(t *testing.T) {
	logPoll, feedPoll := runtime.LogPollInterval, runtime.FeedPollInterval
	runtime.LogPollInterval, runtime.FeedPollInterval = 20*time.Millisecond, time.Hour
	defer func() { runtime.LogPollInterval, runtime.FeedPollInterval = logPoll, feedPoll }()

	registry := feedRegistry()
	base := localtest.NewManual(t)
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
	message := base.QueuedMessages()[0]
	if _, err := (worlds.BoundExecutor{Executor: registry, Runtime: runtime.NewRuntime(pollOnly{world})}).Execute(ctx, message.Message, message.Meta); err != nil {
		t.Fatalf("delivery: %v", err)
	}
	if output, err := run.Value(ctx); err != nil || output.Payload != "skipped" {
		t.Fatalf("output = %+v err = %v", output, err)
	}
}
