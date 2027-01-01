package runtime_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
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
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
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

type gatheredInput struct{ N int }
type gatheredOutput struct{ N int }

func (gatheredInput) Workflow(gatheredOutput) {}

// TestDeliveriesStartWhileOthersWaitForTheirSteps checks more deliveries
// than the Runtime keeps instances run their steps at once, on instances they
// share, and that each run gets its own step's output: every step waits until
// all have started. It runs on a fake clock, so the time it takes is the
// time the deliveries wait for each other.
func TestDeliveriesStartWhileOthersWaitForTheirSteps(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const count = 100
		var started sync.WaitGroup
		started.Add(count)
		gather := func(_ context.Context, n int) (int, error) {
			started.Done()
			started.Wait()
			return n, nil
		}
		registry := new(workflow.Registry)
		workflow.RegisterStep(registry, gather)
		workflow.Register(registry, func(ctx context.Context, input gatheredInput) (gatheredOutput, error) {
			n, err := workflow.Step(ctx, gather, input.N)
			return gatheredOutput{N: n}, err
		})
		world := testsupport.New(t, nil, testsupport.HoldQueue())
		defer world.Close()
		ctx := workflow.NewContext(context.Background(), world)
		runs := make([]*workflow.Run[gatheredOutput], count)
		for i := range runs {
			run, err := workflow.Start(ctx, gatheredInput{N: i})
			if err != nil {
				t.Fatal(err)
			}
			runs[i] = run
		}
		executor := worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(world, runtime.WithConcurrency(2))}
		began := time.Now()
		var deliveries sync.WaitGroup
		for _, message := range world.Held() {
			deliveries.Go(func() {
				if _, err := executor.Execute(ctx, message.Message, message.Meta); err != nil {
					t.Error(err)
				}
			})
		}
		deliveries.Wait()
		if took := time.Since(began); took >= time.Second {
			t.Errorf("%d deliveries took %v, want no wait for each other's steps", count, took)
		}
		for i, run := range runs {
			if output, err := run.Value(ctx); err != nil || output.N != i {
				t.Fatalf("run %d: output = %+v err = %v", i, output, err)
			}
		}
	})
}

// pollOnly hides the World's push.
type pollOnly struct{ worlds.World }

func TestDeliveryWaitingOnAnInlineStepPollsTheLogWithoutAPush(t *testing.T) {
	t.Setenv("WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS", "20")
	t.Setenv("WORKFLOW_ORCHESTRATOR_FEED_POLL_INTERVAL_MS", "3600000")

	registry := feedRegistry()
	base := testsupport.New(t, nil, testsupport.HoldQueue())
	defer base.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), base), 30*time.Second)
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

func (w *resumeFirst) EventsCreate(ctx context.Context, params worlds.EventsCreateInput) (worlds.EventResult, error) {
	if err := w.resume(ctx, params.Event.EventType); err != nil {
		return worlds.EventResult{}, err
	}
	return w.World.EventsCreate(ctx, params)
}

func (w *resumeFirst) EventsCreateBatch(ctx context.Context, params worlds.EventsCreateBatchInput) (worlds.EventBatchResult, error) {
	if err := w.resume(ctx, params.Events[0].EventType); err != nil {
		return worlds.EventBatchResult{}, err
	}
	return w.World.EventsCreateBatch(ctx, params)
}

func (w *resumeFirst) resume(ctx context.Context, first worlds.EventType) error {
	var err error
	if first == worlds.EventTypeStepStarted {
		w.once.Do(func() {
			err = workflow.ResumeHook(workflow.NewContext(ctx, w.World), w.token, w.payload)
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
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), base), 30*time.Second)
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
	features.MaxQueueDelayMs = uint64((15 * time.Minute).Milliseconds())
	return features
}

func (w hourQueue) Queue(ctx context.Context, input worlds.QueueInput) (worlds.QueueResult, error) {
	beyond := input.Message.Intermediate() && time.Until(*input.Message.WorkflowInvoke.WaitContinuation.ResumeAt) > time.Hour
	if input.Opts.Delay > time.Hour || beyond {
		return worlds.QueueResult{}, refusal
	}
	return w.AppendOnlyWorld.Queue(ctx, input)
}

func (w hourQueue) QueueBatch(ctx context.Context, input worlds.QueueBatchInput) ([]worlds.QueueBatchResult, error) {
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
			ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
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

func (w failingWorld) EventsList(context.Context, worlds.EventsListInput) (worlds.EventsListResponse, error) {
	return worlds.EventsListResponse{}, &worldDown{call: "events.list"}
}

func (w failingWorld) EventsCreate(context.Context, worlds.EventsCreateInput) (worlds.EventResult, error) {
	return worlds.EventResult{}, &worldDown{call: "events.create"}
}

func (w failingWorld) EventsCreateBatch(context.Context, worlds.EventsCreateBatchInput) (worlds.EventBatchResult, error) {
	return worlds.EventBatchResult{}, &worldDown{call: "events.createBatch"}
}

func TestDeliveryRetriedForAFailedWorldCallReturnsTheWorldsError(t *testing.T) {
	registry := feedRegistry()
	base := testsupport.New(t, nil, testsupport.HoldQueue())
	defer base.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), base), 30*time.Second)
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

// sequenceInput starts a run of Steps steps, one after another, each of which
// takes the last one's result.
type sequenceInput struct{ Steps int }
type sequenceOutput struct{ Sum int }

func (sequenceInput) Workflow(sequenceOutput) {}

// sequenceRegistry returns a registry of the workflow of sequenceInput and the
// count of its step's calls.
func sequenceRegistry() (*workflow.Registry, *atomic.Int64) {
	calls := new(atomic.Int64)
	next := func(_ context.Context, value int) (int, error) {
		calls.Add(1)
		return value + 1, nil
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input sequenceInput) (sequenceOutput, error) {
		sum := 0
		for range input.Steps {
			var err error
			if sum, err = workflow.Step(ctx, next, sum); err != nil {
				return sequenceOutput{}, err
			}
		}
		return sequenceOutput{Sum: sum}, nil
	})
	workflow.RegisterStep(registry, next)
	return registry, calls
}

// commitStore is a Store World that calls commit with each commit of its
// transactions before it applies it, outside the World's lock, and returns
// commit's error as the transaction's.
type commitStore struct {
	*testsupport.AppendOnlyWorld
	commit func(ctx context.Context, commit protocol.StoreCommit) error
	// open counts the transactions running.
	open atomic.Int64
}

func (w *commitStore) Transact(ctx context.Context, write func(worlds.StoreReader) (protocol.StoreCommit, error)) error {
	w.open.Add(1)
	defer w.open.Add(-1)
	// One delivery writes at a time, so the records read stay as they are.
	var decided protocol.StoreCommit
	errDecided := errors.New("decided")
	err := w.AppendOnlyWorld.Transact(ctx, func(read worlds.StoreReader) (protocol.StoreCommit, error) {
		var err error
		if decided, err = write(read); err != nil {
			return protocol.StoreCommit{}, err
		}
		return protocol.StoreCommit{}, errDecided
	})
	if !errors.Is(err, errDecided) {
		return err
	}
	if err := w.commit(ctx, decided); err != nil {
		return err
	}
	return w.AppendOnlyWorld.Transact(ctx, func(worlds.StoreReader) (protocol.StoreCommit, error) { return decided, nil })
}

// appends reports whether commit appends an event of eventType.
func appends(commit protocol.StoreCommit, eventType worlds.EventType) bool {
	return slices.ContainsFunc(commit.Events, func(event protocol.Event) bool { return worlds.EventType(event.EventType) == eventType })
}

// eventually waits until done reports true.
func eventually(t *testing.T, done func() bool, what string) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); !done(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("not in 20s: " + what)
		}
	}
}

// A delivery on a Store World runs steps while a write commits, at most the
// run-ahead depth past the last committed outcome, and writes their outcomes
// in batches, in the order of a delivery that waits for each write.
func TestDeliveryRunsAheadOfAStoreCommit(t *testing.T) {
	for _, test := range []struct {
		depth string
		calls int64
	}{{"", 11}, {"3", 4}, {"0", 1}} {
		t.Run("depth "+test.depth, func(t *testing.T) {
			t.Setenv("WORKFLOW_RUN_AHEAD_DEPTH", test.depth)
			registry, calls := sequenceRegistry()
			release, held := make(chan struct{}), new(atomic.Int64)
			largest := new(atomic.Int64)
			world := &commitStore{AppendOnlyWorld: testsupport.New(t, nil, testsupport.HoldQueue()), commit: func(ctx context.Context, commit protocol.StoreCommit) error {
				largest.Store(max(largest.Load(), int64(len(commit.Events))))
				if appends(commit, worlds.EventTypeStepCompleted) {
					held.Add(1)
					<-release
				}
				return nil
			}}
			defer world.Close()
			ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
			defer cancel()
			run, err := workflow.Start(ctx, sequenceInput{Steps: 30})
			if err != nil {
				t.Fatal(err)
			}
			message := world.Held()[0]
			delivered := make(chan error, 1)
			go func() {
				_, err := (worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(world)}).Execute(ctx, message.Message, message.Meta)
				delivered <- err
			}()
			eventually(t, func() bool { return held.Load() == 1 && calls.Load() >= test.calls }, "the steps ahead of the first outcome")
			time.Sleep(50 * time.Millisecond)
			if got := calls.Load(); got != test.calls || held.Load() != 1 {
				t.Fatalf("%d step calls and %d outcome commits while the first outcome commits, want %d and 1", got, held.Load(), test.calls)
			}
			close(release)
			if err := <-delivered; err != nil {
				t.Fatal(err)
			}
			if output, err := run.Value(ctx); err != nil || output.Sum != 30 || calls.Load() != 30 {
				t.Fatalf("output = %+v, err = %v, %d step calls", output, err, calls.Load())
			}
			if test.depth == "" && largest.Load() < 4 {
				t.Fatalf("the largest commit holds %d events, want the outcomes that waited in batches", largest.Load())
			}
			checkSequenceLog(t, world, run.ID(), 30, 1)
		})
	}
}

// checkSequenceLog checks the log of a completed run of sequenceInput: each step in
// turn, its attempts and its outcome, with at most attempts attempts each.
func checkSequenceLog(t *testing.T, world worlds.World, runID string, steps, attempts int) {
	t.Helper()
	log, err := world.EventsList(t.Context(), worlds.EventsListInput{RunID: worlds.RunID(runID)})
	if err != nil {
		t.Fatal(err)
	}
	events := log.Data
	next := func(eventType worlds.EventType) worlds.Event {
		if len(events) == 0 || events[0].EventType != eventType {
			t.Fatalf("log = %v, want %s at %d", eventTypes(log.Data), eventType, len(log.Data)-len(events)+1)
		}
		event := events[0]
		events = events[1:]
		return event
	}
	next(worlds.EventTypeRunCreated)
	next(worlds.EventTypeRunStarted)
	seen := map[string]bool{}
	for range steps {
		step := next(worlds.EventTypeStepStarted)
		if seen[step.CorrelationID] {
			t.Fatalf("step %s is in the log twice", step.CorrelationID)
		}
		seen[step.CorrelationID] = true
		for range attempts - 1 {
			if events[0].EventType == worlds.EventTypeStepStarted && events[0].CorrelationID == step.CorrelationID {
				events = events[1:]
			}
		}
		if completed := next(worlds.EventTypeStepCompleted); completed.CorrelationID != step.CorrelationID {
			t.Fatalf("step_completed of %s follows step_started of %s", completed.CorrelationID, step.CorrelationID)
		}
	}
	next(worlds.EventTypeRunCompleted)
	if len(events) != 0 {
		t.Fatalf("log = %v, want nothing after run_completed", eventTypes(log.Data))
	}
}

func eventTypes(events []worlds.Event) []worlds.EventType {
	types := make([]worlds.EventType, len(events))
	for i, event := range events {
		types[i] = event.EventType
	}
	return types
}

// A write that fails, or whose answer is lost after it committed, while steps
// ran ahead of it ends the delivery with the Store's error. Its message's
// next delivery repeats at most the steps that ran ahead.
func TestDeliveryWhoseStoreCommitFailsUnderStepsRunAhead(t *testing.T) {
	for _, committed := range []bool{false, true} {
		t.Run(fmt.Sprintf("committed %t", committed), func(t *testing.T) {
			registry, calls := sequenceRegistry()
			lost := errors.New("connection lost")
			outcomes := new(atomic.Int64)
			// kept counts the outcomes the failed write committed.
			kept := 0
			world := &commitStore{AppendOnlyWorld: testsupport.New(t, nil, testsupport.HoldQueue())}
			world.commit = func(ctx context.Context, commit protocol.StoreCommit) error {
				if !appends(commit, worlds.EventTypeStepCompleted) || outcomes.Add(1) != 1 {
					return nil
				}
				eventually(t, func() bool { return calls.Load() == 11 }, "the steps ahead of the outcome")
				if committed {
					if err := world.AppendOnlyWorld.Transact(ctx, func(worlds.StoreReader) (protocol.StoreCommit, error) { return commit, nil }); err != nil {
						return err
					}
					for _, event := range commit.Events {
						if worlds.EventType(event.EventType) == worlds.EventTypeStepCompleted {
							kept++
						}
					}
				}
				return lost
			}
			defer world.Close()
			ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
			defer cancel()
			run, err := workflow.Start(ctx, sequenceInput{Steps: 20})
			if err != nil {
				t.Fatal(err)
			}
			bound := worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(world)}
			message := world.Held()[0]
			if _, err := bound.Execute(ctx, message.Message, message.Meta); !errors.Is(err, lost) {
				t.Fatalf("delivery: %v, want the Store's error", err)
			}
			if open := world.open.Load(); open != 0 {
				t.Fatalf("%d transactions open after the delivery", open)
			}
			message.Meta.DeliveryCount, message.Meta.Attempt = 2, 2
			if _, err := bound.Execute(ctx, message.Message, message.Meta); err != nil {
				t.Fatalf("second delivery: %v", err)
			}
			if output, err := run.Value(ctx); err != nil || output.Sum != 20 {
				t.Fatalf("output = %+v, err = %v", output, err)
			}
			if got, want := calls.Load(), int64(20+11-kept); got != want {
				t.Fatalf("%d step calls, want %d", got, want)
			}
			checkSequenceLog(t, world, run.ID(), 20, 2)
		})
	}
}

// A delivery cancelled while a transaction is open ends with its context's
// error once the transaction ended, and leaves none open.
func TestDeliveryCancelledDuringAStoreTransaction(t *testing.T) {
	registry, _ := sequenceRegistry()
	started := make(chan struct{})
	var once sync.Once
	world := &commitStore{AppendOnlyWorld: testsupport.New(t, nil, testsupport.HoldQueue()), commit: func(ctx context.Context, commit protocol.StoreCommit) error {
		if appends(commit, worlds.EventTypeStepCompleted) {
			once.Do(func() { close(started) })
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}}
	defer world.Close()
	base := workflow.NewContext(context.Background(), world)
	if _, err := workflow.Start(base, sequenceInput{Steps: 20}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(base)
	defer cancel()
	go func() {
		<-started
		cancel()
	}()
	message := world.Held()[0]
	if _, err := (worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(world)}).Execute(ctx, message.Message, message.Meta); !errors.Is(err, context.Canceled) {
		t.Fatalf("delivery: %v, want its context's error", err)
	}
	if open := world.open.Load(); open != 0 {
		t.Fatalf("%d transactions open after the delivery", open)
	}
}

// A Store that runs each transaction twice, as one that retries a deadlock,
// commits only what was decided from the reads of the transaction that
// commits.
func TestDeliveryOnAStoreThatRunsTransactionsAgain(t *testing.T) {
	registry, calls := sequenceRegistry()
	world := &rerunStore{AppendOnlyWorld: testsupport.New(t, nil, testsupport.HoldQueue())}
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, sequenceInput{Steps: 5})
	if err != nil {
		t.Fatal(err)
	}
	message := world.Held()[0]
	if _, err := (worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(world)}).Execute(ctx, message.Message, message.Meta); err != nil {
		t.Fatal(err)
	}
	if output, err := run.Value(ctx); err != nil || output.Sum != 5 || calls.Load() != 5 {
		t.Fatalf("output = %+v, err = %v, %d step calls", output, err, calls.Load())
	}
	if world.unread.Load() != 0 {
		t.Fatalf("%d commits decided from another transaction's reads", world.unread.Load())
	}
	checkSequenceLog(t, world, run.ID(), 5, 1)
}

// rerunStore runs every other transaction again, as a Store that retries a
// deadlock does: it drops what the first attempt decided.
type rerunStore struct {
	*testsupport.AppendOnlyWorld
	transactions atomic.Int64
	// unread counts the commits of an attempt that read nothing.
	unread atomic.Int64
}

func (w *rerunStore) Transact(ctx context.Context, write func(worlds.StoreReader) (protocol.StoreCommit, error)) error {
	if w.transactions.Add(1)%2 == 1 {
		deadlock := errors.New("deadlock")
		if err := w.AppendOnlyWorld.Transact(ctx, func(read worlds.StoreReader) (protocol.StoreCommit, error) {
			if _, err := write(read); err != nil {
				return protocol.StoreCommit{}, err
			}
			return protocol.StoreCommit{}, deadlock
		}); !errors.Is(err, deadlock) {
			return err
		}
	}
	return w.AppendOnlyWorld.Transact(ctx, func(read worlds.StoreReader) (protocol.StoreCommit, error) {
		reads := 0
		commit, err := write(func(asked []protocol.RulesRead) ([]protocol.RulesRecord, error) {
			reads++
			return read(asked)
		})
		if err == nil && reads == 0 {
			w.unread.Add(1)
		}
		return commit, err
	})
}

// programInput starts a run that carries out Program's operations in turn.
type programInput struct{ Program string }
type programOutput struct{ Trace string }

func (programInput) Workflow(programOutput) {}

func programRegistry() *workflow.Registry {
	next := func(_ context.Context, value int) (int, error) { return value + 1, nil }
	refuse := func(_ context.Context, value int) (int, error) {
		return 0, workflow.FatalError(fmt.Errorf("refused %d", value))
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input programInput) (programOutput, error) {
		value, trace := 0, ""
		for i, operation := range input.Program {
			var err error
			switch operation {
			case 's':
				value, err = workflow.Step(ctx, next, value)
			case 'f':
				_, failure := workflow.Step(ctx, refuse, value)
				trace += fmt.Sprint(failure, ";")
			case 'w':
				err = workflow.Sleep(ctx, time.Millisecond)
			case 'a':
				err = workflow.SetAttributes(ctx, map[string]*string{"value": new(fmt.Sprint(value))})
			case 'r':
				_, err = workflow.CreateRateLimit(ctx, workflow.RateLimitOptions{Key: fmt.Sprint("program", i), Limit: 1, Period: time.Second}).Value(ctx)
			}
			if err != nil {
				return programOutput{}, err
			}
			trace += fmt.Sprint(value, ";")
		}
		return programOutput{Trace: trace}, nil
	})
	workflow.RegisterStep(registry, next)
	workflow.RegisterStep(registry, refuse)
	return registry
}

// slowStore is a Store World whose transactions each take up to max longer.
type slowStore struct {
	*testsupport.AppendOnlyWorld
	max time.Duration
}

func (w *slowStore) Transact(ctx context.Context, write func(worlds.StoreReader) (protocol.StoreCommit, error)) error {
	time.Sleep(rand.N(w.max))
	return w.AppendOnlyWorld.Transact(ctx, write)
}

// A delivery that runs ahead of its Store writes leaves the log of one that
// waits for each: the same events, in the same order, for the same calls.
func TestDeliveryThatRunsAheadLeavesTheLogOfOneThatWaits(t *testing.T) {
	registry := programRegistry()
	logOf := func(program string, max time.Duration) (string, []string) {
		world := &slowStore{AppendOnlyWorld: testsupport.New(t, nil, testsupport.HoldQueue()), max: max}
		defer world.Close()
		ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
		defer cancel()
		run, err := workflow.Start(ctx, programInput{Program: program})
		if err != nil {
			t.Fatal(err)
		}
		// The queue's messages are delivered one at a time.
		bound := worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(world)}
		for delivered := 0; delivered < len(world.Held()); delivered++ {
			message := world.Held()[delivered]
			time.Sleep(message.Input.Opts.Delay)
			if _, err := bound.Execute(ctx, message.Message, message.Meta); err != nil {
				t.Fatalf("%s: %v", program, err)
			}
		}
		output, err := run.Value(ctx)
		if err != nil {
			t.Fatalf("%s: %v", program, err)
		}
		log, err := world.EventsList(ctx, worlds.EventsListInput{RunID: worlds.RunID(run.ID())})
		if err != nil {
			t.Fatal(err)
		}
		// Correlation IDs are numbered in the order they are first used.
		calls := map[string]int{"": 0}
		events := make([]string, len(log.Data))
		for i, event := range log.Data {
			if _, ok := calls[event.CorrelationID]; !ok {
				calls[event.CorrelationID] = len(calls)
			}
			events[i] = fmt.Sprintf("%s %s %d", event.EventID, event.EventType, calls[event.CorrelationID])
		}
		return output.Trace, events
	}
	for range 20 {
		program := make([]byte, 5+rand.IntN(25))
		for i := range program {
			program[i] = "ssssssfwar"[rand.IntN(10)]
		}
		t.Setenv("WORKFLOW_RUN_AHEAD_DEPTH", "0")
		waitedTrace, waited := logOf(string(program), 1)
		t.Setenv("WORKFLOW_RUN_AHEAD_DEPTH", "")
		aheadTrace, ahead := logOf(string(program), 3*time.Millisecond)
		if aheadTrace != waitedTrace {
			t.Fatalf("%s: output %q run ahead, %q waiting", program, aheadTrace, waitedTrace)
		}
		if !slices.Equal(ahead, waited) {
			t.Fatalf("%s: log run ahead\n%s\nwaiting\n%s", program, strings.Join(ahead, "\n"), strings.Join(waited, "\n"))
		}
	}
}
