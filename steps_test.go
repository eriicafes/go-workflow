package workflow_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"regexp"
	goruntime "runtime"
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
	"github.com/oklog/ulid/v2"
)

type joinedInput struct{}
type joinedOutput struct{ Values []int }
type rollbackInput struct{}
type rollbackOutput struct{}
type nowInput struct{}
type nowOutput struct{ Before, After time.Time }
type retryInput struct{}
type retryOutput struct{}
type stepErrorInput struct{}
type stepErrorOutput struct{}
type serializationInput struct{}
type serializationOutput struct{ Arguments, ReturnValue string }
type collectionInput struct{}

type collectionOutput struct {
	All           []int
	SettledFailed bool
	SelectError   bool
	SelectOK      int
}

type collectionStepInput struct {
	Value int
	Delay time.Duration
	Fail  bool
}

func (joinedInput) Workflow(joinedOutput)               {}
func (rollbackInput) Workflow(rollbackOutput)           {}
func (nowInput) Workflow(nowOutput)                     {}
func (retryInput) Workflow(retryOutput)                 {}
func (stepErrorInput) Workflow(stepErrorOutput)         {}
func (serializationInput) Workflow(serializationOutput) {}
func (collectionInput) Workflow(collectionOutput)       {}

func increment(_ context.Context, value int) (int, error) { return value + 1, nil }

func collectionStep(_ context.Context, input collectionStepInput) (int, error) {
	if input.Delay > 0 {
		time.Sleep(input.Delay)
	}
	if input.Fail {
		return 0, workflow.RetryableError(errors.New("collection step failed"), time.Millisecond)
	}
	return input.Value, nil
}

// collectionStepOnce is collectionStep, registered without retries.
func collectionStepOnce(ctx context.Context, input collectionStepInput) (int, error) {
	return collectionStep(ctx, input)
}

func collectionVoidStep(ctx context.Context, input collectionStepInput) (struct{}, error) {
	_, err := collectionStep(ctx, input)
	return struct{}{}, err
}

func TestStepRetriesThroughEngine(t *testing.T) {
	var attempts atomic.Int32
	step := func(_ context.Context, value int) (int, error) {
		if attempts.Add(1) == 1 {
			return 0, workflow.RetryableError(errors.New("retry once"), time.Millisecond)
		}
		return value + 1, nil
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input *pointerWorkflowInput) (pointerWorkflowOutput, error) {
		value, err := workflow.Step(ctx, step, input.Value)
		return pointerWorkflowOutput{Value: value}, err
	})
	workflow.RegisterStep(registry, step, workflow.StepOptions{MaxRetries: 1})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, &pointerWorkflowInput{Value: 41})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if output.Value != 42 {
		t.Fatalf("output = %#v", output)
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("attempts = %d, want 2", got)
	}
	events, err := world.EventsList(ctx, worlds.EventsListInput{RunID: worlds.RunID(run.ID())})
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events.Data {
		if event.EventType == worlds.EventTypeStepRetrying {
			return
		}
	}
	t.Fatal("missing step_retrying event")
}

func TestJoinWaitsForEveryDurableResult(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ joinedInput) (joinedOutput, error) {
		first := workflow.Background(ctx, increment, 1)
		second := workflow.Background(ctx, increment, 2)
		if err := workflow.JoinOk(ctx, first, second); err != nil {
			return joinedOutput{}, err
		}
		return joinedOutput{Values: []int{first.Unwrap(ctx), second.Unwrap(ctx)}}, nil
	})
	workflow.RegisterStep(registry, increment)
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, joinedInput{})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(output.Values, []int{2, 3}) {
		t.Fatalf("values = %#v", output.Values)
	}
}

func TestTimerUsesDurableWaits(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ timerInput) (timerOutput, error) {
		if _, err := workflow.Timer(ctx, time.Millisecond).Value(ctx); err != nil {
			return timerOutput{}, err
		}
		return timerOutput{}, nil
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, timerInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err != nil {
		t.Fatal(err)
	}

}

func TestJoinAndJoinOkBubbleWorkflowContextErrors(t *testing.T) {
	ctx := context.Background()
	result := workflow.Background(ctx, increment, 1)
	for name, err := range map[string]error{
		"Join":   workflow.Join(ctx, result),
		"JoinOk": workflow.JoinOk(ctx, result),
	} {
		if !errors.Is(err, workflow.ErrNoWorkflow) {
			t.Errorf("%s error=%v", name, err)
		}
	}
	if err := workflow.Join(ctx); err != nil {
		t.Fatalf("empty Join error=%v", err)
	}
	if err := workflow.JoinOk(ctx); err != nil {
		t.Fatalf("empty JoinOk error=%v", err)
	}
}

func TestDeferredCompensationsRunInReverseOnFailure(t *testing.T) {
	var calls []string
	var mutex sync.Mutex
	record := func(_ context.Context, value string) (struct{}, error) {
		mutex.Lock()
		calls = append(calls, value)
		mutex.Unlock()
		return struct{}{}, nil
	}
	fail := func(_ context.Context, value string) (struct{}, error) {
		mutex.Lock()
		calls = append(calls, value)
		mutex.Unlock()
		return struct{}{}, errors.New("compensation failure")
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ rollbackInput) (_ rollbackOutput, err error) {
		if _, err := workflow.Step(ctx, record, "do a"); err != nil {
			return rollbackOutput{}, err
		}
		defer func() {
			if err != nil {
				workflow.Step(ctx, record, "undo a")
			}
		}()
		if _, err := workflow.Step(ctx, record, "do b"); err != nil {
			return rollbackOutput{}, err
		}
		defer func() {
			if err != nil {
				workflow.Step(ctx, fail, "undo b")
			}
		}()
		if _, err := workflow.Step(ctx, record, "do c"); err != nil {
			return rollbackOutput{}, err
		}
		return rollbackOutput{}, errors.New("primary failure")
	})
	workflow.RegisterStep(registry, record)
	workflow.RegisterStep(registry, fail, workflow.StepOptions{MaxRetries: 0})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, rollbackInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err == nil || errors.Unwrap(err).Error() != "primary failure" {
		t.Fatalf("failure = %v", err)
	}
	mutex.Lock()
	defer mutex.Unlock()
	// Each step suspends the replay through the workflow's defers, which must
	// not compensate, so every call appears once.
	if want := []string{"do a", "do b", "do c", "undo b", "undo a"}; !slices.Equal(calls, want) {
		t.Fatalf("calls = %q, want %q", calls, want)
	}
}

func TestNowReadsTheReplayClock(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ nowInput) (nowOutput, error) {
		before := workflow.Now(ctx)
		if _, err := workflow.Step(ctx, echoBytes, []byte("x")); err != nil {
			return nowOutput{}, err
		}
		return nowOutput{Before: before, After: workflow.Now(ctx)}, nil
	})
	workflow.RegisterStep(registry, echoBytes)
	workflow.RegisterStep(registry, echoString)
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, nowInput{})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// The clock starts at the run's creation time, read from its ID.
	if created := ulid.MustParseStrict(strings.TrimPrefix(run.ID(), "wrun_")).Time(); output.Before.UnixMilli() != int64(created) {
		t.Fatalf("Now before the step = %v, want the run ID's time %d", output.Before, created)
	}
	events, err := world.EventsList(ctx, worlds.EventsListInput{RunID: worlds.RunID(run.ID())})
	if err != nil {
		t.Fatal(err)
	}
	steps := 0
	for _, event := range events.Data {
		if event.EventType == worlds.EventTypeStepCreated || event.EventType == worlds.EventTypeStepStarted && worlds.StartCreatesStep(event.Data) {
			steps++
		}
		// The step's result moves the clock to its creation time.
		if event.EventType == worlds.EventTypeStepCompleted && !output.After.Equal(event.CreatedAt.Truncate(time.Millisecond)) {
			t.Fatalf("Now after the step = %v, want its result's time %v", output.After, event.CreatedAt)
		}
	}
	if steps != 1 {
		t.Fatalf("steps = %d, want only the echo step: Now records nothing", steps)
	}
	if outside := workflow.Now(ctx); time.Since(outside) > time.Minute {
		t.Fatalf("Now outside workflow = %v, want the current time", outside)
	}
}

func TestCancelledTimerSettlesThroughItsContext(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ timerInput) (timerOutput, error) {
		cancelCtx, cancel, err := workflow.WithCancel(ctx)
		if err != nil {
			return timerOutput{}, err
		}
		timer := workflow.Timer(cancelCtx, time.Hour)
		if err := cancel(); err != nil {
			return timerOutput{}, err
		}
		if _, err := timer.Value(ctx); err == nil {
			return timerOutput{}, errors.New("cancelled timer succeeded")
		}
		return timerOutput{}, nil
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, timerInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err != nil {
		t.Fatal(err)
	}
}

// TestTimerSettlesOnce checks that a timer keeps its first outcome: cancelled
// when its context was cancelled before its duration passed, whether or not
// the workflow had read it by then, and fired when it was cancelled after.
func TestTimerSettlesOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		registry := new(workflow.Registry)
		workflow.Register(registry, func(ctx context.Context, _ timerInput) (timerOutput, error) {
			cancelCtx, cancel, err := workflow.WithCancel(ctx)
			if err != nil {
				return timerOutput{}, err
			}
			early := workflow.Timer(cancelCtx, time.Minute)
			read, unread := workflow.Timer(cancelCtx, 2*time.Hour), workflow.Timer(cancelCtx, 2*time.Hour)
			if err := workflow.Sleep(ctx, time.Hour); err != nil {
				return timerOutput{}, err
			}
			if err := cancel(); err != nil {
				return timerOutput{}, err
			}
			if _, err := read.Value(ctx); !errors.Is(err, context.Canceled) {
				return timerOutput{}, fmt.Errorf("cancelled timer returned %v", err)
			}
			if err := workflow.Sleep(ctx, 3*time.Hour); err != nil {
				return timerOutput{}, err
			}
			if _, err := early.Value(ctx); err != nil {
				return timerOutput{}, fmt.Errorf("fired timer returned %v", err)
			}
			for _, timer := range []*workflow.Result[struct{}]{read, unread} {
				if _, err := timer.Value(ctx); !errors.Is(err, context.Canceled) {
					return timerOutput{}, fmt.Errorf("cancelled timer returned %v after its duration", err)
				}
			}
			return timerOutput{}, nil
		})
		world := testsupport.New(t, registry)
		defer world.Close()
		ctx := workflow.NewContext(context.Background(), world)
		run, err := workflow.Start(ctx, timerInput{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := run.Value(ctx); err != nil {
			t.Fatal(err)
		}
	})
}

// SDK: packages/errors/src/fatal-error.test.ts > FatalError.is > returns true for direct FatalError instances
func TestFatalAndRetryableStepErrorsControlRetries(t *testing.T) {
	var fatalAttempts atomic.Int32
	var retryAttempts atomic.Int32
	fatal := func(context.Context, struct{}) (struct{}, error) {
		fatalAttempts.Add(1)
		return struct{}{}, workflow.FatalError(errors.New("fatal"))
	}
	retryable := func(context.Context, struct{}) (struct{}, error) {
		if retryAttempts.Add(1) == 1 {
			return struct{}{}, workflow.RetryableError(errors.New("retry"), time.Millisecond)
		}
		return struct{}{}, nil
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ retryInput) (retryOutput, error) {
		_, err := workflow.Step(ctx, fatal, struct{}{})
		return retryOutput{}, err
	})
	workflow.Register(registry, func(ctx context.Context, _ collectionInput) (collectionOutput, error) {
		_, err := workflow.Step(ctx, retryable, struct{}{})
		return collectionOutput{}, err
	})
	workflow.RegisterStep(registry, fatal, workflow.StepOptions{MaxRetries: 3})
	workflow.RegisterStep(registry, retryable, workflow.StepOptions{MaxRetries: 1})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	fatalRun, err := workflow.Start(ctx, retryInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fatalRun.Value(ctx); err == nil || fatalAttempts.Load() != 1 {
		t.Fatalf("fatal run error = %v, attempts = %d", err, fatalAttempts.Load())
	}
	retryRun, err := workflow.Start(ctx, collectionInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := retryRun.Value(ctx); err != nil || retryAttempts.Load() != 2 {
		t.Fatalf("retry run error = %v, attempts = %d", err, retryAttempts.Load())
	}
}

var errCardDeclined = errors.New("card declined")

type declinedError struct{ Code string }

func (e *declinedError) Error() string { return "declined: " + e.Code }
func (e *declinedError) Unwrap() error { return errCardDeclined }

func TestStepErrorKeepsIdentityAcrossReplayAndRuns(t *testing.T) {
	var mutex sync.Mutex
	var inWorkflow []string
	charge := func(context.Context, struct{}) (struct{}, error) {
		return struct{}{}, workflow.FatalError(fmt.Errorf("charge: %w", &declinedError{Code: "insufficient_funds"}))
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ stepErrorInput) (stepErrorOutput, error) {
		_, err := workflow.Step(ctx, charge, struct{}{})
		var declined *declinedError
		mutex.Lock()
		inWorkflow = []string{err.Error(), fmt.Sprint(errors.Is(err, errCardDeclined))}
		if errors.As(err, &declined) {
			inWorkflow = append(inWorkflow, declined.Code)
		}
		mutex.Unlock()
		return stepErrorOutput{}, fmt.Errorf("payment: %w", err)
	})
	workflow.RegisterStep(registry, charge)
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, stepErrorInput{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = run.Value(ctx)
	var stepErr *workflow.Error
	var declined *declinedError
	if !errors.As(err, &stepErr) || errors.Unwrap(err).Error() != "payment: charge: declined: insufficient_funds" {
		t.Fatalf("run error = %#v", err)
	}
	if !errors.Is(err, errCardDeclined) || !errors.As(err, &declined) || declined.Code != "insufficient_funds" {
		t.Fatalf("run error does not match its chain: %v", err)
	}
	mutex.Lock()
	defer mutex.Unlock()
	if !slices.Equal(inWorkflow, []string{"charge: declined: insufficient_funds", "true", "insufficient_funds"}) {
		t.Fatalf("step error in workflow = %#v", inWorkflow)
	}
}

func TestWorkflowCollectionHelpers(t *testing.T) {
	// Fake time orders the failed and successful steps by their delays.
	synctest.Test(t, func(t *testing.T) {
		registry := new(workflow.Registry)
		workflow.Register(registry, func(ctx context.Context, _ collectionInput) (collectionOutput, error) {
			all, err := workflow.All(ctx, collectionStep, []collectionStepInput{{Value: 1}, {Value: 2}})
			if err != nil {
				return collectionOutput{}, err
			}
			settled := workflow.Map(ctx, collectionStep, []collectionStepInput{{Value: 3}, {Fail: true}})
			if err := workflow.Join(ctx, settled[0], settled[1]); err != nil {
				return collectionOutput{}, err
			}
			_, settledErr := settled[1].Value(ctx)

			failed := workflow.Background(ctx, collectionStepOnce, collectionStepInput{Fail: true, Delay: time.Millisecond})
			success := workflow.Background(ctx, collectionStep, collectionStepInput{Value: 4, Delay: 2 * time.Millisecond})
			selected, selectErr := workflow.Select(ctx, failed, success)
			if selected == nil {
				return collectionOutput{}, errors.New("Select returned no promise")
			}

			failedOK := workflow.Background(ctx, collectionStepOnce, collectionStepInput{Fail: true, Delay: time.Millisecond})
			successOK := workflow.Background(ctx, collectionStep, collectionStepInput{Value: 5, Delay: 2 * time.Millisecond})
			selectedOK, err := workflow.SelectOk(ctx, failedOK, successOK)
			if err != nil {
				return collectionOutput{}, err
			}
			okValue, err := selectedOK.(*workflow.Result[int]).Value(ctx)
			if err != nil {
				return collectionOutput{}, err
			}

			return collectionOutput{All: all, SettledFailed: settledErr != nil, SelectError: selectErr != nil, SelectOK: okValue}, nil
		})
		workflow.RegisterStep(registry, collectionStep)
		workflow.RegisterStep(registry, collectionStepOnce, workflow.StepOptions{MaxRetries: 0})
		world := testsupport.New(t, registry)
		defer world.Close()
		// A step's retry is delivered whole seconds after its attempt.
		ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), time.Minute)
		defer cancel()
		run, err := workflow.Start(ctx, collectionInput{})
		if err != nil {
			t.Fatal(err)
		}
		output, err := run.Value(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(output.All, []int{1, 2}) || !output.SettledFailed || !output.SelectError || output.SelectOK != 5 {
			t.Fatalf("collection output = %#v", output)
		}
	})
}

type inlineStepInput struct{}
type inlineStepOutput struct{ First, Replayed int64 }

func (inlineStepInput) Workflow(inlineStepOutput) {}

var inlineCounter atomic.Int64

func nextInlineValue(context.Context, struct{}) (int64, error) { return inlineCounter.Add(1), nil }

// flakyEventWorld fails the writes of events of eventType with err for its
// first failures writes: client writes, and the Store transactions whose
// commit appends one.
type flakyEventWorld struct {
	*testsupport.AppendOnlyWorld
	eventType worlds.EventType
	failures  atomic.Int32
	err       error
}

func (w *flakyEventWorld) EventsCreate(ctx context.Context, input worlds.EventsCreateInput) (worlds.EventResult, error) {
	if input.Event.EventType == w.eventType && w.failures.Add(-1) >= 0 {
		return worlds.EventResult{}, w.err
	}
	return w.AppendOnlyWorld.EventsCreate(ctx, input)
}

func (w *flakyEventWorld) Transact(ctx context.Context, write func(worlds.StoreReader) (protocol.StoreCommit, error)) error {
	return w.AppendOnlyWorld.Transact(ctx, func(read worlds.StoreReader) (protocol.StoreCommit, error) {
		commit, err := write(read)
		if err != nil {
			return commit, err
		}
		for _, event := range commit.Events {
			if worlds.EventType(event.EventType) == w.eventType && w.failures.Add(-1) >= 0 {
				return protocol.StoreCommit{}, w.err
			}
		}
		return commit, nil
	})
}

// retriedFor reports whether err, a delivery's outcome, retries the
// delivery for the World error cause, whose message it carries.
func retriedFor(err, cause error) bool {
	_, redelivery := redeliveryOf(err)
	return err != nil && !redelivery && strings.Contains(err.Error(), cause.Error())
}

func (w *flakyEventWorld) EventsCreateBatch(ctx context.Context, input worlds.EventsCreateBatchInput) (worlds.EventBatchResult, error) {
	for _, event := range input.Events {
		if event.EventType == w.eventType && w.failures.Add(-1) >= 0 {
			return worlds.EventBatchResult{}, w.err
		}
	}
	return w.AppendOnlyWorld.EventsCreateBatch(ctx, input)
}

// inlineStepRegistry runs a step inline and then sleeps.
func inlineStepRegistry() *workflow.Registry {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ inlineStepInput) (inlineStepOutput, error) {
		first, err := workflow.Step(ctx, nextInlineValue, struct{}{})
		if err != nil {
			return inlineStepOutput{}, err
		}
		// A timer makes the workflow replay, and the replay must return the
		// recorded value instead of calling nextInlineValue again.
		if err := workflow.Sleep(ctx, time.Millisecond); err != nil {
			return inlineStepOutput{}, err
		}
		return inlineStepOutput{First: first, Replayed: first}, nil
	})
	workflow.RegisterStep(registry, nextInlineValue)
	return registry
}

func TestInlineStepRecordsItsResultOnce(t *testing.T) {
	world := testsupport.New(t, inlineStepRegistry())
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	before := inlineCounter.Load()
	run, err := workflow.Start(ctx, inlineStepInput{})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if calls := inlineCounter.Load() - before; calls != 1 || output.First != before+1 {
		t.Fatalf("fn calls = %d, output = %#v", calls, output)
	}
	events, err := world.EventsList(ctx, worlds.EventsListInput{RunID: worlds.RunID(run.ID())})
	if err != nil {
		t.Fatal(err)
	}
	// The step_started that creates the inline step is followed by its
	// result.
	for index, event := range events.Data {
		if event.EventType == worlds.EventTypeStepStarted && worlds.StartCreatesStep(event.Data) {
			completed := events.Data[index+1]
			if completed.EventType != worlds.EventTypeStepCompleted || completed.CorrelationID != event.CorrelationID {
				t.Fatalf("the inline step's step_started is not followed by its step_completed: %#v", events.Data)
			}
			// The run's first step records its latencies: from the run's
			// creation, and from the delivery's run_started, to its start.
			// The run's first delivery is turbo, and on this World, which runs
			// ahead, the step's start is written with its creation.
			var result protocol.StepResultData
			if err := protocol.Unmarshal(completed.Data, &result); err != nil {
				t.Fatal(err)
			}
			if result.Ttfs == nil || result.Rsfs == nil || result.FinalSchedulingReplay == nil || result.Stso != nil || !slices.Equal(result.Optimizations, []string{"turbo", "preclaimedStart"}) {
				t.Fatalf("step_completed data = %#v, want the first step's latencies", result)
			}
			return
		}
	}
	t.Fatal("no inline step recorded")
}

func TestInlineStepStorageErrorRetriesDeliveryAndCompletesStep(t *testing.T) {
	registry := inlineStepRegistry()
	storageErr := errors.New("storage unavailable")
	world := &flakyEventWorld{AppendOnlyWorld: testsupport.New(t, nil, testsupport.HoldQueue()), eventType: worlds.EventTypeStepCompleted, err: storageErr}
	world.failures.Store(1)
	defer world.Close()
	ctx := workflow.NewContext(context.Background(), world)
	run, err := workflow.Start(ctx, inlineStepInput{})
	if err != nil {
		t.Fatal(err)
	}
	delivery := world.Held()[0]
	bound := worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(world)}
	before := inlineCounter.Load()
	// fn runs, then recording step_completed fails, so the delivery returns
	// the storage error instead of failing the run.
	if err := execute(ctx, bound, delivery); !retriedFor(err, storageErr) {
		t.Fatalf("first delivery error = %v, want the storage error", err)
	}
	// The retried delivery finds the attempt without a result, starts
	// another, and completes the step.
	retried := delivery
	retried.Meta.DeliveryCount, retried.Meta.Attempt = 2, 2
	if err := execute(ctx, bound, retried); err != nil {
		t.Fatalf("retried delivery: %v", err)
	}
	if calls := inlineCounter.Load() - before; calls != 2 {
		t.Fatalf("fn calls = %d, want 2", calls)
	}
	events, err := world.EventsList(ctx, worlds.EventsListInput{RunID: worlds.RunID(run.ID())})
	if err != nil {
		t.Fatal(err)
	}
	counts := map[worlds.EventType]int{}
	for _, event := range events.Data {
		counts[event.EventType]++
	}
	if counts[worlds.EventTypeStepCreated] != 0 || counts[worlds.EventTypeStepStarted] != 2 || counts[worlds.EventTypeStepCompleted] != 1 {
		t.Fatalf("event counts = %v", counts)
	}
}

type flakyInlineInput struct{ Failures int32 }
type flakyInlineOutput struct{ Attempts int32 }

func (flakyInlineInput) Workflow(flakyInlineOutput) {}

var errFlakyInline = errors.New("flaky inline step")

func TestInlineStepRetriesAFailedAttemptAndThenFails(t *testing.T) {
	var attempts atomic.Int32
	// Retries run with the input recorded by the first attempt.
	step := func(ctx context.Context, failures int32) (struct{}, error) {
		if attempts.Add(1) <= failures {
			return struct{}{}, errFlakyInline
		}
		return struct{}{}, nil
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input flakyInlineInput) (flakyInlineOutput, error) {
		_, err := workflow.Step(ctx, step, input.Failures)
		return flakyInlineOutput{Attempts: attempts.Load()}, err
	})
	workflow.RegisterStep(registry, step, workflow.StepOptions{MaxRetries: 2})
	world := testsupport.New(t, registry)
	defer world.Close()
	// A step's retry is delivered whole seconds after its attempt.
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()

	run, err := workflow.Start(ctx, flakyInlineInput{Failures: 2})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil || output.Attempts != 3 {
		t.Fatalf("output = %#v, err = %v, want success on the third attempt", output, err)
	}

	attempts.Store(0)
	run, err = workflow.Start(ctx, flakyInlineInput{Failures: 3})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); !errors.Is(err, errFlakyInline) {
		t.Fatalf("error = %v, want the step's error once retries run out", err)
	}
	events, err := world.EventsList(ctx, worlds.EventsListInput{RunID: worlds.RunID(run.ID())})
	if err != nil {
		t.Fatal(err)
	}
	counts := map[worlds.EventType]int{}
	for _, event := range events.Data {
		counts[event.EventType]++
	}
	if counts[worlds.EventTypeStepStarted] != 3 || counts[worlds.EventTypeStepRetrying] != 2 || counts[worlds.EventTypeStepFailed] != 1 {
		t.Fatalf("event counts = %v", counts)
	}
}

func TestInlineStepStorageErrorBeforeItIsCreatedRecordsNothing(t *testing.T) {
	registry := inlineStepRegistry()
	storageErr := errors.New("storage unavailable")
	world := &flakyEventWorld{AppendOnlyWorld: testsupport.New(t, nil, testsupport.HoldQueue()), eventType: worlds.EventTypeStepStarted, err: storageErr}
	world.failures.Store(1)
	defer world.Close()
	ctx := workflow.NewContext(context.Background(), world)
	run, err := workflow.Start(ctx, inlineStepInput{})
	if err != nil {
		t.Fatal(err)
	}
	if err := execute(ctx, worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(world)}, world.Held()[0]); !retriedFor(err, storageErr) {
		t.Fatalf("delivery error = %v, want the storage error", err)
	}
	events, err := world.EventsList(ctx, worlds.EventsListInput{RunID: worlds.RunID(run.ID())})
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events.Data {
		if event.CorrelationID != "" || event.EventType == worlds.EventTypeRunFailed {
			t.Fatalf("unexpected %s after a failed step creation: %#v", event.EventType, events.Data)
		}
	}
}

func TestInlineStepHandsItsRetryOverOnceItIsRecorded(t *testing.T) {
	var attempts atomic.Int32
	step := func(ctx context.Context, failures int32) (struct{}, error) {
		if attempts.Add(1) <= failures {
			return struct{}{}, errFlakyInline
		}
		return struct{}{}, nil
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input flakyInlineInput) (flakyInlineOutput, error) {
		_, err := workflow.Step(ctx, step, input.Failures)
		return flakyInlineOutput{Attempts: attempts.Load()}, err
	})
	workflow.RegisterStep(registry, step)
	storageErr := errors.New("storage unavailable")
	world := &flakyEventWorld{AppendOnlyWorld: testsupport.New(t, nil, testsupport.HoldQueue()), eventType: worlds.EventTypeStepRetrying, err: storageErr}
	world.failures.Store(1)
	defer world.Close()
	ctx := workflow.NewContext(context.Background(), world)
	run, err := workflow.Start(ctx, flakyInlineInput{Failures: 1})
	if err != nil {
		t.Fatal(err)
	}
	first := world.Held()[0]
	bound := worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(world)}

	// The attempt fails, and recording its step_retrying fails, so nothing
	// hands the retry over.
	if err := execute(ctx, bound, first); !retriedFor(err, storageErr) {
		t.Fatalf("delivery error = %v, want the storage error", err)
	}
	if queued := world.Held(); len(queued) != 1 || queued[0].ID != first.ID {
		t.Fatalf("queued = %#v, want only the flow's message", queued)
	}

	// The flow's redelivery finds the attempt without a result and runs the
	// next one.
	redelivery := first
	redelivery.Meta.DeliveryCount = 2
	if err := execute(ctx, bound, redelivery); err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil || output.Attempts != 2 {
		t.Fatalf("output = %#v, err = %v, want success on the second attempt", output, err)
	}
}

func TestAllCancelsEarlierRunningInputWhenLaterInputFails(t *testing.T) {
	started := make(chan struct{})
	stopped := make(chan struct{})
	failure := errors.New("later input failed")
	var attempts [2]atomic.Int32
	step := func(ctx context.Context, input int) (int, error) {
		attempts[input].Add(1)
		if input == 0 {
			close(started)
			<-ctx.Done()
			close(stopped)
			return 0, ctx.Err()
		}
		<-started
		return 0, workflow.FatalError(failure)
	}
	// The steps run inline, at once.
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ joinedInput) (joinedOutput, error) {
		values, err := workflow.All(ctx, step, []int{0, 1})
		return joinedOutput{Values: values}, err
	})
	workflow.RegisterStep(registry, step)
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, joinedInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); !errors.Is(err, failure) {
		t.Fatalf("All error=%v, want original failure", err)
	}
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("All did not cancel the earlier running input")
	}
	if attempts[0].Load() != 1 || attempts[1].Load() != 1 {
		t.Fatalf("attempts=%d/%d", attempts[0].Load(), attempts[1].Load())
	}
}

func TestSelectReturnsFailedWinnerAndJoinIgnoresOperationFailure(t *testing.T) {
	failure := errors.New("selected failure")
	fail := func(context.Context, struct{}) (int, error) {
		return 0, workflow.FatalError(failure)
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ joinedInput) (joinedOutput, error) {
		failed := workflow.Background(ctx, fail, struct{}{})
		success := workflow.Background(ctx, increment, 2)
		winner, err := workflow.Select(ctx, failed)
		if winner != failed || !errors.Is(err, failure) {
			return joinedOutput{}, errors.New("Select did not return both failed winner and its error")
		}
		if err := workflow.Join(ctx, failed, success); err != nil {
			return joinedOutput{}, err
		}
		return joinedOutput{Values: []int{success.Unwrap(ctx)}}, nil
	})
	workflow.RegisterStep(registry, fail)
	workflow.RegisterStep(registry, increment)
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, joinedInput{})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil || !slices.Equal(output.Values, []int{3}) {
		t.Fatalf("output=%#v err=%v", output, err)
	}
}

func TestJoinOkReturnsLaterFailureWithoutWaitingForEarlierTimer(t *testing.T) {
	failure := errors.New("later input failed")
	fail := func(context.Context, struct{}) (int, error) {
		return 0, workflow.FatalError(failure)
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ joinedInput) (joinedOutput, error) {
		timer := workflow.Timer(ctx, time.Hour)
		failed := workflow.Background(ctx, fail, struct{}{})
		if err := workflow.JoinOk(ctx, timer, failed); !errors.Is(err, failure) {
			return joinedOutput{}, errors.New("JoinOk did not return the later input's failure")
		}
		return joinedOutput{}, nil
	})
	workflow.RegisterStep(registry, fail)
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, joinedInput{})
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
		if event.EventType == worlds.EventTypeWaitCompleted {
			t.Fatal("JoinOk waited for the earlier timer")
		}
	}
}

type inlineBackgroundInput struct{ Fail bool }
type inlineDoubleInput struct {
	Value int
	Fail  bool
}
type inlineBackgroundOutput struct{ Sum int }

func (inlineBackgroundInput) Workflow(inlineBackgroundOutput) {}

// inlineBackgroundRegistry runs background steps inline, whose first attempt
// fails when the input's Fail is set.
func inlineBackgroundRegistry(calls *atomic.Int32) *workflow.Registry {
	double := func(_ context.Context, input inlineDoubleInput) (int, error) {
		if calls.Add(1) == 1 && input.Fail {
			return 0, workflow.RetryableError(errors.New("try again"), time.Millisecond)
		}
		return input.Value * 2, nil
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input inlineBackgroundInput) (inlineBackgroundOutput, error) {
		a := workflow.Background(ctx, double, inlineDoubleInput{Value: 1, Fail: input.Fail})
		b := workflow.Background(ctx, double, inlineDoubleInput{Value: 2, Fail: input.Fail})
		if _, err := workflow.Select(ctx, a, b); err != nil {
			return inlineBackgroundOutput{}, err
		}
		if err := workflow.JoinOk(ctx, a, b); err != nil {
			return inlineBackgroundOutput{}, err
		}
		var group workflow.ErrGroup
		c := workflow.Background(ctx, double, inlineDoubleInput{Value: 3, Fail: input.Fail})
		group.Add(c)
		if err := group.Wait(ctx); err != nil {
			return inlineBackgroundOutput{}, err
		}
		// A timer makes the workflow replay with the recorded results.
		if err := workflow.Sleep(ctx, time.Millisecond); err != nil {
			return inlineBackgroundOutput{}, err
		}
		return inlineBackgroundOutput{Sum: a.Unwrap(ctx) + b.Unwrap(ctx) + c.Unwrap(ctx)}, nil
	})
	workflow.RegisterStep(registry, double, workflow.StepOptions{MaxRetries: 1})
	return registry
}

func TestInlineBackgroundComposesWithSelectJoinAndGroups(t *testing.T) {
	var calls atomic.Int32
	world := testsupport.New(t, inlineBackgroundRegistry(&calls))
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, inlineBackgroundInput{})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil || output.Sum != 12 || calls.Load() != 3 {
		t.Fatalf("output=%#v err=%v calls=%d", output, err, calls.Load())
	}
}

func TestBackgroundRunsInlineAndHandsRetriesToStepDeliveries(t *testing.T) {
	for _, fail := range []bool{false, true} {
		var calls atomic.Int32
		registry := inlineBackgroundRegistry(&calls)
		world := testsupport.New(t, nil, testsupport.HoldQueue())
		defer world.Close()
		ctx := workflow.NewContext(context.Background(), world)
		run, err := workflow.Start(ctx, inlineBackgroundInput{Fail: fail})
		if err != nil {
			t.Fatal(err)
		}
		bound := worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(world)}
		stepDeliveries := 0
		for len(world.Held()) != 0 {
			message := world.Held()[0]
			if err := execute(ctx, bound, message); err != nil {
				// The retry's message is delivered again once it is due.
				if redelivery, ok := redeliveryOf(err); ok {
					time.Sleep(redelivery.After)
					continue
				}
				t.Fatal(err)
			}
			if message.Message.WorkflowInvoke.StepID != "" {
				stepDeliveries++
			}
			if err := world.Acknowledge(ctx, message.ID); err != nil {
				t.Fatal(err)
			}
		}
		// Only the failed attempt's retry runs as a step delivery.
		if want := map[bool]int{false: 0, true: 1}[fail]; stepDeliveries != want {
			t.Fatalf("fail=%v step deliveries = %d, want %d", fail, stepDeliveries, want)
		}
		output, err := run.Value(ctx)
		// A failed first attempt is retried once.
		want := int32(3)
		if fail {
			want = 4
		}
		if err != nil || output.Sum != 12 || calls.Load() != want {
			t.Fatalf("fail=%v output=%#v err=%v calls=%d", fail, output, err, calls.Load())
		}
	}
}

type randInput struct{}
type randOutput struct {
	Before, Echoed, After []byte
	UUID, EchoedUUID      string
}

func (randInput) Workflow(randOutput) {}

func echoBytes(_ context.Context, value []byte) ([]byte, error) { return value, nil }

func echoString(_ context.Context, value string) (string, error) { return value, nil }

func TestRandomnessReplays(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ randInput) (randOutput, error) {
		var output randOutput
		output.Before = make([]byte, 8)
		if _, err := io.ReadFull(workflow.RandReader(ctx), output.Before); err != nil {
			return output, err
		}
		// The step's input is recorded on first execution, and the output is
		// built by the last replay, so equal bytes mean every replay drew them.
		echoed, err := workflow.Step(ctx, echoBytes, output.Before)
		if err != nil {
			return output, err
		}
		output.Echoed = echoed
		output.UUID = workflow.RandomUUID(ctx)
		if output.EchoedUUID, err = workflow.Step(ctx, echoString, output.UUID); err != nil {
			return output, err
		}
		output.After = make([]byte, 8)
		_, err = io.ReadFull(workflow.RandReader(ctx), output.After)
		return output, err
	})
	workflow.RegisterStep(registry, echoBytes)
	workflow.RegisterStep(registry, echoString)
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, randInput{})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(output.Before, output.Echoed) || bytes.Equal(output.Before, output.After) {
		t.Fatalf("output = %+v, want Before replayed and After drawn after it", output)
	}
	outside := workflow.RandomUUID(ctx)
	for _, id := range []string{output.UUID, outside} {
		if !regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`).MatchString(id) {
			t.Fatalf("UUID = %q, want version 4", id)
		}
	}
	if output.UUID != output.EchoedUUID || outside == workflow.RandomUUID(ctx) {
		t.Fatalf("UUIDs = %+v, %s, want the workflow's replayed and new ones outside", output, outside)
	}
	if _, err := workflow.RandReader(ctx).Read(make([]byte, 1)); !errors.Is(err, workflow.ErrNoWorkflow) {
		t.Fatalf("RandReader outside workflow = %v, want ErrNoWorkflow", err)
	}
}

func TestStepValuesThatDoNotEncodeFailWithASerializationError(t *testing.T) {
	var returns atomic.Int32
	takes := func(context.Context, any) (struct{}, error) { return struct{}{}, nil }
	returnsChannel := func(context.Context, struct{}) (any, error) {
		returns.Add(1)
		return make(chan int), nil
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ serializationInput) (serializationOutput, error) {
		var output serializationOutput
		var serialization *workflow.SerializationError
		_, err := workflow.Step(ctx, takes, any(make(chan int)))
		if errors.As(err, &serialization) {
			output.Arguments = serialization.Message
		}
		_, err = workflow.Step(ctx, returnsChannel, struct{}{})
		if errors.As(err, &serialization) {
			output.ReturnValue = serialization.Message
		}
		return output, nil
	})
	workflow.RegisterStep(registry, takes, workflow.StepOptions{MaxRetries: 3})
	workflow.RegisterStep(registry, returnsChannel, workflow.StepOptions{MaxRetries: 3})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, serializationInput{})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if output.Arguments != "Failed to serialize step arguments" || output.ReturnValue != "Failed to serialize step return value" || returns.Load() != 1 {
		t.Fatalf("output = %+v, step attempts = %d, want both serialization errors after one attempt", output, returns.Load())
	}
}

// execute executes message with runtime, and returns a *redelivered error
// when the delivery asks for its message again.
func execute(ctx context.Context, runtime worlds.BoundExecutor, message testsupport.HeldMessage) error {
	result, err := runtime.Execute(ctx, message.Message, message.Meta)
	if err == nil && result.Timeout != nil {
		return &redelivered{After: *result.Timeout}
	}
	return err
}

// redelivered is the error execute returns for a delivery that asks for its
// message again after After.
type redelivered struct{ After time.Duration }

func (r *redelivered) Error() string { return fmt.Sprintf("redeliver after %s", r.After) }

// redeliveryOf reports the redelivery err is.
func redeliveryOf(err error) (*redelivered, bool) {
	var redelivery *redelivered
	ok := errors.As(err, &redelivery)
	return redelivery, ok
}

// flowMessage returns a flow delivery of run runID of the workflow
// workflowName.
func flowMessage(runID, workflowName string) testsupport.HeldMessage {
	return testsupport.HeldMessage{
		Message: worlds.QueuePayload{WorkflowInvoke: &worlds.WorkflowInvokePayload{RunID: worlds.RunID(runID), RunSpecVersion: worlds.SpecVersion}},
		Meta:    worlds.QueueMeta{QueueName: worlds.WorkflowQueueName(workflowName), Attempt: 1, DeliveryCount: 1},
	}
}

type heldParentInput struct{ N int }
type heldParentOutput struct{}
type heldChildInput struct{}
type heldChildOutput struct{}

func (heldParentInput) Workflow(heldParentOutput) {}
func (heldChildInput) Workflow(heldChildOutput)   {}

// TestStepsHoldingEveryCoreInstanceLetOtherRunsDeliver checks runs whose
// steps wait on other runs progress when the waiting steps' deliveries are
// more than the instances of the native core the Runtime keeps: each parent's
// step waits until every child's step ran.
func TestStepsHoldingEveryCoreInstanceLetOtherRunsDeliver(t *testing.T) {
	parents := 2*goruntime.GOMAXPROCS(0) + 2
	var arrived sync.WaitGroup
	arrived.Add(parents)
	arrive := func(context.Context, struct{}) (struct{}, error) {
		arrived.Done()
		return struct{}{}, nil
	}
	waitAll := func(ctx context.Context, _ struct{}) (struct{}, error) {
		done := make(chan struct{})
		go func() { arrived.Wait(); close(done) }()
		select {
		case <-done:
			return struct{}{}, nil
		case <-ctx.Done():
			return struct{}{}, ctx.Err()
		}
	}
	child := func(ctx context.Context, _ heldChildInput) (heldChildOutput, error) {
		_, err := workflow.Step(ctx, arrive, struct{}{})
		return heldChildOutput{}, err
	}
	parent := func(ctx context.Context, _ heldParentInput) (heldParentOutput, error) {
		if _, err := workflow.Start(ctx, heldChildInput{}); err != nil {
			return heldParentOutput{}, err
		}
		_, err := workflow.Step(ctx, waitAll, struct{}{})
		return heldParentOutput{}, err
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, parent)
	workflow.Register(registry, child)
	workflow.RegisterStep(registry, arrive)
	workflow.RegisterStep(registry, waitAll)
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	runs := make([]*workflow.Run[heldParentOutput], parents)
	for i := range runs {
		run, err := workflow.Start(ctx, heldParentInput{N: i})
		if err != nil {
			t.Fatal(err)
		}
		runs[i] = run
	}
	for _, run := range runs {
		if _, err := run.Value(ctx); err != nil {
			t.Fatal(err)
		}
	}
}
