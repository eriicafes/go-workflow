package workflow_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/core"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/testworld"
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
	world := testworld.New(registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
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
	events, err := world.EventsList(ctx, worlds.EventsListParams{RunID: worlds.RunID(run.ID())})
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
	world := testworld.New(registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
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
	world := testworld.New(registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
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

func TestRollbackRunsInDeferOrder(t *testing.T) {
	var calls []string
	var mutex sync.Mutex
	record := func(_ context.Context, value string) error {
		mutex.Lock()
		calls = append(calls, value)
		mutex.Unlock()
		return nil
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ rollbackInput) (rollbackOutput, error) {
		defer workflow.Rollback(ctx, record, "first")
		defer workflow.Rollback(ctx, record, "second")
		return rollbackOutput{}, errors.New("primary failure")
	})
	workflow.RegisterRollback(registry, record)
	world := testworld.New(registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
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
	if !slices.Equal(calls, []string{"second", "first"}) {
		t.Fatalf("rollback calls = %#v", calls)
	}
}

func TestRollbackRunsAfterPriorDurableStep(t *testing.T) {
	var calls atomic.Int32
	compensate := func(context.Context, struct{}) error {
		calls.Add(1)
		return nil
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ rollbackInput) (rollbackOutput, error) {
		if _, err := workflow.Step(ctx, increment, 1); err != nil {
			return rollbackOutput{}, err
		}
		defer workflow.Rollback(ctx, compensate, struct{}{})
		return rollbackOutput{}, errors.New("primary failure")
	})
	workflow.RegisterStep(registry, increment)
	workflow.RegisterRollback(registry, compensate)
	world := testworld.New(registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, rollbackInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err == nil || errors.Unwrap(err).Error() != "primary failure" {
		t.Fatalf("failure = %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("rollback calls = %d, want 1", calls.Load())
	}
}

func TestRollbackDirectCallsRegisterWithoutExecuting(t *testing.T) {
	var calls []string
	var mutex sync.Mutex
	record := func(_ context.Context, value string) error {
		mutex.Lock()
		calls = append(calls, value)
		mutex.Unlock()
		return nil
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ rollbackInput) (rollbackOutput, error) {
		// Compensations run in steps after a replay fails, so the calls a
		// replay finds may be those of an earlier one.
		mutex.Lock()
		before := len(calls)
		mutex.Unlock()
		workflow.Rollback(ctx, record, "first")
		workflow.Rollback(ctx, record, "second")
		mutex.Lock()
		calledEarly := len(calls) != before
		mutex.Unlock()
		if calledEarly {
			return rollbackOutput{}, errors.New("registration executed compensation")
		}
		return rollbackOutput{}, errors.New("primary failure")
	})
	workflow.RegisterRollback(registry, record)
	world := testworld.New(registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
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
	if !slices.Equal(calls, []string{"first", "second"}) {
		t.Fatalf("rollback calls = %#v", calls)
	}
}

func TestRollbackRunsOnApplicationPanics(t *testing.T) {
	for _, stringPanic := range []bool{false, true} {
		t.Run(fmt.Sprint(stringPanic), func(t *testing.T) {
			var calls atomic.Int32
			failure := errors.New("application panic")
			compensate := func(context.Context, struct{}) error {
				calls.Add(1)
				return nil
			}
			registry := new(workflow.Registry)
			workflow.Register(registry, func(ctx context.Context, _ rollbackInput) (rollbackOutput, error) {
				defer workflow.Rollback(ctx, compensate, struct{}{})
				if stringPanic {
					panic("application panic")
				}
				panic(failure)
			})
			workflow.RegisterRollback(registry, compensate)
			world := testworld.New(registry)
			defer world.Close()
			ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
			defer cancel()
			run, err := workflow.Start(ctx, rollbackInput{})
			if err != nil {
				t.Fatal(err)
			}
			_, err = run.Value(ctx)
			if stringPanic {
				if err == nil || errors.Unwrap(err).Error() != "workflow: panic: application panic" {
					t.Fatalf("panic error=%v", err)
				}
			} else if !errors.Is(err, failure) {
				t.Fatalf("panic error=%v", err)
			}
			if calls.Load() == 0 {
				t.Fatal("application panic did not run compensation")
			}
		})
	}
}

func TestHandledStepPanicsDoNotRunRollbacks(t *testing.T) {
	for _, inline := range []bool{false, true} {
		t.Run(fmt.Sprint(inline), func(t *testing.T) {
			var calls atomic.Int32
			compensate := func(context.Context, struct{}) error {
				calls.Add(1)
				return nil
			}
			panics := func(context.Context, struct{}) (struct{}, error) {
				panic("step panic")
			}
			runners := new(workflow.Registry)
			workflow.Register(runners, func(ctx context.Context, _ rollbackInput) (rollbackOutput, error) {
				defer workflow.Rollback(ctx, compensate, struct{}{})
				_, err := workflow.Step(ctx, panics, struct{}{})
				// The step's only attempt failed, so its error says its retries
				// are used up, and keeps the panic as its cause.
				var fatal worlds.FatalError
				if err == nil || !strings.HasSuffix(err.Error(), "failed after 0 retries: workflow: panic: step panic") ||
					!errors.As(err, &fatal) || fatal.Cause == nil || fatal.Cause.Error() != "workflow: panic: step panic" {
					return rollbackOutput{}, fmt.Errorf("step panic error=%v", err)
				}
				return rollbackOutput{}, nil
			})
			workflow.RegisterRollback(runners, compensate)
			workflow.RegisterStep(runners, panics, workflow.StepOptions{MaxRetries: 0})
			var executor worlds.Executor = runners
			if !inline {
				t.Setenv("WORKFLOW_MAX_INLINE_STEPS", "0")
			}
			world := testworld.New(executor)
			defer world.Close()
			ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
			defer cancel()
			run, err := workflow.Start(ctx, rollbackInput{})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := run.Value(ctx); err != nil {
				t.Fatal(err)
			}
			if calls.Load() != 0 {
				t.Fatal("handled step panic ran compensation")
			}
			steps, err := world.StepsList(ctx, worlds.StepsListParams{RunID: worlds.RunID(run.ID())})
			if err != nil || len(steps.Data) != 1 || steps.Data[0].Status != worlds.StatusFailed {
				t.Fatalf("panic step=%#v error=%v", steps, err)
			}
		})
	}
}

func TestRollbackPanicsOutsideWorkflowContext(t *testing.T) {
	defer func() {
		err, ok := recover().(error)
		if !ok || !errors.Is(err, workflow.ErrNoWorkflow) {
			t.Fatalf("Rollback panic=%v", err)
		}
	}()
	workflow.Rollback(context.Background(), func(context.Context, struct{}) error { return nil }, struct{}{})
}

func TestRollbackDoesNotRunAfterSuccess(t *testing.T) {
	var calls atomic.Int32
	compensate := func(context.Context, struct{}) error {
		calls.Add(1)
		return nil
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ rollbackInput) (rollbackOutput, error) {
		defer workflow.Rollback(ctx, compensate, struct{}{})
		return rollbackOutput{}, nil
	})
	workflow.RegisterRollback(registry, compensate)
	world := testworld.New(registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, rollbackInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 0 {
		t.Fatalf("rollback calls = %d, want 0", calls.Load())
	}
}

func TestRollbackFailureIsRecordedAsStepFailure(t *testing.T) {
	for _, mode := range []string{"return", "error panic", "string panic"} {
		t.Run(mode, func(t *testing.T) {
			wantFailure := "rollback failure"
			if mode == "string panic" {
				wantFailure = "workflow: panic: " + wantFailure
			}
			var continued atomic.Int32
			compensate := func(context.Context, struct{}) error {
				continued.Add(1)
				return nil
			}
			fail := func(context.Context, struct{}) error {
				switch mode {
				case "error panic":
					panic(errors.New("rollback failure"))
				case "string panic":
					panic("rollback failure")
				}
				return errors.New("rollback failure")
			}
			registry := new(workflow.Registry)
			workflow.Register(registry, func(ctx context.Context, _ rollbackInput) (rollbackOutput, error) {
				defer workflow.Rollback(ctx, compensate, struct{}{})
				defer workflow.Rollback(ctx, fail, struct{}{})
				return rollbackOutput{}, errors.New("primary failure")
			})
			workflow.RegisterRollback(registry, compensate)
			workflow.RegisterRollback(registry, fail, workflow.StepOptions{MaxRetries: 0})
			world := testworld.New(registry)
			defer world.Close()
			ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
			defer cancel()
			run, err := workflow.Start(ctx, rollbackInput{})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := run.Value(ctx); err == nil || errors.Unwrap(err).Error() != "primary failure" {
				t.Fatalf("failure = %v", err)
			}
			events, err := world.EventsList(ctx, worlds.EventsListParams{RunID: worlds.RunID(run.ID())})
			if err != nil {
				t.Fatal(err)
			}
			rollbackLogged := false
			stepFailed := false
			for _, event := range events.Data {
				if event.EventType == worlds.EventTypeStepCreated || event.EventType == worlds.EventTypeStepStarted && worlds.StartCreatesStep(event.Data) {
					rollbackLogged = true
				}
				var result worlds.DataStepResult
				if event.EventType == worlds.EventTypeStepFailed && json.Unmarshal(event.Data, &result) == nil && errors.Unwrap(worlds.DecodeErrorPayload(result.Error, nil)) != nil && errors.Unwrap(worlds.DecodeErrorPayload(result.Error, nil)).Error() == wantFailure {
					stepFailed = true
				}
			}
			if !rollbackLogged || !stepFailed {
				t.Fatalf("rollback events were not recorded: %#v", events.Data)
			}

			if continued.Load() == 0 {
				t.Fatal("failed rollback prevented the remaining compensation")
			}
		})
	}
}

func TestRollbackRegistersAroundDurableSteps(t *testing.T) {
	var calls []string
	var mutex sync.Mutex
	record := func(value string) {
		mutex.Lock()
		calls = append(calls, value)
		mutex.Unlock()
	}
	step := func(_ context.Context, value string) (struct{}, error) {
		record(value)
		return struct{}{}, nil
	}
	compensate := func(_ context.Context, value string) error {
		record(value)
		return nil
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ rollbackInput) (rollbackOutput, error) {
		defer workflow.Rollback(ctx, compensate, "before step")
		if _, err := workflow.Step(ctx, step, "step"); err != nil {
			return rollbackOutput{}, err
		}
		defer workflow.Rollback(ctx, compensate, "after step")
		return rollbackOutput{}, errors.New("primary failure")
	})
	workflow.RegisterStep(registry, step)
	workflow.RegisterRollback(registry, compensate)
	world := testworld.New(registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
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
	if !slices.Equal(calls, []string{"step", "after step", "before step"}) {
		t.Fatalf("calls = %#v", calls)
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
	world := testworld.New(registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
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
	events, err := world.EventsList(ctx, worlds.EventsListParams{RunID: worlds.RunID(run.ID())})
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
	if outside := workflow.Now(ctx); time.Since(outside) > time.Second {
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
	world := testworld.New(registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, timerInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err != nil {
		t.Fatal(err)
	}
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
	world := testworld.New(registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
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
	world := testworld.New(registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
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
		world := testworld.New(registry)
		defer world.Close()
		// A step's retry is delivered whole seconds after its attempt.
		ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Minute)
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

// flakyEventWorld fails EventsCreate for events of eventType with err for its
// first failures calls.
type flakyEventWorld struct {
	*testworld.World
	eventType worlds.EventType
	failures  atomic.Int32
	err       error
}

func (w *flakyEventWorld) EventsCreate(ctx context.Context, input worlds.EventsCreateParams) (worlds.EventResult, error) {
	if input.Event.EventType == w.eventType && w.failures.Add(-1) >= 0 {
		return worlds.EventResult{}, w.err
	}
	return w.World.EventsCreate(ctx, input)
}

// retriedFor reports whether err, a delivery's outcome, retries the
// delivery for the World error cause, whose message it carries.
func retriedFor(err, cause error) bool {
	_, redelivery := redeliveryOf(err)
	return err != nil && !redelivery && strings.Contains(err.Error(), cause.Error())
}

func (w *flakyEventWorld) EventsCreateBatch(ctx context.Context, input worlds.EventsCreateBatchParams) (worlds.EventBatchResult, error) {
	for _, event := range input.Events {
		if event.EventType == w.eventType && w.failures.Add(-1) >= 0 {
			return worlds.EventBatchResult{}, w.err
		}
	}
	return w.World.EventsCreateBatch(ctx, input)
}

// inlineStepRunners runs a step inline and then sleeps.
func inlineStepRunners() *workflow.Registry {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ inlineStepInput) (inlineStepOutput, error) {
		first, err := workflow.Step(ctx, nextInlineValue, struct{}{})
		if err != nil {
			return inlineStepOutput{}, err
		}
		// A timer makes the runner replay, and the replay must return the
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
	world := testworld.New(inlineStepRunners())
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 5*time.Second)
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
	events, err := world.EventsList(ctx, worlds.EventsListParams{RunID: worlds.RunID(run.ID())})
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
			return
		}
	}
	t.Fatal("no inline step recorded")
}

func TestInlineStepStorageErrorRetriesDeliveryAndCompletesStep(t *testing.T) {
	runners := inlineStepRunners()
	storageErr := errors.New("storage unavailable")
	world := &flakyEventWorld{World: testworld.NewManual(runners), eventType: worlds.EventTypeStepCompleted, err: storageErr}
	world.failures.Store(1)
	defer world.Close()
	ctx := workflow.NewContext(context.Background(), workflow.NewClient(world))
	run, err := workflow.Start(ctx, inlineStepInput{})
	if err != nil {
		t.Fatal(err)
	}
	delivery := world.QueuedMessages()[0]
	runtime := worlds.BoundExecutor{Executor: runners, Runtime: core.NewRuntime(world)}
	before := inlineCounter.Load()
	// fn runs, then recording step_completed fails, so the delivery returns
	// the storage error instead of failing the run.
	if err := execute(ctx, runtime, delivery); !retriedFor(err, storageErr) {
		t.Fatalf("first delivery error = %v, want the storage error", err)
	}
	// The retried delivery finds the attempt without a result, starts
	// another, and completes the step.
	retried := delivery
	retried.Meta.DeliveryCount, retried.Meta.Attempt = 2, 2
	if err := execute(ctx, runtime, retried); err != nil {
		t.Fatalf("retried delivery: %v", err)
	}
	if calls := inlineCounter.Load() - before; calls != 2 {
		t.Fatalf("fn calls = %d, want 2", calls)
	}
	events, err := world.EventsList(ctx, worlds.EventsListParams{RunID: worlds.RunID(run.ID())})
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
	world := testworld.New(registry)
	defer world.Close()
	// A step's retry is delivered whole seconds after its attempt.
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 20*time.Second)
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
	events, err := world.EventsList(ctx, worlds.EventsListParams{RunID: worlds.RunID(run.ID())})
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
	runners := inlineStepRunners()
	storageErr := errors.New("storage unavailable")
	world := &flakyEventWorld{World: testworld.NewManual(runners), eventType: worlds.EventTypeStepStarted, err: storageErr}
	world.failures.Store(1)
	defer world.Close()
	ctx := workflow.NewContext(context.Background(), workflow.NewClient(world))
	run, err := workflow.Start(ctx, inlineStepInput{})
	if err != nil {
		t.Fatal(err)
	}
	if err := execute(ctx, worlds.BoundExecutor{Executor: runners, Runtime: core.NewRuntime(world)}, world.QueuedMessages()[0]); !retriedFor(err, storageErr) {
		t.Fatalf("delivery error = %v, want the storage error", err)
	}
	events, err := world.EventsList(ctx, worlds.EventsListParams{RunID: worlds.RunID(run.ID())})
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
	runners := new(workflow.Registry)
	workflow.Register(runners, func(ctx context.Context, input flakyInlineInput) (flakyInlineOutput, error) {
		_, err := workflow.Step(ctx, step, input.Failures)
		return flakyInlineOutput{Attempts: attempts.Load()}, err
	})
	workflow.RegisterStep(runners, step)
	storageErr := errors.New("storage unavailable")
	world := &flakyEventWorld{World: testworld.NewManual(runners), eventType: worlds.EventTypeStepRetrying, err: storageErr}
	world.failures.Store(1)
	defer world.Close()
	ctx := workflow.NewContext(context.Background(), workflow.NewClient(world))
	run, err := workflow.Start(ctx, flakyInlineInput{Failures: 1})
	if err != nil {
		t.Fatal(err)
	}
	first := world.QueuedMessages()[0]
	runtime := worlds.BoundExecutor{Executor: runners, Runtime: core.NewRuntime(world)}

	// The attempt fails, and recording its step_retrying fails, so nothing
	// hands the retry over.
	if err := execute(ctx, runtime, first); !retriedFor(err, storageErr) {
		t.Fatalf("delivery error = %v, want the storage error", err)
	}
	if queued := world.QueuedMessages(); len(queued) != 1 || queued[0].ID != first.ID {
		t.Fatalf("queued = %#v, want only the flow's message", queued)
	}

	// The flow's redelivery finds the attempt without a result and runs the
	// next one.
	redelivery := first
	redelivery.Meta.DeliveryCount = 2
	if err := execute(ctx, runtime, redelivery); err != nil {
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
	world := testworld.New(registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 2*time.Second)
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
	world := testworld.New(registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 2*time.Second)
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
	world := testworld.New(registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 2*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, joinedInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err != nil {
		t.Fatal(err)
	}
	events, err := world.EventsList(ctx, worlds.EventsListParams{RunID: worlds.RunID(run.ID())})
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

// inlineBackgroundRunners runs background steps inline, whose first attempt
// fails when the input's Fail is set.
func inlineBackgroundRunners(calls *atomic.Int32) *workflow.Registry {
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
		// A timer makes the runner replay with the recorded results.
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
	world := testworld.New(inlineBackgroundRunners(&calls))
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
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
		runners := inlineBackgroundRunners(&calls)
		world := testworld.NewManual(runners)
		defer world.Close()
		ctx := workflow.NewContext(context.Background(), workflow.NewClient(world))
		run, err := workflow.Start(ctx, inlineBackgroundInput{Fail: fail})
		if err != nil {
			t.Fatal(err)
		}
		runtime := worlds.BoundExecutor{Executor: runners, Runtime: core.NewRuntime(world)}
		stepDeliveries := 0
		for len(world.QueuedMessages()) != 0 {
			message := world.QueuedMessages()[0]
			if err := execute(ctx, runtime, message); err != nil {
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
type randOutput struct{ Before, Echoed, After []byte }

func (randInput) Workflow(randOutput) {}

func echoBytes(_ context.Context, value []byte) ([]byte, error) { return value, nil }

func TestRandReaderReplaysTheSameBytes(t *testing.T) {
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
		output.After = make([]byte, 8)
		_, err = io.ReadFull(workflow.RandReader(ctx), output.After)
		return output, err
	})
	workflow.RegisterStep(registry, echoBytes)
	world := testworld.New(registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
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
	world := testworld.New(registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 5*time.Second)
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
func execute(ctx context.Context, runtime worlds.BoundExecutor, message testworld.QueueMessage) error {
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
func flowMessage(runID, workflowName string) testworld.QueueMessage {
	return testworld.QueueMessage{
		Message: worlds.QueuePayload{WorkflowInvoke: &worlds.WorkflowInvokePayload{RunID: worlds.RunID(runID), RunSpecVersion: worlds.SpecVersion}},
		Meta:    worlds.QueueMeta{QueueName: worlds.WorkflowQueueName(workflowName), Attempt: 1, DeliveryCount: 1},
	}
}
