package testingworld_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/coretest"
	"github.com/eriicafes/go-workflow/worlds"
	localworld "github.com/eriicafes/go-workflow/worlds/local"
	testingworld "github.com/eriicafes/go-workflow/worlds/testing"
)

// TestMain registers the workflow New executes by default, and compiles the
// native core before any test's deadline starts.
func TestMain(m *testing.M) {
	workflow.Register(nil, greet)
	workflow.RegisterStep(nil, greeting)
	coretest.Main(m)
}

const day = 24 * time.Hour

type greetInput struct{ Name string }
type greetOutput struct{ Greeting string }

func (greetInput) Workflow(greetOutput) {}

func greet(ctx context.Context, input greetInput) (greetOutput, error) {
	return workflow.Step(ctx, greeting, input.Name)
}

func greeting(_ context.Context, name string) (greetOutput, error) {
	return greetOutput{Greeting: "hello " + name}, nil
}

func TestNewRunsRegisteredWorkflowsToCompletion(t *testing.T) {
	w := testingworld.New(t)
	ctx, cancel := context.WithTimeout(w.Context(t.Context()), 10*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, greetInput{Name: "go"})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if output.Greeting != "hello go" {
		t.Fatalf("output = %#v", output)
	}
	events, err := w.Events(ctx, run)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) == 0 || events[0].EventType != worlds.EventTypeRunCreated || events[len(events)-1].EventType != worlds.EventTypeRunCompleted {
		t.Fatalf("events = %v, want run_created first and run_completed last", eventTypes(events))
	}
	if len(events[0].Data) == 0 {
		t.Fatal("run_created has no data, want the events with their data")
	}
}

func TestNewOptionsSetUpTheLocalWorld(t *testing.T) {
	at := time.Now().Add(time.Hour).Truncate(time.Millisecond).UTC()
	w := testingworld.New(t,
		testingworld.WithClock(func() time.Time { return at }),
		testingworld.WithConfig(func(config *localworld.Config) { config.DeploymentID = "dpl_test" }),
	)
	ctx, cancel := context.WithTimeout(w.Context(t.Context()), 10*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, greetInput{Name: "options"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err != nil {
		t.Fatal(err)
	}
	stored, err := w.RunsGet(ctx, worlds.RunsGetParams{RunID: worlds.RunID(run.ID())})
	if err != nil {
		t.Fatal(err)
	}
	if !stored.CreatedAt.Equal(at) || stored.DeploymentID != "dpl_test" {
		t.Fatalf("run created at %v on %q, want %v on dpl_test", stored.CreatedAt, stored.DeploymentID, at)
	}
}

type sleepsInput struct{ Count int }
type sleepsOutput struct{ Slept int }

func (sleepsInput) Workflow(sleepsOutput) {}

// sleeps sleeps an hour input.Count times, one sleep after another.
func sleeps(ctx context.Context, input sleepsInput) (sleepsOutput, error) {
	for index := range input.Count {
		if err := workflow.Sleep(ctx, time.Hour); err != nil {
			return sleepsOutput{Slept: index}, err
		}
	}
	return sleepsOutput{Slept: input.Count}, nil
}

func TestWaitForSleepFindsTheSleepToWake(t *testing.T) {
	w, ctx := newWorld(t, func(registry *workflow.Registry) { workflow.Register(registry, sleeps) })
	run, err := workflow.Start(ctx, sleepsInput{Count: 1})
	if err != nil {
		t.Fatal(err)
	}
	sleep, err := w.WaitForSleep(ctx, run)
	if err != nil {
		t.Fatal(err)
	}
	woken, err := run.WakeUp(ctx, workflow.StopSleepOptions{CorrelationIDs: []string{sleep}})
	if err != nil || woken.StoppedCount != 1 {
		t.Fatalf("WakeUp = %#v, %v, want one sleep woken", woken, err)
	}
	if output, err := run.Value(ctx); err != nil || output.Slept != 1 {
		t.Fatalf("output = %#v, %v", output, err)
	}
}

func TestWaitForSleepSkipsASleepBeingWoken(t *testing.T) {
	w, ctx := newWorld(t, func(registry *workflow.Registry) { workflow.Register(registry, sleeps) })
	run, err := workflow.Start(ctx, sleepsInput{Count: 2})
	if err != nil {
		t.Fatal(err)
	}
	var woken []string
	for range 2 {
		// The second wait starts right after the first wake returns, before
		// the delivery it queued writes the first sleep's wait_completed.
		sleep, err := w.WaitForSleep(ctx, run)
		if err != nil {
			t.Fatal(err)
		}
		if slices.Contains(woken, sleep) {
			t.Fatalf("WaitForSleep returned %s again, a sleep already being woken", sleep)
		}
		woken = append(woken, sleep)
		if _, err := run.WakeUp(ctx, workflow.StopSleepOptions{CorrelationIDs: []string{sleep}}); err != nil {
			t.Fatal(err)
		}
	}
	if output, err := run.Value(ctx); err != nil || output.Slept != 2 {
		t.Fatalf("output = %#v, %v", output, err)
	}
}

type approvalInput struct{ OrderID string }
type approvalOutput struct{ Approved []bool }

func (approvalInput) Workflow(approvalOutput) {}

// approve waits on two hooks with the same token, one after the other.
func approve(ctx context.Context, input approvalInput) (approvalOutput, error) {
	var output approvalOutput
	for range 2 {
		hook := workflow.CreateHook[bool](ctx, workflow.HookOptions{Token: "approve:" + input.OrderID})
		approved, err := hook.Next(ctx)
		if err != nil {
			return output, err
		}
		hook.Dispose(ctx)
		output.Approved = append(output.Approved, approved)
	}
	return output, nil
}

func TestWaitForHookFindsTheHookToResume(t *testing.T) {
	w, ctx := newWorld(t, func(registry *workflow.Registry) { workflow.Register(registry, approve) })
	run, err := workflow.Start(ctx, approvalInput{OrderID: "42"})
	if err != nil {
		t.Fatal(err)
	}
	first, err := w.WaitForHook(ctx, run, testingworld.WaitForHookOptions{Token: "approve:42"})
	if err != nil {
		t.Fatal(err)
	}
	if first.Token != "approve:42" || first.IsSystem {
		t.Fatalf("hook = %#v", first)
	}
	if err := workflow.ResumeHook(ctx, first.Token, true); err != nil {
		t.Fatal(err)
	}
	second, err := w.WaitForHook(ctx, run, testingworld.WaitForHookOptions{Token: "approve:42", NotHookID: first.HookID})
	if err != nil {
		t.Fatal(err)
	}
	if second.HookID == first.HookID {
		t.Fatalf("second hook = %s, want another than the first", second.HookID)
	}
	if err := workflow.ResumeHook(ctx, second.Token, false); err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil || !slices.Equal(output.Approved, []bool{true, false}) {
		t.Fatalf("output = %#v, %v", output, err)
	}
}

func TestWaitHelpersTimeOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, ctx := newWorld(t, func(registry *workflow.Registry) { workflow.Register(registry, approve) })
		run, err := workflow.Start(ctx, approvalInput{OrderID: "7"})
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		if _, err := w.WaitForSleep(ctx, run); !errors.Is(err, testingworld.ErrWaitTimeout) {
			t.Fatalf("WaitForSleep error = %v, want ErrWaitTimeout", err)
		}
		if elapsed := time.Since(start); elapsed != testingworld.DefaultWaitTimeout {
			t.Fatalf("WaitForSleep waited %v, want %v", elapsed, testingworld.DefaultWaitTimeout)
		}
		_, err = w.WaitForHook(ctx, run, testingworld.WaitForHookOptions{Token: "approve:other", Timeout: time.Second})
		if !errors.Is(err, testingworld.ErrWaitTimeout) {
			t.Fatalf("WaitForHook error = %v, want ErrWaitTimeout", err)
		}
		if err := run.Cancel(ctx); err != nil {
			t.Fatal(err)
		}
	})
}

type webhookInput struct{}
type webhookOutput struct{ Body string }

func (webhookInput) Workflow(webhookOutput) {}

// readBody is a step that reads a webhook request's body.
func readBody(ctx context.Context, request *workflow.WebhookRequest[webhookOutput]) (string, error) {
	body, err := request.Body(ctx)
	return string(body), err
}

func TestResumeWebhookSendsTheRequestInProcess(t *testing.T) {
	w, ctx := newWorld(t, func(registry *workflow.Registry) {
		workflow.Register(registry, func(ctx context.Context, _ webhookInput) (webhookOutput, error) {
			webhook, err := workflow.CreateWebhook[webhookOutput](ctx)
			if err != nil {
				return webhookOutput{}, err
			}
			request, err := webhook.Request(ctx)
			if err != nil {
				return webhookOutput{}, err
			}
			body, err := workflow.Step(ctx, readBody, request)
			return webhookOutput{Body: body}, err
		})
		workflow.RegisterStep(registry, readBody)
	})
	run, err := workflow.Start(ctx, webhookInput{})
	if err != nil {
		t.Fatal(err)
	}
	hook, err := w.WaitForHook(ctx, run)
	if err != nil {
		t.Fatal(err)
	}
	missing := w.ResumeWebhook("missing", httptest.NewRequest(http.MethodPost, "/", nil))
	if missing.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown token status = %d, want 404", missing.StatusCode)
	}
	response := w.ResumeWebhook(hook.Token, httptest.NewRequest(http.MethodPost, "/ignored?x=1", bytes.NewBufferString("paid")))
	if response.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", response.StatusCode)
	}
	output, err := run.Value(ctx)
	if err != nil || output.Body != "paid" {
		t.Fatalf("output = %#v, %v", output, err)
	}
}

type monthlyInput struct{ Customer string }
type monthlyOutput struct {
	Invoices int
	Elapsed  time.Duration
}

func (monthlyInput) Workflow(monthlyOutput) {}

func TestThirtyDaySleepUnderSynctest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, ctx := newWorld(t, func(registry *workflow.Registry) {
			workflow.Register(registry, func(ctx context.Context, input monthlyInput) (monthlyOutput, error) {
				start := workflow.Now(ctx)
				if err := workflow.Sleep(ctx, 30*day); err != nil {
					return monthlyOutput{}, err
				}
				return monthlyOutput{Invoices: 2, Elapsed: workflow.Now(ctx).Sub(start)}, nil
			})
		})
		start := time.Now()
		run, err := workflow.Start(ctx, monthlyInput{Customer: "c_1"})
		if err != nil {
			t.Fatal(err)
		}
		sleep, err := w.WaitForSleep(ctx, run)
		if err != nil || sleep == "" {
			t.Fatalf("WaitForSleep = %q, %v", sleep, err)
		}
		time.Sleep(30*day + time.Minute)
		synctest.Wait()
		output, err := run.Value(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if output.Invoices != 2 || output.Elapsed < 30*day {
			t.Fatalf("output = %#v, want two invoices 30 days apart", output)
		}
		if elapsed := time.Since(start); elapsed < 30*day {
			t.Fatalf("fake clock moved %v, want at least 30 days", elapsed)
		}
	})
}

type retryInput struct{}
type retryOutput struct{ Attempts int32 }

func (retryInput) Workflow(retryOutput) {}

func TestRetryDelayUnderSynctest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var attempts atomic.Int32
		var retriedAt []time.Time
		flaky := func(context.Context, struct{}) (int32, error) {
			retriedAt = append(retriedAt, time.Now())
			if attempt := attempts.Add(1); attempt < 3 {
				return 0, workflow.RetryableError(errors.New("not yet"), day)
			}
			return attempts.Load(), nil
		}
		_, ctx := newWorld(t, func(registry *workflow.Registry) {
			workflow.Register(registry, func(ctx context.Context, _ retryInput) (retryOutput, error) {
				value, err := workflow.Step(ctx, flaky, struct{}{})
				return retryOutput{Attempts: value}, err
			})
			workflow.RegisterStep(registry, flaky)
		})
		run, err := workflow.Start(ctx, retryInput{})
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(2*day + time.Minute)
		synctest.Wait()
		output, err := run.Value(ctx)
		if err != nil || output.Attempts != 3 {
			t.Fatalf("output = %#v, %v, want the third attempt to succeed", output, err)
		}
		for index := 1; index < len(retriedAt); index++ {
			if gap := retriedAt[index].Sub(retriedAt[index-1]); gap < day {
				t.Fatalf("attempt %d ran %v after the one before, want the day's retry delay", index+1, gap)
			}
		}
	})
}

// newWorld returns a World that executes the workflows and steps register
// adds, and a context with its client that ends with the test.
func newWorld(t *testing.T, register func(*workflow.Registry)) (*testingworld.World, context.Context) {
	t.Helper()
	registry := new(workflow.Registry)
	register(registry)
	w := testingworld.New(t, testingworld.WithExecutor(registry))
	return w, w.Context(t.Context())
}

func eventTypes(events []worlds.Event) []worlds.EventType {
	types := make([]worlds.EventType, len(events))
	for index, event := range events {
		types[index] = event.EventType
	}
	return types
}
