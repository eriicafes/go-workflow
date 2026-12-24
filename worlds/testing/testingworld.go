// Package testingworld tests workflows end to end on a Local World, as the
// Workflow SDK's @workflow/vitest does, and holds the conformance suites a
// World implementation runs from its own tests.
//
// # Testing workflows
//
// New opens a Local World in the test's temporary directory that executes
// every delivery in the test's process with the registered workflows and
// steps, and closes it when the test ends. Start runs with the context of
// World.Context and wait for them as in production:
//
//	func TestPlaceOrder(t *testing.T) {
//		w := testingworld.New(t)
//		ctx := w.Context(t.Context())
//		run, err := workflow.Start(ctx, PlaceOrder{ID: "order_1", Amount: 100})
//		if err != nil {
//			t.Fatal(err)
//		}
//		output, err := run.Value(ctx)
//		...
//	}
//
// World.WaitForSleep and World.WaitForHook wait until a run is parked on a
// sleep or a hook, so a test can wake the sleep with Run.WakeUp, resume the
// hook with workflow.ResumeHook or send a webhook a request with
// World.ResumeWebhook. World.Events reads a run's event log:
//
//	hook, err := w.WaitForHook(ctx, run, testingworld.WaitForHookOptions{Token: "approval:42"})
//	if err != nil {
//		t.Fatal(err)
//	}
//	if err := workflow.ResumeHook(ctx, hook.Token, Approval{Approved: true}); err != nil {
//		t.Fatal(err)
//	}
//	sleep, err := w.WaitForSleep(ctx, run)
//	if err != nil {
//		t.Fatal(err)
//	}
//	if _, err := run.WakeUp(ctx, workflow.StopSleepOptions{CorrelationIDs: []string{sleep}}); err != nil {
//		t.Fatal(err)
//	}
//
// The wait helpers give up after DefaultWaitTimeout, reading the run every
// DefaultPollInterval.
//
// # Virtual time
//
// A World opened inside testing/synctest's bubble runs on its fake clock: a
// sleep of any length, a retry delay or a wait helper's timeout ends as soon
// as every goroutine of the bubble waits. Calls that wait on the World, such
// as Run.Value, read it every 100ms for another process's writes, so the
// fake clock moves to a long sleep's due time in those steps:
//
//	func TestMonthly(t *testing.T) {
//		synctest.Test(t, func(t *testing.T) {
//			w := testingworld.New(t)
//			ctx := w.Context(t.Context())
//			run, err := workflow.Start(ctx, Monthly{Customer: "c_1"})
//			if err != nil {
//				t.Fatal(err)
//			}
//			// Returns once the 30-day sleep has passed on the fake clock.
//			output, err := run.Value(ctx)
//			...
//		})
//	}
//
// # World conformance
//
// Conformance runs the World contract against a World implementation,
// ConformanceShared runs it against two instances sharing one backend,
// ConformanceDelivery runs runs through a World's queue, and WorldVectors
// plays the World vectors of workflow-sdk-native against it.
package testingworld

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/core"
	"github.com/eriicafes/go-workflow/worlds"
	localworld "github.com/eriicafes/go-workflow/worlds/local"
)

// BaseURL is the base URL a World of New makes webhook URLs under, unless
// an option sets another.
const BaseURL = "http://localhost:3000"

const (
	// DefaultWaitTimeout is how long the wait helpers wait unless their
	// options say otherwise, as @workflow/vitest's 30 seconds.
	DefaultWaitTimeout = 30 * time.Second
	// DefaultPollInterval is how often the wait helpers read the run unless
	// their options say otherwise, as @workflow/vitest's 100ms.
	DefaultPollInterval = 100 * time.Millisecond
)

// ErrWaitTimeout is the error a wait helper returns when what it waits for
// does not happen before its timeout.
var ErrWaitTimeout = errors.New("testingworld: wait timed out")

// World is a Local World in a test's temporary directory, with a client of
// it, that executes every delivery in the test's process.
type World struct {
	*localworld.World

	client workflow.Client
}

// Option sets up a World of New.
type Option func(*settings)

type settings struct {
	executor worlds.Executor
	config   localworld.Config
}

// WithExecutor makes the World execute deliveries with executor, such as a
// workflow.Registry of some of the test's workflows and steps, rather than
// workflow.Registered().
func WithExecutor(executor worlds.Executor) Option {
	return func(s *settings) { s.executor = executor }
}

// WithConfig changes the World's Config before it opens. Its Dir is the
// test's temporary directory and its BaseURL is BaseURL; the rest is the
// Local World's default, read from the environment as it reads it.
func WithConfig(configure func(*localworld.Config)) Option {
	return func(s *settings) { configure(&s.config) }
}

// WithClock makes the World decide calls by now, rather than time.Now, as
// Config.Now does.
func WithClock(now func() time.Time) Option {
	return func(s *settings) { s.config.Now = now }
}

// New opens a World in t's temporary directory that executes deliveries
// with the workflows and steps of workflow.Registered(), prepares it, and
// closes it when the test ends. It fails the test when the World doesn't
// open, as for an executor without workflow functions.
func New(t testing.TB, options ...Option) *World {
	t.Helper()
	s := settings{
		executor: workflow.Registered(),
		config:   localworld.Config{Dir: t.TempDir(), BaseURL: BaseURL},
	}
	for _, option := range options {
		option(&s)
	}
	world, err := localworld.Open(s.config, s.executor)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = world.Close() })
	if err := world.Prepare(context.Background()); err != nil {
		t.Fatal(err)
	}
	return &World{World: world, client: workflow.NewClient(world)}
}

// Client returns the World's client.
func (w *World) Client() workflow.Client { return w.client }

// Context returns a copy of ctx that carries the World's client, which
// workflow.Start, workflow.GetRun, workflow.ResumeHook and a Run's methods
// read.
func (w *World) Context(ctx context.Context) context.Context {
	return workflow.NewContext(ctx, w.client)
}

// Run is the run a wait helper reads, such as a *workflow.Run of any
// output type.
type Run interface {
	ID() string
}

// WaitOptions says how long World.WaitForSleep waits and how often it reads
// the run.
type WaitOptions struct {
	// Timeout is the longest to wait. Zero uses DefaultWaitTimeout.
	Timeout time.Duration
	// PollInterval is how often to read the run. Zero uses
	// DefaultPollInterval.
	PollInterval time.Duration
}

// WaitForHookOptions says which hook World.WaitForHook waits for, how long
// and how often it reads the run.
type WaitForHookOptions struct {
	// Token waits only for a hook with this token.
	Token string
	// NotHookID skips the hook with this ID, one seen before, when a
	// workflow creates several hooks with the same token.
	NotHookID worlds.HookID
	// Timeout is the longest to wait. Zero uses DefaultWaitTimeout.
	Timeout time.Duration
	// PollInterval is how often to read the run. Zero uses
	// DefaultPollInterval.
	PollInterval time.Duration
}

// WaitForSleep waits until the run has a pending sleep and returns its
// correlation ID, as @workflow/vitest's waitForSleep does: the first
// wait_created without a wait_completed, skipping a sleep that a Run.WakeUp
// in this process is already completing. Pass the ID to Run.WakeUp to wake
// that sleep. The last of options applies. It fails with ErrWaitTimeout
// when no sleep is pending before the timeout, and with ctx's error when
// ctx is done first.
func (w *World) WaitForSleep(ctx context.Context, run Run, options ...WaitOptions) (string, error) {
	option := last(options)
	runID := worlds.RunID(run.ID())
	var correlationID string
	err := poll(ctx, option.Timeout, option.PollInterval, func() (bool, error) {
		events, err := w.events(ctx, runID, worlds.EventsResolveDataNone)
		if err != nil {
			return false, err
		}
		completed := make(map[string]bool)
		for _, event := range events {
			if event.EventType == worlds.EventTypeWaitCompleted {
				completed[event.CorrelationID] = true
			}
		}
		woken := worlds.PendingWakeUpWaits(runID)
		for _, event := range events {
			if event.EventType == worlds.EventTypeWaitCreated && !completed[event.CorrelationID] && !slices.Contains(woken, event.CorrelationID) {
				correlationID = event.CorrelationID
				return true, nil
			}
		}
		return false, nil
	})
	if err != nil {
		return "", fmt.Errorf("testingworld: WaitForSleep: %w: no pending sleep found for run %s", err, runID)
	}
	return correlationID, nil
}

// WaitForHook waits until the run has a hook that has not received a
// payload and returns it, as @workflow/vitest's waitForHook does: the one
// with options' Token, and other than its NotHookID, when they are set.
// Resume it with workflow.ResumeHook, or a webhook with
// World.ResumeWebhook. The framework's own hooks, such as the one a parent
// waits on its child with, are skipped. The last of options applies. It
// fails with ErrWaitTimeout when no hook is pending before the timeout, and
// with ctx's error when ctx is done first.
func (w *World) WaitForHook(ctx context.Context, run Run, options ...WaitForHookOptions) (worlds.Hook, error) {
	option := last(options)
	runID := worlds.RunID(run.ID())
	var found worlds.Hook
	err := poll(ctx, option.Timeout, option.PollInterval, func() (bool, error) {
		hooks, err := w.hooks(ctx, runID)
		if err != nil {
			return false, err
		}
		events, err := w.events(ctx, runID, worlds.EventsResolveDataNone)
		if err != nil {
			return false, err
		}
		received := make(map[string]bool)
		for _, event := range events {
			if event.EventType == worlds.EventTypeHookReceived {
				received[event.CorrelationID] = true
			}
		}
		for _, hook := range hooks {
			if hook.IsSystem || received[string(hook.HookID)] {
				continue
			}
			if option.Token != "" && hook.Token != option.Token {
				continue
			}
			if option.NotHookID != "" && hook.HookID == option.NotHookID {
				continue
			}
			found = hook
			return true, nil
		}
		return false, nil
	})
	if err != nil {
		var filter strings.Builder
		if option.Token != "" {
			fmt.Fprintf(&filter, " with token %q", option.Token)
		}
		if option.NotHookID != "" {
			fmt.Fprintf(&filter, " other than %q", option.NotHookID)
		}
		return worlds.Hook{}, fmt.Errorf("testingworld: WaitForHook: %w: no pending hook found for run %s%s", err, runID, filter.String())
	}
	return found, nil
}

// Events returns the run's event log, oldest first, with the events' data.
func (w *World) Events(ctx context.Context, run Run) ([]worlds.Event, error) {
	return w.events(ctx, worlds.RunID(run.ID()), worlds.EventsResolveDataAll)
}

// ResumeWebhook sends request to the webhook that holds token, as an HTTP
// client would at its URL, and returns the webhook's response: 202
// Accepted, its static response, or the response a step writes, and 404
// when no active webhook holds the token. The request's path is replaced
// with the webhook's; its method, headers, query and body are kept.
func (w *World) ResumeWebhook(token string, request *http.Request) *http.Response {
	request = request.Clone(request.Context())
	request.URL.Path = core.WebhookPath + token
	request.URL.RawPath = core.WebhookPath + url.PathEscape(token)
	request.RequestURI = ""
	recorder := httptest.NewRecorder()
	core.Webhook(w.World).ServeHTTP(recorder, request)
	return recorder.Result()
}

// events reads every page of a run's events, oldest first.
func (w *World) events(ctx context.Context, runID worlds.RunID, resolve worlds.EventsResolveData) ([]worlds.Event, error) {
	var events []worlds.Event
	pagination := worlds.PaginationOptions{Limit: 1000, SortOrder: worlds.SortOrderAscending}
	for {
		page, err := w.EventsList(ctx, worlds.EventsListParams{RunID: runID, Pagination: pagination, ResolveData: resolve})
		if err != nil {
			return nil, err
		}
		events = append(events, page.Data...)
		if !page.HasMore {
			return events, nil
		}
		pagination.Cursor = page.Cursor
	}
}

// hooks reads every page of a run's hooks.
func (w *World) hooks(ctx context.Context, runID worlds.RunID) ([]worlds.Hook, error) {
	var hooks []worlds.Hook
	pagination := worlds.PaginationOptions{}
	for {
		page, err := w.HooksList(ctx, worlds.HooksListParams{RunID: runID, Pagination: pagination, ResolveData: worlds.ResolveDataNone})
		if err != nil {
			return nil, err
		}
		hooks = append(hooks, page.Data...)
		if !page.HasMore {
			return hooks, nil
		}
		pagination.Cursor = page.Cursor
	}
}

// poll calls check every interval until it reports done or fails, for at
// most timeout, zero using DefaultWaitTimeout, and every interval, zero
// using DefaultPollInterval.
func poll(ctx context.Context, timeout, interval time.Duration, check func() (bool, error)) error {
	timeout = cmp.Or(timeout, DefaultWaitTimeout)
	interval = cmp.Or(interval, DefaultPollInterval)
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		done, err := check()
		if err != nil || done {
			return err
		}
		tick := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			tick.Stop()
			return ctx.Err()
		case <-deadline.C:
			tick.Stop()
			return fmt.Errorf("%w after %v", ErrWaitTimeout, timeout)
		case <-tick.C:
		}
	}
}

// last returns the last of options, or the zero value.
func last[T any](options []T) T {
	var option T
	if len(options) != 0 {
		option = options[len(options)-1]
	}
	return option
}
