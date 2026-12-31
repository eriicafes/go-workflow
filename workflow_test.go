package workflow_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	remoteworld "github.com/eriicafes/go-workflow/worlds/remote"
	"github.com/eriicafes/go-workflow/worlds/rpc"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/nativecore/nativecoretest"
	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
)

type timerInput struct{}
type timerOutput struct{}
type maxEventsInput struct{}

type structWorkflowInput struct {
	workflow.Struct[structWorkflowOutput]
	Value int
}
type structWorkflowOutput struct{ Value int }

type pointerWorkflowInput struct{ Value int }
type pointerWorkflowOutput struct{ Value int }
type unencodableInput struct{ Values chan int }
type unencodableOutput struct{ Values chan int }

type wakeInput struct{}
type wakeOutput struct{}
type childRunInput struct{ Token string }
type childRunOutput struct{ Value string }
type parentRunInput struct{}
type parentRunOutput struct {
	Value      string
	ChildValue string
	ChildID    string
}

func (timerInput) Workflow(timerOutput) {}
func (maxEventsInput) Workflow(int)     {}

func (*pointerWorkflowInput) Workflow(pointerWorkflowOutput) {}
func (unencodableInput) Workflow(unencodableOutput)          {}

func (wakeInput) Workflow(wakeOutput)           {}
func (childRunInput) Workflow(childRunOutput)   {}
func (parentRunInput) Workflow(parentRunOutput) {}

type childCompletion struct {
	Token string
	Value string
}

// resumeParentHook reports a child run's result to its parent through the
// parent's hook.
func resumeParentHook(ctx context.Context, completion childCompletion) (struct{}, error) {
	return struct{}{}, workflow.ResumeHook(ctx, completion.Token, completion.Value)
}

func TestStartedChildRunResumesParentHook(t *testing.T) {
	childValue := func(context.Context, struct{}) (string, error) {
		return "child", nil
	}
	child := func(ctx context.Context, input childRunInput) (childRunOutput, error) {
		value, err := workflow.Step(ctx, childValue, struct{}{})
		if err != nil {
			return childRunOutput{}, err
		}
		_, err = workflow.Step(ctx, resumeParentHook, childCompletion{Token: input.Token, Value: value})
		return childRunOutput{Value: value}, err
	}
	parent := func(ctx context.Context, _ parentRunInput) (parentRunOutput, error) {
		hook := workflow.CreateHook[string](ctx)
		if owner, err := hook.GetConflict(ctx); err != nil {
			return parentRunOutput{}, err
		} else if owner != nil {
			return parentRunOutput{}, &workflow.HookConflictError{}
		}
		run, err := workflow.Start(ctx, childRunInput{Token: hook.Token()})
		if err != nil {
			return parentRunOutput{}, err
		}
		value, err := hook.Next(ctx)
		if err != nil {
			return parentRunOutput{}, err
		}
		output, err := run.Value(ctx)
		return parentRunOutput{Value: value, ChildValue: output.Value, ChildID: run.ID()}, err
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, child)
	workflow.Register(registry, parent)
	workflow.RegisterStep(registry, childValue)
	workflow.RegisterStep(registry, resumeParentHook)
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, parentRunInput{})
	if err != nil {
		t.Fatal(err)
	}
	result, err := run.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if result.Value != "child" || result.ChildValue != "child" {
		t.Fatalf("result = %#v", result)
	}
	if !strings.HasPrefix(result.ChildID, "wrun_") || len(result.ChildID) != len(worlds.NewRunID()) {
		t.Fatalf("child ID = %q, want a run ID", result.ChildID)
	}
	childRun, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: worlds.RunID(result.ChildID)})
	if err != nil {
		t.Fatal(err)
	}
	if childRun.Attributes[worlds.ParentRunIDAttribute] != run.ID() || childRun.Attributes[worlds.RootRunIDAttribute] != run.ID() {
		t.Fatalf("child attributes = %#v", childRun.Attributes)
	}
}

type gatedChildInput struct {
	Value int
	Fail  bool
}
type gatedChildOutput struct{ Doubled int }
type awaitChildInput struct{ Values []int }
type awaitChildOutput struct {
	Results  []int
	Errors   []string
	ChildIDs []string
}

func (gatedChildInput) Workflow(gatedChildOutput) {}
func (awaitChildInput) Workflow(awaitChildOutput) {}

func TestRunValueWaitsForAChildThroughTheCompletionHook(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprint("fail=", fail), func(t *testing.T) {
			gate := make(chan struct{})
			world := childRunWorld(t, gate, fail)
			defer world.Close()
			ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
			defer cancel()
			run, err := workflow.Start(ctx, awaitChildInput{Values: []int{21}})
			if err != nil {
				t.Fatal(err)
			}
			openGateOnceWaiting(t, ctx, world, run.ID(), gate)
			output, err := run.Value(ctx)
			if err != nil {
				t.Fatal(err)
			}
			want := "[42] [<nil>]"
			if fail {
				want = "[0] [fatal RunFailedError: child failed for 21]"
			}
			if got := fmt.Sprint(output.Results, " ", output.Errors); got != want {
				t.Fatalf("results = %s, want %s", got, want)
			}
			created, received, steps := completionHookEvents(t, ctx, world, run.ID())
			if len(created) != 1 || !created[0].IsSystem || received != 1 {
				t.Fatalf("completion hooks = %+v, payloads %d; want one system hook the child resumed", created, received)
			}
			// The child is started, read unfinished, and read once it resumed
			// the hook.
			if fmt.Sprint(steps) != "[startChild Run.readFinishedRunIds Run#readReturnValue]" {
				t.Fatalf("steps = %v", steps)
			}
			child, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: worlds.RunID(output.ChildIDs[0])})
			if err != nil {
				t.Fatal(err)
			}
			if worlds.CompletionParentRunID(child.ExecutionContext) != worlds.RunID(run.ID()) {
				t.Fatalf("child execution context = %v", child.ExecutionContext)
			}
		})
	}
}

func TestRunReturnValueReadsChildrenAwaitedTogetherInOneStep(t *testing.T) {
	gate := make(chan struct{})
	world := childRunWorld(t, gate, false)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, awaitChildInput{Values: []int{1, 2, 3}})
	if err != nil {
		t.Fatal(err)
	}
	openGateOnceWaiting(t, ctx, world, run.ID(), gate)
	output, err := run.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(output.Results) != "[2 4 6]" {
		t.Fatalf("results = %v", output.Results)
	}
	created, received, steps := completionHookEvents(t, ctx, world, run.ID())
	if len(created) != 1 || received != 3 {
		t.Fatalf("completion hooks = %+v, payloads %d; want one hook every child resumed", created, received)
	}
	reads := 0
	for _, step := range steps {
		if step == "Run.readFinishedRunIds" {
			reads++
		}
	}
	if reads != 1 {
		t.Fatalf("steps = %v, want one read of the children", steps)
	}
}

func TestRunValueInWorkflowReadsFinishedAndCancelledRuns(t *testing.T) {
	child := func(ctx context.Context, input gatedChildInput) (gatedChildOutput, error) {
		if input.Fail {
			// The child waits until it is cancelled.
			return gatedChildOutput{}, workflow.Sleep(ctx, time.Hour)
		}
		return gatedChildOutput{Doubled: input.Value * 2}, nil
	}
	parent := func(ctx context.Context, _ awaitChildInput) (awaitChildOutput, error) {
		var output awaitChildOutput
		finished, err := workflow.Start(ctx, gatedChildInput{Value: 5})
		if err != nil {
			return output, err
		}
		// The child finishes before the parent waits for it.
		if err := workflow.Sleep(ctx, 100*time.Millisecond); err != nil {
			return output, err
		}
		value, err := finished.Value(ctx)
		if err != nil {
			return output, err
		}
		// Another wait for the same child is the same promise.
		if finished.ReturnValue(ctx) != finished.ReturnValue(ctx) {
			return output, errors.New("ReturnValue returned another promise")
		}
		cancelled, err := workflow.Start(ctx, gatedChildInput{Fail: true})
		if err != nil {
			return output, err
		}
		if err := cancelled.Cancel(ctx); err != nil {
			return output, err
		}
		_, cancelErr := cancelled.Value(ctx)
		// A handle from Get is not a child of this run: a step waits for it.
		other, err := workflow.GetRun[gatedChildOutput](ctx, finished.ID())
		if err != nil {
			return output, err
		}
		again, err := other.Value(ctx)
		if err != nil {
			return output, err
		}
		return awaitChildOutput{Results: []int{value.Doubled, again.Doubled}, Errors: []string{childErrorText(cancelErr)}}, nil
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, child)
	workflow.Register(registry, parent)
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, awaitChildInput{})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(output.Results, output.Errors) != fmt.Sprint([]int{10, 10}, []string{"fatal RunCancelledError"}) {
		t.Fatalf("output = %+v", output)
	}
	// Each child is read finished once awaited, so no hook payload is waited
	// for.
	_, _, steps := completionHookEvents(t, ctx, world, run.ID())
	if fmt.Sprint(steps) != "[startChild Run.readFinishedRunIds Run#readReturnValue startChild runCancel Run.readFinishedRunIds Run#readReturnValue Run#readReturnValue]" {
		t.Fatalf("steps = %v", steps)
	}
	if _, err := run.ReturnValue(ctx).Value(ctx); !errors.Is(err, workflow.ErrNoWorkflow) {
		t.Fatalf("ReturnValue outside a run = %v, want ErrNoWorkflow", err)
	}
}

// childRunWorld returns a World whose children double their value, or fail
// when fail is set, once gate is closed, and whose parent awaits every child
// it starts together.
func childRunWorld(t *testing.T, gate chan struct{}, fail bool) *testsupport.AppendOnlyWorld {
	double := func(_ context.Context, input gatedChildInput) (int, error) {
		<-gate
		if input.Fail {
			return 0, workflow.FatalError(fmt.Errorf("child failed for %d", input.Value))
		}
		return input.Value * 2, nil
	}
	child := func(ctx context.Context, input gatedChildInput) (gatedChildOutput, error) {
		doubled, err := workflow.Step(ctx, double, input)
		return gatedChildOutput{Doubled: doubled}, err
	}
	parent := func(ctx context.Context, input awaitChildInput) (awaitChildOutput, error) {
		var output awaitChildOutput
		var results []*workflow.Result[gatedChildOutput]
		for _, value := range input.Values {
			run, err := workflow.Start(ctx, gatedChildInput{Value: value, Fail: fail})
			if err != nil {
				return output, err
			}
			output.ChildIDs = append(output.ChildIDs, run.ID())
			results = append(results, run.ReturnValue(ctx))
		}
		if err := workflow.JoinOk(ctx, workflow.MapResults(results)...); err != nil && !fail {
			return output, err
		}
		for _, result := range results {
			value, err := result.Value(ctx)
			output.Results = append(output.Results, value.Doubled)
			output.Errors = append(output.Errors, childErrorText(err))
		}
		return output, nil
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, child)
	workflow.Register(registry, parent)
	workflow.RegisterStep(registry, double)
	return testsupport.New(t, registry)
}

// openGateOnceWaiting closes gate once the run has created its periodic
// check timer, which it does once it registered its completion hook and read
// its children unfinished.
func openGateOnceWaiting(t *testing.T, ctx context.Context, world worlds.World, runID string, gate chan struct{}) {
	t.Helper()
	for {
		events, err := world.EventsList(ctx, worlds.EventsListInput{RunID: worlds.RunID(runID)})
		if err != nil {
			t.Fatal(err)
		}
		for _, event := range events.Data {
			if event.EventType == worlds.EventTypeWaitCreated {
				close(gate)
				return
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
}

// completionHookEvents returns the creations of the run's completion hook,
// the number of payloads it received, and the names of the run's steps.
func completionHookEvents(t *testing.T, ctx context.Context, world worlds.World, runID string) (created []protocol.HookCreatedData, received int, steps []string) {
	t.Helper()
	events, err := world.EventsList(ctx, worlds.EventsListInput{RunID: worlds.RunID(runID)})
	if err != nil {
		t.Fatal(err)
	}
	hooks := map[string]bool{}
	started := map[string]bool{}
	for _, event := range events.Data {
		switch event.EventType {
		case worlds.EventTypeStepCreated, worlds.EventTypeStepStarted:
			if started[event.CorrelationID] {
				continue
			}
			started[event.CorrelationID] = true
			var data protocol.StepStartedData
			if err := protocol.Unmarshal(event.Data, &data); err != nil {
				t.Fatal(err)
			}
			steps = append(steps, data.StepName[strings.LastIndex(data.StepName, "//")+2:])
		case worlds.EventTypeHookCreated:
			var data protocol.HookCreatedData
			if err := protocol.Unmarshal(event.Data, &data); err != nil {
				t.Fatal(err)
			}
			if data.Token == worlds.ChildRunCompletionToken(worlds.RunID(runID)) {
				created = append(created, data)
				hooks[event.CorrelationID] = true
			}
		case worlds.EventTypeHookReceived:
			if hooks[event.CorrelationID] {
				received++
			}
		}
	}
	return created, received, steps
}

func TestStructDeclaresWorkflowOutput(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(_ context.Context, input structWorkflowInput) (structWorkflowOutput, error) {
		return structWorkflowOutput{Value: input.Value + 1}, nil
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, structWorkflowInput{Value: 41})
	if err != nil {
		t.Fatal(err)
	}
	// The workflow is named after the struct that embeds Struct.
	expected := "workflow//" + reflect.TypeFor[structWorkflowInput]().PkgPath() + "//" + reflect.TypeFor[structWorkflowInput]().Name()
	if name, err := run.WorkflowName(ctx); err != nil || name != expected {
		t.Fatalf("workflow name = %q, %v; want %q", name, err, expected)
	}
	output, err := run.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if output.Value != 42 {
		t.Fatalf("output = %#v", output)
	}
}

// TestRunMetadataReadsSkipPayloads reads a run's status, existence and
// workflow name from a World that cannot return the run's payloads.
func TestRunMetadataReadsSkipPayloads(t *testing.T) {
	ctx := context.Background()
	inner := testsupport.New(t, nil, testsupport.HoldQueue())
	defer inner.Close()
	if _, err := inner.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runTarget, WorkflowName: "target"}); err != nil {
		t.Fatal(err)
	}
	ctx = workflow.NewContext(ctx, payloadlessWorld{inner})
	run, err := workflow.GetRun[string](ctx, string(runTarget))
	if err != nil {
		t.Fatal(err)
	}
	if status, err := run.Status(ctx); err != nil || status != worlds.StatusPending {
		t.Fatalf("status = %q, %v", status, err)
	}
	if exists, err := run.Exists(ctx); err != nil || !exists {
		t.Fatalf("exists = %v, %v", exists, err)
	}
	if name, err := run.WorkflowName(ctx); err != nil || name != "target" {
		t.Fatalf("workflow name = %q, %v", name, err)
	}
}

// payloadlessWorld fails every run read that resolves the run's payloads.
type payloadlessWorld struct{ *testsupport.AppendOnlyWorld }

func (w payloadlessWorld) RunsGet(ctx context.Context, input worlds.RunsGetInput) (worlds.Run, error) {
	if input.ResolveData != worlds.ResolveDataNone {
		return worlds.Run{}, errors.New("payloads cannot be read")
	}
	return w.AppendOnlyWorld.RunsGet(ctx, input)
}

func TestPointerWorkflowMarkerUsesElementTypeIdentity(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(_ context.Context, input *pointerWorkflowInput) (pointerWorkflowOutput, error) {
		return pointerWorkflowOutput{Value: input.Value + 1}, nil
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, &pointerWorkflowInput{Value: 41})
	if err != nil {
		t.Fatal(err)
	}
	expected := "workflow//" + reflect.TypeFor[pointerWorkflowInput]().PkgPath() + "//" + reflect.TypeFor[pointerWorkflowInput]().Name()
	if name, err := run.WorkflowName(ctx); err != nil || name != expected {
		t.Fatalf("workflow name = %q, %v; want %q", name, err, expected)
	}
	output, err := run.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if output.Value != 42 {
		t.Fatalf("output = %#v", output)
	}
}

func TestRunWakeCompletesPendingDurableWaits(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ timerInput) (timerOutput, error) {
		_, err := workflow.Timer(ctx, time.Hour).Value(ctx)
		return timerOutput{}, err
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, timerInput{})
	if err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		events, err := world.EventsList(ctx, worlds.EventsListInput{RunID: worlds.RunID(run.ID())})
		if err != nil {
			t.Fatal(err)
		}
		for _, event := range events.Data {
			if event.EventType == worlds.EventTypeWaitCreated {
				goto ready
			}
		}
	}
	t.Fatal("timer was not created")

ready:
	woken, err := run.WakeUp(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if woken.StoppedCount != 1 {
		t.Fatalf("wake count = %d", woken.StoppedCount)
	}
	if _, err := run.Value(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestStartAndGetCoverRunLifecycle(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(_ context.Context, input *pointerWorkflowInput) (pointerWorkflowOutput, error) {
		return pointerWorkflowOutput{Value: input.Value}, nil
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, &pointerWorkflowInput{Value: 42})
	if err != nil {
		t.Fatal(err)
	}
	if exists, err := run.Exists(ctx); err != nil || !exists {
		t.Fatalf("run exists = %t, %v", exists, err)
	}
	if _, err := run.Value(ctx); err != nil {
		t.Fatal(err)
	}
	if status, err := run.Status(ctx); err != nil || status != workflow.StatusCompleted {
		t.Fatalf("run status = %q, %v", status, err)
	}
	if status, err := run.Status(ctx); err != nil || !status.Terminal() {
		t.Fatalf("run status = %s, %v", status, err)
	}
	loaded, err := workflow.GetRun[pointerWorkflowOutput](ctx, run.ID())
	if err != nil {
		t.Fatal(err)
	}
	if output, err := loaded.Value(ctx); err != nil || output.Value != 42 {
		t.Fatalf("loaded output = %#v, %v", output, err)
	}
	missing, err := workflow.GetRun[pointerWorkflowOutput](ctx, "wrun_missing")
	if err != nil {
		t.Fatal(err)
	}
	if exists, err := missing.Exists(ctx); err != nil || exists {
		t.Fatalf("missing exists = %t, %v", exists, err)
	}
}

// flakyWaitWorld fails the waits for a run with errs, one after another, and
// records when each wait began. A nil error is a wait that ends before the
// run does.
type flakyWaitWorld struct {
	*testsupport.AppendOnlyWorld
	errs  []error
	waits []time.Time
}

func (w *flakyWaitWorld) RunsWaitForTerminalStatus(ctx context.Context, input worlds.RunsWaitForTerminalStatusInput) (worlds.Run, error) {
	wait := len(w.waits)
	w.waits = append(w.waits, time.Now())
	if wait >= len(w.errs) {
		return w.AppendOnlyWorld.RunsWaitForTerminalStatus(ctx, input)
	}
	if w.errs[wait] == nil {
		return worlds.Run{RunID: input.RunID, Status: worlds.StatusRunning}, nil
	}
	return worlds.Run{}, w.errs[wait]
}

func TestRunValueWaitsThroughTransientErrors(t *testing.T) {
	lost := &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}
	throttled := func(after time.Duration) error { return &worlds.ThrottleError{After: after} }
	refused := errors.New("refused")
	for name, test := range map[string]struct {
		errs []error
		// delays are the times between the waits.
		delays []time.Duration
		want   error
	}{
		"lost connection":                  {errs: []error{lost}, delays: []time.Duration{time.Second}},
		"backs off, then starts over":      {errs: []error{lost, lost, nil, lost}, delays: []time.Duration{time.Second, 2 * time.Second, 10 * time.Millisecond, time.Second}},
		"rate limit":                       {errs: []error{throttled(5 * time.Second)}, delays: []time.Duration{5 * time.Second}},
		"rate limit shorter than the wait": {errs: []error{throttled(0)}, delays: []time.Duration{time.Second}},
		"rate limit over the longest wait": {errs: []error{throttled(time.Hour)}, delays: []time.Duration{5 * time.Minute}},
		"other error":                      {errs: []error{refused}, want: refused},
		"gives up": {errs: slices.Repeat([]error{lost}, 11), want: lost, delays: []time.Duration{
			time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second,
			30 * time.Second, 30 * time.Second, 30 * time.Second, 30 * time.Second, 30 * time.Second,
		}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				registry := new(workflow.Registry)
				workflow.Register(registry, func(context.Context, structWorkflowInput) (structWorkflowOutput, error) {
					return structWorkflowOutput{Value: 7}, nil
				})
				inner := testsupport.New(t, registry)
				defer inner.Close()
				world := &flakyWaitWorld{AppendOnlyWorld: inner, errs: test.errs}
				ctx := workflow.NewContext(context.Background(), world)
				run, err := workflow.Start(ctx, structWorkflowInput{})
				if err != nil {
					t.Fatal(err)
				}
				value, err := run.Value(ctx)
				if !errors.Is(err, test.want) || test.want == nil && value.Value != 7 {
					t.Fatalf("value = %+v, %v; want error %v", value, err, test.want)
				}
				var delays []time.Duration
				for i := 1; i < len(world.waits); i++ {
					delays = append(delays, world.waits[i].Sub(world.waits[i-1]))
				}
				if !slices.Equal(delays, test.delays) {
					t.Fatalf("delays = %v, want %v", delays, test.delays)
				}
			})
		})
	}
}

// flakyKeysWorld fails its first key lookups, as many as failures, with err.
type flakyKeysWorld struct {
	*testsupport.AppendOnlyWorld
	err      error
	failures int
}

func (w *flakyKeysWorld) EncryptionKeyForRun(ctx context.Context, runID worlds.RunID, deploymentID string) ([]byte, error) {
	if w.failures > 0 {
		w.failures--
		return nil, w.err
	}
	return w.AppendOnlyWorld.EncryptionKeyForRun(ctx, runID, deploymentID)
}

// The key lookup of an ended run is made again like the wait before it.
func TestRunValueReadsTheRunsKeyThroughTransientErrors(t *testing.T) {
	lost := &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}
	for failures, want := range map[int]error{1: nil, 11: lost} {
		t.Run(fmt.Sprintf("%d failures", failures), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				registry := new(workflow.Registry)
				workflow.Register(registry, func(context.Context, structWorkflowInput) (structWorkflowOutput, error) {
					return structWorkflowOutput{Value: 7}, nil
				})
				inner := testsupport.New(t, registry, testsupport.WithRunKeys(func(context.Context, worlds.RunID, string) ([]byte, error) {
					return bytes.Repeat([]byte{1}, 32), nil
				}))
				defer inner.Close()
				run, err := workflow.Start(workflow.NewContext(context.Background(), inner), structWorkflowInput{})
				if err != nil {
					t.Fatal(err)
				}
				// A World of its own looks the key up anew: keys are cached.
				world := &flakyKeysWorld{AppendOnlyWorld: inner, err: lost, failures: failures}
				ctx := workflow.NewContext(context.Background(), world)
				read, err := workflow.GetRun[structWorkflowOutput](ctx, run.ID())
				if err != nil {
					t.Fatal(err)
				}
				value, err := read.Value(ctx)
				if !errors.Is(err, want) || want == nil && value.Value != 7 || world.failures != 0 {
					t.Fatalf("value = %+v, %v with %d failures left; want error %v", value, err, world.failures, want)
				}
			})
		})
	}
}

func TestRunValueStopsRetryingWhenItsContextEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lost := &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}
		inner := testsupport.New(t, nil, testsupport.HoldQueue())
		world := &flakyWaitWorld{AppendOnlyWorld: inner, errs: []error{lost}}
		ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 500*time.Millisecond)
		defer cancel()
		run, err := workflow.Start(ctx, structWorkflowInput{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := run.Value(ctx); !errors.Is(err, context.DeadlineExceeded) || len(world.waits) != 1 {
			t.Fatalf("value = %v after %d waits, want the context's error after one", err, len(world.waits))
		}
	})
}

func TestRunValueReportsDeletedData(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(_ context.Context, input *pointerWorkflowInput) (pointerWorkflowOutput, error) {
		return pointerWorkflowOutput{Value: input.Value}, nil
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, &pointerWorkflowInput{Value: 42})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err != nil {
		t.Fatal(err)
	}
	result, err := world.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyInput{RunIDs: []worlds.RunID{worlds.RunID(run.ID())}})
	if err != nil || result.Summary.Deleted != 1 {
		t.Fatalf("delete = %+v, %v", result, err)
	}
	_, err = run.Value(ctx)
	if _, ok := errors.AsType[*workflow.RunExpiredError](err); !ok {
		t.Fatalf("deleted run error = %v", err)
	}
}

func TestRunTimesAndDelete(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(_ context.Context, input *pointerWorkflowInput) (pointerWorkflowOutput, error) {
		return pointerWorkflowOutput{Value: input.Value}, nil
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, &pointerWorkflowInput{Value: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err != nil {
		t.Fatal(err)
	}
	created, err := run.CreatedAt(ctx)
	if err != nil || created.IsZero() {
		t.Fatalf("CreatedAt = %v, %v", created, err)
	}
	started, err := run.StartedAt(ctx)
	// A run never starts before it was created, even when its run_started
	// was decided before its run_created committed.
	if err != nil || started == nil || started.Before(created) {
		t.Fatalf("StartedAt = %v, %v", started, err)
	}
	completed, err := run.CompletedAt(ctx)
	if err != nil || completed == nil || completed.Before(*started) {
		t.Fatalf("CompletedAt = %v, %v", completed, err)
	}
	deleted, err := run.Delete(ctx)
	if err != nil || deleted.RunID != worlds.RunID(run.ID()) || deleted.Outcome != worlds.DeleteDataDeleted {
		t.Fatalf("Delete = %+v, %v", deleted, err)
	}
	missing, err := workflow.GetRun[pointerWorkflowOutput](ctx, "wrun_missing")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := missing.CreatedAt(ctx); !errors.Is(err, worlds.ErrRunNotFound) {
		t.Fatalf("CreatedAt of a missing run error = %v", err)
	}
}

type cancelRunsInput struct{ Sleep bool }
type cancelRunsOutput struct{}

func (cancelRunsInput) Workflow(cancelRunsOutput) {}

func TestCancelRuns(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input cancelRunsInput) (cancelRunsOutput, error) {
		if input.Sleep {
			return cancelRunsOutput{}, workflow.Sleep(ctx, time.Hour)
		}
		return cancelRunsOutput{}, nil
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	sleeping, err := workflow.Start(ctx, cancelRunsInput{Sleep: true})
	if err != nil {
		t.Fatal(err)
	}
	done, err := workflow.Start(ctx, cancelRunsInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := done.Value(ctx); err != nil {
		t.Fatal(err)
	}
	result, err := workflow.CancelRuns(ctx, []string{sleeping.ID(), done.ID(), "wrun_missing"}, workflow.CancelRunOptions{CancelReason: "cleanup"})
	if err != nil {
		t.Fatal(err)
	}
	want := worlds.CancelSummary{Requested: 3, Cancelled: 1, NotCancellable: 1, NotFound: 1}
	if result.Summary != want || result.Results[1].Status != workflow.StatusCompleted {
		t.Fatalf("CancelRuns = %+v", result)
	}
	if _, err := sleeping.Value(ctx); !errors.Is(err, workflow.ErrRunCancelled) {
		t.Fatalf("cancelled run error = %v", err)
	}
	if _, err := workflow.CancelRuns(ctx, nil); !errors.Is(err, worlds.ErrCancelInvalid) {
		t.Fatalf("CancelRuns without runs error = %v", err)
	}
}

func TestDeleteRuns(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(_ context.Context, input *pointerWorkflowInput) (pointerWorkflowOutput, error) {
		return pointerWorkflowOutput{Value: input.Value}, nil
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, &pointerWorkflowInput{Value: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err != nil {
		t.Fatal(err)
	}
	result, err := workflow.DeleteRuns(ctx, run.ID(), "wrun_missing")
	if err != nil || result.Summary.Deleted != 1 || result.Summary.NotFound != 1 || result.Results[0].Outcome != worlds.DeleteDataDeleted {
		t.Fatalf("DeleteRuns = %+v, %v", result, err)
	}
	_, err = run.Value(ctx)
	if _, ok := errors.AsType[*workflow.RunExpiredError](err); !ok {
		t.Fatalf("deleted run error = %v", err)
	}
	if _, err := workflow.DeleteRuns(ctx); !errors.Is(err, worlds.ErrDeleteDataInvalid) {
		t.Fatalf("DeleteRuns without runs error = %v", err)
	}
	if _, err := workflow.DeleteRuns(ctx, run.ID(), run.ID()); !errors.Is(err, worlds.ErrDeleteDataInvalid) {
		t.Fatalf("DeleteRuns with a repeated run error = %v", err)
	}
	local := workflow.NewContext(context.Background(), noDeleteWorld{world})
	if _, err := workflow.DeleteRuns(local, run.ID()); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("DeleteRuns on a World without it error = %v", err)
	}
}

type deleteStepInput struct{ Target worlds.RunID }

func (deleteStepInput) Workflow(string) {}

// flakyDeleteWorld fails its first deletion retryably, or every one with a
// rate limit when throttle is set.
type flakyDeleteWorld struct {
	*testsupport.AppendOnlyWorld
	calls    *int
	throttle bool
}

func (w flakyDeleteWorld) RunsDeleteDataMany(ctx context.Context, input worlds.RunsDeleteDataManyInput) (worlds.RunsDeleteDataManyResult, error) {
	*w.calls++
	if w.throttle {
		return worlds.RunsDeleteDataManyResult{}, &worlds.ThrottleError{After: 7 * time.Second}
	}
	if *w.calls == 1 {
		results := make([]worlds.RunsDeleteDataResult, len(input.RunIDs))
		for index, id := range input.RunIDs {
			results[index] = worlds.RunsDeleteDataResult{RunID: id, Outcome: worlds.DeleteDataFailed, Code: "busy", Retryable: true}
		}
		return worlds.NewDeleteDataResult(results), nil
	}
	return w.AppendOnlyWorld.RunsDeleteDataMany(ctx, input)
}

func TestDeleteRunsInAStepRetriesFailures(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	deleteTarget := func(ctx context.Context, target worlds.RunID) (string, error) {
		result, err := workflow.DeleteRuns(ctx, string(target))
		if err != nil {
			return "", err
		}
		return string(result.Results[0].Outcome), nil
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input deleteStepInput) (string, error) {
		return workflow.Step(ctx, deleteTarget, input.Target)
	})
	workflow.RegisterStep(registry, deleteTarget, workflow.StepOptions{MaxRetries: 1})
	for _, throttle := range []bool{false, true} {
		inner := testsupport.New(t, nil, testsupport.HoldQueue())
		calls := 0
		world := flakyDeleteWorld{AppendOnlyWorld: inner, calls: &calls, throttle: throttle}
		if _, err := inner.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runTarget, WorkflowName: "target"}); err != nil {
			t.Fatal(err)
		}
		if _, err := inner.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runTarget, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCancelled}}); err != nil {
			t.Fatal(err)
		}
		clientCtx := workflow.NewContext(ctx, world)
		run, err := workflow.Start(clientCtx, deleteStepInput{Target: runTarget})
		if err != nil {
			t.Fatal(err)
		}
		bound := worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(world)}
		for delivered := 0; delivered < 3 && len(inner.Held()) > 0; delivered++ {
			message := inner.Held()[0]
			err := execute(ctx, bound, message)
			if _, retry := redeliveryOf(err); retry {
				// The step's retry waits for its message to come again.
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			_ = inner.Acknowledge(ctx, message.ID)
		}
		if !throttle {
			// The failed run was sent again once, within the step.
			if value, err := run.Value(clientCtx); err != nil || value != string(worlds.DeleteDataDeleted) || calls != 2 {
				t.Fatalf("flaky delete = %q, %v after %d calls", value, err, calls)
			}
			inner.Close()
			continue
		}
		// A rate limit retries the step after the World's wait.
		steps, err := inner.StepsList(ctx, worlds.StepsListInput{RunID: worlds.RunID(run.ID())})
		if err != nil || len(steps.Data) != 1 || steps.Data[0].RetryAfter == nil {
			t.Fatalf("throttled step = %+v, %v", steps.Data, err)
		}
		if wait := time.Until(*steps.Data[0].RetryAfter); wait < 5*time.Second || wait > 7*time.Second {
			t.Fatalf("throttled step retries in %v, want the World's 7s", wait)
		}
		inner.Close()
	}
}

// noDeleteWorld is a World that declares nothing, so it neither deletes run
// data nor creates start hooks.
type noDeleteWorld struct{ worlds.World }

func (noDeleteWorld) Capabilities() worlds.Capabilities { return worlds.Capabilities{} }
func (noDeleteWorld) Features() worlds.Features         { return worlds.Features{} }

type optionsChildInput struct{ Data string }
type optionsParentInput struct{}

func (optionsChildInput) Workflow(string)        {}
func (optionsParentInput) Workflow(worlds.RunID) {}

func TestStartOptions(t *testing.T) {
	// The run with data waits for release, since a RetainNone run's input is
	// deleted when it completes.
	release := make(chan struct{})
	child := func(_ context.Context, input optionsChildInput) (string, error) {
		if input.Data != "" {
			<-release
		}
		return input.Data, nil
	}
	parent := func(ctx context.Context, _ optionsParentInput) (worlds.RunID, error) {
		run, err := workflow.Start(ctx, optionsChildInput{}, workflow.StartOptions{Attributes: map[string]string{"tier": "child"}, Retention: workflow.RetainNone})
		if err != nil {
			return "", err
		}
		return worlds.RunID(run.ID()), nil
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, child)
	workflow.Register(registry, parent)
	world := testsupport.New(t, registry)
	defer world.Close()
	var released sync.Once
	unblock := func() { released.Do(func() { close(release) }) }
	defer unblock()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()

	// A top-level run records its retention and attributes, and its input
	// as given.
	large := strings.Repeat("compressible ", 1000)
	run, err := workflow.Start(ctx, optionsChildInput{Data: large}, workflow.StartOptions{
		Retention:               workflow.RetainNone,
		Attributes:              map[string]string{"tier": "gold", worlds.RetentionAttribute: "default"},
		AllowReservedAttributes: true,
		CompressArguments:       new(false),
	})
	if err != nil {
		t.Fatal(err)
	}
	created, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: worlds.RunID(run.ID())})
	if err != nil {
		t.Fatal(err)
	}
	if created.Attributes["tier"] != "gold" || created.Attributes[worlds.RetentionAttribute] != "0" {
		t.Fatalf("attributes = %#v", created.Attributes)
	}
	if label := worlds.PeekPayload(created.Input); label != worlds.PayloadPrefixDevalue {
		t.Fatalf("uncompressed input label = %q", label)
	}
	unblock()
	_, err = run.Value(ctx)
	if _, ok := errors.AsType[*workflow.RunExpiredError](err); !ok {
		t.Fatalf("RetainNone run error = %v", err)
	}

	// A child run takes its options beside its lineage.
	parentRun, err := workflow.Start(ctx, optionsParentInput{})
	if err != nil {
		t.Fatal(err)
	}
	childID, err := parentRun.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	childRun, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: childID})
	if err != nil {
		t.Fatal(err)
	}
	if childRun.Attributes["tier"] != "child" || childRun.Attributes[worlds.RetentionAttribute] != "0" || childRun.Attributes[worlds.ParentRunIDAttribute] != parentRun.ID() {
		t.Fatalf("child attributes = %#v", childRun.Attributes)
	}

	// A replay records the run it replays, which must be a run ID.
	replay, err := workflow.Start(ctx, optionsChildInput{}, workflow.StartOptions{ReplayedFromRunID: run.ID()})
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: worlds.RunID(replay.ID())})
	if err != nil || replayed.ExecutionContext[worlds.ExecutionContextReplayedFromRunID] != run.ID() {
		t.Fatalf("replay = %+v, %v", replayed.ExecutionContext, err)
	}
	// Every run records the core version whose formats it reads and whether
	// its payloads are encrypted.
	features, _ := replayed.ExecutionContext[worlds.ExecutionContextFeatures].(map[string]any)
	if replayed.ExecutionContext[worlds.ExecutionContextWorkflowCoreVersion] != protocol.WorkflowCoreVersion || features["encryption"] != false {
		t.Fatalf("execution context = %+v", replayed.ExecutionContext)
	}
	if _, err := workflow.Start(ctx, optionsChildInput{}, workflow.StartOptions{ReplayedFromRunID: "wrun_missing"}); !errors.Is(err, workflow.ErrStartOptionsInvalid) {
		t.Fatalf("Start replaying a non-run ID error = %v", err)
	}

	// A run records the queue namespace it names.
	named, err := workflow.Start(ctx, optionsChildInput{}, workflow.StartOptions{Namespace: "eve"})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: worlds.RunID(named.ID())}); err != nil || worlds.RunQueueNamespace(got.ExecutionContext) != "eve" {
		t.Fatalf("namespaced run = %+v, %v", got.ExecutionContext, err)
	}

	// A run takes the spec version it names.
	stamped, err := workflow.Start(ctx, optionsChildInput{}, workflow.StartOptions{SpecVersion: worlds.SpecVersion})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: worlds.RunID(stamped.ID())}); err != nil || got.SpecVersion != worlds.SpecVersion {
		t.Fatalf("stamped run = %+v, %v", got, err)
	}
	for _, options := range []workflow.StartOptions{
		{SpecVersion: worlds.SpecVersionMinSupported - 1},
		{SpecVersion: worlds.SpecVersionMaxSupported + 1},
		{Namespace: "Not_a_namespace"},
	} {
		if _, err := workflow.Start(ctx, optionsChildInput{}, options); !errors.Is(err, workflow.ErrStartOptionsInvalid) {
			t.Fatalf("Start with %+v error = %v", options, err)
		}
	}

	// Attributes outside the attribute limits start nothing.
	for _, attributes := range []map[string]string{
		{"$reserved": "x"},
		{"": "x"},
		{"key": strings.Repeat("v", worlds.MaxAttributeValueBytes+1)},
	} {
		if _, err := workflow.Start(ctx, optionsChildInput{}, workflow.StartOptions{Attributes: attributes}); !errors.Is(err, worlds.ErrAttributeInvalid) {
			t.Fatalf("Start with attributes %v error = %v", attributes, err)
		}
	}
}

// regionalWorld is a World that remembers the region each run ID was given.
type regionalWorld struct {
	*testsupport.AppendOnlyWorld
	regions *sync.Map
}

func (w regionalWorld) CreateRunID(_ context.Context, id worlds.RunID, region worlds.Region) (worlds.RunID, error) {
	if region == "" {
		region = "iad1"
	}
	w.regions.Store(id, region)
	return id, nil
}

func (w regionalWorld) Features() worlds.Features {
	features := w.AppendOnlyWorld.Features()
	features.RegionalRunIDs = true
	return features
}

func (w regionalWorld) RegionForRunID(id worlds.RunID) (worlds.Region, bool) {
	region, ok := w.regions.Load(id)
	if !ok {
		return "", false
	}
	return region.(worlds.Region), true
}

// remoteWorldOf returns world as another process that Connects to it sees it.
func remoteWorldOf(t *testing.T, world worlds.World) *remoteworld.World {
	t.Helper()
	server := httptest.NewServer(remoteworld.Serve(world, remoteworld.WithoutToken()))
	t.Cleanup(server.Close)
	remote, err := remoteworld.Connect(t.Context(), rpc.NewClient(server.URL), remoteworld.Config{})
	if err != nil {
		t.Fatal(err)
	}
	return remote
}

type regionParentInput struct{}

func (regionParentInput) Workflow(string) {}

func TestStartRegion(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(_ context.Context, input optionsChildInput) (string, error) { return input.Data, nil })
	workflow.Register(registry, func(ctx context.Context, _ regionParentInput) (string, error) {
		run, err := workflow.Start(ctx, optionsChildInput{}, workflow.StartOptions{Region: worlds.Region("syd1")})
		if err != nil {
			return "", err
		}
		return run.ID(), nil
	})
	// The runtime runs on the regional World, so child starts see it.
	inner := testsupport.New(t, nil, testsupport.HoldQueue())
	defer inner.Close()
	world := regionalWorld{inner, &sync.Map{}}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for name, client := range map[string]workflow.World{"in process": world, "over HTTP": remoteWorldOf(t, world)} {
		clientCtx := workflow.NewContext(ctx, client)
		run, err := workflow.Start(clientCtx, optionsChildInput{}, workflow.StartOptions{Region: worlds.Region("fra1")})
		if err != nil {
			t.Fatal(err)
		}
		if region, _ := world.RegionForRunID(worlds.RunID(run.ID())); region != worlds.Region("fra1") {
			t.Errorf("%s run %s region = %s, want fra1", name, run.ID(), region)
		}
		plain, err := workflow.Start(clientCtx, optionsChildInput{})
		if err != nil {
			t.Fatal(err)
		}
		if region, _ := world.RegionForRunID(worlds.RunID(plain.ID())); region != worlds.Region("iad1") {
			t.Errorf("%s run without Region %s region = %s, want the World's iad1", name, plain.ID(), region)
		}
	}
	parent, err := workflow.Start(workflow.NewContext(ctx, world), regionParentInput{})
	if err != nil {
		t.Fatal(err)
	}
	bound := worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(world)}
	for _, message := range inner.Held() {
		if message.Message.RunID() != worlds.RunID(parent.ID()) {
			continue
		}
		if err := execute(ctx, bound, message); err != nil {
			t.Fatal(err)
		}
		_ = inner.Acknowledge(ctx, message.ID)
	}
	childID, err := parent.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if region, _ := world.RegionForRunID(worlds.RunID(childID)); region != worlds.Region("syd1") {
		t.Errorf("child run %s region = %s, want syd1", childID, region)
	}
}

type startHookInput struct{ Token string }

func (startHookInput) Workflow(string) {}

func TestStartHook(t *testing.T) {
	world := testsupport.New(t, nil, testsupport.HoldQueue())
	defer world.Close()
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input startHookInput) (string, error) {
		return workflow.CreateHook[string](ctx, workflow.HookOptions{Token: input.Token}).Next(ctx)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for name, client := range map[string]workflow.World{"in process": world, "over HTTP": remoteWorldOf(t, world)} {
		clientCtx := workflow.NewContext(ctx, client)
		token := "start-hook-" + strings.ReplaceAll(name, " ", "-")
		run, err := workflow.Start(clientCtx, startHookInput{Token: token}, workflow.StartOptions{Hook: &workflow.StartHook{Token: token, MinRetention: time.Hour, Metadata: "meta"}})
		if err != nil {
			t.Fatal(err)
		}
		// The hook takes a payload before the run first executes, and the
		// workflow's hook of the same token opens it.
		if err := workflow.ResumeHook(clientCtx, token, "early"); err != nil {
			t.Fatalf("%s: resume before the run started: %v", name, err)
		}
		_, err = workflow.Start(clientCtx, startHookInput{Token: token}, workflow.StartOptions{Hook: &workflow.StartHook{Token: token}})
		var conflict *worlds.HookConflictError
		if !errors.As(err, &conflict) || conflict.RunID != worlds.RunID(run.ID()) {
			t.Fatalf("%s: duplicate start error = %v", name, err)
		}
		bound := worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(world)}
		for len(world.Held()) != 0 {
			message := world.Held()[0]
			if err := execute(ctx, bound, message); err != nil {
				t.Fatal(err)
			}
			_ = world.Acknowledge(ctx, message.ID)
		}
		if value, err := run.Value(clientCtx); err != nil || value != "early" {
			t.Fatalf("%s: run value = %q, %v", name, value, err)
		}
	}
	unsupported := workflow.NewContext(ctx, noDeleteWorld{world})
	if _, err := workflow.Start(unsupported, startHookInput{}, workflow.StartOptions{Hook: &workflow.StartHook{Token: "t"}}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("start hook on a World without it error = %v", err)
	}
}

type startHookParentInput struct{ Token string }

func (startHookParentInput) Workflow(string) {}

func TestStartInAWorkflowReadsAStartHookConflictOnItsFirstAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		registry := new(workflow.Registry)
		workflow.Register(registry, func(ctx context.Context, input startHookInput) (string, error) {
			return workflow.CreateHook[string](ctx, workflow.HookOptions{Token: input.Token}).Next(ctx)
		})
		workflow.Register(registry, func(ctx context.Context, input startHookParentInput) (string, error) {
			_, err := workflow.Start(ctx, startHookInput{Token: input.Token}, workflow.StartOptions{Hook: &workflow.StartHook{Token: input.Token}})
			var conflict *worlds.HookConflictError
			if !errors.As(err, &conflict) {
				return "", err
			}
			return string(conflict.RunID), nil
		})
		world := testsupport.New(t, registry)
		defer world.Close()
		// A refused start is decided, so the step does not wait out a retry: the
		// run finishes well inside the default one-second retry delay.
		ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 900*time.Millisecond)
		defer cancel()
		token := "start-hook-held"
		holder, err := workflow.Start(ctx, startHookInput{Token: token}, workflow.StartOptions{Hook: &workflow.StartHook{Token: token}})
		if err != nil {
			t.Fatal(err)
		}
		parent, err := workflow.Start(ctx, startHookParentInput{Token: token})
		if err != nil {
			t.Fatal(err)
		}
		if owner, err := parent.Value(ctx); err != nil || owner != holder.ID() {
			t.Fatalf("parent read owner %q, %v; want %s", owner, err, holder.ID())
		}
	})
}

func TestStartRejectsMissingClientAndUnencodableInput(t *testing.T) {
	if _, err := workflow.Start(context.Background(), unencodableInput{}); !errors.Is(err, workflow.ErrNoWorld) {
		t.Fatalf("Start without a World = %v", err)
	}
	world := testsupport.New(t, nil)
	defer world.Close()
	ctx := workflow.NewContext(context.Background(), world)
	if _, err := workflow.Start(ctx, unencodableInput{Values: make(chan int)}); err == nil {
		t.Fatal("Start accepted an unencodable input")
	}
}

func TestRegisterRejectsInvalidInputAndUnencodableOutput(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(context.Context, unencodableInput) (unencodableOutput, error) {
		return unencodableOutput{Values: make(chan int)}, nil
	})
	function := registry.Functions().Workflows[worlds.WorkflowName[unencodableInput]()]
	if _, err := function.Call(context.Background(), []byte("not json")); err == nil {
		t.Fatal("workflow function accepted invalid JSON input")
	}
	if _, err := function.Call(context.Background(), []byte(`{"Value":1}`)); err == nil {
		t.Fatal("workflow function accepted an unencodable output")
	}
}

func TestRunCancelMakesPendingRunsTerminalAndIsIdempotent(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ wakeInput) (wakeOutput, error) {
		_, err := workflow.Timer(ctx, time.Hour).Value(ctx)
		return wakeOutput{}, err
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, wakeInput{})
	if err != nil {
		t.Fatal(err)
	}
	if err := run.Cancel(ctx); err != nil {
		t.Fatal(err)
	}
	if err := run.Cancel(ctx); err != nil {
		t.Fatalf("second cancel = %v", err)
	}
	if _, err := run.Value(ctx); !errors.Is(err, workflow.ErrRunCancelled) {
		t.Fatalf("cancelled run error = %v", err)
	}
	if status, err := run.Status(ctx); err != nil || status != workflow.StatusCancelled {
		t.Fatalf("cancelled status = %q, %v", status, err)
	}
	if status, err := run.Status(ctx); err != nil || !status.Terminal() {
		t.Fatalf("cancelled run status = %s, %v", status, err)
	}
}

func TestRunWakeUpFiltersWaitCorrelationIDs(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ wakeInput) (wakeOutput, error) {
		err := workflow.Join(ctx, workflow.Timer(ctx, time.Hour), workflow.Timer(ctx, time.Hour))
		return wakeOutput{}, err
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, wakeInput{})
	if err != nil {
		t.Fatal(err)
	}
	var waitIDs []string
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		events, err := world.EventsList(ctx, worlds.EventsListInput{RunID: worlds.RunID(run.ID())})
		if err != nil {
			t.Fatal(err)
		}
		waitIDs = waitIDs[:0]
		for _, event := range events.Data {
			if event.EventType == worlds.EventTypeWaitCreated {
				waitIDs = append(waitIDs, event.CorrelationID)
			}
		}
		if len(waitIDs) == 2 {
			break
		}
	}
	if len(waitIDs) != 2 {
		t.Fatalf("wait IDs = %#v", waitIDs)
	}
	if woken, err := run.WakeUp(ctx, workflow.StopSleepOptions{CorrelationIDs: waitIDs[:1]}); err != nil || woken.StoppedCount != 1 {
		t.Fatalf("filtered wake count = %d, %v", woken.StoppedCount, err)
	}
	if status, err := run.Status(ctx); err != nil || status.Terminal() {
		t.Fatalf("run status after one wake = %s, %v", status, err)
	}
	// The first wake's flow may not have completed its wait yet.
	if woken, err := run.WakeUp(ctx); err != nil || woken.StoppedCount < 1 {
		t.Fatalf("remaining wake count = %d, %v", woken.StoppedCount, err)
	}
	if _, err := run.Value(ctx); err != nil {
		t.Fatal(err)
	}
}

type streamAccessInput struct{}
type streamAccessOutput struct{ WorkflowErr string }

func (streamAccessInput) Workflow(streamAccessOutput) {}

func writeOwnStream(ctx context.Context, runID string) (struct{}, error) {
	run, err := workflow.GetRun[streamAccessOutput](ctx, runID)
	if err != nil {
		return struct{}{}, err
	}
	writer, err := run.Writer(ctx, workflow.WriterOptions{Name: "side"})
	if err != nil {
		return struct{}{}, err
	}
	defer writer.Close()
	if _, err := writer.Write([]byte("from step")); err != nil {
		return struct{}{}, err
	}
	return struct{}{}, writer.CloseStream()
}

func TestRunStreamsWorkInStepsNotWorkflowCode(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ streamAccessInput) (streamAccessOutput, error) {
		runID := workflow.GetWorkflowMetadata(ctx).RunID
		run, err := workflow.GetRun[streamAccessOutput](ctx, runID)
		if err != nil {
			return streamAccessOutput{}, err
		}
		_, workflowErr := run.Writer(ctx)
		_, err = workflow.Step(ctx, writeOwnStream, runID)
		return streamAccessOutput{WorkflowErr: fmt.Sprint(workflowErr)}, err
	})
	workflow.RegisterStep(registry, writeOwnStream)
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, streamAccessInput{})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if output.WorkflowErr != "workflow: Run.Writer can't be called in workflow code" {
		t.Fatalf("Run.Writer in workflow code error = %q, want ErrNotInStep", output.WorkflowErr)
	}
	reader, err := run.Reader(ctx, workflow.ReaderOptions{Name: "side"})
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(reader)
	if err != nil || string(data) != "from step" {
		t.Fatalf("stream = %q err=%v", data, err)
	}
}

type clientChoiceInput struct{}
type clientChoiceOutput struct{}
type clientChoiceChild struct{}

func (clientChoiceInput) Workflow(clientChoiceOutput) {}
func (clientChoiceChild) Workflow(struct{})           {}

type clientChoiceWorlds struct {
	explicit workflow.World
}

var clientChoice clientChoiceWorlds

// startChildren starts one run with the step's context as given and one with
// an explicit World.
func startChildren(ctx context.Context, _ struct{}) (struct{}, error) {
	if _, err := workflow.Start(ctx, clientChoiceChild{}); err != nil {
		return struct{}{}, err
	}
	_, err := workflow.Start(workflow.NewContext(ctx, clientChoice.explicit), clientChoiceChild{})
	return struct{}{}, err
}

func TestStepsIgnoreInheritedWorldsButUseExplicitOnes(t *testing.T) {
	other := testsupport.New(t, nil, testsupport.HoldQueue())
	defer other.Close()
	clientChoice.explicit = other
	fn := func(ctx context.Context, _ clientChoiceInput) (clientChoiceOutput, error) {
		_, err := workflow.Step(ctx, startChildren, struct{}{})
		return clientChoiceOutput{}, err
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, fn)
	world := testsupport.New(t, nil, testsupport.HoldQueue())
	defer world.Close()
	// The delivery runs in a context that carries another
	// World, as a queue consumer behind Middleware would.
	ctx := workflow.NewContext(context.Background(), other)
	parent, err := workflow.Start(workflow.NewContext(context.Background(), world), clientChoiceInput{})
	if err != nil {
		t.Fatal(err)
	}
	registry2 := new(workflow.Registry)
	workflow.Register(registry2, fn)
	workflow.RegisterStep(registry2, startChildren)
	bound := worlds.BoundExecutor{Executor: registry2, Runtime: runtime.New(world)}
	for range 10 {
		executed := false
		for _, message := range world.Held() {
			if string(message.Message.RunID()) != parent.ID() {
				continue
			}
			if err := execute(ctx, bound, message); err != nil {
				t.Fatal(err)
			}
			_ = world.Acknowledge(ctx, message.ID)
			executed = true
			break
		}
		if !executed {
			break
		}
	}
	own, err := world.RunsList(context.Background(), worlds.RunsListInput{})
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := other.RunsList(context.Background(), worlds.RunsListInput{})
	if err != nil {
		t.Fatal(err)
	}
	if len(own.Data) != 2 || len(foreign.Data) != 1 {
		t.Fatalf("runs in the run's World = %d, want 2; in the explicit World = %d, want 1", len(own.Data), len(foreign.Data))
	}
}

type monthlyInput struct{}
type monthlyOutput struct{ Elapsed time.Duration }

func (monthlyInput) Workflow(monthlyOutput) {}

type progress struct {
	Message string
	Close   bool
}

// writeProgress writes message to the run's default stream and returns when
// it ran, so the test can measure the time that passed between steps.
func writeProgress(ctx context.Context, p progress) (time.Time, error) {
	writer, err := workflow.Writer(ctx)
	if err != nil {
		return time.Time{}, err
	}
	defer writer.Close()

	if _, err := io.WriteString(writer, p.Message); err != nil {
		return time.Time{}, err
	}

	if p.Close {
		if err := writer.CloseStream(); err != nil {
			return time.Time{}, err
		}
	}
	return time.Now(), nil
}

func monthly(ctx context.Context, _ monthlyInput) (monthlyOutput, error) {
	start, err := workflow.Step(ctx, writeProgress, progress{Message: "waiting;"})
	if err != nil {
		return monthlyOutput{}, err
	}

	if err := workflow.Sleep(ctx, time.Hour); err != nil {
		return monthlyOutput{}, err
	}

	end, err := workflow.Step(ctx, writeProgress, progress{Message: "done", Close: true})
	if err != nil {
		return monthlyOutput{}, err
	}

	return monthlyOutput{Elapsed: end.Sub(start)}, nil
}

// TestSleepUnderSynctest checks that a sleep finishes on testing/synctest's
// fake clock. Run.Value and the stream reader wait on the Local World, which
// reads its database every 100ms for other processes' writes, as the
// Workflow SDK's local World does, so the fake clock reaches the sleep's due
// time in those steps.
func TestSleepUnderSynctest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		registry := new(workflow.Registry)
		workflow.Register(registry, monthly)
		workflow.RegisterStep(registry, writeProgress)
		world := testsupport.New(t, registry)
		defer world.Close()

		ctx := workflow.NewContext(t.Context(), world)
		run, err := workflow.Start(ctx, monthlyInput{})
		if err != nil {
			t.Fatal(err)
		}

		reader, err := run.Reader(ctx)
		if err != nil {
			t.Fatal(err)
		}

		streamed, err := io.ReadAll(reader)
		if err != nil {
			t.Fatal(err)
		}

		if string(streamed) != "waiting;done" {
			t.Fatalf("stream = %q", streamed)
		}

		output, err := run.Value(ctx)
		if err != nil {
			t.Fatal(err)
		}

		if output.Elapsed < time.Hour {
			t.Fatalf("elapsed = %v, want at least an hour", output.Elapsed)
		}
	})
}

type wakeChildInput struct{}
type wakeChildOutput struct{}

func (wakeChildInput) Workflow(wakeChildOutput) {}

type wakeParentInput struct{}
type wakeParentOutput struct {
	Woken int
	Child string
}

func (wakeParentInput) Workflow(wakeParentOutput) {}

func TestRunWakeUpInWorkflowWakesAChildTimer(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ wakeChildInput) (wakeChildOutput, error) {
		return wakeChildOutput{}, workflow.Sleep(ctx, time.Hour)
	})
	workflow.Register(registry, func(ctx context.Context, _ wakeParentInput) (wakeParentOutput, error) {
		child, err := workflow.Start(ctx, wakeChildInput{})
		if err != nil {
			return wakeParentOutput{}, err
		}
		// Each WakeUp is recorded, so polling until the child has
		// created its timer replays the same way.
		for range 100 {
			woken, err := child.WakeUp(ctx)
			if err != nil || woken.StoppedCount != 0 {
				return wakeParentOutput{Woken: woken.StoppedCount, Child: child.ID()}, err
			}
			if err := workflow.Sleep(ctx, 10*time.Millisecond); err != nil {
				return wakeParentOutput{}, err
			}
		}
		return wakeParentOutput{}, errors.New("child never created its timer")
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, wakeParentInput{})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil || output.Woken != 1 {
		t.Fatalf("output = %#v, err = %v, want one timer woken", output, err)
	}
	child, err := workflow.GetRun[wakeChildOutput](ctx, output.Child)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := child.Value(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestRunCancellationLetsRunningStepFinish(t *testing.T) {
	for _, test := range []struct {
		name   string
		inline bool
	}{{"step", false}, {"inline", true}} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				started, release := make(chan struct{}), make(chan struct{})
				step := func(ctx context.Context, _ struct{}) (struct{}, error) {
					close(started)
					select {
					case <-release:
						return struct{}{}, nil
					case <-ctx.Done():
						return struct{}{}, errors.New("run cancelled active step")
					}
				}
				registry := new(workflow.Registry)
				workflow.Register(registry, func(ctx context.Context, _ timerInput) (timerOutput, error) {
					_, err := workflow.Step(ctx, step, struct{}{})
					return timerOutput{}, err
				})
				workflow.RegisterStep(registry, step)
				var executor worlds.Executor = registry
				if !test.inline {
					t.Setenv("WORKFLOW_MAX_INLINE_STEPS", "0")
				}
				world := testsupport.New(t, executor)
				defer world.Close()
				ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 2*time.Second)
				defer cancel()
				run, err := workflow.Start(ctx, timerInput{})
				if err != nil {
					t.Fatal(err)
				}
				select {
				case <-started:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				// A first delivery starts an inline body before its start is
				// written, so the run is cancelled once the step is recorded
				// as running.
				for {
					steps, err := world.StepsList(ctx, worlds.StepsListInput{RunID: worlds.RunID(run.ID())})
					if err != nil {
						t.Fatal(err)
					}
					if len(steps.Data) == 1 && steps.Data[0].Status == worlds.StatusRunning {
						break
					}
					time.Sleep(time.Millisecond)
				}
				if err := run.Cancel(ctx); err != nil {
					t.Fatal(err)
				}
				// Allow live cancellation watchers to react before releasing the attempt.
				time.Sleep(time.Second)
				close(release)
				for {
					steps, err := world.StepsList(ctx, worlds.StepsListInput{RunID: worlds.RunID(run.ID())})
					if err != nil {
						t.Fatal(err)
					}
					if len(steps.Data) == 1 && steps.Data[0].Status.Terminal() {
						if steps.Data[0].Status != worlds.StatusCompleted {
							t.Fatalf("step status=%s error=%s", steps.Data[0].Status, steps.Data[0].Error)
						}
						break
					}
					if ctx.Err() != nil {
						t.Fatal(ctx.Err())
					}
					time.Sleep(time.Millisecond)
				}
				if status, err := run.Status(ctx); err != nil || status != workflow.StatusCancelled {
					t.Fatalf("run status=%s err=%v", status, err)
				}
			})
		})
	}
}

func TestRunCanCancelItselfThroughAnInlineStep(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ timerInput) (timerOutput, error) {
		run, err := workflow.GetRun[timerOutput](ctx, workflow.GetWorkflowMetadata(ctx).RunID)
		if err != nil {
			return timerOutput{}, err
		}
		return timerOutput{}, run.Cancel(ctx)
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, stop := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer stop()
	run, err := workflow.Start(ctx, timerInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); !errors.Is(err, workflow.ErrRunCancelled) {
		t.Fatalf("run error=%v", err)
	}
	// A step started behind a write ahead runs before its step_started
	// lands, so its cancellation may land first and refuse the start. The
	// run is cancelled by then, so a step not recorded now never will be.
	for {
		steps, err := world.StepsList(ctx, worlds.StepsListInput{RunID: worlds.RunID(run.ID())})
		if err != nil {
			t.Fatal(err)
		}
		if len(steps.Data) == 0 || len(steps.Data) == 1 && steps.Data[0].Status == worlds.StatusCompleted {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("inline cancel did not finish: %v steps=%#v", ctx.Err(), steps.Data)
		}
		time.Sleep(time.Millisecond)
	}
}

// runTarget is a run ID minted when the tests start, as a World requires
// of a new run.
var runTarget = worlds.NewRunID()

type encryptedInput struct{ Secret string }
type encryptedOutput struct {
	Secret  string
	Resumed string
}

func (encryptedInput) Workflow(encryptedOutput) {}

func shout(_ context.Context, text string) (string, error) { return text + "!", nil }

func writeSecret(ctx context.Context, text string) (struct{}, error) {
	writer, err := workflow.Writer(ctx)
	if err != nil {
		return struct{}{}, err
	}
	defer writer.Close()
	_, err = writer.Write([]byte(text))
	return struct{}{}, err
}

// TestEncryptedRunsKeepPayloadsOpaque runs a workflow on a World with an
// encryption key: its own payloads are encrypted with the run's key, and what
// is sent from outside the run is sealed to its public key, while every value
// reads back.
func TestEncryptedRunsKeepPayloadsOpaque(t *testing.T) {
	for _, mode := range []string{"in process", "over HTTP"} {
		t.Run(mode, func(t *testing.T) { testEncryptedRun(t, mode == "over HTTP") })
	}
}

func testEncryptedRun(t *testing.T, overHTTP bool) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input encryptedInput) (encryptedOutput, error) {
		secret, err := workflow.Step(ctx, shout, input.Secret)
		if err != nil {
			return encryptedOutput{}, err
		}
		if _, err := workflow.Step(ctx, writeSecret, secret); err != nil {
			return encryptedOutput{}, err
		}
		hook := workflow.CreateHook[string](ctx, workflow.HookOptions{Token: "encrypted-" + workflow.GetWorkflowMetadata(ctx).RunID})
		resumed, err := hook.Next(ctx)
		if err != nil {
			return encryptedOutput{}, err
		}
		return encryptedOutput{Secret: secret, Resumed: resumed}, nil
	})
	workflow.RegisterStep(registry, shout)
	workflow.RegisterStep(registry, writeSecret)
	world := testsupport.New(t, registry, testsupport.WithRunKeys(func(_ context.Context, runID worlds.RunID, _ string) ([]byte, error) {
		return worlds.DeriveRunKey(bytes.Repeat([]byte{3}, 32), "test", runID)
	}))
	var client workflow.World = world
	if overHTTP {
		// The client reads the run's key over RPC, and seals what it sends.
		client = remoteWorldOf(t, world)
	}
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), client), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, encryptedInput{Secret: "plaintext-secret"})
	if err != nil {
		t.Fatal(err)
	}
	if err := workflow.ResumeHookWithRetries(ctx, "encrypted-"+run.ID(), "resumed-secret", 100, 10*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	writer, err := run.Writer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write([]byte("outside-secret")); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil || output != (encryptedOutput{Secret: "plaintext-secret!", Resumed: "resumed-secret"}) {
		t.Fatalf("output = %#v err=%v", output, err)
	}

	stored, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: worlds.RunID(run.ID())})
	if err != nil || worlds.DecodePublicKey(stored.EncryptionPublicKey) == nil {
		t.Fatalf("run = %#v err=%v", stored, err)
	}
	events, err := world.EventsList(ctx, worlds.EventsListInput{RunID: worlds.RunID(run.ID())})
	if err != nil {
		t.Fatal(err)
	}
	labels := map[worlds.EventType]worlds.PayloadPrefix{}
	for _, event := range events.Data {
		if bytes.Contains(event.Data, []byte("secret")) {
			t.Fatalf("%s holds plaintext: %s", event.EventType, event.Data)
		}
		var data map[string]any
		_ = protocol.Unmarshal(event.Data, &data)
		for _, field := range []string{"input", "result", "output", "payload"} {
			if payload, _ := data[field].([]byte); len(payload) > 0 {
				labels[event.EventType] = worlds.PeekPayload(payload)
			}
		}
	}
	want := map[worlds.EventType]worlds.PayloadPrefix{
		worlds.EventTypeRunCreated: worlds.PayloadPrefixEncrypted,
		// The step runs inline, so its first step_started holds its input.
		worlds.EventTypeStepStarted:   worlds.PayloadPrefixEncrypted,
		worlds.EventTypeStepCompleted: worlds.PayloadPrefixEncrypted,
		worlds.EventTypeHookReceived:  worlds.PayloadPrefixSealed,
		worlds.EventTypeRunCompleted:  worlds.PayloadPrefixEncrypted,
	}
	for eventType, label := range want {
		if labels[eventType] != label {
			t.Errorf("%s payload = %q, want %q", eventType, labels[eventType], label)
		}
	}

	// The stream holds the step's frame, encrypted, and the outside writer's,
	// sealed, and reads back as written.
	chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksInput{RunID: worlds.RunID(run.ID()), Name: worlds.MustUserStreamName(worlds.RunID(run.ID()), "")})
	if err != nil || len(chunks.Data) != 2 {
		t.Fatalf("stream = %#v err=%v", chunks, err)
	}
	for index, label := range []worlds.PayloadPrefix{worlds.PayloadPrefixEncrypted, worlds.PayloadPrefixSealed} {
		payloads, err := worlds.SplitStreamFrames(chunks.Data[index].Data)
		if err != nil || len(payloads) != 1 || worlds.PeekPayload(payloads[0]) != label {
			t.Fatalf("frame %d = %q err=%v, want %s", index, chunks.Data[index].Data, err, label)
		}
	}
	reader, err := run.Reader(ctx)
	if err != nil {
		t.Fatal(err)
	}
	first, err := reader.Next()
	if err != nil || string(first.Data) != "plaintext-secret!" {
		t.Fatalf("first chunk = %q err=%v", first.Data, err)
	}
	second, err := reader.Next()
	if err != nil || string(second.Data) != "outside-secret" {
		t.Fatalf("second chunk = %q err=%v", second.Data, err)
	}
}

type routedInput struct {
	workflow.Struct[routedOutput]
}
type routedOutput struct{ Value string }

func TestWorkflowNameIsTheRecordedName(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(context.Context, structWorkflowInput) (structWorkflowOutput, error) {
		return structWorkflowOutput{}, nil
	})
	world := testsupport.New(t, nil, testsupport.HoldQueue())
	defer world.Close()
	ctx := workflow.NewContext(context.Background(), world)
	run, err := workflow.Start(ctx, structWorkflowInput{})
	if err != nil {
		t.Fatal(err)
	}
	recorded, err := run.WorkflowName(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if name := worlds.WorkflowName[structWorkflowInput](); name != recorded {
		t.Fatalf("WorkflowName = %q, recorded %q", name, recorded)
	}
	if pointer := worlds.WorkflowName[*structWorkflowInput](); pointer != recorded {
		t.Fatalf("WorkflowName of a pointer = %q, want %q", pointer, recorded)
	}
}

func TestDeliveriesCarryTheWorkflowName(t *testing.T) {
	routedStep := func(context.Context, string) (string, error) { return "step", nil }
	fn := func(ctx context.Context, _ routedInput) (routedOutput, error) {
		value, err := workflow.Step(ctx, routedStep, "")
		if err != nil {
			return routedOutput{}, err
		}
		hook := workflow.CreateHook[string](ctx, workflow.HookOptions{Token: "routed"})
		defer hook.Dispose(ctx)
		resumed, err := hook.Next(ctx)
		return routedOutput{Value: value + ":" + resumed}, err
	}
	world := testsupport.New(t, nil, testsupport.HoldQueue())
	defer world.Close()
	ctx := workflow.NewContext(context.Background(), world)
	// The step runs as its own delivery, so its delivery carries the name too.
	registry := new(workflow.Registry)
	workflow.Register(registry, fn)
	workflow.RegisterStep(registry, routedStep)
	t.Setenv("WORKFLOW_MAX_INLINE_STEPS", "0")
	bound := worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(world)}

	run, err := workflow.Start(ctx, routedInput{})
	if err != nil {
		t.Fatal(err)
	}
	executed := 0
	drain := func() {
		t.Helper()
		for ; executed < len(world.Held()); executed++ {
			if err := execute(ctx, bound, world.Held()[executed]); err != nil {
				t.Fatalf("delivery %d: %v", executed, err)
			}
		}
	}
	drain()
	if err := workflow.ResumeHook(ctx, "routed", "hook"); err != nil {
		t.Fatal(err)
	}
	drain()

	output, err := run.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if output.Value != "step:hook" {
		t.Fatalf("output = %#v", output)
	}
	want := worlds.WorkflowName[routedInput]()
	steps := 0
	for _, message := range world.Held() {
		if name, _ := worlds.QueueWorkflowName(message.Meta.QueueName); name != want {
			t.Errorf("delivery %+v has workflow %q, want %q", message, name, want)
		}
		if message.Message.WorkflowInvoke.StepID != "" {
			steps++
		}
	}
	// the start, the step, its settled flow and the hook resume
	if len(world.Held()) < 4 || steps == 0 {
		t.Fatalf("queued %d deliveries with %d steps, want flow and step deliveries", len(world.Held()), steps)
	}
}

func TestRunCancelRecordsItsReason(t *testing.T) {
	world := testsupport.New(t, nil, testsupport.HoldQueue())
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, timerInput{})
	if err != nil {
		t.Fatal(err)
	}
	// A reason over the limit is refused, and cancels nothing.
	if err := run.Cancel(ctx, workflow.CancelRunOptions{CancelReason: strings.Repeat("r", worlds.MaxCancelReasonLength+1)}); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("cancel with a long reason = %v, want ErrEventInvalid", err)
	}
	if err := run.Cancel(ctx, workflow.CancelRunOptions{CancelReason: "duplicate order"}); err != nil {
		t.Fatal(err)
	}
	events, err := world.EventsList(ctx, worlds.EventsListInput{RunID: worlds.RunID(run.ID())})
	if err != nil {
		t.Fatal(err)
	}
	last := events.Data[len(events.Data)-1]
	if last.EventType != worlds.EventTypeRunCancelled || worlds.RunCancelReason(last.Data) != "duplicate order" {
		t.Fatalf("last event = %s %q, want the cancellation with its reason", last.EventType, last.Data)
	}
	// A cancellation without a reason records no data.
	other, err := workflow.Start(ctx, timerInput{})
	if err != nil {
		t.Fatal(err)
	}
	if err := other.Cancel(ctx); err != nil {
		t.Fatal(err)
	}
	events, err = world.EventsList(ctx, worlds.EventsListInput{RunID: worlds.RunID(other.ID())})
	if err != nil {
		t.Fatal(err)
	}
	if last := events.Data[len(events.Data)-1]; last.EventType != worlds.EventTypeRunCancelled || len(last.Data) != 0 {
		t.Fatalf("last event = %s %s, want a cancellation without data", last.EventType, last.Data)
	}
}

// childErrorText describes the error of awaiting a child run: the type of a
// failed or cancelled child's fatal error, with a failed child's cause.
func childErrorText(err error) string {
	var failed *workflow.RunFailedError
	var cancelled *workflow.RunCancelledError
	switch {
	case errors.As(err, &failed) && workflow.IsFatal(err):
		return "fatal RunFailedError: " + failed.Cause.Error()
	case errors.As(err, &cancelled) && workflow.IsFatal(err) && errors.Is(err, workflow.ErrRunCancelled):
		return "fatal RunCancelledError"
	}
	return fmt.Sprint(err)
}

// lostCreationWorld refuses every run_created, as a World whose run_created
// write never landed. A first delivery's run_started still creates the run,
// through EventsCreate.
type lostCreationWorld struct{ *testsupport.AppendOnlyWorld }

func (w lostCreationWorld) EventsCreateRun(context.Context, worlds.EventsCreateRunInput) (worlds.EventResult, error) {
	return worlds.EventResult{}, &worlds.ThrottleError{Cause: errors.New("creation lost")}
}

func TestStartCreatesTheRunFromItsFirstMessage(t *testing.T) {
	inner := testsupport.New(t, nil, testsupport.HoldQueue())
	defer inner.Close()
	world := lostCreationWorld{inner}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(_ context.Context, input *pointerWorkflowInput) (pointerWorkflowOutput, error) {
		return pointerWorkflowOutput{Value: input.Value + 1}, nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ctx = workflow.NewContext(ctx, world)
	run, err := workflow.Start(ctx, &pointerWorkflowInput{Value: 41})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := inner.RunsGet(ctx, worlds.RunsGetInput{RunID: worlds.RunID(run.ID())}); !errors.Is(err, worlds.ErrRunNotFound) {
		t.Fatalf("run before its first delivery: %v, want not found", err)
	}
	bound := worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(world)}
	for len(inner.Held()) != 0 {
		message := inner.Held()[0]
		if err := execute(ctx, bound, message); err != nil {
			t.Fatal(err)
		}
		_ = inner.Acknowledge(ctx, message.ID)
	}
	if value, err := run.Value(ctx); err != nil || value.Value != 42 {
		t.Fatalf("run value = %v, %v", value, err)
	}
}

// environmentWorld is a lostCreationWorld whose writes are attributed to an
// environment.
type environmentWorld struct {
	lostCreationWorld
	environment string
}

func (w environmentWorld) Environment() string { return w.environment }

func TestFirstDeliveryInAnotherEnvironmentIsRefused(t *testing.T) {
	for _, test := range []struct {
		name, creator, consumer string
		runs                    bool
	}{
		{"same environment", "production", "production", true},
		{"another environment", "production", "preview", false},
		{"consumer without environments", "production", "", true},
		{"creator without environments", "", "preview", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			inner := testsupport.New(t, nil, testsupport.HoldQueue())
			defer inner.Close()
			registry := new(workflow.Registry)
			workflow.Register(registry, func(_ context.Context, input *pointerWorkflowInput) (pointerWorkflowOutput, error) {
				return pointerWorkflowOutput{Value: input.Value + 1}, nil
			})
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			creator := environmentWorld{lostCreationWorld{inner}, test.creator}
			ctx = workflow.NewContext(ctx, creator)
			run, err := workflow.Start(ctx, &pointerWorkflowInput{Value: 41})
			if err != nil {
				t.Fatal(err)
			}
			bound := worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(environmentWorld{lostCreationWorld{inner}, test.consumer})}
			for len(inner.Held()) != 0 {
				message := inner.Held()[0]
				if err := execute(ctx, bound, message); err != nil {
					t.Fatal(err)
				}
				_ = inner.Acknowledge(ctx, message.ID)
			}
			_, err = inner.RunsGet(ctx, worlds.RunsGetInput{RunID: worlds.RunID(run.ID())})
			if !test.runs {
				if !errors.Is(err, worlds.ErrRunNotFound) {
					t.Fatalf("run after a refused delivery: %v, want not found", err)
				}
				return
			}
			if value, err := run.Value(ctx); err != nil || value.Value != 42 {
				t.Fatalf("run value = %v, %v", value, err)
			}
		})
	}
}

func TestRunPastTheEventCeilingFails(t *testing.T) {
	t.Setenv("WORKFLOW_MAX_EVENTS_OVERRIDE", "8")
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ maxEventsInput) (int, error) {
		total := 0
		for i := range 10 {
			value, err := workflow.Step(ctx, increment, i)
			if err != nil {
				return 0, err
			}
			total += value
		}
		return total, nil
	})
	workflow.RegisterStep(registry, increment)
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, maxEventsInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); !errors.Is(err, worlds.ErrMaxEventsExceeded) {
		t.Fatalf("run error = %v, want %v", err, worlds.ErrMaxEventsExceeded)
	}
}

// TestMain compiles the native core before any test's deadline starts.
func TestMain(m *testing.M) { nativecoretest.Main(m) }
