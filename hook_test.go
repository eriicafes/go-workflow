package workflow_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

type hookConflictInput struct{ Token string }
type hookConflictOutput struct {
	RunID     string
	Conflicts bool
}
type hookResumeInput struct{ Token string }
type hookResumeOutput struct{ Value string }

func (hookConflictInput) Workflow(hookConflictOutput) {}
func (hookResumeInput) Workflow(hookResumeOutput)     {}

func TestHookGetConflictClaimsWithoutWaitingForPayload(t *testing.T) {
	fn := func(ctx context.Context, input hookResumeInput) (hookResumeOutput, error) {
		hook := workflow.CreateHook[string](ctx, workflow.HookOptions{Token: input.Token})
		defer hook.Dispose(ctx)
		if hook.ID() == "" || hook.Token() != input.Token {
			return hookResumeOutput{}, errors.New("created hook has no identity")
		}
		for range 2 {
			if owner, err := hook.GetConflict(ctx); err != nil {
				return hookResumeOutput{}, err
			} else if owner != nil {
				return hookResumeOutput{}, &workflow.HookConflictError{}
			}
		}
		return hookResumeOutput{Value: hook.Token()}, nil
	}
	world := testsupport.New(t, nil, testsupport.HoldQueue())
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, hookResumeInput{Token: "claim-on-conflict"})
	if err != nil {
		t.Fatal(err)
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, fn)
	if err := execute(ctx, worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(world)}, world.Held()[0]); err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil || output.Value != "claim-on-conflict" {
		t.Fatalf("output=%#v err=%v", output, err)
	}
	events, err := world.EventsList(ctx, worlds.EventsListParams{RunID: worlds.RunID(run.ID())})
	if err != nil {
		t.Fatal(err)
	}
	claims := 0
	for _, event := range events.Data {
		if event.EventType == worlds.EventTypeHookCreated {
			claims++
		}
	}
	if claims != 1 {
		t.Fatalf("claims=%d, want one", claims)
	}
}

func TestHookCreatedOutsideWorkflowReportsErrorWhenUsed(t *testing.T) {
	hook := workflow.CreateHook[string](context.Background())
	if _, err := hook.Next(context.Background()); !errors.Is(err, workflow.ErrNoWorkflow) {
		t.Fatalf("Next error=%v", err)
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ hookResumeInput) (hookResumeOutput, error) {
		if _, err := workflow.Select(ctx, hook); !errors.Is(err, workflow.ErrNoWorkflow) {
			return hookResumeOutput{}, errors.New("invalid hook selection did not report ErrNoWorkflow")
		}
		if err := workflow.Join(ctx, hook); !errors.Is(err, workflow.ErrNoWorkflow) {
			return hookResumeOutput{}, errors.New("invalid hook join did not report ErrNoWorkflow")
		}
		var group workflow.WaitGroup
		group.Add(hook)
		if err := group.Wait(ctx); !errors.Is(err, workflow.ErrNoWorkflow) {
			return hookResumeOutput{}, errors.New("invalid hook group did not report ErrNoWorkflow")
		}
		_, err := hook.GetConflict(ctx)
		if !errors.Is(err, workflow.ErrNoWorkflow) {
			return hookResumeOutput{}, errors.New("invalid hook ownership check did not report ErrNoWorkflow")
		}
		return hookResumeOutput{}, nil
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, hookResumeInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestHookRejectsOtherExecution(t *testing.T) {
	methods := []struct {
		name string
		use  func(context.Context, *workflow.Hook[string]) error
	}{
		{"Next", func(ctx context.Context, hook *workflow.Hook[string]) error {
			_, err := hook.Next(ctx)
			return err
		}},
		{"Values", func(ctx context.Context, hook *workflow.Hook[string]) error {
			for _, err := range hook.Values(ctx) {
				return err
			}
			return nil
		}},
		{"Select", func(ctx context.Context, hook *workflow.Hook[string]) error {
			_, err := workflow.Select(ctx, hook)
			return err
		}},
		{"SelectOk", func(ctx context.Context, hook *workflow.Hook[string]) error {
			_, err := workflow.SelectOk(ctx, hook)
			return err
		}},
		{"Join", func(ctx context.Context, hook *workflow.Hook[string]) error {
			return workflow.Join(ctx, hook)
		}},
		{"JoinOk", func(ctx context.Context, hook *workflow.Hook[string]) error {
			return workflow.JoinOk(ctx, hook)
		}},
		{"WaitGroup", func(ctx context.Context, hook *workflow.Hook[string]) error {
			var group workflow.WaitGroup
			group.Add(hook)
			return group.Wait(ctx)
		}},
		{"ErrGroup", func(ctx context.Context, hook *workflow.Hook[string]) error {
			var group workflow.ErrGroup
			group.Add(hook)
			return group.Wait(ctx)
		}},
	}
	for _, registered := range []bool{false, true} {
		for _, method := range methods {
			t.Run(map[bool]string{false: "unregistered", true: "registered"}[registered]+"/"+method.name, func(t *testing.T) {
				var foreign *workflow.Hook[string]
				fn := func(ctx context.Context, input hookResumeInput) (hookResumeOutput, error) {
					if input.Token == "owner" {
						hook := workflow.CreateHook[string](ctx)
						defer hook.Dispose(ctx)
						foreign = hook
						if registered {
							if _, err := hook.GetConflict(ctx); err != nil {
								return hookResumeOutput{}, err
							}
						}
						return hookResumeOutput{}, workflow.Sleep(ctx, time.Hour)
					}
					return hookResumeOutput{}, method.use(ctx, foreign)
				}
				world := testsupport.New(t, nil, testsupport.HoldQueue())
				defer world.Close()
				ctx, cancel := context.WithTimeout(workflow.NewContext(t.Context(), workflow.NewClient(world)), time.Second)
				defer cancel()
				registry := new(workflow.Registry)
				workflow.Register(registry, fn)
				bound := worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(world)}
				owner, err := workflow.Start(ctx, hookResumeInput{Token: "owner"})
				if err != nil {
					t.Fatal(err)
				}
				if err := execute(ctx, bound, flowMessage(owner.ID(), worlds.WorkflowName[hookResumeInput]())); err != nil {
					t.Fatal(err)
				}
				other, err := workflow.Start(ctx, hookResumeInput{Token: "other"})
				if err != nil {
					t.Fatal(err)
				}
				if err := execute(ctx, bound, flowMessage(other.ID(), worlds.WorkflowName[hookResumeInput]())); err != nil {
					t.Fatal(err)
				}
				if _, err := other.Value(ctx); !errors.Is(err, workflow.ErrHookNotRegistered) {
					t.Fatalf("foreign hook error=%v, want ErrHookNotRegistered", err)
				}
			})
		}
	}
}

func TestHookDisposalRetriesTheDeliveryOnStorageErrors(t *testing.T) {
	base := testsupport.New(t, nil, testsupport.HoldQueue())
	defer base.Close()
	storageErr := errors.New("disposal storage unavailable")
	world := &flakyEventWorld{AppendOnlyWorld: base, eventType: worlds.EventTypeHookDisposed, err: storageErr}
	world.failures.Store(2)
	// The step after the disposal records it: a run that ends disposes its
	// hooks without recording a disposal.
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input hookResumeInput) (hookResumeOutput, error) {
		hook := workflow.CreateHook[string](ctx, workflow.HookOptions{Token: input.Token})
		if _, err := hook.GetConflict(ctx); err != nil {
			return hookResumeOutput{}, err
		}
		hook.Dispose(ctx)
		_, err := workflow.Step(ctx, nothing, struct{}{})
		return hookResumeOutput{}, err
	})
	workflow.RegisterStep(registry, nothing)
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, hookResumeInput{Token: "dispose-failure"})
	if err != nil {
		t.Fatal(err)
	}
	// A storage error is not the disposal's failure: the delivery fails and
	// its redelivery disposes the hook, however many times storage fails.
	bound := worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(world)}
	delivery := base.Held()[0]
	for range 2 {
		if err := execute(ctx, bound, delivery); !retriedFor(err, storageErr) {
			t.Fatalf("delivery error = %v, want the storage error", err)
		}
		delivery.Meta.Attempt++
	}
	if err := execute(ctx, bound, delivery); err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err != nil {
		t.Fatal(err)
	}
	if _, found, err := workflow.GetHook[string](ctx, "dispose-failure"); err != nil || found {
		t.Fatalf("disposed token found=%t err=%v", found, err)
	}
}

func TestHookCombinatorsRegisterBeforeWaitingForPayload(t *testing.T) {
	for _, operation := range []string{"Next", "Values", "Select", "SelectOk", "Join", "JoinOk"} {
		t.Run(operation, func(t *testing.T) {
			fn := func(ctx context.Context, input hookResumeInput) (hookResumeOutput, error) {
				hook := workflow.CreateHook[string](ctx, workflow.HookOptions{Token: input.Token})
				defer hook.Dispose(ctx)
				var err error
				switch operation {
				case "Values":
					for value, err := range hook.Values(ctx) {
						return hookResumeOutput{Value: value}, err
					}
				case "Select", "SelectOk":
					var winner any
					if operation == "Select" {
						winner, err = workflow.Select(ctx, hook)
					} else {
						winner, err = workflow.SelectOk(ctx, hook)
					}
					if err == nil && winner != hook {
						err = errors.New("selection lost the original hook")
					}
				case "Join":
					err = workflow.Join(ctx, hook)
				case "JoinOk":
					err = workflow.JoinOk(ctx, hook)
				}
				if err != nil {
					return hookResumeOutput{}, err
				}
				value, err := hook.Next(ctx)
				return hookResumeOutput{Value: value}, err
			}
			world := testsupport.New(t, nil, testsupport.HoldQueue())
			defer world.Close()
			ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
			defer cancel()
			run, err := workflow.Start(ctx, hookResumeInput{Token: "wait-" + operation})
			if err != nil {
				t.Fatal(err)
			}
			registry := new(workflow.Registry)
			workflow.Register(registry, fn)
			bound := worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(world)}
			delivery := world.Held()[0]
			if err := execute(ctx, bound, delivery); err != nil {
				t.Fatal(err)
			}
			if _, found, err := workflow.GetHook[string](ctx, "wait-"+operation); err != nil || !found {
				t.Fatalf("registration found=%t err=%v", found, err)
			}
			if err := workflow.ResumeHook(ctx, "wait-"+operation, "payload"); err != nil {
				t.Fatal(err)
			}
			delivery.Meta.Attempt++
			if err := execute(ctx, bound, delivery); err != nil {
				t.Fatal(err)
			}
			output, err := run.Value(ctx)
			if err != nil || output.Value != "payload" {
				t.Fatalf("output=%#v err=%v", output, err)
			}
		})
	}
}

func TestHookKeepsItsGeneratedTokenAfterAnInterruptedCommit(t *testing.T) {
	echoToken := func(_ context.Context, token string) (string, error) { return token, nil }
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ hookResumeInput) (hookResumeOutput, error) {
		hook := workflow.CreateHook[string](ctx)
		defer hook.Dispose(ctx)
		if len(hook.Token()) != 21 {
			return hookResumeOutput{}, errors.New("generated token unavailable at creation")
		}
		token, err := workflow.Step(ctx, echoToken, hook.Token())
		if err != nil {
			return hookResumeOutput{}, err
		}
		if token != hook.Token() {
			return hookResumeOutput{}, errors.New("token changed after the step captured it")
		}
		value, err := hook.Next(ctx)
		return hookResumeOutput{Value: token + ":" + value}, err
	})
	workflow.RegisterStep(registry, echoToken)
	base := testsupport.New(t, nil, testsupport.HoldQueue())
	defer base.Close()
	commitErr := errors.New("registration unavailable")
	world := &flakyEventWorld{AppendOnlyWorld: base, eventType: worlds.EventTypeHookCreated, err: commitErr}
	world.failures.Store(1)
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, hookResumeInput{})
	if err != nil {
		t.Fatal(err)
	}
	bound := worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(world)}
	delivery := base.Held()[0]
	// The hook is recorded when the workflow first waits, and a failed
	// commit retries the delivery.
	if err := execute(ctx, bound, delivery); !retriedFor(err, commitErr) {
		t.Fatalf("interrupted commit error=%v", err)
	}
	delivery.Meta.Attempt++
	if err := execute(ctx, bound, delivery); err != nil {
		t.Fatal(err)
	}
	events, err := base.EventsList(ctx, worlds.EventsListParams{RunID: worlds.RunID(run.ID())})
	if err != nil {
		t.Fatal(err)
	}
	var token string
	for _, event := range events.Data {
		if event.EventType == worlds.EventTypeHookCreated {
			var created worlds.DataHookCreated
			if err := worlds.UnmarshalEventData(event.EventType, event.Data, &created); err != nil {
				t.Fatal(err)
			}
			token = created.Token
		}
	}
	if token == "" {
		t.Fatal("the retried delivery did not record the hook")
	}
	if err := workflow.ResumeHook(ctx, token, "stable"); err != nil {
		t.Fatal(err)
	}
	if err := execute(ctx, bound, delivery); err != nil {
		t.Fatal(err)
	}
	// The step captured the token the hook was recorded with.
	output, err := run.Value(ctx)
	if err != nil || output.Value != token+":stable" {
		t.Fatalf("output=%#v err=%v", output, err)
	}
}

func TestHookGetConflictPreventsWorkBeforeOwnership(t *testing.T) {
	for _, checkFirst := range []bool{false, true} {
		name := "wait-after-step"
		if checkFirst {
			name = "claim-before-step"
		}
		t.Run(name, func(t *testing.T) {
			ownerWorkflow := func(ctx context.Context, input hookConflictInput) (hookConflictOutput, error) {
				hook := workflow.CreateHook[string](ctx, workflow.HookOptions{Token: input.Token, MinRetention: time.Hour})
				_, err := hook.GetConflict(ctx)
				return hookConflictOutput{}, err
			}
			duplicateWorkflow := func(ctx context.Context, input hookResumeInput) (hookResumeOutput, error) {
				hook := workflow.CreateHook[string](ctx, workflow.HookOptions{Token: input.Token})
				defer hook.Dispose(ctx)
				if checkFirst {
					owner, err := hook.GetConflict(ctx)
					if err != nil {
						return hookResumeOutput{}, err
					}
					if owner != nil {
						return hookResumeOutput{Value: owner.ID()}, nil
					}
				}
				if _, err := workflow.Step(ctx, nothing, struct{}{}); err != nil {
					return hookResumeOutput{}, err
				}
				_, err := hook.Next(ctx)
				return hookResumeOutput{}, err
			}
			registry := new(workflow.Registry)
			workflow.Register(registry, ownerWorkflow)
			workflow.Register(registry, duplicateWorkflow)
			workflow.RegisterStep(registry, nothing)
			world := testsupport.New(t, registry)
			defer world.Close()
			ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
			defer cancel()
			owner, err := workflow.Start(ctx, hookConflictInput{Token: "exclusive"})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := owner.Value(ctx); err != nil {
				t.Fatal(err)
			}
			duplicate, err := workflow.Start(ctx, hookResumeInput{Token: "exclusive"})
			if err != nil {
				t.Fatal(err)
			}
			output, err := duplicate.Value(ctx)
			if checkFirst {
				if err != nil || output.Value != owner.ID() {
					t.Fatalf("owner output=%#v err=%v", output, err)
				}
			} else if _, ok := errors.AsType[*workflow.HookConflictError](err); !ok {
				t.Fatalf("payload wait error=%v", err)
			}
			events, err := world.EventsList(ctx, worlds.EventsListParams{RunID: worlds.RunID(duplicate.ID())})
			if err != nil {
				t.Fatal(err)
			}
			completed := 0
			for _, event := range events.Data {
				if event.EventType == worlds.EventTypeStepCompleted {
					completed++
				}
			}
			want := 1
			if checkFirst {
				want = 0
			}
			if completed != want {
				t.Fatalf("completed steps=%d want=%d", completed, want)
			}
		})
	}
}

func TestSelectOrdersHookConflictAfterAnEarlierStepSettlement(t *testing.T) {
	ownerWorkflow := func(ctx context.Context, input hookConflictInput) (hookConflictOutput, error) {
		hook := workflow.CreateHook[string](ctx, workflow.HookOptions{Token: input.Token, MinRetention: time.Hour})
		_, err := hook.GetConflict(ctx)
		return hookConflictOutput{}, err
	}
	fn := func(ctx context.Context, input hookResumeInput) (hookResumeOutput, error) {
		step := workflow.Background(ctx, nothing, struct{}{})
		// The flow records the step when the workflow suspends here, before
		// the hook is created.
		gate := workflow.CreateHook[string](ctx, workflow.HookOptions{Token: input.Token + "-gate"})
		defer gate.Dispose(ctx)
		if _, err := gate.Next(ctx); err != nil {
			return hookResumeOutput{}, err
		}
		hook := workflow.CreateHook[string](ctx, workflow.HookOptions{Token: input.Token})
		defer hook.Dispose(ctx)
		winner, err := workflow.Select(ctx, hook, step)
		if err != nil {
			return hookResumeOutput{}, err
		}
		if winner != step {
			return hookResumeOutput{}, errors.New("conflict overtook an earlier step settlement")
		}
		return hookResumeOutput{Value: "step"}, nil
	}
	base := testsupport.New(t, nil, testsupport.HoldQueue())
	defer base.Close()
	// The worker runs no step inline, so the step runs as its own delivery.
	t.Setenv("WORKFLOW_MAX_INLINE_STEPS", "0")
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(base)), time.Second)
	defer cancel()
	if _, err := workflow.Start(ctx, hookConflictInput{Token: "ordered-conflict"}); err != nil {
		t.Fatal(err)
	}
	ownerDelivery := base.Held()[0]
	registry := new(workflow.Registry)
	workflow.Register(registry, ownerWorkflow)
	if err := execute(ctx, worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(base)}, ownerDelivery); err != nil {
		t.Fatal(err)
	}
	run, err := workflow.Start(ctx, hookResumeInput{Token: "ordered-conflict"})
	if err != nil {
		t.Fatal(err)
	}
	// The claim of a taken token commits its hook_conflict.
	commitErr := errors.New("registration unavailable")
	world := &flakyEventWorld{AppendOnlyWorld: base, eventType: worlds.EventTypeHookConflict, err: commitErr}
	registry2 := new(workflow.Registry)
	workflow.Register(registry2, fn)
	workflow.RegisterStep(registry2, nothing)
	bound := worlds.BoundExecutor{Executor: registry2, Runtime: runtime.New(world)}
	flow := base.Held()[1]
	if err := execute(ctx, bound, flow); err != nil {
		t.Fatal(err)
	}
	var step testsupport.HeldMessage
	for _, message := range base.Held()[2:] {
		if message.Message.WorkflowInvoke.StepID != "" {
			step = message
		}
	}
	if step.Message.WorkflowInvoke == nil {
		t.Fatal("the step was not queued")
	}
	if err := workflow.ResumeHook(ctx, "ordered-conflict-gate", "go"); err != nil {
		t.Fatal(err)
	}
	world.failures.Store(1)
	flow.Meta.Attempt++
	if err := execute(ctx, bound, flow); !retriedFor(err, commitErr) {
		t.Fatalf("interrupted commit error=%v", err)
	}
	// The recorded step can finish before the retry commits the conflicting claim.
	if err := execute(ctx, bound, step); err != nil {
		t.Fatal(err)
	}
	if err := execute(ctx, bound, flow); err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil || output.Value != "step" {
		t.Fatalf("output=%#v err=%v", output, err)
	}
}

func TestHookGetConflictRecordsTheOwningRun(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input hookConflictInput) (hookConflictOutput, error) {
		hook := workflow.CreateHook[struct{}](ctx, workflow.HookOptions{Token: input.Token, MinRetention: time.Hour})
		owner, err := hook.GetConflict(ctx)
		if owner == nil {
			return hookConflictOutput{}, err
		}
		return hookConflictOutput{RunID: owner.ID(), Conflicts: true}, err
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
	defer cancel()
	first, err := workflow.Start(ctx, hookConflictInput{Token: "shared-token"})
	if err != nil {
		t.Fatal(err)
	}
	firstValue, err := first.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if firstValue.Conflicts {
		t.Fatalf("first hook conflict = %#v", firstValue)
	}
	second, err := workflow.Start(ctx, hookConflictInput{Token: "shared-token"})
	if err != nil {
		t.Fatal(err)
	}
	secondValue, err := second.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !secondValue.Conflicts || secondValue.RunID != first.ID() {
		t.Fatalf("second hook conflict = %#v, first = %q", secondValue, first.ID())
	}
	events, err := world.EventsList(ctx, worlds.EventsListParams{RunID: worlds.RunID(second.ID())})
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events.Data {
		if event.EventType == worlds.EventTypeHookConflict {
			return
		}
	}
	t.Fatal("missing hook_conflict event")
}

func TestGetHookAndResumeHookDeliverTheTypedValue(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input hookResumeInput) (hookResumeOutput, error) {
		hook := workflow.CreateHook[string](ctx, workflow.HookOptions{Token: input.Token})
		value, err := hook.Next(ctx)
		return hookResumeOutput{Value: value}, err
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, hookResumeInput{Token: "resume-token"})
	if err != nil {
		t.Fatal(err)
	}
	var stored worlds.Hook
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		page, err := world.HooksList(ctx, worlds.HooksListParams{})
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Data) != 0 {
			stored = page.Data[0]
			break
		}
	}
	if stored.Token == "" {
		t.Fatal("hook was not registered")
	}
	hook, found, err := workflow.GetHook[string](ctx, stored.Token)
	if err != nil || !found || hook.ID() != string(stored.HookID) || hook.Token() != stored.Token {
		t.Fatalf("GetHook = %#v, found=%t, err=%v", hook, found, err)
	}
	if _, found, err := workflow.GetHook[string](ctx, "missing-token"); err != nil || found {
		t.Fatalf("missing GetHook found=%t, err=%v", found, err)
	}
	if err := workflow.ResumeHook(ctx, stored.Token, "resumed"); err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil || output.Value != "resumed" {
		t.Fatalf("output = %#v, %v", output, err)
	}
}

func TestResumeHookSpanLinksToTheTraceTheRunWasStartedIn(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	previousProvider, previousPropagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	defer otel.SetTracerProvider(previousProvider)
	defer otel.SetTextMapPropagator(previousPropagator)
	starter := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled, Remote: true})
	resumer := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{3}, SpanID: trace.SpanID{4}, TraceFlags: trace.FlagsSampled, Remote: true})

	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input hookResumeInput) (hookResumeOutput, error) {
		hook := workflow.CreateHook[string](ctx, workflow.HookOptions{Token: input.Token})
		value, err := hook.Next(ctx)
		return hookResumeOutput{Value: value}, err
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
	defer cancel()
	run, err := workflow.Start(trace.ContextWithRemoteSpanContext(ctx, starter), hookResumeInput{Token: "traced-token"})
	if err != nil {
		t.Fatal(err)
	}
	var stored worlds.Hook
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline) && stored.Token == ""; time.Sleep(time.Millisecond) {
		if stored, err = world.HooksGetByToken(ctx, worlds.HooksGetByTokenParams{Token: "traced-token"}); err != nil && !errors.As(err, new(*worlds.HookNotFoundError)) {
			t.Fatal(err)
		}
	}
	if stored.Token == "" {
		t.Fatal("hook was not registered")
	}
	if err := workflow.ResumeHook(trace.ContextWithRemoteSpanContext(ctx, resumer), "traced-token", "resumed"); err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err != nil {
		t.Fatal(err)
	}
	if err := workflow.ResumeHook(trace.ContextWithRemoteSpanContext(ctx, resumer), "missing-token", "resumed"); !errors.As(err, new(*worlds.HookNotFoundError)) {
		t.Fatalf("missing ResumeHook err = %v", err)
	}

	var resumes []tracetest.SpanStub
	for _, span := range exporter.GetSpans() {
		if span.Name == "hook.resume" {
			resumes = append(resumes, span)
		}
	}
	if len(resumes) != 2 {
		t.Fatalf("hook.resume spans = %+v", resumes)
	}
	resumed, missing := resumes[0], resumes[1]
	if resumed.Parent.SpanID() != resumer.SpanID() || resumed.SpanContext.TraceID() != resumer.TraceID() {
		t.Fatalf("hook.resume parent = %v, want the resumer's span", resumed.Parent)
	}
	var start tracetest.SpanStub
	for _, span := range exporter.GetSpans() {
		if span.Name == "workflow.start hookResumeInput" {
			start = span
		}
	}
	if start.Parent.SpanID() != starter.SpanID() {
		t.Fatalf("workflow.start parent = %v, want the starter's span", start.Parent)
	}
	if len(resumed.Links) != 1 || resumed.Links[0].SpanContext.TraceID() != starter.TraceID() || resumed.Links[0].SpanContext.SpanID() != start.SpanContext.SpanID() {
		t.Fatalf("hook.resume links = %+v, want the workflow.start span", resumed.Links)
	}
	attributes := map[attribute.Key]attribute.Value{}
	for _, kv := range resumed.Attributes {
		attributes[kv.Key] = kv.Value
	}
	if attributes["workflow.hook.token"].AsString() != "traced-token" || attributes["workflow.hook.id"].AsString() != string(stored.HookID) || attributes["workflow.run.id"].AsString() != run.ID() || resumed.Status.Code != codes.Unset {
		t.Fatalf("hook.resume = %+v", resumed)
	}
	if len(missing.Links) != 0 || missing.Status.Code != codes.Error || !slices.Contains(missing.Attributes, attribute.Bool("workflow.hook.found", false)) {
		t.Fatalf("missing hook.resume = %+v", missing)
	}
}

func TestHookRecordsItsMetadata(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input hookResumeInput) (hookResumeOutput, error) {
		hook := workflow.CreateHook[string](ctx, workflow.HookOptions{Token: input.Token, Metadata: map[string]string{"customData": "data"}})
		value, err := hook.Next(ctx)
		return hookResumeOutput{Value: value}, err
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, hookResumeInput{Token: "metadata-token"})
	if err != nil {
		t.Fatal(err)
	}
	var stored worlds.Hook
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline) && stored.Token == ""; time.Sleep(time.Millisecond) {
		page, err := world.HooksList(ctx, worlds.HooksListParams{})
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Data) != 0 {
			stored = page.Data[0]
		}
	}
	var metadata map[string]string
	if err := worlds.DecodePayload(stored.Metadata, nil, &metadata); err != nil || metadata["customData"] != "data" {
		t.Fatalf("metadata = %#v, err=%v", metadata, err)
	}
	if err := workflow.ResumeHook(ctx, stored.Token, "resumed"); err != nil {
		t.Fatal(err)
	}
	if output, err := run.Value(ctx); err != nil || output.Value != "resumed" {
		t.Fatalf("output = %#v, %v", output, err)
	}
}

func TestHookLookupAndResumeRequireStepOrExternalContext(t *testing.T) {
	// The step uses the workflow's hook, which each replay creates.
	var workflowHook atomic.Pointer[workflow.Hook[string]]
	step := func(ctx context.Context, token string) (struct{}, error) {
		hook := workflowHook.Load()
		lookup, found, err := workflow.GetHook[string](ctx, token)
		if err != nil {
			return struct{}{}, err
		}
		if !found || lookup.Token() != token {
			return struct{}{}, errors.New("step lookup did not find the hook")
		}
		if _, err := hook.Next(ctx); !errors.Is(err, workflow.ErrNoWorkflow) {
			return struct{}{}, errors.New("step received a workflow hook")
		}
		if _, err := hook.GetConflict(ctx); !errors.Is(err, workflow.ErrNoWorkflow) {
			return struct{}{}, errors.New("step checked hook ownership")
		}
		defer func() {
			if err, ok := recover().(error); !ok || !errors.Is(err, workflow.ErrNoWorkflow) {
				panic(errors.New("step disposal did not panic with ErrNoWorkflow"))
			}
		}()
		if err := workflow.ResumeHookWithRetries(ctx, token, "step", 1, time.Second); err != nil {
			return struct{}{}, err
		}
		hook.Dispose(ctx)
		return struct{}{}, nil
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input hookResumeInput) (hookResumeOutput, error) {
		hook := workflow.CreateHook[string](ctx, workflow.HookOptions{Token: input.Token})
		workflowHook.Store(hook)
		defer hook.Dispose(ctx)
		if _, err := hook.GetConflict(ctx); err != nil {
			return hookResumeOutput{}, err
		}
		if _, _, err := workflow.GetHook[string](ctx, input.Token); !errors.Is(err, workflow.ErrNotInStep) {
			return hookResumeOutput{}, errors.New("workflow lookup was accepted")
		}
		if err := workflow.ResumeHook(ctx, input.Token, "workflow"); !errors.Is(err, workflow.ErrNotInStep) {
			return hookResumeOutput{}, errors.New("workflow resume was accepted")
		}
		for _, attempts := range []int{0, 1} {
			if err := workflow.ResumeHookWithRetries(ctx, input.Token, "workflow", attempts, time.Second); !errors.Is(err, workflow.ErrNotInStep) {
				return hookResumeOutput{}, errors.New("workflow retrying resume was accepted")
			}
		}
		if _, err := workflow.Step(ctx, step, input.Token); err != nil {
			return hookResumeOutput{}, err
		}
		value, err := hook.Next(ctx)
		return hookResumeOutput{Value: value}, err
	})
	workflow.RegisterStep(registry, step)
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, hookResumeInput{Token: "context-guard"})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil || output.Value != "step" {
		t.Fatalf("output=%#v err=%v", output, err)
	}
}

func TestResumeHookWithRetriesUsesFixedIntervalsAndHonorsCancellation(t *testing.T) {
	for _, cancelDuringWait := range []bool{false, true} {
		name := "exhausted"
		if cancelDuringWait {
			name = "cancelled"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				world := testsupport.New(t, nil, testsupport.HoldQueue())
				defer world.Close()
				ctx := workflow.NewContext(context.Background(), workflow.NewClient(world))
				matches := func(err error) bool { _, ok := errors.AsType[*workflow.HookNotFoundError](err); return ok }
				want, wantElapsed := "a hook not found", 30*time.Second
				if cancelDuringWait {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, 15*time.Second)
					defer cancel()
					matches = func(err error) bool { return errors.Is(err, context.DeadlineExceeded) }
					want, wantElapsed = "a deadline exceeded", 15*time.Second
				}
				start := time.Now()
				err := workflow.ResumeHookWithRetries(ctx, "missing", "value", 4, 10*time.Second)
				if !matches(err) || time.Since(start) != wantElapsed {
					t.Fatalf("error=%v elapsed=%v, want %s after %v", err, time.Since(start), want, wantElapsed)
				}
			})
		})
	}
}

func TestResumeHookWithRetriesRejectsNonpositiveAttempts(t *testing.T) {
	err := workflow.ResumeHookWithRetries(context.Background(), "missing", "value", 0, time.Second)
	if _, ok := errors.AsType[*workflow.HookNotFoundError](err); !ok {
		t.Fatalf("retry error = %v", err)
	}
}

func TestHookValuesBreakAndNextShareTheReplayCursor(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input hookResumeInput) (hookResumeOutput, error) {
		hook := workflow.CreateHook[string](ctx, workflow.HookOptions{Token: input.Token})
		defer hook.Dispose(ctx)
		var first string
		for value, err := range hook.Values(ctx) {
			if err != nil {
				return hookResumeOutput{}, err
			}
			first = value
			break
		}
		second, err := hook.Next(ctx)
		return hookResumeOutput{Value: first + second}, err
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 2*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, hookResumeInput{Token: "two-values"})
	if err != nil {
		t.Fatal(err)
	}
	if err := workflow.ResumeHookWithRetries(ctx, "two-values", "first", 40, 100*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := workflow.ResumeHook(ctx, "two-values", "second"); err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil || output.Value != "firstsecond" {
		t.Fatalf("output=%#v err=%v", output, err)
	}
	// The run's end releases the hook it disposed.
	if _, found, err := workflow.GetHook[string](ctx, "two-values"); err != nil || found {
		t.Fatalf("disposed hook remains available: %t %v", found, err)
	}
}

type startHookBindingInput struct {
	Token     string
	Retention bool
}

func (startHookBindingInput) Workflow(string) {}

func TestOnlyTheFirstHookOpensTheStartHook(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input startHookBindingInput) (string, error) {
		if input.Retention {
			// Only the start sets the start hook's retention.
			_, err := workflow.CreateHook[string](ctx, workflow.HookOptions{Token: input.Token, MinRetention: time.Hour}).Next(ctx)
			if errors.Is(err, workflow.ErrStartHookOptions) {
				return "rejected", nil
			}
			return "", err
		}
		first := workflow.CreateHook[string](ctx, workflow.HookOptions{Token: input.Token})
		// A second hook with the token is created as any hook is, and
		// conflicts with the start hook the first one opened.
		owner, err := workflow.CreateHook[string](ctx, workflow.HookOptions{Token: input.Token}).GetConflict(ctx)
		if err != nil || owner == nil {
			return "", fmt.Errorf("second hook conflict = %v, %v", owner, err)
		}
		value, err := first.Next(ctx)
		return value + ":" + owner.ID(), err
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 5*time.Second)
	defer cancel()

	run, err := workflow.Start(ctx, startHookBindingInput{Token: "bind-once"}, workflow.StartOptions{Hook: &workflow.StartHook{Token: "bind-once"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := workflow.ResumeHook(ctx, "bind-once", "value"); err != nil {
		t.Fatal(err)
	}
	if value, err := run.Value(ctx); err != nil || value != "value:"+run.ID() {
		t.Fatalf("run value = %q, %v", value, err)
	}

	retained, err := workflow.Start(ctx, startHookBindingInput{Token: "bind-retained", Retention: true}, workflow.StartOptions{Hook: &workflow.StartHook{Token: "bind-retained"}})
	if err != nil {
		t.Fatal(err)
	}
	if value, err := retained.Value(ctx); err != nil || value != "rejected" {
		t.Fatalf("hook with MinRetention opening the start hook = %q, %v, want ErrStartHookOptions", value, err)
	}
}

func nothing(context.Context, struct{}) (struct{}, error) { return struct{}{}, nil }
