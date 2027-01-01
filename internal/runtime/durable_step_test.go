package runtime_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
)

type replayedStepsInput struct{ Token string }
type replayedStepsOutput struct{ Values []string }

func (replayedStepsInput) Workflow(replayedStepsOutput) {}

// countedText counts how often it is encoded, calling onEncode each time.
type countedText struct {
	Text     string
	encoded  *atomic.Int32
	onEncode func()
}

func (c countedText) MarshalJSON() ([]byte, error) {
	if c.encoded != nil {
		c.encoded.Add(1)
	}
	if c.onEncode != nil {
		c.onEncode()
	}
	return json.Marshal(map[string]string{"Text": c.Text})
}

// holder is a step input with a countedText inside it.
type holder struct{ Held countedText }

func echoHolder(_ context.Context, input holder) (string, error) { return input.Held.Text, nil }

func echoCounted(_ context.Context, input countedText) (string, error) { return input.Text, nil }

func takeAny(context.Context, any) (string, error) { return "taken", nil }

// runReplayed runs function in one delivery to its hook, and again from its
// start for each of the hook's payloads, and returns its output, the
// run's events and the encodings counted by the end of each delivery.
func runReplayed(t *testing.T, payloads int, encoded *atomic.Int32, function func(context.Context, replayedStepsInput) (replayedStepsOutput, error)) (replayedStepsOutput, []worlds.Event, []int32) {
	t.Helper()
	registry := new(workflow.Registry)
	workflow.Register(registry, function)
	workflow.RegisterStep(registry, echoHolder)
	workflow.RegisterStep(registry, echoCounted)
	workflow.RegisterStep(registry, takeAny)
	world := testsupport.New(t, nil, testsupport.HoldQueue())
	ctx := workflow.NewContext(t.Context(), world)
	bound := worlds.BoundExecutor{Executor: registry, Runtime: runtime.New(world)}
	var counts []int32
	deliver := func() {
		t.Helper()
		for len(world.Held()) != 0 {
			message := world.Held()[0]
			result, err := bound.Execute(ctx, message.Message, message.Meta)
			if err != nil {
				t.Fatal(err)
			}
			if result.Timeout != nil {
				t.Fatalf("delivery asks for its message again after %v", *result.Timeout)
			}
			if err := world.Acknowledge(ctx, message.ID); err != nil {
				t.Fatal(err)
			}
		}
		counts = append(counts, encoded.Load())
	}
	token := t.Name()
	run, err := workflow.Start(ctx, replayedStepsInput{Token: token})
	if err != nil {
		t.Fatal(err)
	}
	deliver()
	for i := range payloads {
		if err := workflow.ResumeHook(ctx, token, i); err != nil {
			t.Fatal(err)
		}
		deliver()
	}
	output, err := run.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	events, err := world.EventsList(ctx, worlds.EventsListInput{RunID: worlds.RunID(run.ID())})
	if err != nil {
		t.Fatal(err)
	}
	return output, events.Data, counts
}

// createdSteps returns how many step creations events hold, and fails the
// test when a step has two.
func createdSteps(t *testing.T, events []worlds.Event) int {
	t.Helper()
	created := map[string]bool{}
	for _, event := range events {
		if event.EventType == worlds.EventTypeStepCreated || event.EventType == worlds.EventTypeStepStarted && worlds.StartCreatesStep(event.Data) {
			if created[event.CorrelationID] {
				t.Fatalf("step %s was created twice", event.CorrelationID)
			}
			created[event.CorrelationID] = true
		}
	}
	return len(created)
}

// A replay encodes the input of the steps it creates only, whatever steps
// around them the log holds, and takes the recorded results.
func TestReplayEncodesOnlyTheInputsOfNewSteps(t *testing.T) {
	var encoded atomic.Int32
	output, events, counts := runReplayed(t, 2, &encoded, func(ctx context.Context, input replayedStepsInput) (replayedStepsOutput, error) {
		var output replayedStepsOutput
		step := func(text string) *workflow.Result[string] {
			held := holder{countedText{Text: text, encoded: &encoded}}
			result := workflow.Background(ctx, echoHolder, held)
			// The input is read by the call.
			held.Held.Text = "changed"
			return result
		}
		take := func(results ...*workflow.Result[string]) error {
			for _, result := range results {
				value, err := result.Value(ctx)
				if err != nil {
					return err
				}
				output.Values = append(output.Values, value)
			}
			return nil
		}
		hook := workflow.CreateHook[int](ctx, workflow.HookOptions{Token: input.Token})
		if err := take(step("a")); err != nil {
			return output, err
		}
		b, c := step("b"), step("c")
		// Arguments that don't encode fail the step with the same error on
		// every replay.
		_, err := workflow.Step(ctx, takeAny, any(make(chan int)))
		var serialization *workflow.SerializationError
		if !errors.As(err, &serialization) {
			return output, fmt.Errorf("step error = %v, want a SerializationError", err)
		}
		output.Values = append(output.Values, serialization.Message)
		if _, err := hook.Next(ctx); err != nil {
			return output, err
		}
		d := step("d")
		if err := take(b, d, c); err != nil {
			return output, err
		}
		if _, err := hook.Next(ctx); err != nil {
			return output, err
		}
		return output, take(step("e"), step("f"))
	})
	if want := []string{"a", "Failed to serialize step arguments", "b", "d", "c", "e", "f"}; !slices.Equal(output.Values, want) {
		t.Fatalf("values = %q, want %q", output.Values, want)
	}
	if want := []int32{3, 4, 6}; !slices.Equal(counts, want) {
		t.Fatalf("inputs encoded by each delivery's end = %v, want %v", counts, want)
	}
	if created := createdSteps(t, events); created != 7 {
		t.Fatalf("steps created = %d, want 7", created)
	}
}

// The Workflow SDK runs the serializer of a step's argument on every
// replay (serializeArgsAtCallSite in packages/core/src/step.ts).
func TestReplayRunsTheMarshalerOfAStepsInput(t *testing.T) {
	var encoded atomic.Int32
	output, _, counts := runReplayed(t, 1, &encoded, func(ctx context.Context, input replayedStepsInput) (replayedStepsOutput, error) {
		hook := workflow.CreateHook[int](ctx, workflow.HookOptions{Token: input.Token})
		value, err := workflow.Step(ctx, echoCounted, countedText{Text: "a", encoded: &encoded})
		if err != nil {
			return replayedStepsOutput{}, err
		}
		_, err = hook.Next(ctx)
		return replayedStepsOutput{Values: []string{value}}, err
	})
	if !slices.Equal(output.Values, []string{"a"}) || !slices.Equal(counts, []int32{1, 2}) {
		t.Fatalf("values = %q, encodings = %v, want a, encoded by both deliveries", output.Values, counts)
	}
}

// A marshaler inside an input that draws from the run's seed moves the
// step's ID. The replay finds the step under the ID it was recorded with.
func TestReplayFindsStepsWhoseInputDrawsFromTheSeed(t *testing.T) {
	var encoded atomic.Int32
	output, events, _ := runReplayed(t, 1, &encoded, func(ctx context.Context, input replayedStepsInput) (replayedStepsOutput, error) {
		var output replayedStepsOutput
		hook := workflow.CreateHook[int](ctx, workflow.HookOptions{Token: input.Token})
		for _, text := range []string{"a", "b", "c"} {
			held := holder{countedText{Text: text}}
			if text == "b" {
				held.Held.onEncode = func() { workflow.RandomUUID(ctx) }
			}
			value, err := workflow.Step(ctx, echoHolder, held)
			if err != nil {
				return output, err
			}
			output.Values = append(output.Values, value)
		}
		_, err := hook.Next(ctx)
		return output, err
	})
	if !slices.Equal(output.Values, []string{"a", "b", "c"}) {
		t.Fatalf("values = %q, want a, b, c", output.Values)
	}
	if created := createdSteps(t, events); created != 3 {
		t.Fatalf("steps created = %d, want 3", created)
	}
}
