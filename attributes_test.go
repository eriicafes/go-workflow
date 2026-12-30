package workflow_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

type attributesInput struct{}
type attributesOutput struct {
	Reserved bool
	Nil      bool
}

func (attributesInput) Workflow(attributesOutput) {}

func tagFromStep(ctx context.Context, value string) (struct{}, error) {
	return struct{}{}, workflow.SetAttributes(ctx, map[string]*string{"step": &value})
}

func TestSetAttributesRecordsWritesInWorkflowAndStepContext(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ attributesInput) (attributesOutput, error) {
		if err := workflow.SetAttributes(ctx, map[string]*string{"phase": new("init"), "order": new("ord_1")}); err != nil {
			return attributesOutput{}, err
		}
		if _, err := workflow.Step(ctx, tagFromStep, "tagged"); err != nil {
			return attributesOutput{}, err
		}
		if err := workflow.SetAttributes(ctx, map[string]*string{"phase": new("done"), "order": nil}); err != nil {
			return attributesOutput{}, err
		}
		err := workflow.SetAttributes(ctx, map[string]*string{"$internal": new("x")})
		nilErr := workflow.SetAttributes(ctx, nil)
		return attributesOutput{
			Reserved: errors.Is(err, worlds.ErrAttributeInvalid) && strings.Contains(err.Error(), "allowReservedAttributes"),
			Nil:      errors.As(nilErr, new(worlds.FatalError)) && nilErr.Error() == "workflow: SetAttributes requires a mapping, got nil",
		}, nil
	})
	workflow.RegisterStep(registry, tagFromStep)
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, attributesInput{})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !output.Reserved {
		t.Fatal("a reserved key without AllowReservedAttributes was accepted")
	}
	if !output.Nil {
		t.Fatal("a nil attribute map did not return a FatalError")
	}
	stored, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: worlds.RunID(run.ID())})
	if err != nil {
		t.Fatal(err)
	}
	if len(stored.Attributes) != 2 || stored.Attributes["phase"] != "done" || stored.Attributes["step"] != "tagged" {
		t.Fatalf("attributes = %v", stored.Attributes)
	}
	events, err := world.EventsList(ctx, worlds.EventsListInput{RunID: worlds.RunID(run.ID())})
	if err != nil {
		t.Fatal(err)
	}
	var writes []string
	for _, event := range events.Data {
		if event.EventType != worlds.EventTypeAttrSet {
			continue
		}
		var data protocol.AttrSetData
		if err := protocol.Unmarshal(event.Data, &data); err != nil {
			t.Fatal(err)
		}
		keys := make([]string, len(data.Changes))
		for index, change := range data.Changes {
			keys[index] = change.Key
		}
		switch data.Writer.Type {
		case worlds.AttributeWriterWorkflow:
			// Workflow writes carry a drawn ID, with changes in key order.
			if !strings.HasPrefix(event.CorrelationID, "attr_") {
				t.Fatalf("workflow write correlation ID = %q", event.CorrelationID)
			}
		case worlds.AttributeWriterStep:
			if event.CorrelationID != "" || data.Writer.StepID == nil || data.Writer.Attempt == nil || *data.Writer.Attempt != 1 {
				t.Fatalf("step write = %+v correlation %q", data, event.CorrelationID)
			}
		}
		writes = append(writes, data.Writer.Type+":"+strings.Join(keys, ","))
	}
	if strings.Join(writes, " ") != "workflow:order,phase step:step workflow:order,phase" {
		t.Fatalf("attribute writes = %v", writes)
	}
	if err := workflow.SetAttributes(ctx, map[string]*string{"a": new("b")}); !errors.Is(err, workflow.ErrNoWorkflow) {
		t.Fatalf("SetAttributes outside a run = %v, want ErrNoWorkflow", err)
	}
}

// A World may correlate a step's attribute write with the run, as the Vercel
// backend does. Replay does not take that write for one of the workflow's own.
func TestStepAttributeWriteCorrelatedWithTheRunReplays(t *testing.T) {
	var world *testsupport.AppendOnlyWorld
	writeAsRun := func(ctx context.Context, _ struct{}) (struct{}, error) {
		step := workflow.GetStepMetadata(ctx)
		runID := worlds.RunID(workflow.GetWorkflowMetadata(ctx).RunID)
		data, err := protocol.Marshal(protocol.AttrSetData{Changes: []protocol.AttributeChange{{Key: "phase", Value: new("step")}}, Writer: protocol.AttributeWriter{Type: worlds.AttributeWriterStep, StepID: new(protocol.StepID(step.ID)), Attempt: new(uint32(step.Attempt))}})
		if err != nil {
			return struct{}{}, err
		}
		_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeAttrSet, CorrelationID: string(runID), Data: data}})
		return struct{}{}, err
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ attributesInput) (attributesOutput, error) {
		_, err := workflow.Step(ctx, writeAsRun, struct{}{})
		if err != nil {
			return attributesOutput{}, err
		}
		// A second step makes the run replay past the attribute write.
		_, err = workflow.Step(ctx, tagFromStep, "after")
		return attributesOutput{}, err
	})
	workflow.RegisterStep(registry, writeAsRun)
	workflow.RegisterStep(registry, tagFromStep)
	world = testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, attributesInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err != nil {
		t.Fatalf("run failed: %v", err)
	}
}

func TestSetAttributesPastTheRunLimitFailsTheRun(t *testing.T) {
	batch := func(prefix string) map[string]*string {
		attributes := map[string]*string{}
		for index := range 40 {
			attributes[prefix+strconv.Itoa(index)] = new("x")
		}
		return attributes
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ attributesInput) (attributesOutput, error) {
		if err := workflow.SetAttributes(ctx, batch("a")); err != nil {
			return attributesOutput{}, err
		}
		// Each write is within the limit, and only the World can tell that
		// together they pass it.
		return attributesOutput{}, workflow.SetAttributes(ctx, batch("b"))
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, attributesInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err == nil || !strings.Contains(err.Error(), "failed World validation") {
		t.Fatalf("run = %v, want it failed by the World's refusal", err)
	}
	stored, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: worlds.RunID(run.ID())})
	if err != nil || stored.Status != worlds.StatusFailed || stored.ErrorCode != "USER_ERROR" {
		t.Fatalf("run = %+v, %v, want a failed run with USER_ERROR", stored, err)
	}
}
