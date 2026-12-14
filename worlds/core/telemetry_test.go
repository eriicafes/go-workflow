package core_test

import (
	"context"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/testworld"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

type startTracedInput struct{}

func (startTracedInput) Workflow(tracedStepOutput) {}

func startTracedStep(context.Context, int) (int, error) { return 0, nil }

func TestDeliverySpansLinkToTheTraceTheRunWasStartedIn(t *testing.T) {
	spans, starter, runID := runTracedWorkflow(t)
	start := spanNamed(t, spans, "workflow.start startTracedInput")
	if start.Parent.SpanID() != starter.SpanID() || start.SpanContext.TraceID() != starter.TraceID() {
		t.Fatalf("workflow.start parent = %v, want the caller's span", start.Parent)
	}
	executes := spansNamed(spans, "workflow.execute startTracedInput")
	if len(executes) == 0 {
		t.Fatal("no workflow.execute spans")
	}
	for _, execute := range executes {
		// Each delivery is its own trace, linked to the run's start.
		if execute.SpanKind != trace.SpanKindConsumer || execute.Parent.IsValid() || execute.SpanContext.TraceID() == starter.TraceID() {
			t.Fatalf("workflow.execute = %+v", execute)
		}
		if len(execute.Links) != 1 || execute.Links[0].SpanContext.SpanID() != start.SpanContext.SpanID() {
			t.Fatalf("workflow.execute links = %+v, want the workflow.start span", execute.Links)
		}
		attributes := spanAttributes(execute)
		if attributes["workflow.trace.mode"].AsString() != "linked" || !attributes["workflow.trace.propagated"].AsBool() || attributes["workflow.run.id"].AsString() != runID || attributes["workflow.operation"].AsString() != "execute_v2" {
			t.Fatalf("workflow.execute attributes = %v", execute.Attributes)
		}
	}
	step := spanNamed(t, spans, "step.execute startTracedStep")
	if !hasSpanID(executes, step.Parent.SpanID()) {
		t.Fatalf("step.execute parent = %v, want a workflow.execute span", step.Parent)
	}
	code := spanNamed(t, spans, "step.execute")
	if code.Parent.SpanID() != step.SpanContext.SpanID() {
		t.Fatalf("step code span parent = %v, want the step's span", code.Parent)
	}
}

func TestContinuousTraceModeParentsDeliverySpansUnderTheRunsStart(t *testing.T) {
	t.Setenv("WORKFLOW_TRACE_MODE", "continuous")
	spans, starter, _ := runTracedWorkflow(t)
	start := spanNamed(t, spans, "workflow.start startTracedInput")
	executes := spansNamed(spans, "workflow.execute startTracedInput")
	if len(executes) == 0 {
		t.Fatal("no workflow.execute spans")
	}
	for _, execute := range executes {
		if execute.Parent.SpanID() != start.SpanContext.SpanID() || execute.SpanContext.TraceID() != starter.TraceID() || len(execute.Links) != 0 {
			t.Fatalf("workflow.execute = %+v, want a child of the workflow.start span", execute)
		}
		attributes := spanAttributes(execute)
		if attributes["workflow.trace.mode"].AsString() != "continuous" || !attributes["workflow.trace.propagated"].AsBool() {
			t.Fatalf("workflow.execute attributes = %v", execute.Attributes)
		}
	}
	step := spanNamed(t, spans, "step.execute startTracedStep")
	if step.SpanContext.TraceID() != starter.TraceID() || !hasSpanID(executes, step.Parent.SpanID()) {
		t.Fatalf("step.execute = %+v, want it in the run's trace under a workflow.execute span", step)
	}
}

func TestStepExecutionDurationIsRecordedPerAttemptWithItsStatus(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	defer otel.SetMeterProvider(previous)

	world := testworld.New(worlds.Runners(
		workflow.Use(func(ctx context.Context, _ startTracedInput) (tracedStepOutput, error) {
			_, err := workflow.Step(ctx, startTracedStep, 1)
			return tracedStepOutput{}, err
		}),
		workflow.Use(func(ctx context.Context, _ tracedStepInput) (tracedStepOutput, error) {
			_, err := workflow.Step(ctx, tracedStep, 1, workflow.StepOptions{MaxRetries: 1})
			return tracedStepOutput{}, err
		}),
	))
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
	defer cancel()
	ok, err := workflow.Start(ctx, startTracedInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ok.Value(ctx); err != nil {
		t.Fatal(err)
	}
	failing, err := workflow.Start(ctx, tracedStepInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := failing.Value(ctx); err == nil {
		t.Fatal("expected the step to fail")
	}

	var collected metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &collected); err != nil {
		t.Fatal(err)
	}
	counts := map[string]uint64{}
	for _, scope := range collected.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "workflow.step.execute.duration" {
				continue
			}
			if m.Unit != "ms" {
				t.Fatalf("unit = %q", m.Unit)
			}
			for _, point := range m.Data.(metricdata.Histogram[float64]).DataPoints {
				status, _ := point.Attributes.Value("workflow.step.status")
				counts[status.AsString()] += point.Count
			}
		}
	}
	// One attempt succeeded, and the failing step's two attempts failed.
	if counts["ok"] != 1 || counts["error"] != 2 || len(counts) != 2 {
		t.Fatalf("step durations by status = %v", counts)
	}
}

// runTracedWorkflow runs a startTracedInput workflow started in a remote
// span, and returns the spans it recorded, that span and the run's ID.
func runTracedWorkflow(t *testing.T) ([]tracetest.SpanStub, trace.SpanContext, string) {
	t.Helper()
	exporter := tracetest.NewInMemoryExporter()
	previousProvider, previousPropagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(previousProvider)
		otel.SetTextMapPropagator(previousPropagator)
	})
	starter := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{7}, SpanID: trace.SpanID{8}, TraceFlags: trace.FlagsSampled, Remote: true})
	world := testworld.New(worlds.Runners(workflow.Use(func(ctx context.Context, _ startTracedInput) (tracedStepOutput, error) {
		_, err := workflow.Step(ctx, startTracedStep, 1)
		return tracedStepOutput{}, err
	})))
	t.Cleanup(world.Close)
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
	defer cancel()
	run, err := workflow.Start(trace.ContextWithRemoteSpanContext(ctx, starter), startTracedInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err != nil {
		t.Fatal(err)
	}
	// The run's result is readable before the delivery that recorded it
	// ends its span.
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		spans := exporter.GetSpans()
		for _, step := range spansNamed(spans, "step.execute startTracedStep") {
			if hasSpanID(spansNamed(spans, "workflow.execute startTracedInput"), step.Parent.SpanID()) {
				return spans, starter, run.ID()
			}
		}
	}
	t.Fatal("the delivery that ran the step did not end its span")
	return nil, starter, ""
}

func spansNamed(spans []tracetest.SpanStub, name string) []tracetest.SpanStub {
	var named []tracetest.SpanStub
	for _, span := range spans {
		if span.Name == name {
			named = append(named, span)
		}
	}
	return named
}

func spanNamed(t *testing.T, spans []tracetest.SpanStub, name string) tracetest.SpanStub {
	t.Helper()
	named := spansNamed(spans, name)
	if len(named) != 1 {
		t.Fatalf("%d spans named %q in %d spans", len(named), name, len(spans))
	}
	return named[0]
}

func hasSpanID(spans []tracetest.SpanStub, id trace.SpanID) bool {
	for _, span := range spans {
		if span.SpanContext.SpanID() == id {
			return true
		}
	}
	return false
}

func spanAttributes(span tracetest.SpanStub) map[attribute.Key]attribute.Value {
	attributes := map[attribute.Key]attribute.Value{}
	for _, kv := range span.Attributes {
		attributes[kv.Key] = kv.Value
	}
	return attributes
}
