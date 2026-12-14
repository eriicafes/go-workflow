package core_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/testworld"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

type startTracedInput struct{}

func (startTracedInput) Workflow(tracedStepOutput) {}

// startTracedStep fails unless its context carries its run and workflow as
// baggage.
func startTracedStep(ctx context.Context, _ int) (int, error) {
	bag, metadata := baggage.FromContext(ctx), workflow.GetWorkflowMetadata(ctx)
	if bag.Member("workflow.run_id").Value() != metadata.RunID || bag.Member("workflow.name").Value() != metadata.Name {
		return 0, workflow.FatalError(fmt.Errorf("baggage = %v, want run %s of %s", bag, metadata.RunID, metadata.Name))
	}
	return 0, nil
}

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
	// The workflow function replays in a workflow.run span, and its step
	// runs under it.
	step := spanNamed(t, spans, "step.execute startTracedStep")
	replay, ok := spanWithID(spans, step.Parent.SpanID())
	if !ok || replay.Name != "workflow.run startTracedInput" || !hasSpanID(executes, replay.Parent.SpanID()) {
		t.Fatalf("step.execute parent = %+v, want a workflow.run span under a workflow.execute span", replay)
	}
	if attributes := spanAttributes(replay); attributes["workflow.run.id"].AsString() != runID || attributes["workflow.execution.mode"].AsString() != "replay" {
		t.Fatalf("workflow.run attributes = %v", replay.Attributes)
	}
	// Start queues the run's first delivery in a queue.publish span.
	var published bool
	for _, publish := range spansNamed(spans, "queue.publish") {
		if publish.SpanKind != trace.SpanKindProducer || spanAttributes(publish)["messaging.operation.type"].AsString() != "publish" {
			t.Fatalf("queue.publish = %+v", publish)
		}
		published = published || publish.Parent.SpanID() == start.SpanContext.SpanID()
	}
	if !published {
		t.Fatal("no queue.publish span under workflow.start")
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
	replay, ok := spanWithID(spans, step.Parent.SpanID())
	if step.SpanContext.TraceID() != starter.TraceID() || !ok || !hasSpanID(executes, replay.Parent.SpanID()) {
		t.Fatalf("step.execute = %+v, want it in the run's trace under a delivery's workflow.run span", step)
	}
}

type chainedTracedInput struct{}

func (chainedTracedInput) Workflow(tracedStepOutput) {}

var chainedTracedAttempts atomic.Int32

// chainedTracedStep fails its first attempt, so its retry is sent as a
// delivery of its own.
func chainedTracedStep(context.Context, int) (int, error) {
	if chainedTracedAttempts.Add(1) == 1 {
		return 0, workflow.RetryableError(errors.New("try again"), time.Millisecond)
	}
	return 0, nil
}

func TestContinuousTraceModeChainsEachDeliveryUnderTheOneThatSentIt(t *testing.T) {
	t.Setenv("WORKFLOW_TRACE_MODE", "continuous")
	exporter := tracetest.NewInMemoryExporter()
	previousProvider, previousPropagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	defer func() {
		otel.SetTracerProvider(previousProvider)
		otel.SetTextMapPropagator(previousPropagator)
	}()
	chainedTracedAttempts.Store(0)
	world := testworld.New(worlds.Runners(workflow.Use(func(ctx context.Context, _ chainedTracedInput) (tracedStepOutput, error) {
		_, err := workflow.Step(ctx, chainedTracedStep, 1)
		return tracedStepOutput{}, err
	})))
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
	defer cancel()
	starter := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{9}, SpanID: trace.SpanID{10}, TraceFlags: trace.FlagsSampled, Remote: true})
	run, err := workflow.Start(trace.ContextWithRemoteSpanContext(ctx, starter), chainedTracedInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		spans := exporter.GetSpans()
		start := spanNamed(t, spans, "workflow.start chainedTracedInput")
		executes := spansNamed(spans, "workflow.execute chainedTracedInput")
		if len(executes) < 2 || len(spansNamed(spans, "step.execute chainedTracedStep")) < 2 {
			continue
		}
		// Each delivery is in the run's trace. The first is a child of the
		// run's start, and a later one descends from the delivery that sent
		// it.
		var first, chained bool
		for _, execute := range executes {
			if execute.SpanContext.TraceID() != starter.TraceID() {
				t.Fatalf("workflow.execute = %+v, want it in the run's trace", execute)
			}
			sender, ok := enclosingSpan(spans, execute, "workflow.execute chainedTracedInput")
			first = first || execute.Parent.SpanID() == start.SpanContext.SpanID()
			chained = chained || (ok && sender.SpanContext.SpanID() != execute.SpanContext.SpanID())
		}
		if !first || !chained {
			t.Fatalf("workflow.execute spans = %+v, want the first under workflow.start and a later one under an earlier delivery", executes)
		}
		return
	}
	t.Fatalf("the run's deliveries did not end their spans: %v", exporter.GetSpans())
}

type suspendedTracedInput struct{}

func (suspendedTracedInput) Workflow(tracedStepOutput) {}

func TestWorkflowRunSpanRecordsASuspendedReplay(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter)))
	defer otel.SetTracerProvider(previous)
	world := testworld.New(worlds.Runners(workflow.Use(func(ctx context.Context, _ suspendedTracedInput) (tracedStepOutput, error) {
		_, err := workflow.CreateHook[string](ctx).Next(ctx)
		return tracedStepOutput{}, err
	})))
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
	defer cancel()
	if _, err := workflow.Start(ctx, suspendedTracedInput{}); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		for _, replay := range spansNamed(exporter.GetSpans(), "workflow.run suspendedTracedInput") {
			if spanAttributes(replay)["workflow.suspension.state"].AsString() == "suspended" {
				if replay.Status.Code == codes.Error {
					t.Fatalf("suspended workflow.run status = %v", replay.Status)
				}
				return
			}
		}
	}
	t.Fatalf("no suspended workflow.run span in %v", exporter.GetSpans())
}

type failingTracedInput struct{}

func (failingTracedInput) Workflow(tracedStepOutput) {}

func TestWorkflowRunSpanRecordsAFailedWorkflow(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter)))
	defer otel.SetTracerProvider(previous)
	world := testworld.New(worlds.Runners(workflow.Use(func(context.Context, failingTracedInput) (tracedStepOutput, error) {
		return tracedStepOutput{}, workflow.FatalError(errors.New("boom"))
	})))
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, failingTracedInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err == nil {
		t.Fatal("expected the run to fail")
	}
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		for _, replay := range spansNamed(exporter.GetSpans(), "workflow.run failingTracedInput") {
			if replay.Status.Code == codes.Error && replay.Status.Description == "boom" {
				return
			}
		}
	}
	t.Fatalf("no failed workflow.run span in %v", exporter.GetSpans())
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
			if replay, ok := spanWithID(spans, step.Parent.SpanID()); ok && hasSpanID(spansNamed(spans, "workflow.execute startTracedInput"), replay.Parent.SpanID()) {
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
	_, ok := spanWithID(spans, id)
	return ok
}

// enclosingSpan returns the nearest ancestor of span named name.
func enclosingSpan(spans []tracetest.SpanStub, span tracetest.SpanStub, name string) (tracetest.SpanStub, bool) {
	for {
		parent, ok := spanWithID(spans, span.Parent.SpanID())
		if !ok {
			return tracetest.SpanStub{}, false
		}
		if parent.Name == name {
			return parent, true
		}
		span = parent
	}
}

func spanWithID(spans []tracetest.SpanStub, id trace.SpanID) (tracetest.SpanStub, bool) {
	for _, span := range spans {
		if span.SpanContext.SpanID() == id {
			return span, true
		}
	}
	return tracetest.SpanStub{}, false
}

func spanAttributes(span tracetest.SpanStub) map[attribute.Key]attribute.Value {
	attributes := map[attribute.Key]attribute.Value{}
	for _, kv := range span.Attributes {
		attributes[kv.Key] = kv.Value
	}
	return attributes
}
