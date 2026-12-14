package core

import (
	"context"
	"errors"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// deliverySpan is the workflow.execute span of a delivery.
type deliverySpan struct {
	span trace.Span
	mode worlds.TraceMode
	// linked reports that the span is linked to, or in continuous mode a
	// child of, the trace the run was started in.
	linked bool
	// traced reports that the delivery's run is recorded on the span.
	traced bool
}

type deliverySpanKey struct{}

// startDeliverySpan starts the workflow.execute span of the delivery input,
// a consumer span, as the Workflow SDK records each queue delivery. How it
// relates to the trace the run was started in follows the trace mode of
// WORKFLOW_TRACE_MODE: in linked mode the span is a child of the span in ctx
// and links to that trace once the run is read. In continuous mode its parent
// is the trace context the delivery was sent in, so deliveries chain into one
// trace, and the span links to the span in ctx. A delivery sent without one,
// such as a World's recovery, falls back to the trace the run was started in,
// read from the delivery's run creation or the run.
func (r *Runtime) startDeliverySpan(ctx context.Context, input worlds.QueueInput) (context.Context, *deliverySpan) {
	delivery := &deliverySpan{mode: worlds.TraceModeFromEnv()}
	name := input.WorkflowName
	if name == "" && input.RunInput != nil {
		name = input.RunInput.WorkflowName
	}
	options := []trace.SpanStartOption{trace.WithSpanKind(trace.SpanKindConsumer)}
	parent := ctx
	if delivery.mode == worlds.TraceContinuous {
		carrier := input.TraceCarrier
		if _, ok := worlds.TraceCarrierLink(carrier); !ok {
			carrier = r.runTraceCarrier(ctx, input, &name)
		}
		if local := trace.SpanContextFromContext(ctx); local.IsValid() {
			options = append(options, trace.WithLinks(trace.Link{SpanContext: local}))
		}
		if _, ok := worlds.TraceCarrierLink(carrier); ok {
			parent = worlds.ExtractTraceCarrier(ctx, carrier)
			delivery.linked = true
		}
	}
	attributes := []attribute.KeyValue{
		attribute.String("workflow.operation", "execute_v2"),
		attribute.String("messaging.operation.type", "process"),
		attribute.String("workflow.run.id", string(input.RunID)),
		attribute.String("workflow.trace.mode", string(delivery.mode)),
		attribute.Int("workflow.delivery.attempt", input.Attempt),
	}
	if name != "" {
		attributes = append(attributes, attribute.String("workflow.name", name))
	}
	if input.QueueName != "" {
		attributes = append(attributes, attribute.String("messaging.destination.name", input.QueueName))
	}
	if input.MessageID != "" {
		attributes = append(attributes, attribute.String("messaging.message.id", input.MessageID))
	}
	if input.DeliveryCount > 0 {
		attributes = append(attributes, attribute.Int("workflow.delivery.count", input.DeliveryCount))
	}
	if !input.CreatedAt.IsZero() {
		attributes = append(attributes, attribute.Int64("workflow.queue.overhead_ms", time.Since(input.CreatedAt).Milliseconds()))
	}
	if delivery.mode == worlds.TraceContinuous {
		attributes = append(attributes, attribute.Bool("workflow.trace.propagated", delivery.linked))
	}
	// The delivery's run and workflow travel as baggage, as the Workflow SDK
	// sets them, after any trace context read into parent.
	bag := baggage.FromContext(parent)
	members := []baggage.Member{}
	if member, err := baggage.NewMemberRaw("workflow.run_id", string(input.RunID)); err == nil {
		members = append(members, member)
	}
	if member, err := baggage.NewMemberRaw("workflow.name", name); err == nil && name != "" {
		members = append(members, member)
	}
	for _, member := range members {
		if next, err := bag.SetMember(member); err == nil {
			bag = next
		}
	}
	parent = baggage.ContextWithBaggage(parent, bag)
	spanName := "workflow.execute"
	if name != "" {
		spanName += " " + worlds.DisplayName(name)
	}
	ctx, delivery.span = worlds.Tracer().Start(parent, spanName, append(options, trace.WithAttributes(attributes...))...)
	return context.WithValue(ctx, deliverySpanKey{}, delivery), delivery
}

// runTraceCarrier returns the trace context the run of the delivery input was
// started in, from its run creation or the run, and sets *name to the run's
// workflow when it is empty.
func (r *Runtime) runTraceCarrier(ctx context.Context, input worlds.QueueInput, name *string) map[string]string {
	if input.RunInput != nil {
		return worlds.ExecutionTraceCarrier(input.RunInput.ExecutionContext)
	}
	run, err := r.world.RunsGet(ctx, worlds.RunsGetInput{RunID: input.RunID, ResolveData: worlds.ResolveDataNone})
	if err != nil {
		return nil
	}
	if *name == "" {
		*name = run.WorkflowName
	}
	return worlds.ExecutionTraceCarrier(run.ExecutionContext)
}

// end ends the delivery's span. A Redelivery is not recorded as an error.
func (delivery *deliverySpan) end(err error) {
	if _, ok := worlds.RedeliveryOf(err); ok {
		err = nil
	}
	worlds.EndSpan(delivery.span, err)
}

// traceRun records run, the run of the delivery ctx belongs to, on the
// delivery's span once, and in linked mode links the span to the trace the
// run was started in.
func traceRun(ctx context.Context, run worlds.Run) {
	delivery, ok := ctx.Value(deliverySpanKey{}).(*deliverySpan)
	if !ok || delivery.traced {
		return
	}
	delivery.traced = true
	delivery.span.SetAttributes(
		attribute.String("workflow.name", run.WorkflowName),
		attribute.Int("workflow.run.spec_version", run.SpecVersion),
	)
	if delivery.mode != worlds.TraceLinked {
		return
	}
	link, ok := worlds.TraceCarrierLink(worlds.ExecutionTraceCarrier(run.ExecutionContext))
	delivery.span.SetAttributes(attribute.Bool("workflow.trace.propagated", ok))
	if ok {
		delivery.span.AddLink(link)
		delivery.linked = true
	}
}

// recordStepExecutionDuration records elapsed, how long a step attempt's code
// ran, in the Workflow SDK's workflow.step.execute.duration histogram, in
// milliseconds, with the attempt's workflow.step.status: "error" when its code
// returned err, "ok" otherwise.
func recordStepExecutionDuration(ctx context.Context, elapsed time.Duration, err error) {
	histogram, histogramErr := worlds.Meter().Float64Histogram("workflow.step.execute.duration",
		metric.WithDescription("Duration of user step execution"),
		metric.WithUnit("ms"),
	)
	if histogramErr != nil {
		return
	}
	status := "ok"
	if err != nil {
		status = "error"
	}
	histogram.Record(ctx, float64(elapsed)/float64(time.Millisecond), metric.WithAttributes(attribute.String("workflow.step.status", status)))
}

// startWorkflowRunSpan starts the workflow.run span of a replay of the
// workflow function of the execution in ctx.
func startWorkflowRunSpan(ctx context.Context) (context.Context, trace.Span) {
	execution, ok := ExecutionFromContext(ctx)
	if !ok {
		return ctx, trace.SpanFromContext(ctx)
	}
	run := execution.Run()
	return worlds.Tracer().Start(ctx, "workflow.run "+worlds.DisplayName(run.WorkflowName), trace.WithAttributes(
		attribute.String("workflow.name", run.WorkflowName),
		attribute.String("workflow.run.id", string(run.RunID)),
		attribute.String("workflow.run.status", string(run.Status)),
		attribute.Int("workflow.events.count", len(execution.events)),
		attribute.String("workflow.execution.mode", "replay"),
	))
}

// endWorkflowRunSpan ends span, the workflow.run span of the execution in
// ctx, whose workflow function returned err. A replay that suspended records
// the steps and waits it left to run, and a workflow function that failed
// records its error. The runtime's own stops, which end the replay through
// Execution.exit, are not errors.
func endWorkflowRunSpan(ctx context.Context, span trace.Span, err error) {
	execution, ok := ExecutionFromContext(ctx)
	if !ok {
		return
	}
	if errors.Is(err, errReplaySuspended) {
		span.SetAttributes(
			attribute.String("workflow.suspension.state", "suspended"),
			attribute.Int("workflow.suspension.step_count", len(execution.pending)),
			attribute.Int("workflow.suspension.wait_count", len(execution.pendingWaits)),
		)
	}
	if err != nil && execution.exitCause == nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}
