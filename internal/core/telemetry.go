package core

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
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

// traceRun records run, the run of the delivery ctx belongs to, read by a
// World call of the core, on the delivery's span once, and in linked mode
// links the span to the trace the run was started in.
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
// workflow function on activation.
func startWorkflowRunSpan(ctx context.Context, activation protocol.Activation) (context.Context, trace.Span) {
	run := activation.Run
	return worlds.Tracer().Start(ctx, "workflow.run "+worlds.DisplayName(run.WorkflowName), trace.WithAttributes(
		attribute.String("workflow.name", run.WorkflowName),
		attribute.String("workflow.run.id", string(run.RunID)),
		attribute.String("workflow.run.status", string(worlds.StatusRunning)),
		attribute.Int("workflow.jobs.count", len(activation.Jobs)),
		attribute.String("workflow.execution.mode", "replay"),
	))
}

// endWorkflowRunSpan ends span, the workflow.run span of execution, whose
// workflow function returned err. A replay that suspended records it, and a
// workflow function that failed records its error. The runtime's own stops,
// which end the replay through Execution.exit, are not errors.
func endWorkflowRunSpan(span trace.Span, execution *Execution, err error) {
	switch {
	case errors.Is(err, errReplaySuspended):
		span.SetAttributes(attribute.String("workflow.suspension.state", "suspended"))
	case errors.Is(err, errReplayStopped), errors.As(err, new(deliveryError)):
	case err != nil && execution.exitCause == nil:
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}

// startStepSpan starts the step.execute span of a step attempt, as a child
// of the span in ctx: for a step the delivery's flow scheduled, the span of
// the context it was scheduled with, and otherwise the delivery's
// workflow.execute span.
func startStepSpan(ctx context.Context, invocation protocol.StepInvocation) (context.Context, trace.Span) {
	return worlds.Tracer().Start(ctx, "step.execute "+worlds.DisplayName(invocation.StepName), trace.WithAttributes(
		attribute.String("step.name", invocation.StepName),
		attribute.String("workflow.name", invocation.Run.WorkflowName),
		attribute.String("workflow.run.id", string(invocation.Run.RunID)),
		attribute.String("step.id", string(invocation.StepID)),
		attribute.Int("step.attempt", int(invocation.Attempt)),
		attribute.Int("step.max_retries", max(int(invocation.MaxAttempts)-1, 0)),
		attribute.String("step.status", "running"),
	))
}

// runTraced runs the step's code in a step.execute span, and records how
// long it ran in the workflow.step.execute.duration histogram.
func runTraced(ctx context.Context, run func(context.Context) ([]byte, error)) ([]byte, error) {
	ctx, code := worlds.Tracer().Start(ctx, "step.execute")
	started := time.Now()
	output, err := run(ctx)
	elapsed := time.Since(started)
	worlds.EndSpan(code, err)
	recordStepExecutionDuration(ctx, elapsed, err)
	return output, err
}

// traceStepOutcome records the outcome of a step attempt on span, its
// step.execute span, as the Workflow SDK does: completed when cause is nil;
// otherwise the error cause, and either the retry due at retryAfter, or the
// step's failure, as fatal or with its retries exhausted.
func traceStepOutcome(span trace.Span, invocation protocol.StepInvocation, cause error, retryAfter *time.Time) {
	if cause == nil {
		span.SetAttributes(attribute.String("step.status", "completed"))
		return
	}
	fatal := worlds.IsFatal(cause)
	category := "transient"
	if fatal {
		category = "fatal"
	} else if errors.As(cause, new(worlds.RetryableError)) {
		category = "retryable"
	}
	name := errorName(cause)
	span.SetAttributes(
		attribute.String("step.error.name", name),
		attribute.String("step.error.message", cause.Error()),
		attribute.String("error.type", name),
		attribute.String("error.category", category),
		attribute.Bool("error.retryable", !fatal),
	)
	span.RecordError(cause)
	span.SetStatus(codes.Error, cause.Error())
	switch {
	case fatal:
		span.SetAttributes(attribute.String("step.status", "failed"), attribute.Bool("step.fatal_error", true))
	case invocation.Attempt >= invocation.MaxAttempts:
		span.SetAttributes(attribute.String("step.status", "failed"), attribute.Bool("step.retry.exhausted", true))
	default:
		seconds := int64(1)
		if retryAfter != nil {
			seconds = max(1, int64(math.Ceil(time.Until(*retryAfter).Seconds())))
		}
		span.SetAttributes(attribute.Int64("step.retry.timeout_seconds", seconds), attribute.Bool("step.retry.will_retry", true))
	}
}

// errorName returns the name err is recorded with: its name property, or its
// JavaScript type, or Error.
func errorName(err error) string {
	recorded := worlds.NewError(err)
	switch {
	case recorded.Name != "":
		return recorded.Name
	case recorded.Type != "":
		return recorded.Type
	}
	return "Error"
}
