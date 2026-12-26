package runtime

import (
	"context"
	"errors"
	"math"
	"sort"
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
	mode TraceMode
	// linked reports that the span is linked to, or in continuous mode a
	// child of, the trace the run was started in.
	linked bool
	// traced reports that the delivery's run is recorded on the span.
	traced bool
}

type deliverySpanKey struct{}

// startDeliverySpan starts the workflow.execute consumer span of the delivery
// of message, as the Workflow SDK records each queue delivery. In linked trace mode
// the span is a child of the span in ctx and links to the trace the run was
// started in once the run is read. In continuous mode its parent is the trace
// context the delivery was sent in, so deliveries chain into one trace, and the
// span links to the span in ctx. A delivery sent without one falls back to the
// trace the run was started in.
func (r *Runtime) startDeliverySpan(ctx context.Context, message worlds.QueuePayload, meta worlds.QueueMeta) (context.Context, *deliverySpan) {
	delivery := &deliverySpan{mode: TraceModeFromEnv()}
	name, _ := worlds.QueueWorkflowName(meta.QueueName)
	invoke := message.WorkflowInvoke
	if invoke == nil {
		invoke = &worlds.WorkflowInvokePayload{}
	}
	if name == "" && invoke.RunInput != nil {
		name = invoke.RunInput.WorkflowName
	}
	options := []trace.SpanStartOption{trace.WithSpanKind(trace.SpanKindConsumer)}
	parent := ctx
	if delivery.mode == TraceContinuous {
		carrier := invoke.TraceCarrier
		if _, ok := TraceCarrierLink(carrier); !ok && invoke.RunID != "" {
			carrier = r.runTraceCarrier(ctx, invoke, &name)
		}
		if local := trace.SpanContextFromContext(ctx); local.IsValid() {
			options = append(options, trace.WithLinks(trace.Link{SpanContext: local}))
		}
		if _, ok := TraceCarrierLink(carrier); ok {
			parent = ExtractTraceCarrier(ctx, carrier)
			delivery.linked = true
		}
	}
	attributes := []attribute.KeyValue{
		attribute.String("workflow.operation", "execute_v2"),
		attribute.String("messaging.operation.type", "process"),
		attribute.String("workflow.run.id", string(invoke.RunID)),
		attribute.String("workflow.trace.mode", string(delivery.mode)),
		attribute.Int("workflow.delivery.attempt", meta.Attempt),
	}
	if name != "" {
		attributes = append(attributes, attribute.String("workflow.name", name))
	}
	if meta.QueueName != "" {
		attributes = append(attributes, attribute.String("messaging.destination.name", meta.QueueName))
	}
	if meta.MessageID != "" {
		attributes = append(attributes, attribute.String("messaging.message.id", meta.MessageID))
	}
	if meta.DeliveryCount > 0 {
		attributes = append(attributes, attribute.Int("workflow.delivery.count", meta.DeliveryCount))
	}
	if !meta.CreatedAt.IsZero() {
		attributes = append(attributes, attribute.Int64("workflow.queue.overhead_ms", time.Since(meta.CreatedAt).Milliseconds()))
	}
	if delivery.mode == TraceContinuous {
		attributes = append(attributes, attribute.Bool("workflow.trace.propagated", delivery.linked))
	}
	// The delivery's run and workflow travel as baggage, as the Workflow SDK
	// sets them, after any trace context read into parent.
	bag := baggage.FromContext(parent)
	members := []baggage.Member{}
	if member, err := baggage.NewMemberRaw("workflow.run_id", string(invoke.RunID)); err == nil {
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
	ctx, delivery.span = Tracer().Start(parent, spanName, append(options, trace.WithAttributes(attributes...))...)
	return context.WithValue(ctx, deliverySpanKey{}, delivery), delivery
}

// runTraceCarrier returns the trace context the run of message was started
// in, from its run creation or the run, and sets *name to the run's workflow
// when it is empty.
func (r *Runtime) runTraceCarrier(ctx context.Context, message *worlds.WorkflowInvokePayload, name *string) map[string]string {
	if message.RunInput != nil {
		return worlds.ExecutionTraceCarrier(message.RunInput.ExecutionContext)
	}
	run, err := r.world.RunsGet(ctx, worlds.RunsGetParams{RunID: message.RunID, ResolveData: worlds.ResolveDataNone})
	if err != nil {
		return nil
	}
	if *name == "" {
		*name = run.WorkflowName
	}
	return worlds.ExecutionTraceCarrier(run.ExecutionContext)
}

// lingered records how long the delivery lingered with nothing left to run,
// by what for, as the Workflow SDK's workflow.linger.*_ms attributes.
func (delivery *deliverySpan) lingered(times *protocol.LingerTimes) {
	if times == nil {
		return
	}
	delivery.span.SetAttributes(
		attribute.Int64("workflow.linger.wait_ms", int64(times.Wait)),
		attribute.Int64("workflow.linger.step_ms", int64(times.Step)),
		attribute.Int64("workflow.linger.hook_ms", int64(times.Hook)),
	)
}

// turbo records whether an orchestrator delivery took the turbo path, and
// the age of a first message too old for it, as the Workflow SDK's
// workflow.turbo and workflow.turbo_skipped_message_age_ms attributes.
func (delivery *deliverySpan) turbo(turbo bool, skippedMessageAgeMs *uint64) {
	delivery.span.SetAttributes(attribute.Bool("workflow.turbo", turbo))
	if skippedMessageAgeMs != nil {
		delivery.span.SetAttributes(attribute.Int64("workflow.turbo_skipped_message_age_ms", int64(*skippedMessageAgeMs)))
	}
}

// exit records why an orchestrator delivery ended early or restarted in
// place, and whether it handed its run to the next delivery, as the Workflow
// SDK's workflow.delivery.exit_reason and workflow.delivery.handoff
// attributes, when either is known.
func (delivery *deliverySpan) exit(reason *string, handoff bool) {
	if reason == nil && !handoff {
		return
	}
	if reason != nil {
		delivery.span.SetAttributes(attribute.String("workflow.delivery.exit_reason", *reason))
	}
	delivery.span.SetAttributes(attribute.Bool("workflow.delivery.handoff", handoff))
}

// end ends the delivery's span.
func (delivery *deliverySpan) end(err error) {
	worlds.EndSpan(delivery.span, err)
}

// traceRun records run once on the span of the delivery ctx belongs to, and
// in linked mode links the span to the trace the run was started in.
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
	if delivery.mode != TraceLinked {
		return
	}
	link, ok := TraceCarrierLink(worlds.ExecutionTraceCarrier(run.ExecutionContext))
	delivery.span.SetAttributes(attribute.Bool("workflow.trace.propagated", ok))
	if ok {
		delivery.span.AddLink(link)
		delivery.linked = true
	}
}

// recordStepExecutionDuration records elapsed in milliseconds in the Workflow
// SDK's workflow.step.execute.duration histogram, with workflow.step.status
// "error" when err is non-nil and "ok" otherwise.
func recordStepExecutionDuration(ctx context.Context, elapsed time.Duration, err error) {
	histogram, histogramErr := Meter().Float64Histogram("workflow.step.execute.duration",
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

// startWorkflowRunSpan starts the workflow.run span of the workflow a
// delivery holds, which replays the run from its start on jobs jobs.
func startWorkflowRunSpan(ctx context.Context, run protocol.RunInfo, jobs int) (context.Context, trace.Span) {
	return Tracer().Start(ctx, "workflow.run "+worlds.DisplayName(run.WorkflowName), trace.WithAttributes(
		attribute.String("workflow.name", run.WorkflowName),
		attribute.String("workflow.run.id", string(run.RunID)),
		attribute.String("workflow.run.status", string(worlds.StatusRunning)),
		attribute.Int("workflow.jobs.count", jobs),
		attribute.String("workflow.execution.mode", "replay"),
	))
}

// endWorkflowRunSpan ends span, the workflow.run span of execution, whose
// workflow function returned err, with the jobs it took. A workflow the
// delivery discarded while it waited records that it suspended, and a
// workflow function that failed records its error. The runtime's own stops,
// which end the workflow through Execution.exit, are not errors.
func endWorkflowRunSpan(span trace.Span, execution *Execution, err error) {
	span.SetAttributes(attribute.Int("workflow.jobs.count", execution.horizon))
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
	attributes := []attribute.KeyValue{
		attribute.String("step.name", invocation.StepName),
		attribute.String("workflow.name", invocation.Run.WorkflowName),
		attribute.String("workflow.run.id", string(invocation.Run.RunID)),
		attribute.String("step.id", string(invocation.StepID)),
		attribute.Int("step.attempt", int(invocation.Attempt)),
		attribute.Int("step.max_retries", max(int(invocation.MaxAttempts)-1, 0)),
		attribute.String("step.status", "running"),
	}
	attributes = append(attributes, latencyAttributes(invocation.Latency)...)
	attributes = append(attributes, resumeAttributes(invocation.ResumeAttributes)...)
	return Tracer().Start(ctx, "step.execute "+worlds.DisplayName(invocation.StepName), trace.WithAttributes(attributes...))
}

// latencyAttributes returns the step latency the native core measured for
// an attempt, as the Workflow SDK sets it on the attempt's span before the
// step's code runs, or none when the attempt measures none.
func latencyAttributes(latency *protocol.StepTelemetry) []attribute.KeyValue {
	if latency == nil {
		return nil
	}
	var attributes []attribute.KeyValue
	for _, millis := range []struct {
		name  string
		value *uint64
	}{
		{"step.ttfs_ms", latency.Ttfs},
		{"step.stso_ms", latency.Stso},
		{"step.rsfs_ms", latency.Rsfs},
		{"step.final_scheduling_replay_ms", latency.FinalSchedulingReplay},
	} {
		if millis.value != nil {
			attributes = append(attributes, attribute.Int64(millis.name, int64(min(*millis.value, math.MaxInt64))))
		}
	}
	return append(attributes, attribute.StringSlice("step.latency_optimizations", append([]string{}, latency.Optimizations...)))
}

// resumeAttributes returns the time to resume of the hook resume an attempt
// reports, as the Workflow SDK's step executor sets the workflow.resume.*
// attributes on the attempt's span before the step's code runs.
func resumeAttributes(values map[string]protocol.Value) []attribute.KeyValue {
	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	sort.Strings(names)
	attributes := make([]attribute.KeyValue, 0, len(names))
	for _, name := range names {
		switch value := values[name].(type) {
		case int64:
			attributes = append(attributes, attribute.Int64(name, value))
		case uint64:
			attributes = append(attributes, attribute.Int64(name, int64(min(value, math.MaxInt64))))
		case float64:
			attributes = append(attributes, attribute.Float64(name, value))
		case string:
			attributes = append(attributes, attribute.String(name, value))
		case bool:
			attributes = append(attributes, attribute.Bool(name, value))
		}
	}
	return attributes
}

// runTraced runs the step's code in a step.execute span, and records how
// long it ran in the workflow.step.execute.duration histogram.
func runTraced(ctx context.Context, run func(context.Context) ([]byte, error)) ([]byte, error) {
	ctx, code := Tracer().Start(ctx, "step.execute")
	started := time.Now()
	output, err := run(ctx)
	elapsed := time.Since(started)
	worlds.EndSpan(code, err)
	recordStepExecutionDuration(ctx, elapsed, err)
	return output, err
}

// traceStepOutcome records the outcome of a step attempt on its step.execute
// span, as the Workflow SDK does: completed when cause is nil, and otherwise
// the error cause and either the retry due retryAfter later or the step's
// failure. An aborted step fails, as the SDK fails an AbortError.
func traceStepOutcome(span trace.Span, invocation protocol.StepInvocation, cause error, aborted bool, retryAfter time.Duration) {
	if cause == nil {
		span.SetAttributes(attribute.String("step.status", "completed"))
		return
	}
	fatal := worlds.IsFatal(cause) || aborted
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
		if retryAfter > 0 {
			seconds = max(1, int64(math.Ceil(retryAfter.Seconds())))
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
