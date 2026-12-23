package runtime

import (
	"context"
	"errors"
	"os"

	"github.com/eriicafes/go-workflow/worlds"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// instrumentationName names the OpenTelemetry tracer and meter go-workflow
// records with.
const instrumentationName = "github.com/eriicafes/go-workflow"

// TraceMode is how a delivery's span relates to the trace its run was
// started in, as the Workflow SDK's WORKFLOW_TRACE_MODE sets it.
type TraceMode string

const (
	// TraceLinked starts each delivery's span under the span in the
	// delivery's context, with a link to the trace the run was started in,
	// so each delivery is its own trace.
	TraceLinked TraceMode = "linked"
	// TraceContinuous makes the trace the run was started in the parent of
	// each delivery's span, so the whole run is one trace. The span links to
	// the span in the delivery's context instead.
	TraceContinuous TraceMode = "continuous"
)

// TraceModeFromEnv returns the trace mode WORKFLOW_TRACE_MODE names:
// TraceContinuous for "continuous" and TraceLinked otherwise.
func TraceModeFromEnv() TraceMode {
	if os.Getenv("WORKFLOW_TRACE_MODE") == string(TraceContinuous) {
		return TraceContinuous
	}
	return TraceLinked
}

// Tracer returns the global OpenTelemetry tracer go-workflow records its
// spans with.
func Tracer() trace.Tracer {
	return otel.Tracer(instrumentationName)
}

// Meter returns the global OpenTelemetry meter go-workflow records its
// metrics with.
func Meter() metric.Meter {
	return otel.Meter(instrumentationName)
}

// StartRunSpan starts the workflow.start span of a start of a run of the
// workflow name, as a child of the span in ctx. A run started in the
// returned context records it as the trace the run was started in.
func StartRunSpan(ctx context.Context, name string) (context.Context, trace.Span) {
	return Tracer().Start(ctx, "workflow.start "+worlds.DisplayName(name), trace.WithAttributes(
		attribute.String("workflow.name", name),
		attribute.String("workflow.operation", "start"),
		attribute.Int("workflow.arguments.count", 1),
	))
}

// TraceCarrierLink returns the link to the span context in carrier, read
// with the global propagator, and false when carrier holds none.
func TraceCarrierLink(carrier map[string]string) (trace.Link, bool) {
	origin := trace.SpanContextFromContext(ExtractTraceCarrier(context.Background(), carrier))
	return trace.Link{SpanContext: origin}, origin.IsValid()
}

// StartHookResumeSpan starts the hook.resume span of a resume of the hook
// with token, with the global OpenTelemetry tracer, as a child of the span
// in ctx.
func StartHookResumeSpan(ctx context.Context, token string) (context.Context, trace.Span) {
	return Tracer().Start(ctx, "hook.resume", trace.WithAttributes(
		attribute.String("workflow.hook.token", token),
	))
}

// TraceHookResume records hook on span, the hook.resume span of its resume,
// and links span to the trace hook's run was started in.
func TraceHookResume(span trace.Span, hook worlds.Hook) {
	span.SetAttributes(
		attribute.String("workflow.hook.id", string(hook.HookID)),
		attribute.String("workflow.run.id", string(hook.RunID)),
		attribute.String("workflow.name", hook.ResumeContext.WorkflowName),
	)
	if link, ok := TraceCarrierLink(hook.ResumeContext.TraceCarrier); ok {
		span.AddLink(link)
	}
}

// EndHookResumeSpan ends span, the hook.resume span of a resume that
// returned err.
func EndHookResumeSpan(span trace.Span, err error) {
	if errors.As(err, new(*worlds.HookNotFoundError)) {
		span.SetAttributes(attribute.Bool("workflow.hook.found", false))
	}
	worlds.EndSpan(span, err)
}

// ExtractTraceCarrier returns ctx with the trace context in carrier, read
// with the global OpenTelemetry propagator.
func ExtractTraceCarrier(ctx context.Context, carrier map[string]string) context.Context {
	return otel.GetTextMapPropagator().Extract(ctx, propagation.MapCarrier(carrier))
}
