package worlds

import (
	"context"
	"os"
	"slices"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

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
	return otel.Tracer("github.com/eriicafes/go-workflow")
}

// Meter returns the global OpenTelemetry meter go-workflow records its
// metrics with.
func Meter() metric.Meter {
	return otel.Meter("github.com/eriicafes/go-workflow")
}

// DisplayName returns the short name of a workflow or step name, as spans
// name it: the function after the last "//" and "/", so
// "workflow//example.com/app/flows//Order" displays as "Order".
func DisplayName(name string) string {
	name = name[strings.LastIndex(name, "//")+1:]
	return name[strings.LastIndex(name, "/")+1:]
}

// StartRunSpan starts the workflow.start span of a start of a run of the
// workflow name, as a child of the span in ctx. A run started in the
// returned context records it as the trace the run was started in.
func StartRunSpan(ctx context.Context, name string) (context.Context, trace.Span) {
	return Tracer().Start(ctx, "workflow.start "+DisplayName(name), trace.WithAttributes(
		attribute.String("workflow.name", name),
		attribute.String("workflow.operation", "start"),
		attribute.Int("workflow.arguments.count", 1),
	))
}

// EndSpan ends span, recording err on it when it is not nil.
func EndSpan(span trace.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}

// TraceCarrierLink returns the link to the span context in carrier, read
// with the global propagator, and false when carrier holds none.
func TraceCarrierLink(carrier map[string]string) (trace.Link, bool) {
	origin := trace.SpanContextFromContext(ExtractTraceCarrier(context.Background(), carrier))
	return trace.Link{SpanContext: origin}, origin.IsValid()
}

// QueueMessage queues input with queue in a queue.publish producer span, as
// the Workflow SDK's runtime records each message it sends.
func QueueMessage(ctx context.Context, queue Queue, input QueueParams) (result QueueResult, err error) {
	input.Message = withTraceCarriers(ctx, []QueueBatchItem{{Message: input.Message}})[0].Message
	ctx, span := startPublishSpan(ctx, input.QueueName)
	defer func() {
		if result.MessageID != "" {
			span.SetAttributes(attribute.String("messaging.message.id", result.MessageID))
		}
		EndSpan(span, err)
	}()
	return queue.Queue(ctx, input)
}

// withTraceCarriers returns items with the trace context of ctx as the
// TraceCarrier of each run's message that has none, in continuous trace
// mode, as the Workflow SDK sends each message with the context it was sent
// in. It returns items unchanged in linked mode, where a delivery links to
// the trace its run was started in instead.
func withTraceCarriers(ctx context.Context, items []QueueBatchItem) []QueueBatchItem {
	if TraceModeFromEnv() != TraceContinuous || !trace.SpanContextFromContext(ctx).IsValid() {
		return items
	}
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	if len(carrier) == 0 {
		return items
	}
	items = slices.Clone(items)
	for index, item := range items {
		if invoke := item.Message.WorkflowInvoke; invoke != nil && invoke.TraceCarrier == nil {
			copied := *invoke
			copied.TraceCarrier = carrier
			items[index].Message.WorkflowInvoke = &copied
		}
	}
	return items
}

// continuousTraceCarrier returns carrier, the trace a run was started in, as
// the TraceCarrier of a delivery to the run, in continuous trace mode. It
// returns nil in linked mode, where deliveries carry none.
func continuousTraceCarrier(carrier map[string]string) map[string]string {
	if TraceModeFromEnv() != TraceContinuous || len(carrier) == 0 {
		return nil
	}
	return carrier
}

// startPublishSpan starts the queue.publish producer span of a send to the
// queue name, which is empty for the World's default queue.
func startPublishSpan(ctx context.Context, name string, attributes ...attribute.KeyValue) (context.Context, trace.Span) {
	attributes = append(attributes, attribute.String("messaging.operation.type", "publish"))
	if name != "" {
		attributes = append(attributes, attribute.String("messaging.destination.name", name))
	}
	return Tracer().Start(ctx, "queue.publish", trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(attributes...))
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
func TraceHookResume(span trace.Span, hook Hook) {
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
	if is[*HookNotFoundError](err) {
		span.SetAttributes(attribute.Bool("workflow.hook.found", false))
	}
	EndSpan(span, err)
}

// ExtractTraceCarrier returns ctx with the trace context in carrier, read
// with the global OpenTelemetry propagator.
func ExtractTraceCarrier(ctx context.Context, carrier map[string]string) context.Context {
	return otel.GetTextMapPropagator().Extract(ctx, propagation.MapCarrier(carrier))
}
