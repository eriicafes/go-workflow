package worlds

import (
	"context"
	"os"
	"slices"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// DisplayName returns the short name of a workflow or step name, as spans
// name it: the function after the last "//" and "/", so
// "workflow//example.com/app/flows//Order" displays as "Order".
func DisplayName(name string) string {
	name = name[strings.LastIndex(name, "//")+1:]
	return name[strings.LastIndex(name, "/")+1:]
}

// EndSpan ends span, recording err on it when it is not nil.
func EndSpan(span trace.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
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
	if !continuousTraceMode() || !trace.SpanContextFromContext(ctx).IsValid() {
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
	if !continuousTraceMode() || len(carrier) == 0 {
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
	return otel.Tracer(instrumentationName).Start(ctx, "queue.publish", trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(attributes...))
}

// instrumentationName names the OpenTelemetry tracer and meter go-workflow
// records with.
const instrumentationName = "github.com/eriicafes/go-workflow"

// continuousTraceMode reports whether WORKFLOW_TRACE_MODE is "continuous",
// in which each message carries the trace it was sent in.
func continuousTraceMode() bool { return os.Getenv("WORKFLOW_TRACE_MODE") == "continuous" }
