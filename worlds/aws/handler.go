package awsworld

import (
	"context"
	"net/http"

	"github.com/aws/aws-lambda-go/events"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/worldkit"
)

// Flow returns the SQS Lambda handler, which executes deliveries with
// executor. Attach it through an SQS event source mapping with
// ReportBatchItemFailures enabled. It reports each failed delivery
// individually, so SQS redelivers only those.
// It panics with worlds.ErrNoFunctions when executor holds no functions (see
// worlds.CheckExecutor).
func Flow(world *World, executor worlds.Executor) func(context.Context, events.SQSEvent) (events.SQSEventResponse, error) {
	if err := worlds.CheckExecutor(executor); err != nil {
		panic(err)
	}
	bound := worlds.BoundExecutor{Executor: executor, Runtime: worldkit.NewRuntime(world, worldkit.WithPublicURL(world.config.PublicURL))}
	return func(ctx context.Context, event events.SQSEvent) (events.SQSEventResponse, error) {
		return world.consume(ctx, bound, event), nil
	}
}

// Webhook returns the handler of the app's webhook route, worldkit.Webhook,
// authorized by the hook token in its URL. Mount it at
// worldkit.WebhookPath+"{token}".
func Webhook(world *World) http.Handler { return worldkit.Webhook(world) }
