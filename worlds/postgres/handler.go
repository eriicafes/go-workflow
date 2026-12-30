package postgresworld

import (
	"net/http"

	"github.com/eriicafes/go-workflow/internal/flowroute"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/worldkit"
)

// Flow returns the app's flow route, which executes deliveries with
// executor. Mount it at worldkit.FlowPath, where a World without a
// Config.Executor posts them. It serves only deliveries that carry the app's queue
// key, which the World generates once and keeps in the database for every
// process sharing it; WORKFLOW_QUEUE_AUTH=off serves every delivery. It
// answers a request with a __health query parameter as worldkit.WithHealthCheck
// does.
//
// It panics with worlds.ErrNoFunctions when executor holds no functions (see
// worlds.CheckExecutor).
func Flow(world *World, executor worlds.Executor) http.Handler {
	if err := worlds.CheckExecutor(executor); err != nil {
		panic(err)
	}
	bound := worlds.BoundExecutor{Executor: executor, Runtime: worldkit.NewRuntime(world, worldkit.WithPublicURL(world.publicURL))}
	route := flowroute.Handler(worlds.WorkflowQueuePrefix(world.namespace), bound.Execute)
	return worldkit.WithHealthCheck(world, flowroute.RequireKey(route, func(presented string) bool {
		return flowroute.SameKey(presented, world.queueKey)
	}))
}

// Webhook returns the handler of the app's webhook route, worldkit.Webhook,
// authorized by the hook token in its URL. Mount it at
// worldkit.WebhookPath+"{token}".
func Webhook(world *World) http.Handler { return worldkit.Webhook(world) }

// Handler returns the handler of the app's workflow routes: Flow at
// worldkit.FlowPath and Webhook at worldkit.WebhookPath+"{token}". Mount it at
// worldkit.BasePath, which both are under. It panics as Flow does.
func Handler(world *World, executor worlds.Executor) http.Handler {
	mux := http.NewServeMux()
	mux.Handle(worldkit.FlowPath, Flow(world, executor))
	mux.Handle(worldkit.WebhookPath+"{token}", Webhook(world))
	return mux
}
