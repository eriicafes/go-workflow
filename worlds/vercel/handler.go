package vercelworld

import (
	"net/http"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/worldkit"
)

// Flow returns the app's flow route, the Vercel Queues push consumer, which
// executes deliveries with executor. It acknowledges a delivery that succeeds, leaves the message
// for its next delivery when the runtime asks for a redelivery, and answers
// 500 to one that fails, so Vercel redelivers it.
//
// Deploy it only as a function with a queue/v2beta trigger on TriggerTopic,
// or on Config.Topic when it is set. Vercel does not expose such functions
// publicly, so the handler does not authenticate requests. It answers a
// request with a __health query parameter as worldkit.WithHealthCheck does.
//
// It panics with worlds.ErrNoFunctions when executor holds no functions (see
// worlds.CheckExecutor).
func Flow(world *World, executor worlds.Executor) http.Handler {
	if err := worlds.CheckExecutor(executor); err != nil {
		panic(err)
	}
	flow := &consumer{world: world, execute: worlds.BoundExecutor{Executor: executor, Runtime: worldkit.NewRuntime(world, worldkit.WithPublicURL(world.config.PublicURL))}.Execute}
	handler := worldkit.WithHealthCheck(world, flow)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		world.UseRequest(r)
		handler.ServeHTTP(w, r)
	})
}

// Webhook returns the handler of the app's webhook route, worldkit.Webhook,
// authorized by the hook token in its URL. Mount it at
// worldkit.WebhookPath+"{token}".
func Webhook(world *World) http.Handler {
	handler := worldkit.Webhook(world)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		world.UseRequest(r)
		handler.ServeHTTP(w, r)
	})
}
