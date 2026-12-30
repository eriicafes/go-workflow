package postgresworld

import (
	"context"
	"testing"

	"github.com/eriicafes/go-workflow/worlds"
)

// TestEventsSubscribeLeavesWorkers checks half of the workers may hold an
// event feed, and one subscribed to beyond that fails at once.
func TestEventsSubscribeLeavesWorkers(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	world := testWorld(t, testPool(t, url, schema), Config{QueueConcurrency: 2})
	subscribe := func() (failed bool, unsubscribe func()) {
		unsubscribe = world.EventsSubscribe(context.Background(), runA, 0, func(worlds.Event) {}, func(error) { failed = true })
		return failed, unsubscribe
	}
	failed, unsubscribe := subscribe()
	if failed {
		t.Fatal("the first feed was refused")
	}
	if failed, _ := subscribe(); !failed {
		t.Fatal("a feed was taken with half of the workers holding one")
	}
	unsubscribe()
	failed, unsubscribe = subscribe()
	defer unsubscribe()
	if failed {
		t.Fatal("a feed was refused after another ended")
	}
}
