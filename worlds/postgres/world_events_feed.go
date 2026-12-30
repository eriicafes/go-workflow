package postgresworld

import (
	"context"
	"errors"
	"sync"

	"github.com/eriicafes/go-workflow/worlds"
)

// EventsSubscribe pushes the run's events after afterSlot as they commit,
// woken by the workflow_run_events notification each write sends. A delivery
// that lingers on a feed holds a worker, so at most half of the workers have
// one, and the rest are left for the steps the deliveries wait on.
func (w *World) EventsSubscribe(ctx context.Context, runID worlds.RunID, afterSlot uint64, onEvent func(worlds.Event), onError func(error)) func() {
	if w.liveFeeds.Add(1) > int64(w.concurrency/2) {
		w.liveFeeds.Add(-1)
		onError(errors.New("workflow/postgres: half of the workers already hold an event feed"))
		return func() {}
	}
	end := sync.OnceFunc(func() { w.liveFeeds.Add(-1) })
	unsubscribe := worlds.FeedEvents(ctx, w, runID, afterSlot, func() (<-chan struct{}, func()) {
		return w.notifier.wait(channelEvents, string(runID))
	}, onEvent, func(err error) {
		end()
		onError(err)
	})
	return func() {
		unsubscribe()
		end()
	}
}
