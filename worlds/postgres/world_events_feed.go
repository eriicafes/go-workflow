package postgresworld

import (
	"context"

	"github.com/eriicafes/go-workflow/worlds"
)

// EventsSubscribe pushes the run's events after afterSlot as they commit,
// woken by the workflow_run_events notification each write sends.
func (w *World) EventsSubscribe(ctx context.Context, runID worlds.RunID, afterSlot uint64, onEvent func(worlds.Event), onError func(error)) func() {
	return worlds.FeedEvents(ctx, w, runID, afterSlot, func() (<-chan struct{}, func()) {
		return w.notifier.wait(channelEvents, string(runID))
	}, onEvent, onError)
}
