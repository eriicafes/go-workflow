package localworld

import (
	"context"

	"github.com/eriicafes/go-workflow/worlds"
)

// EventsSubscribe pushes the run's events after afterSlot as they commit, in
// this process or in another on the same database.
func (w *World) EventsSubscribe(ctx context.Context, runID worlds.RunID, afterSlot uint64, onEvent func(worlds.Event), onError func(error)) func() {
	return worlds.FeedEvents(ctx, w, runID, afterSlot, func() (<-chan struct{}, func()) {
		ctx, cancel := context.WithCancel(ctx)
		changed := make(chan struct{})
		mark, err := w.mark(ctx)
		if err != nil {
			// The read that follows reports the failure.
			close(changed)
			return changed, cancel
		}
		go func() {
			defer close(changed)
			_ = w.waitChange(ctx, mark, nil)
		}()
		return changed, cancel
	}, onEvent, onError)
}
