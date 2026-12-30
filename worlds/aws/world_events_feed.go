package awsworld

import (
	"context"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

const (
	eventsPollMin = 100 * time.Millisecond
	eventsPollMax = time.Second
)

// EventsSubscribe pushes the run's events after afterSlot. It polls the run's
// event count, which every append changes, with backoff from 100ms to 1s, and
// reads the log only when the count changed.
func (w *World) EventsSubscribe(ctx context.Context, runID worlds.RunID, afterSlot uint64, onEvent func(worlds.Event), onError func(error)) func() {
	// seen is the count read before the last read of the log, which holds
	// every event it counts. FeedEvents calls changed again only after the
	// channel it returned closed, so one goroutine uses seen at a time.
	seen := int64(-1)
	return worlds.FeedEvents(ctx, w, runID, afterSlot, func() (<-chan struct{}, func()) {
		ctx, cancel := context.WithCancel(ctx)
		changed := make(chan struct{})
		if seen < 0 {
			count, err := w.eventCount(ctx, runID)
			if err != nil {
				// The read that follows reports the failure.
				close(changed)
				return changed, cancel
			}
			seen = count
		}
		go func() {
			defer close(changed)
			for delay := eventsPollMin; ; delay = min(delay*2, eventsPollMax) {
				if sleep(ctx, delay) != nil {
					return
				}
				count, err := w.eventCount(ctx, runID)
				if err != nil {
					return
				}
				if count != seen {
					seen = count
					return
				}
			}
		}()
		return changed, cancel
	}, onEvent, onError)
}

// eventCount returns how many events the run has, zero when it does not exist.
func (w *World) eventCount(ctx context.Context, runID worlds.RunID) (int64, error) {
	item, _, err := w.item(ctx, runKey(string(runID)))
	return readInt(item, "eventCount"), err
}
