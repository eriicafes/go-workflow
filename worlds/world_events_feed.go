package worlds

import (
	"context"
	"fmt"
	"sync"
)

// EventsSubscriber is implemented by a World that pushes the events appended
// to a run as they commit. A flow that waits for a step it runs inline
// subscribes, so a payload, a cancellation, or another step's result reaches
// the workflow without waiting for its next read of the log. A World that
// implements it reports Features.EventsFeed.
type EventsSubscriber interface {
	// EventsSubscribe calls onEvent with each event of runID after slot
	// afterSlot, in slot order and each at most once, until ctx is done or
	// unsubscribe is called. It is best effort: a World may stop at any time,
	// and reports why to onError. onEvent is not called after unsubscribe
	// returns, and must not block.
	EventsSubscribe(ctx context.Context, runID RunID, afterSlot uint64, onEvent func(Event), onError func(error)) (unsubscribe func())
}

// EventsFeed returns world as an EventsSubscriber when it implements the
// interface and its Features report EventsFeed.
func EventsFeed(world World) (EventsSubscriber, bool) {
	subscriber, ok := world.(EventsSubscriber)
	return subscriber, ok && world.Features().EventsFeed
}

// FeedEvents implements EventsSubscriber over a World's change notification:
// changed returns a channel closed by the World's next committed change to
// the run, and a function that releases it. FeedEvents takes it before it
// reads the log, so a change while it reads still wakes it, and after each
// change reads the events after the last one it delivered. It delivers no
// event past a slot that has not committed yet, and ends at a hook resume,
// whose wake delivers it with the timing its latency is measured from.
func FeedEvents(ctx context.Context, world World, runID RunID, afterSlot uint64, changed func() (<-chan struct{}, func()), onEvent func(Event), onError func(error)) (unsubscribe func()) {
	ctx, cancel := context.WithCancel(ctx)
	var done sync.WaitGroup
	done.Go(func() {
		for {
			change, release := changed()
			cursor := ""
			if afterSlot > 0 {
				cursor = string(EventIDForSlot(afterSlot))
			}
			for {
				page, err := world.EventsList(ctx, EventsListInput{RunID: runID, Pagination: PaginationOptions{Cursor: cursor}})
				if err != nil {
					release()
					if ctx.Err() == nil {
						onError(err)
					}
					return
				}
				contiguous := true
				for _, event := range page.Data {
					if ctx.Err() != nil {
						release()
						return
					}
					slot, err := EventSlot(event.EventID)
					if err != nil || slot <= afterSlot {
						continue
					}
					if slot != afterSlot+1 {
						contiguous = false
						break
					}
					if event.EventType == EventTypeHookReceived && event.ResumeID != "" {
						release()
						onError(fmt.Errorf("workflow: the event feed of %s stopped at a hook resume (slot %d), which its wake delivers", runID, slot))
						return
					}
					onEvent(event)
					afterSlot = slot
				}
				if !contiguous || !page.HasMore {
					break
				}
				cursor = page.Cursor
			}
			select {
			case <-change:
				release()
			case <-ctx.Done():
				release()
				return
			}
		}
	})
	return func() {
		cancel()
		done.Wait()
	}
}
