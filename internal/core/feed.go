package core

import (
	"context"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// A delivery that waits on the steps it runs inline takes the events other
// writers append to the run from a live feed, as the Workflow SDK's
// LiveLogFeed does: the World's push, when it implements
// worlds.EventsSubscriber, and a poll of the log's tail. The feed passes an
// event on only when it takes the next slot after the last one it passed on,
// so a late, repeated, or out-of-order push is dropped and the poll fills in,
// and correctness never depends on the push.
//
// Without a live push, each poll that finds nothing doubles the interval from
// LogPollInterval up to maxLogPollInterval, and a poll that finds an event, a
// failed poll, or a write of the delivery itself puts it back. With one, the poll
// is only a safety net: it starts at FeedPollInterval and each clean poll
// doubles it, up to feedPollBackoff times that, while a feed error, a failed
// poll, a poll that finds an event the push missed, or a push that leaves a
// gap puts it back at LogPollInterval at once.

var (
	// LogPollInterval is how often a delivery that waits on the steps it
	// runs inline reads the log's tail while no live push covers the run.
	// Zero turns the poll off.
	LogPollInterval = 2 * time.Second
	// FeedPollInterval is how often it reads the log's tail while the World's
	// live push is up, and never less than LogPollInterval.
	FeedPollInterval = 10 * time.Second
)

const (
	// maxLogPollInterval caps the backoff of the poll without a live push.
	maxLogPollInterval = 10 * time.Second
	// feedPollBackoff caps the backoff of the poll with a live push, as a
	// multiple of FeedPollInterval.
	feedPollBackoff = 2
)

// liveFeed feeds the events of a run after a slot, in slot order and without
// gaps.
type liveFeed struct {
	world worlds.World
	runID worlds.RunID
	ctx   context.Context
	stop  context.CancelFunc
	done  sync.WaitGroup

	pollInterval, feedPollInterval time.Duration

	mu       sync.Mutex
	nextSlot uint64
	cursor   string
	pending  map[uint64]worlds.Event
	ready    []worlds.Event
	feedLive bool
	current  time.Duration
	dueAt    time.Time
	// signal is ready when events are; reschedule when the poll is moved up.
	signal     chan struct{}
	reschedule chan struct{}
}

// newLiveFeed starts a feed of runID's events after slot afterSlot.
func newLiveFeed(ctx context.Context, world worlds.World, runID worlds.RunID, afterSlot uint64) *liveFeed {
	ctx, stop := context.WithCancel(ctx)
	f := &liveFeed{
		world: world, runID: runID, ctx: ctx, stop: stop,
		pollInterval: LogPollInterval, feedPollInterval: max(FeedPollInterval, LogPollInterval),
		nextSlot: afterSlot + 1, pending: map[uint64]worlds.Event{},
		signal: make(chan struct{}, 1), reschedule: make(chan struct{}, 1),
	}
	if afterSlot > 0 {
		f.cursor = string(worlds.EventIDForSlot(afterSlot))
	}
	f.current = f.pollInterval
	if subscriber, ok := world.(worlds.EventsSubscriber); ok {
		f.feedLive = true
		unsubscribe := subscriber.EventsSubscribe(ctx, runID, afterSlot, func(event worlds.Event) {
			f.offer([]worlds.Event{event}, true)
		}, func(error) {
			f.mu.Lock()
			f.feedLive = false
			f.resetLocked()
			f.mu.Unlock()
		})
		f.done.Go(func() {
			<-ctx.Done()
			unsubscribe()
		})
		f.mu.Lock()
		if f.feedLive {
			f.current = f.feedPollInterval
		}
		f.mu.Unlock()
	}
	if f.pollInterval > 0 {
		f.done.Go(f.pollLoop)
	}
	return f
}

// live reports whether the World's push is up.
func (f *liveFeed) live() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.feedLive
}

// close stops the feed.
func (f *liveFeed) close() {
	f.stop()
	f.done.Wait()
}

// take returns the events the feed has ready.
func (f *liveFeed) take() []worlds.Event {
	f.mu.Lock()
	defer f.mu.Unlock()
	ready := f.ready
	f.ready = nil
	return ready
}

// noteActivity tells the feed the delivery wrote to the log: without a live push
// the poll's backoff starts over, since what the write started makes another
// writer's event likely.
func (f *liveFeed) noteActivity() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.feedLive {
		f.resetLocked()
	}
}

// resetLocked puts the poll back at the interval without a push, moving up a
// poll due later than one interval from now.
func (f *liveFeed) resetLocked() {
	f.current = f.pollInterval
	if !f.dueAt.IsZero() && f.dueAt.After(time.Now().Add(f.pollInterval)) {
		select {
		case f.reschedule <- struct{}{}:
		default:
		}
	}
}

func (f *liveFeed) pollLoop() {
	for {
		f.mu.Lock()
		wait := f.current
		f.dueAt = time.Now().Add(wait)
		f.mu.Unlock()
		timer := time.NewTimer(wait)
		select {
		case <-f.ctx.Done():
			timer.Stop()
			return
		case <-f.reschedule:
			timer.Stop()
			continue
		case <-timer.C:
		}
		f.mu.Lock()
		f.dueAt = time.Time{}
		f.mu.Unlock()
		f.poll()
	}
}

// poll reads the log's tail once and passes on what continues the sequence.
func (f *liveFeed) poll() {
	f.mu.Lock()
	clean, cursor := f.feedLive, f.cursor
	f.mu.Unlock()
	failed, delivered := false, 0
	for {
		page, err := f.world.EventsList(f.ctx, worlds.EventsListInput{RunID: f.runID, Pagination: worlds.Pagination{Cursor: cursor}})
		if err != nil {
			clean, failed = false, true
			break
		}
		if page.Cursor != "" {
			cursor = page.Cursor
		}
		// An event only the poll passed on is one the push missed.
		if offered := f.offer(page.Data, false); offered > 0 {
			clean, delivered = false, delivered+offered
		}
		if !page.HasMore {
			break
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cursor = cursor
	switch {
	case clean && f.feedLive && len(f.pending) == 0:
		f.current = min(f.current*2, f.feedPollInterval*feedPollBackoff)
	case !f.feedLive && !failed && delivered == 0 && len(f.pending) == 0:
		// Nothing new and no push: back off, up to the cap without a push.
		f.current = min(max(f.current, f.pollInterval)*2, max(f.pollInterval, maxLogPollInterval))
	default:
		f.current = f.pollInterval
	}
}

// offer takes events in and passes on what continues the slot sequence,
// returning how many it passed on.
func (f *liveFeed) offer(events []worlds.Event, push bool) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.ctx.Err() != nil {
		return 0
	}
	for _, event := range events {
		slot, err := worlds.EventSlot(event.EventID)
		if err != nil || slot < f.nextSlot {
			continue
		}
		f.pending[slot] = event
	}
	passed := 0
	for {
		event, ok := f.pending[f.nextSlot]
		if !ok {
			break
		}
		delete(f.pending, f.nextSlot)
		f.ready = append(f.ready, event)
		f.nextSlot++
		passed++
	}
	// A pushed event above a gap: the push skipped a slot.
	if push && len(f.pending) > 0 {
		f.resetLocked()
	}
	if passed > 0 {
		select {
		case f.signal <- struct{}{}:
		default:
		}
	}
	return passed
}
