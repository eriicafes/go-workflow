package worlds_test

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// feedWorld serves EventsList from a log a test appends to.
type feedWorld struct {
	worlds.World
	mu     sync.Mutex
	events []worlds.Event
	change chan struct{}
}

func (w *feedWorld) EventsList(_ context.Context, input worlds.EventsListInput) (worlds.EventsListResponse, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	var page worlds.EventsListResponse
	page.Data = slices.Clone(w.events)
	return page, nil
}

func (w *feedWorld) changed() (<-chan struct{}, func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.change, func() {}
}

// append commits an event at slot, which slots may commit out of order.
func (w *feedWorld) append(slot uint64, event worlds.Event) {
	w.mu.Lock()
	defer w.mu.Unlock()
	event.EventID = worlds.EventIDForSlot(slot)
	w.events = append(w.events, event)
	slices.SortFunc(w.events, func(a, b worlds.Event) int { return strings.Compare(string(a.EventID), string(b.EventID)) })
	close(w.change)
	w.change = make(chan struct{})
}

// TestFeedEventsStopsAtAGapAndAHookResume checks a feed waits for a slot that
// has not committed, delivers a hook payload the workflow sent itself, and
// ends at one resumed from outside, which its wake delivers.
func TestFeedEventsStopsAtAGapAndAHookResume(t *testing.T) {
	world := &feedWorld{change: make(chan struct{})}
	pushed, failed := make(chan worlds.EventID, 8), make(chan error, 8)
	unsubscribe := worlds.FeedEvents(context.Background(), world, "wrun_1", 0, world.changed,
		func(event worlds.Event) { pushed <- event.EventID }, func(err error) { failed <- err })
	defer unsubscribe()
	expect := func(slots ...uint64) {
		t.Helper()
		for _, slot := range slots {
			select {
			case id := <-pushed:
				if id != worlds.EventIDForSlot(slot) {
					t.Fatalf("pushed %s, want slot %d", id, slot)
				}
			case err := <-failed:
				t.Fatalf("feed stopped: %v", err)
			case <-time.After(30 * time.Second):
				t.Fatalf("slot %d was not pushed", slot)
			}
		}
	}
	step := worlds.Event{EventType: worlds.EventTypeStepCompleted}
	world.append(1, step)
	expect(1)
	world.append(3, step)
	select {
	case id := <-pushed:
		t.Fatalf("pushed %s past a slot that has not committed", id)
	case <-time.After(50 * time.Millisecond):
	}
	world.append(2, step)
	expect(2, 3)
	world.append(4, worlds.Event{EventType: worlds.EventTypeHookReceived})
	expect(4)
	world.append(5, worlds.Event{EventType: worlds.EventTypeHookReceived, ResumeID: "resume_1"})
	select {
	case <-failed:
	case id := <-pushed:
		t.Fatalf("pushed %s, a hook resume", id)
	case <-time.After(30 * time.Second):
		t.Fatal("the feed did not end at a hook resume")
	}
}
