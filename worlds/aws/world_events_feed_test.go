package awsworld

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

func TestEventsSubscribePollsTheRun(t *testing.T) {
	dynamo := newFakeDynamo()
	world := testWorld(t, dynamo, &fakeSQS{}, nil)
	now := time.Now().UTC()
	put := func(slot int) {
		dynamo.mu.Lock()
		defer dynamo.mu.Unlock()
		event := eventItem(worlds.Event{RunID: "wrun_1", EventID: worlds.EventIDForSlot(uint64(slot)), EventType: worlds.EventTypeStepStarted, CreatedAt: now}, uint64(slot))
		run := runItem(runView{Run: worlds.Run{RunID: "wrun_1", Status: worlds.StatusRunning, CreatedAt: now, UpdatedAt: now}, eventCount: slot})
		dynamo.items[itemID(event)], dynamo.items[itemID(run)] = event, run
	}
	put(1)
	put(2)
	events, failed := make(chan worlds.Event, 8), make(chan error, 8)
	unsubscribe := world.EventsSubscribe(context.Background(), "wrun_1", 1, func(event worlds.Event) { events <- event }, func(err error) { failed <- err })
	defer unsubscribe()
	expect := func(slot uint64) {
		t.Helper()
		select {
		case event := <-events:
			if event.EventID != worlds.EventIDForSlot(slot) {
				t.Fatalf("pushed %s, want slot %d", event.EventID, slot)
			}
		case err := <-failed:
			t.Fatalf("feed stopped: %v", err)
		case <-time.After(10 * time.Second):
			t.Fatalf("slot %d was not pushed", slot)
		}
	}
	expect(2)
	put(3)
	expect(3)
	put(4)
	expect(4)

	// A failed read stops the feed and is reported once.
	broken := errors.New("broken")
	dynamo.mu.Lock()
	dynamo.getErr = broken
	dynamo.mu.Unlock()
	select {
	case err := <-failed:
		if !errors.Is(err, broken) {
			t.Fatalf("feed error = %v", err)
		}
	case event := <-events:
		t.Fatalf("pushed %s again", event.EventID)
	case <-time.After(10 * time.Second):
		t.Fatal("the failure was not reported")
	}
}
