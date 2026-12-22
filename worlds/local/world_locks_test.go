package localworld

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// TestLocksTickHandsOnASlotWhoseLeaseRanOut checks a tick closes a lease
// that ran out, hands the slot to the waiting call and names the next tick
// while that call has yet to claim it, and that the call then holds it.
func TestLocksTickHandsOnASlotWhoseLeaseRanOut(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	holder, waiter := startedRun(t, world), startedRun(t, world)
	if _, err := writeInBand(t, world, holder, lockCreated(t, "lock_a", "key", time.Minute)); err != nil {
		t.Fatal(err)
	}
	queued, err := writeInBand(t, world, waiter, lockCreated(t, "lock_b", "key", time.Hour))
	if err != nil || queued.LockTick == nil {
		t.Fatalf("waiter = %+v err=%v, want a tick", queued, err)
	}
	tick := worlds.LocksTickParams{ID: queued.LockTick.ID}
	if early, err := world.LocksTick(ctx, tick); err != nil || len(early.LockHandoffs) != 0 || early.Next == nil {
		t.Fatalf("tick before the lease runs out = %+v err=%v, want no handoff and a next tick", early, err)
	}
	// The holder's lease ran out a second ago.
	if err := world.write(ctx, func(s *store) error {
		state, err := s.getLockState("key", "")
		if err != nil {
			return err
		}
		state.Entries[0].LeaseExpiresAt = s.clock().Add(-time.Second)
		return s.setLockState("key", "", state)
	}); err != nil {
		t.Fatal(err)
	}
	result, err := world.LocksTick(ctx, tick)
	if err != nil || len(result.LockHandoffs) != 1 || result.LockHandoffs[0].RunID != waiter || result.LockHandoffs[0].CorrelationID != "lock_b" {
		t.Fatalf("tick = %+v err=%v, want lock_b handed the slot", result, err)
	}
	if result.Next == nil || result.Next.ID != tick.ID {
		t.Fatalf("next tick = %+v, want the tick again while lock_b has not claimed", result.Next)
	}
	slot, _ := worlds.EventSlot(queued.EventID)
	claimed, err := writeInBand(t, world, waiter, callEvent(t, worlds.EventTypeLockAcquired, "lock_b", worlds.DataLockAcquired{CreatedSlot: &slot}))
	if err != nil || claimed.EventType != worlds.EventTypeLockAcquired {
		t.Fatalf("claim = %+v err=%v", claimed, err)
	}
	if last, err := world.LocksTick(ctx, tick); err != nil || len(last.LockHandoffs) != 0 || last.Next != nil {
		t.Fatalf("tick with nothing waiting = %+v err=%v, want it to end", last, err)
	}
}

// TestLocksTickOfAnUnknownOrMalformedID checks a tick the World never named
// ends, and a malformed ID is refused.
func TestLocksTickOfAnUnknownOrMalformedID(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	if result, err := world.LocksTick(ctx, worlds.LocksTickParams{ID: "lt_unknown"}); err != nil || len(result.LockHandoffs) != 0 || result.Next != nil {
		t.Fatalf("unknown tick = %+v err=%v, want an empty result", result, err)
	}
	if _, err := world.LocksTick(ctx, worlds.LocksTickParams{ID: "lt/../x"}); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("malformed tick = %v, want ErrEventInvalid", err)
	}
}

// TestLockTickDeliveriesRunOneAtATime checks the queue runs one delivery of
// a tick at a time, while another tick's run beside it.
func TestLockTickDeliveriesRunOneAtATime(t *testing.T) {
	t.Parallel()
	release, done := make(chan struct{}), make(chan struct{})
	deliveries := make(chan delivery, 10)
	world := queueWorld(t, Config{}, func(_ context.Context, input delivery) (worlds.QueueHandlerResult, error) {
		deliveries <- input
		if input.Message.LockTick.ID == "lt_a" {
			select {
			case <-release:
			case <-done:
			}
		}
		return worlds.QueueHandlerResult{}, nil
	})
	// Cleanups run last first, so this frees a blocked delivery before the
	// World closes.
	t.Cleanup(func() { close(done) })
	ctx := context.Background()
	for _, id := range []string{"lt_a", "lt_a", "lt_b"} {
		if _, err := world.Queue(ctx, tickInput(id)); err != nil {
			t.Fatal(err)
		}
	}
	delivered := map[string]int{}
	for range 2 {
		delivered[receive(t, deliveries).Message.LockTick.ID]++
	}
	if delivered["lt_a"] != 1 || delivered["lt_b"] != 1 {
		t.Fatalf("delivered %v, want one lt_a beside lt_b", delivered)
	}
	waitWaiters(t, world, worlds.RunID(worlds.LockTickConcurrencyKey("lt_a")), 1)
	expectNone(t, deliveries)
	release <- struct{}{}
	if second := receive(t, deliveries); second.Message.LockTick.ID != "lt_a" {
		t.Fatalf("delivered %+v, want the second lt_a", second)
	}
}

// TestLockTickAt checks when a key's tick is next due and whether the
// deployment has calls waiting.
func TestLockTickAt(t *testing.T) {
	t.Parallel()
	now := time.Now()
	held := worlds.LockEntry{Status: worlds.LockEntryHeld, LeaseExpiresAt: now.Add(time.Minute), Wake: worlds.LockWake{DeploymentID: "dpl"}}
	queued := worlds.LockEntry{Status: worlds.LockEntryQueued, Wake: worlds.LockWake{DeploymentID: "dpl"}}
	granted := worlds.LockEntry{Status: worlds.LockEntryGranted, GrantedAt: now, Wake: worlds.LockWake{DeploymentID: "other"}}
	expired := held
	expired.LeaseExpiresAt = now.Add(-time.Minute)
	for name, check := range map[string]struct {
		entries    worlds.LockEntries
		deployment string
		at         time.Time
		waiting    bool
	}{
		"empty":                {nil, "dpl", now.Add(worlds.LockMaxBackstop), false},
		"held alone":           {worlds.LockEntries{held}, "dpl", now.Add(time.Minute), false},
		"queued behind a held": {worlds.LockEntries{held, queued}, "dpl", now.Add(time.Minute), true},
		"another deployment":   {worlds.LockEntries{held, queued}, "other", now.Add(time.Minute), false},
		"granted":              {worlds.LockEntries{granted}, "other", graceRunsOut(granted), true},
		"lease ran out":        {worlds.LockEntries{expired, queued}, "dpl", now, true},
	} {
		at, waiting := lockTickAt(worlds.LockKeyState{Entries: check.entries}, check.deployment, now)
		if !at.Equal(check.at) || waiting != check.waiting {
			t.Errorf("%s = %s waiting=%v, want %s waiting=%v", name, at, waiting, check.at, check.waiting)
		}
	}
}

// tickInput returns the message of tick id on the lock tick queue.
func tickInput(id string) worlds.QueueParams {
	return worlds.QueueParams{
		QueueName: worlds.LockTickQueueName(testQueue),
		Message:   worlds.QueuePayload{LockTick: &worlds.LockTickPayload{ID: id}},
	}
}

// TestLocksTickServesOneDeployment checks calls of two deployments waiting on
// one key are each named a tick of their own deployment.
func TestLocksTickServesOneDeployment(t *testing.T) {
	w := callWorld(t)
	a := newCallRun(t, w)
	b := worlds.NewRunID()
	if _, err := w.EventsCreateRun(context.Background(), worlds.EventRunCreatedRequest{RunID: b, WorkflowName: "lockWorkflow", DeploymentID: "dpl_other", Input: []byte(`[]`)}); err != nil {
		t.Fatal(err)
	}
	commitCall(t, w, b, worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted})
	commitCall(t, w, a, newLockCall("db", 1, time.Hour))
	other, err := writeCall(w, b, newLockCall("db", 1, time.Hour))
	if err != nil || other.LockTick == nil {
		t.Fatalf("waiting call = %+v, %v", other, err)
	}
	waiting, err := writeCall(w, a, newLockCall("db", 1, time.Hour))
	if err != nil || waiting.LockTick == nil || waiting.LockTick.ID == other.LockTick.ID {
		t.Fatalf("waiting call of another deployment = %+v, %v, want a tick of its own", waiting, err)
	}
}
