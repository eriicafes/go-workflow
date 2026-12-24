package awsworld

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

func TestLocksTickHandsAnExpiredLeaseToTheNextWaiter(t *testing.T) {
	world := lockWorld(t)
	ctx := context.Background()
	holder, waiter, last := lockRun(t, world, "dpl_a"), lockRun(t, world, "dpl_a"), lockRun(t, world, "dpl_a")
	call := worlds.DataLockCreated{Key: "db", Concurrency: 1, LeaseTTLMs: 60_000, LockTicks: true}
	if _, err := inBand(t, world, holder, worlds.EventTypeLockCreated, "lock_a", call); err != nil {
		t.Fatal(err)
	}
	queued, err := inBand(t, world, waiter, worlds.EventTypeLockCreated, "lock_b", call)
	if err != nil || queued.LockTick == nil {
		t.Fatalf("waiter = %+v err = %v", queued, err)
	}
	if _, err := inBand(t, world, last, worlds.EventTypeLockCreated, "lock_c", call); err != nil {
		t.Fatal(err)
	}

	// A tick before the lease runs out hands nothing over and names the
	// next tick.
	result, err := world.LocksTick(ctx, worlds.LocksTickParams{ID: queued.LockTick.ID, DeploymentID: "dpl_a"})
	if err != nil || len(result.LockHandoffs) != 0 || result.Next == nil || result.Next.ID != queued.LockTick.ID {
		t.Fatalf("early tick = %+v err = %v", result, err)
	}

	expireLease(t, world, call.Key)
	result, err = world.LocksTick(ctx, worlds.LocksTickParams{ID: queued.LockTick.ID, DeploymentID: "dpl_a"})
	if err != nil || len(result.LockHandoffs) != 1 || result.LockHandoffs[0].RunID != waiter || result.LockHandoffs[0].FencingToken != 2 {
		t.Fatalf("tick = %+v err = %v", result, err)
	}
	if result.Next == nil || result.Next.ID != queued.LockTick.ID || result.Next.At.Before(time.Now().Add(-time.Second)) {
		t.Fatalf("next tick = %+v, want one while a call waits", result.Next)
	}

	// The holder's release tells that its lease ran out.
	released, err := inBand(t, world, holder, worlds.EventTypeLockReleased, "lock_a", worlds.DataLockReleased{FencingToken: 1})
	var data worlds.DataLockReleased
	if err != nil || worlds.UnmarshalEventData(released.EventType, released.Data, &data) != nil || data.Released == nil || *data.Released || data.LeaseExpired == nil || !*data.LeaseExpired || len(released.LockHandoffs) != 0 {
		t.Fatalf("release = %+v err = %v", released, err)
	}
	slot, _ := worlds.EventSlot(queued.EventID)
	if claimed, err := inBand(t, world, waiter, worlds.EventTypeLockAcquired, "lock_b", worlds.DataLockAcquired{CreatedSlot: &slot}); err != nil || claimed.EventType != worlds.EventTypeLockAcquired {
		t.Fatalf("claim = %+v err = %v", claimed, err)
	}
}

func TestLocksTickOfAnotherDeploymentNamesNoNextTick(t *testing.T) {
	world := lockWorld(t)
	holder, waiter := lockRun(t, world, "dpl_a"), lockRun(t, world, "dpl_a")
	call := worlds.DataLockCreated{Key: "db", Concurrency: 1, LeaseTTLMs: 60_000, LockTicks: true}
	if _, err := inBand(t, world, holder, worlds.EventTypeLockCreated, "lock_a", call); err != nil {
		t.Fatal(err)
	}
	queued, err := inBand(t, world, waiter, worlds.EventTypeLockCreated, "lock_b", call)
	if err != nil || queued.LockTick == nil {
		t.Fatalf("waiter = %+v err = %v", queued, err)
	}
	result, err := world.LocksTick(context.Background(), worlds.LocksTickParams{ID: queued.LockTick.ID, DeploymentID: "dpl_b"})
	if err != nil || len(result.LockHandoffs) != 0 || result.Next != nil {
		t.Fatalf("tick = %+v err = %v", result, err)
	}
}

func TestLocksTickRefusesMalformedAndUnknownTicks(t *testing.T) {
	world := lockWorld(t)
	ctx := context.Background()
	if _, err := world.LocksTick(ctx, worlds.LocksTickParams{ID: "tick/a"}); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("malformed tick error = %v", err)
	}
	if _, err := world.LocksTick(ctx, worlds.LocksTickParams{ID: lockTickID("never", "", "dpl_a"), DeploymentID: "dpl_a"}); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("unknown tick error = %v", err)
	}
}

// TestLocksTickDrainsEndedRunsOverSeveralTicks crowds a key with the calls
// of runs that ended without their release, and checks that with a small
// MaxRunEndRecords each tick closes one of them and names its next tick at
// now while some are left, that the tick the runtime arms for that time
// goes out through SQS rather than Scheduler, and that the ticks drain the
// key and hand a slot to its waiter.
func TestLocksTickDrainsEndedRunsOverSeveralTicks(t *testing.T) {
	clock := newTestClock()
	world, schedules := retentionWorld(t, Config{MaxRunEndRecords: 1, Now: clock.Now})
	ctx := context.Background()
	const holders = 4
	call := worlds.DataLockCreated{Key: "crowded", Concurrency: holders, LeaseTTLMs: 60_000, LockTicks: true}
	var ended []worlds.RunID
	for index := range holders {
		holder := lockRun(t, world, "dpl_a")
		if _, err := inBand(t, world, holder, worlds.EventTypeLockCreated, fmt.Sprintf("lock_%d", index), call); err != nil {
			t.Fatal(err)
		}
		ended = append(ended, holder)
	}
	// A tick closes ended runs' calls while calls queue: as many waiters
	// as holders keep the queue until the last.
	var waiters []worlds.RunID
	var queued worlds.EventResult
	for index := range holders {
		waiter := lockRun(t, world, "dpl_a")
		result, err := inBand(t, world, waiter, worlds.EventTypeLockCreated, fmt.Sprintf("lock_w%d", index), call)
		if err != nil || result.LockTick == nil {
			t.Fatalf("waiter = %+v err = %v", result, err)
		}
		waiters, queued = append(waiters, waiter), result
	}
	for _, holder := range ended {
		endAlone(t, world, holder)
	}

	tick := worlds.LocksTickParams{ID: queued.LockTick.ID, DeploymentID: "dpl_a"}
	var handoffs []worlds.LockHandoff
	for index := range holders {
		result, err := world.LocksTick(ctx, tick)
		if err != nil {
			t.Fatal(err)
		}
		handoffs = append(handoffs, result.LockHandoffs...)
		if index == holders-1 {
			if result.Next != nil && !result.Next.At.After(clock.Now()) {
				t.Fatalf("last tick's next = %+v, want none at now once the key is drained", result.Next)
			}
			break
		}
		if result.Next == nil || result.Next.ID != tick.ID || !result.Next.At.Equal(clock.Now()) {
			t.Fatalf("tick %d next = %+v, want the tick at now while ended calls are left", index, result.Next)
		}
		// The runtime arms the next tick as a lock tick message due on the
		// tick grid past now.
		at := worlds.LockTickRearmAt(result.Next.At, clock.Now())
		key, _ := worlds.LockTickMessageKeys(tick.ID, at)
		sent := len(world.sqs.(*fakeSQS).sent())
		if _, err := world.Queue(ctx, worlds.QueueParams{
			QueueName: worlds.LockTickQueueName(worlds.WorkflowQueueName("locks")),
			Message:   worlds.QueuePayload{LockTick: &worlds.LockTickPayload{ID: tick.ID, DeploymentID: tick.DeploymentID}},
			Opts:      worlds.QueueOptions{DeploymentID: tick.DeploymentID, IdempotencyKey: key, Delay: at.Sub(clock.Now())},
		}); err != nil {
			t.Fatal(err)
		}
		if messages := world.sqs.(*fakeSQS).sent()[sent:]; len(messages) != 1 || messages[0].DelaySeconds > int32(worlds.LockTickGrid/time.Second)+1 {
			t.Fatalf("rearm sent %d SQS messages, want one due within the tick grid", len(messages))
		}
		// The rearmed tick runs when it is due.
		clock.add(at.Sub(clock.Now()))
	}
	if len(schedules.schedules) != 0 {
		t.Errorf("%d schedules created, want every rearm through SQS", len(schedules.schedules))
	}
	if len(handoffs) != holders {
		t.Fatalf("handoffs = %+v, want one per waiter", handoffs)
	}
	for index, handoff := range handoffs {
		if handoff.RunID != waiters[index] {
			t.Fatalf("handoff %d = %+v, want waiter %s", index, handoff, waiters[index])
		}
	}
	state := lockState(t, world, call.Key)
	for _, entry := range state.Entries {
		if !slices.Contains(waiters, entry.RunID) || entry.Status != worlds.LockEntryGranted {
			t.Fatalf("key state = %+v, want only the waiters' granted entries", state)
		}
	}
}

// helpers

// expireLease moves the lease of every holder of a lock key into the past.
func expireLease(t *testing.T, world *World, lockKey string) {
	t.Helper()
	state := lockState(t, world, lockKey)
	for index := range state.Entries {
		if state.Entries[index].Status == worlds.LockEntryHeld {
			state.Entries[index].LeaseExpiresAt = time.Now().Add(-time.Second)
		}
	}
	putLockState(t, world, lockKey, state)
}
