package awsworld

import (
	"context"
	"encoding/json"
	"errors"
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
	if err != nil || json.Unmarshal(released.Data, &data) != nil || data.Released == nil || *data.Released || data.LeaseExpired == nil || !*data.LeaseExpired || len(released.LockHandoffs) != 0 {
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

func TestLocksTickRefusesMalformedAndIgnoresUnknownTicks(t *testing.T) {
	world := lockWorld(t)
	ctx := context.Background()
	if _, err := world.LocksTick(ctx, worlds.LocksTickParams{ID: "tick/a"}); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("malformed tick error = %v", err)
	}
	result, err := world.LocksTick(ctx, worlds.LocksTickParams{ID: lockTickID("never", "", "dpl_a"), DeploymentID: "dpl_a"})
	if err != nil || len(result.LockHandoffs) != 0 || result.Next != nil {
		t.Fatalf("unknown tick = %+v err = %v", result, err)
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
