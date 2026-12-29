package awsworld

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	awsv2 "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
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
	if _, err := world.LocksTick(ctx, worlds.LocksTickParams{ID: "lk:never", DeploymentID: "dpl_a"}); !errors.Is(err, worlds.ErrEventInvalid) {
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

func TestCapabilitiesDeclareRateLimitsAndLocks(t *testing.T) {
	capabilities := testWorld(t, newFakeDynamo(), &fakeSQS{}, nil).Capabilities()
	if !capabilities.RateLimits || !capabilities.RateEventsInBatch || !capabilities.Locks || !capabilities.LockTicks || !capabilities.ConsumedThrough || !capabilities.BatchOutcomeBarrier || !capabilities.InBandFence {
		t.Fatalf("capabilities = %+v", capabilities)
	}
	if version := worlds.MintedSpecVersion(capabilities); version != worlds.SpecVersionLocks {
		t.Fatalf("minted spec version = %d, want %d", version, worlds.SpecVersionLocks)
	}
}

func TestRunsAreCreatedAtTheMintedSpecVersion(t *testing.T) {
	world := lockWorld(t)
	runID := lockRun(t, world, "")
	run, err := world.RunsGet(context.Background(), worlds.RunsGetParams{RunID: runID})
	if err != nil || run.SpecVersion != worlds.SpecVersionLocks {
		t.Fatalf("run spec version = %d err = %v", run.SpecVersion, err)
	}
	created, err := world.EventsGet(context.Background(), worlds.EventsGetParams{RunID: runID, EventID: worlds.EventIDForSlot(1)})
	if err != nil || created.SpecVersion != worlds.SpecVersionLocks {
		t.Fatalf("run_created spec version = %d err = %v", created.SpecVersion, err)
	}
}

func TestRateLimitReservesSlotsOnTheKey(t *testing.T) {
	world := lockWorld(t)
	runID := lockRun(t, world, "")
	call := worlds.DataRateCreated{Key: "api", Limit: 1, PeriodMs: 1000, ExpiresAt: time.Now().Add(time.Hour)}

	first, err := inBand(t, world, runID, worlds.EventTypeRateCreated, "rate_a", call)
	if err != nil || first.EventType != worlds.EventTypeRateAcquired {
		t.Fatalf("first call = %+v err = %v, want rate_acquired", first, err)
	}
	second, err := inBand(t, world, runID, worlds.EventTypeRateCreated, "rate_b", call)
	if err != nil || second.EventType != worlds.EventTypeRateCreated {
		t.Fatalf("second call = %+v err = %v, want rate_created", second, err)
	}
	var waiting worlds.DataRateCreated
	if err := worlds.UnmarshalEventData(second.EventType, second.Data, &waiting); err != nil || waiting.AcquireAt == nil || !waiting.AcquireAt.After(time.Now()) {
		t.Fatalf("waiting call = %s err = %v, want a later acquireAt", second.Data, err)
	}
	// Its event holds what was committed, not the request.
	stored, err := world.EventsGet(context.Background(), worlds.EventsGetParams{RunID: runID, EventID: second.EventID})
	if err != nil || stored.EventType != worlds.EventTypeRateCreated || string(stored.Data) != string(second.Data) {
		t.Fatalf("stored = %+v err = %v", stored, err)
	}

	slot, _ := worlds.EventSlot(second.EventID)
	claim := worlds.DataRateAcquired{CreatedSlot: &slot}
	var early *worlds.TooEarlyError
	if _, err := inBand(t, world, runID, worlds.EventTypeRateAcquired, "rate_b", claim); !errors.As(err, &early) || early.RetryAfter <= 0 {
		t.Fatalf("early claim error = %v, want too early", err)
	}
	time.Sleep(time.Until(*waiting.AcquireAt))
	acquired, err := inBand(t, world, runID, worlds.EventTypeRateAcquired, "rate_b", claim)
	if err != nil || acquired.EventType != worlds.EventTypeRateAcquired {
		t.Fatalf("claim = %+v err = %v", acquired, err)
	}
	var data worlds.DataRateAcquired
	if err := worlds.UnmarshalEventData(acquired.EventType, acquired.Data, &data); err != nil || data.CreatedSlot == nil || *data.CreatedSlot != slot || data.AcquireAt == nil || !data.AcquireAt.Equal(*waiting.AcquireAt) {
		t.Fatalf("claim data = %s err = %v", acquired.Data, err)
	}
	if _, err := inBand(t, world, runID, worlds.EventTypeRateAcquired, "rate_b", claim); !errors.Is(err, worlds.ErrEntityConflict) {
		t.Fatalf("second claim error = %v, want a conflict", err)
	}
	if _, err := inBand(t, world, runID, worlds.EventTypeRateCreated, "rate_a", call); !errors.Is(err, worlds.ErrEntityConflict) {
		t.Fatalf("repeated call error = %v, want a conflict", err)
	}
}

func TestRateLimitRefusals(t *testing.T) {
	world := lockWorld(t)
	runID := lockRun(t, world, "")
	ctx := context.Background()
	call := worlds.DataRateCreated{Key: "api", Limit: 1, PeriodMs: 1000, ExpiresAt: time.Now().Add(time.Hour)}
	data, _ := worlds.MarshalEventData(worlds.EventTypeRateCreated, call)
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRateCreated, CorrelationID: "rate_out", Data: data}}); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("out-of-band call error = %v", err)
	}
	if _, err := inBand(t, world, runID, worlds.EventTypeRateFailed, "rate_failed", worlds.DataRateFailed{Reason: "max_wait"}); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("rate_failed error = %v", err)
	}
	reserved := call
	reserved.Key = "$sdk"
	if _, err := inBand(t, world, runID, worlds.EventTypeRateCreated, "rate_reserved", reserved); !errors.Is(err, worlds.ErrEventInvalid) || !errors.Is(err, worlds.ErrRateLimitCallInvalid) {
		t.Fatalf("reserved key error = %v", err)
	}
	reserved.AllowReservedKey = true
	if result, err := inBand(t, world, runID, worlds.EventTypeRateCreated, "rate_reserved", reserved); err != nil || result.EventType != worlds.EventTypeRateAcquired || containsJSONKey(result.Data, "allowReservedKey") {
		t.Fatalf("allowed reserved key = %+v err = %v", result, err)
	}
	invalid := call
	invalid.Limit = 0
	if _, err := inBand(t, world, runID, worlds.EventTypeRateCreated, "rate_invalid", invalid); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("invalid call error = %v", err)
	}
	// A slot past the call's deadline reserves nothing and fails the call.
	if _, err := inBand(t, world, runID, worlds.EventTypeRateCreated, "rate_now", call); err != nil {
		t.Fatal(err)
	}
	soon := call
	soon.ExpiresAt = time.Now().Add(10 * time.Millisecond)
	failed, err := inBand(t, world, runID, worlds.EventTypeRateCreated, "rate_late", soon)
	if err != nil || failed.EventType != worlds.EventTypeRateFailed {
		t.Fatalf("late call = %+v err = %v, want rate_failed", failed, err)
	}
	// A run below the rate limits' spec version takes no rate events.
	older := lockRun(t, world, "")
	setRunSpecVersion(t, world, older, worlds.SpecVersion)
	if _, err := inBand(t, world, older, worlds.EventTypeRateCreated, "rate_old", call); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("spec 9 run error = %v", err)
	}
}

func TestRateEventsInABatch(t *testing.T) {
	world := lockWorld(t)
	runID := lockRun(t, world, "")
	call := worlds.DataRateCreated{Key: "batched", Limit: 1, PeriodMs: 60_000, ExpiresAt: time.Now().Add(time.Hour)}
	batch := inBandBatch(t, world, runID, []worlds.EventsCreateRequest{
		lockEvent(t, worlds.EventTypeRateCreated, "rate_a", call),
		lockEvent(t, worlds.EventTypeRateCreated, "rate_b", call),
	})
	if batch.Results[0].Err != nil || batch.Results[0].EventType != worlds.EventTypeRateAcquired || batch.Results[1].Err != nil || batch.Results[1].EventType != worlds.EventTypeRateCreated {
		t.Fatalf("batch = %+v", batch.Results)
	}
	events := allEvents(t, world, runID)
	if len(events) != 3 || events[1].EventType != worlds.EventTypeRateAcquired || events[2].EventType != worlds.EventTypeRateCreated {
		t.Fatalf("events = %+v", events)
	}
}

func TestBatchOutcomeBarrier(t *testing.T) {
	world := lockWorld(t)
	runID := lockRun(t, world, "")
	refused := lockEvent(t, worlds.EventTypeStepCompleted, "step_missing", worlds.DataStepResult{})
	later := lockEvent(t, worlds.EventTypeWaitCreated, "wait_after", worlds.DataWaitCreated{ResumeAt: time.Now().Add(time.Hour)})
	batch := inBandBatch(t, world, runID, []worlds.EventsCreateRequest{refused, later})
	if batch.Results[0].Err == nil || !errors.Is(batch.Results[1].Err, worlds.ErrStepNotStartable) || batch.Allocated != 0 {
		t.Fatalf("in-band batch = %+v", batch)
	}
	// An out-of-band batch orders only each entity's own events.
	outOfBand, err := world.EventsCreateBatch(context.Background(), worlds.EventsCreateBatchParams{RunID: runID, Events: []worlds.EventsCreateRequest{refused, later}})
	if err != nil || outOfBand.Results[0].Err == nil || outOfBand.Results[1].Err != nil {
		t.Fatalf("out-of-band batch = %+v err = %v", outOfBand, err)
	}
}

func TestConsumedThroughIsStoredOnInBandWrites(t *testing.T) {
	world := lockWorld(t)
	runID := lockRun(t, world, "")
	ctx := context.Background()
	through := uint64(1)
	event := lockEvent(t, worlds.EventTypeWaitCreated, "wait_marked", worlds.DataWaitCreated{ResumeAt: time.Now().Add(time.Hour)})
	event.ConsumedThrough = &through
	count := seqInBand(t, world, runID)
	result, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: event, InBand: true, ExpectedSeqInBand: new(count)})
	if err != nil || result.Event == nil || result.Event.ConsumedThrough == nil || *result.Event.ConsumedThrough != 1 || result.Wait == nil {
		t.Fatalf("result = %+v err = %v", result, err)
	}
	step := lockEvent(t, worlds.EventTypeStepCreated, "step_marked", worlds.DataStepCreated{StepName: "s", Input: []byte(`"x"`)})
	step.ConsumedThrough = &through
	count = seqInBand(t, world, runID)
	batch, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchParams{RunID: runID, InBand: true, ExpectedSeqInBand: new(count), Events: []worlds.EventsCreateRequest{step}})
	if err != nil || batch.Results[0].Err != nil || batch.Results[0].Event == nil || batch.Results[0].Event.ConsumedThrough == nil || batch.Results[0].Step == nil {
		t.Fatalf("batch = %+v err = %v", batch, err)
	}
	// An out-of-band write records none.
	outOfBand := lockEvent(t, worlds.EventTypeWaitCreated, "wait_unmarked", worlds.DataWaitCreated{ResumeAt: time.Now().Add(time.Hour)})
	outOfBand.ConsumedThrough = &through
	if result, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: outOfBand}); err != nil || result.Event == nil || result.Event.ConsumedThrough != nil {
		t.Fatalf("out-of-band result = %+v err = %v", result, err)
	}
	events := allEvents(t, world, runID)
	if len(events) != 4 || events[1].ConsumedThrough == nil || events[2].ConsumedThrough == nil || events[3].ConsumedThrough != nil {
		t.Fatalf("events = %+v", events)
	}
}

func TestLockHandsTheSlotToTheNextWaiter(t *testing.T) {
	world := lockWorld(t)
	holder, waiter := lockRun(t, world, "dpl_a"), lockRun(t, world, "dpl_a")
	call := worlds.DataLockCreated{Key: "db", Concurrency: 1, LeaseTTLMs: 60_000, LockTicks: true}

	held, err := inBand(t, world, holder, worlds.EventTypeLockCreated, "lock_a", call)
	if err != nil || held.EventType != worlds.EventTypeLockAcquired || held.LockTick != nil {
		t.Fatalf("holder = %+v err = %v, want lock_acquired and no tick", held, err)
	}
	var holding worlds.DataLockAcquired
	if err := worlds.UnmarshalEventData(held.EventType, held.Data, &holding); err != nil || holding.FencingToken == nil || *holding.FencingToken != 1 {
		t.Fatalf("holder data = %s err = %v", held.Data, err)
	}
	queued, err := inBand(t, world, waiter, worlds.EventTypeLockCreated, "lock_b", call)
	if err != nil || queued.EventType != worlds.EventTypeLockCreated || queued.LockTick == nil || !worlds.IsLockTickID(queued.LockTick.ID) {
		t.Fatalf("waiter = %+v err = %v, want lock_created with a tick", queued, err)
	}
	var waiting worlds.DataLockCreated
	if err := worlds.UnmarshalEventData(queued.EventType, queued.Data, &waiting); err != nil || waiting.RetryAt == nil || waiting.LockTicks {
		t.Fatalf("waiter data = %s err = %v", queued.Data, err)
	}
	slot, _ := worlds.EventSlot(queued.EventID)
	claim := worlds.DataLockAcquired{CreatedSlot: &slot, LockTicks: true}
	otherKey, otherConcurrency, otherLease := "other", uint64(2), uint64(1)
	for name, mismatch := range map[string]worlds.DataLockAcquired{
		"key":         {CreatedSlot: &slot, Key: &otherKey},
		"concurrency": {CreatedSlot: &slot, Concurrency: &otherConcurrency},
		"lease":       {CreatedSlot: &slot, LeaseTTLMs: &otherLease},
	} {
		_, err := inBand(t, world, waiter, worlds.EventTypeLockAcquired, "lock_b", mismatch)
		checkLockRefused(t, "claim with another "+name, err, worlds.LockRequestMismatch)
	}
	for _, wrong := range []uint64{0, slot - 1} {
		_, err := inBand(t, world, waiter, worlds.EventTypeLockAcquired, "lock_b", worlds.DataLockAcquired{CreatedSlot: &wrong})
		checkLockRefused(t, "claim naming a slot without the call's lock_created", err, worlds.LockAcquiredWithoutCreated)
	}
	var early *worlds.TooEarlyError
	if _, err := inBand(t, world, waiter, worlds.EventTypeLockAcquired, "lock_b", claim); !errors.As(err, &early) || early.RetryAt == nil || early.LockTick == nil || early.LockTick.ID != queued.LockTick.ID {
		t.Fatalf("early claim error = %#v", err)
	}
	// A token the call never held is refused.
	_, err = inBand(t, world, holder, worlds.EventTypeLockReleased, "lock_a", worlds.DataLockReleased{FencingToken: 7})
	checkLockRefused(t, "release of another token", err, worlds.LockNotHeld)
	released, err := inBand(t, world, holder, worlds.EventTypeLockReleased, "lock_a", worlds.DataLockReleased{FencingToken: 1})
	if err != nil || len(released.LockHandoffs) != 1 || released.LockHandoffs[0].RunID != waiter || released.LockHandoffs[0].FencingToken != 2 || released.LockHandoffs[0].DeploymentID != "dpl_a" || released.LockHandoffs[0].WorkflowName != "locks" {
		t.Fatalf("release = %+v err = %v", released, err)
	}
	var release worlds.DataLockReleased
	if err := worlds.UnmarshalEventData(released.EventType, released.Data, &release); err != nil || release.Released == nil || !*release.Released || release.LeaseExpired == nil || *release.LeaseExpired {
		t.Fatalf("release data = %s err = %v", released.Data, err)
	}
	// A release repeated after the slot moved on says it released nothing
	// new, as the call's kept end tells.
	if again, err := inBand(t, world, holder, worlds.EventTypeLockReleased, "lock_a", worlds.DataLockReleased{FencingToken: 1}); err != nil || len(again.Data) == 0 {
		t.Fatalf("repeated release = %+v err = %v", again, err)
	}
	claimed, err := inBand(t, world, waiter, worlds.EventTypeLockAcquired, "lock_b", claim)
	if err != nil || claimed.EventType != worlds.EventTypeLockAcquired {
		t.Fatalf("claim = %+v err = %v", claimed, err)
	}
	var claimedData worlds.DataLockAcquired
	if err := worlds.UnmarshalEventData(claimed.EventType, claimed.Data, &claimedData); err != nil || claimedData.FencingToken == nil || *claimedData.FencingToken != 2 || claimedData.CreatedSlot == nil || *claimedData.CreatedSlot != slot {
		t.Fatalf("claim data = %s err = %v", claimed.Data, err)
	}
	if _, err := inBand(t, world, waiter, worlds.EventTypeLockAcquired, "lock_b", claim); !errors.Is(err, worlds.ErrEntityConflict) {
		t.Fatalf("second claim error = %v", err)
	}
}

func TestLockRefusals(t *testing.T) {
	world := lockWorld(t)
	runID := lockRun(t, world, "")
	call := worlds.DataLockCreated{Key: "db", Concurrency: 1, LeaseTTLMs: 60_000}
	if _, err := inBand(t, world, runID, worlds.EventTypeLockFailed, "lock_failed", worlds.DataLockFailed{Reason: "expired"}); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("lock_failed error = %v", err)
	}
	short := call
	short.LeaseTTLMs = 10
	if _, err := inBand(t, world, runID, worlds.EventTypeLockCreated, "lock_short", short); !errors.Is(err, worlds.ErrEventInvalid) || !errors.Is(err, worlds.ErrLockCallInvalid) {
		t.Fatalf("short lease error = %v", err)
	}
	_, err := inBand(t, world, runID, worlds.EventTypeLockAcquired, "lock_unknown", worlds.DataLockAcquired{})
	checkLockRefused(t, "claim of an unknown call", err, worlds.LockCallUnknown)
	_, err = inBand(t, world, runID, worlds.EventTypeLockReleased, "lock_unknown", worlds.DataLockReleased{FencingToken: 1})
	checkLockRefused(t, "release of an unknown call", err, worlds.LockCallUnknown)
	wide := call
	wide.Concurrency = DefaultMaxLockConcurrency + 1
	failed, err := inBand(t, world, runID, worlds.EventTypeLockCreated, "lock_wide", wide)
	var refusal worlds.DataLockFailed
	if err != nil || failed.EventType != worlds.EventTypeLockFailed || worlds.UnmarshalEventData(failed.EventType, failed.Data, &refusal) != nil || refusal.Reason != "concurrency_too_high" || refusal.MaxConcurrency == nil || *refusal.MaxConcurrency != DefaultMaxLockConcurrency {
		t.Fatalf("wide call = %+v %s err = %v, want lock_failed concurrency_too_high", failed, failed.Data, err)
	}
	if _, err := inBand(t, world, runID, worlds.EventTypeLockCreated, "lock_a", call); err != nil {
		t.Fatal(err)
	}
	if _, err := inBand(t, world, runID, worlds.EventTypeLockCreated, "lock_a", call); !errors.Is(err, worlds.ErrEntityConflict) {
		t.Fatalf("repeated call error = %v", err)
	}
	older := lockRun(t, world, "")
	setRunSpecVersion(t, world, older, worlds.SpecVersionRateLimits)
	if _, err := inBand(t, world, older, worlds.EventTypeLockCreated, "lock_old", call); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("spec 10 run error = %v", err)
	}
}

// TestLockWaitlistFullAtTheDefaultLimits checks a key held by
// DefaultMaxLockConcurrency calls with DefaultMaxLockWaiters waiting, each
// with long names, fits its item, and that a call that would wait on it
// too fails with waitlist_full.
func TestLockWaitlistFullAtTheDefaultLimits(t *testing.T) {
	world := lockWorld(t)
	runID := lockRun(t, world, "")
	call := worlds.DataLockCreated{Key: "crowded", Concurrency: DefaultMaxLockConcurrency, LeaseTTLMs: 60_000}
	now := time.Now()
	wake := worlds.LockWake{DeploymentID: "dpl_" + strings.Repeat("d", 40), WorkflowName: "workflow//./src/workflows/" + strings.Repeat("w", 40)}
	entry := func(index int, status worlds.LockEntryStatus) worlds.LockEntry {
		return worlds.LockEntry{RunID: worlds.NewRunID(), CorrelationID: fmt.Sprintf("lock_%026d", index), Status: status, Concurrency: DefaultMaxLockConcurrency, LeaseTTL: 24 * time.Hour, Wake: wake}
	}
	state := worlds.LockKeyState{LastToken: DefaultMaxLockConcurrency, LastSeq: DefaultMaxLockWaiters}
	for index := range DefaultMaxLockConcurrency {
		held := entry(index, worlds.LockEntryHeld)
		held.FencingToken, held.HeldAt, held.LeaseExpiresAt = uint64(index+1), now, now.Add(time.Hour)
		state.Entries = append(state.Entries, held)
	}
	for index := range DefaultMaxLockWaiters {
		queued := entry(DefaultMaxLockConcurrency+index, worlds.LockEntryQueued)
		queued.Seq, queued.RetryAt = uint64(index+1), now.Add(time.Minute)
		state.Entries = append(state.Entries, queued)
	}
	if size := len(mustJSON(t, state)); size > 300<<10 {
		t.Fatalf("state at the default limits = %d bytes, want under 300 KB", size)
	}
	putLockState(t, world, call.Key, state)
	failed, err := inBand(t, world, runID, worlds.EventTypeLockCreated, "lock_late", call)
	var refusal worlds.DataLockFailed
	if err != nil || failed.EventType != worlds.EventTypeLockFailed || worlds.UnmarshalEventData(failed.EventType, failed.Data, &refusal) != nil || refusal.Reason != "waitlist_full" {
		t.Fatalf("late call = %+v %s err = %v, want lock_failed waitlist_full", failed, failed.Data, err)
	}
}

func TestRunEndReclaimsItsLockCalls(t *testing.T) {
	world := lockWorld(t)
	holder, waiter := lockRun(t, world, ""), lockRun(t, world, "")
	call := worlds.DataLockCreated{Key: "db", Concurrency: 1, LeaseTTLMs: 60_000}
	if _, err := inBand(t, world, holder, worlds.EventTypeLockCreated, "lock_a", call); err != nil {
		t.Fatal(err)
	}
	queued, err := inBand(t, world, waiter, worlds.EventTypeLockCreated, "lock_b", call)
	if err != nil || queued.EventType != worlds.EventTypeLockCreated {
		t.Fatalf("waiter = %+v err = %v", queued, err)
	}
	// The holder's other call, waiting on another key, is withdrawn too.
	other := call
	other.Key = "other"
	if _, err := inBand(t, world, waiter, worlds.EventTypeLockCreated, "lock_c", other); err != nil {
		t.Fatal(err)
	}
	if _, err := inBand(t, world, holder, worlds.EventTypeLockCreated, "lock_d", other); err != nil {
		t.Fatal(err)
	}
	completed, err := inBand(t, world, holder, worlds.EventTypeRunCompleted, "", worlds.DataRunCompleted{})
	if err != nil || len(completed.LockHandoffs) != 1 || completed.LockHandoffs[0].RunID != waiter || completed.LockHandoffs[0].CorrelationID != "lock_b" {
		t.Fatalf("run end = %+v err = %v", completed, err)
	}
	slot, _ := worlds.EventSlot(queued.EventID)
	if claimed, err := inBand(t, world, waiter, worlds.EventTypeLockAcquired, "lock_b", worlds.DataLockAcquired{CreatedSlot: &slot}); err != nil || claimed.EventType != worlds.EventTypeLockAcquired {
		t.Fatalf("claim after the reclaim = %+v err = %v", claimed, err)
	}
	if _, err := inBand(t, world, holder, worlds.EventTypeLockAcquired, "lock_d", worlds.DataLockAcquired{CreatedSlot: &slot}); !errors.Is(err, worlds.ErrEntityConflict) {
		t.Fatalf("claim on an ended run error = %v", err)
	}
	if state := lockState(t, world, "other"); len(state.Entries) != 1 || state.Entries[0].RunID != waiter {
		t.Fatalf("other key = %+v, want only the waiter's call", state)
	}
}

func TestRunEndReclaimsCallsOnManyKeys(t *testing.T) {
	world := lockWorld(t)
	runID := lockRun(t, world, "")
	keys := 19
	for index := range keys {
		call := worlds.DataLockCreated{Key: "key-" + string(rune('a'+index)), Concurrency: 1, LeaseTTLMs: 60_000}
		if _, err := inBand(t, world, runID, worlds.EventTypeLockCreated, "lock_"+string(rune('a'+index)), call); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := inBand(t, world, runID, worlds.EventTypeRunFailed, "", worlds.DataRunFailed{}); err != nil {
		t.Fatal(err)
	}
	for index := range keys {
		if state := lockState(t, world, "key-"+string(rune('a'+index))); len(state.Entries) != 0 {
			t.Fatalf("key %d still holds %+v", index, state.Entries)
		}
	}
}

// helpers

// lockWorld returns a World on a fresh DynamoDB Local table.
func lockWorld(t *testing.T) *World {
	t.Helper()
	client := dynamoClient(t)
	return dynamoWorld(t, client, newTable(t, client))
}

// lockRun creates a run of workflow locks on deployment.
func lockRun(t *testing.T, world *World, deployment string) worlds.RunID {
	t.Helper()
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(context.Background(), worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "locks", DeploymentID: deployment, Input: []byte(`"input"`)}); err != nil {
		t.Fatal(err)
	}
	return runID
}

// inBand appends an event with data as an in-band write.
func inBand(t *testing.T, world *World, runID worlds.RunID, eventType worlds.EventType, correlationID string, data any) (worlds.EventResult, error) {
	t.Helper()
	count := seqInBand(t, world, runID)
	return world.EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: runID, Event: lockEvent(t, eventType, correlationID, data), InBand: true, ExpectedSeqInBand: new(count)})
}

// inBandBatch appends events as one in-band batch.
func inBandBatch(t *testing.T, world *World, runID worlds.RunID, events []worlds.EventsCreateRequest) worlds.EventBatchResult {
	t.Helper()
	count := seqInBand(t, world, runID)
	batch, err := world.EventsCreateBatch(context.Background(), worlds.EventsCreateBatchParams{RunID: runID, InBand: true, ExpectedSeqInBand: new(count), Events: events})
	if err != nil {
		t.Fatal(err)
	}
	return batch
}

func seqInBand(t *testing.T, world *World, runID worlds.RunID) int {
	t.Helper()
	page, err := world.EventsList(context.Background(), worlds.EventsListParams{RunID: runID})
	if err != nil {
		t.Fatal(err)
	}
	return page.Snapshot.SeqInBand
}

func lockEvent(t *testing.T, eventType worlds.EventType, correlationID string, data any) worlds.EventsCreateRequest {
	t.Helper()
	return worlds.EventsCreateRequest{EventType: eventType, CorrelationID: correlationID, Data: mustData(t, eventType, data)}
}

func allEvents(t *testing.T, world *World, runID worlds.RunID) []worlds.Event {
	t.Helper()
	page, err := world.EventsList(context.Background(), worlds.EventsListParams{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 1000}})
	if err != nil {
		t.Fatal(err)
	}
	return page.Data
}

// setRunSpecVersion stamps a run with another spec version, as an older
// World would have created it.
func setRunSpecVersion(t *testing.T, world *World, runID worlds.RunID, version int) {
	t.Helper()
	if _, err := world.dynamo.UpdateItem(context.Background(), &dynamodb.UpdateItemInput{
		TableName:                 awsv2.String(world.config.TableName),
		Key:                       runKey(string(runID)),
		UpdateExpression:          awsv2.String("SET specVersion = :version"),
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":version": avn(int64(version))},
	}); err != nil {
		t.Fatal(err)
	}
}

// putLockState stores a lock key's state, as writes would have left it.
func putLockState(t *testing.T, world *World, lockKey string, state worlds.LockKeyState) {
	t.Helper()
	item := merge(lockItemKey(lockKey, ""), map[string]ddb.AttributeValue{"state": avs(string(mustJSON(t, state))), "version": avn(1)})
	if _, err := world.dynamo.PutItem(context.Background(), &dynamodb.PutItemInput{TableName: awsv2.String(world.config.TableName), Item: item}); err != nil {
		t.Fatal(err)
	}
}

// lockState reads a lock key's stored state.
func lockState(t *testing.T, world *World, lockKey string) worlds.LockKeyState {
	t.Helper()
	item, found, err := world.item(context.Background(), lockItemKey(lockKey, ""))
	if err != nil {
		t.Fatal(err)
	}
	var state worlds.LockKeyState
	if found {
		if err := json.Unmarshal([]byte(read(item, "state")), &state); err != nil {
			t.Fatal(err)
		}
	}
	return state
}

func containsJSONKey(data []byte, name string) bool {
	var fields map[string]json.RawMessage
	if json.Unmarshal(data, &fields) != nil {
		return false
	}
	_, ok := fields[name]
	return ok
}

// mustData returns event Data of eventType holding value.
func mustData(t *testing.T, eventType worlds.EventType, value any) []byte {
	t.Helper()
	data, err := worlds.MarshalEventData(eventType, value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// checkLockRefused fails t unless err is a *worlds.LockRefusedError with
// code that matches worlds.ErrEventInvalid.
func checkLockRefused(t *testing.T, name string, err error, code string) {
	t.Helper()
	if refused, ok := errors.AsType[*worlds.LockRefusedError](err); !ok || refused.Code != code || !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("%s = %v, want a lock refusal %s", name, err, code)
	}
}
