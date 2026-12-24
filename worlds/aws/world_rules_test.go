package awsworld

import (
	"context"
	"fmt"
	"testing"

	awsv2 "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
)

// TestRunEndReleasesTheRestThroughReclaims checks a run that ends holding
// more lock calls and hooks than DefaultMaxRunEndRecords lets its end
// release has them released right after, a transaction each, and its end
// answers with every slot that handed on.
func TestRunEndReleasesTheRestThroughReclaims(t *testing.T) {
	world := lockWorld(t)
	holder, waiter := lockRun(t, world, ""), lockRun(t, world, "")
	const n = 15
	createLocksAndHooks(t, world, holder, n)
	// lock_9's call is released last, by a reclaim.
	if _, err := inBand(t, world, waiter, worlds.EventTypeLockCreated, "lock_w", worlds.DataLockCreated{Key: "key_9", Concurrency: 1, LeaseTTLMs: 60_000}); err != nil {
		t.Fatal(err)
	}
	ended, err := inBand(t, world, holder, worlds.EventTypeRunCompleted, "", worlds.DataRunCompleted{})
	if err != nil {
		t.Fatal(err)
	}
	if len(ended.LockHandoffs) != 1 || ended.LockHandoffs[0].RunID != waiter || ended.LockHandoffs[0].CorrelationID != "lock_w" {
		t.Fatalf("run end handoffs = %+v, want lock_w alone", ended.LockHandoffs)
	}
	checkReleased(t, world, holder, n)
	if record, found, err := world.queueRecord(context.Background(), reclaimMessageID(holder)); err != nil || found {
		t.Fatalf("reclaim message = %+v found = %v err = %v, want it deleted once the release ended", record, found, err)
	}
}

// helpers

// createLocksAndHooks has the run make n lock calls, each on its own key
// key_<index>, and create n hooks.
func createLocksAndHooks(t *testing.T, world *World, runID worlds.RunID, n int) {
	t.Helper()
	for index := range n {
		call := worlds.DataLockCreated{Key: fmt.Sprintf("key_%d", index), Concurrency: 1, LeaseTTLMs: 60_000}
		if _, err := inBand(t, world, runID, worlds.EventTypeLockCreated, fmt.Sprintf("lock_%d", index), call); err != nil {
			t.Fatal(err)
		}
		hook := worlds.DataHookCreated{Token: fmt.Sprintf("token_%s_%d", runID, index)}
		if _, err := inBand(t, world, runID, worlds.EventTypeHookCreated, fmt.Sprintf("hook_%d", index), hook); err != nil {
			t.Fatal(err)
		}
	}
}

// endAlone commits the run's run_completed without the reclaims that
// follow it, as a process that stopped right after would, and fails the
// test unless it left something to release.
func endAlone(t *testing.T, world *World, runID worlds.RunID) {
	t.Helper()
	ctx := context.Background()
	call, err := runtime.RulesCreate(worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCompleted, Data: jsonData(worlds.EventTypeRunCompleted, `{"output":null}`)}, InBand: true, ExpectedSeqInBand: seqInBand(t, world, runID)})
	if err != nil {
		t.Fatal(err)
	}
	store := newRulesStore(world)
	decided, err := runtime.Decide(ctx, store, runtime.NewRulesStart(call, world.now(), "", world.limits))
	if err != nil || decided.Error != nil || decided.ReclaimPending == nil {
		t.Fatalf("end = %+v err = %v, want a reclaim pending", decided, err)
	}
	plan, err := store.plan(ctx, decided, runID, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := world.transact(ctx, plan.items); err != nil {
		t.Fatal(err)
	}
}

// checkReleased fails the test unless the run's n lock calls are closed and
// its n hooks and their tokens are gone.
func checkReleased(t *testing.T, world *World, runID worlds.RunID, n int) {
	t.Helper()
	ctx := context.Background()
	open := 0
	err := world.query(ctx, &dynamodb.QueryInput{
		KeyConditionExpression:    awsv2.String("pk = :pk AND begins_with(sk, :prefix)"),
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":pk": avs(runPartitionKey(string(runID))), ":prefix": avs(lockCallPrefix)},
		ConsistentRead:            awsv2.Bool(true),
	}, func(item map[string]ddb.AttributeValue) bool {
		if lockCallFromItem(item).Closed == nil {
			open++
		}
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	if open != 0 {
		t.Fatalf("%d calls of the ended run left open", open)
	}
	for index := range n {
		for _, k := range []map[string]ddb.AttributeValue{hookKey(fmt.Sprintf("hook_%d", index)), tokenKey(fmt.Sprintf("token_%s_%d", runID, index))} {
			if _, found, err := world.item(ctx, k); err != nil || found {
				t.Fatalf("item %v found = %v err = %v, want it deleted", k, found, err)
			}
		}
		if state := lockState(t, world, fmt.Sprintf("key_%d", index)); len(state.Entries) > 1 || len(state.Entries) == 1 && state.Entries[0].RunID == runID {
			t.Fatalf("key_%d = %+v, want the ended run's call gone", index, state)
		}
	}
}
