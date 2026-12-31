package awsworld

import (
	"context"
	"errors"
	"fmt"
	"testing"

	awsv2 "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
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
	if _, err := inBand(t, world, waiter, worlds.EventTypeLockCreated, "lock_w", protocol.LockCreatedData{Key: "key_9", Concurrency: 1, LeaseTtlMs: 60_000}); err != nil {
		t.Fatal(err)
	}
	ended, err := inBand(t, world, holder, worlds.EventTypeRunCompleted, "", protocol.RunCompletedData{})
	if err != nil {
		t.Fatal(err)
	}
	if len(ended.LockHandoffs) != 1 || ended.LockHandoffs[0].RunID != waiter || ended.LockHandoffs[0].CorrelationID != "lock_w" {
		t.Fatalf("run end handoffs = %+v, want lock_w alone", ended.LockHandoffs)
	}
	checkReleased(t, world, holder, n)
	// The reclaim message stays queued for a process that stops before the
	// release ends; its delivery finds nothing left and deletes it.
	record, found, err := world.queueRecord(context.Background(), reclaimMessageID(holder))
	if err != nil || !found {
		t.Fatalf("reclaim message found = %v err = %v, want it queued with the run's end", found, err)
	}
	if err := world.recoverReclaim(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	if _, found, err := world.queueRecord(context.Background(), reclaimMessageID(holder)); err != nil || found {
		t.Fatalf("reclaim message found = %v err = %v, want it deleted by its delivery", found, err)
	}
}

// TestCommitOverATransaction checks a commit of more items than a DynamoDB
// transaction holds is whole or absent when the process stops at any of its
// requests, and that the run's next read or write has every step.
func TestCommitOverATransaction(t *testing.T) {
	const size = 64
	client := dynamoClient(t)
	table := newTable(t, client)
	ctx := context.Background()
	next := map[string]func(t *testing.T, world *World, runID worlds.RunID){
		"StepsGet": func(t *testing.T, world *World, runID worlds.RunID) {
			if step, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: "step_63"}); err != nil || step.Status != worlds.StatusPending || string(step.Input) != `"input"` {
				t.Fatalf("step = %+v, %v", step, err)
			}
		},
		"StepsList": func(*testing.T, *World, worlds.RunID) {},
		"write": func(t *testing.T, world *World, runID worlds.RunID) {
			if result, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: lockEvent(t, worlds.EventTypeStepStarted, "step_63", protocol.StepStartedData{StepName: "a", Attempt: 1})}); err != nil || result.Step == nil || result.Step.Status != worlds.StatusRunning {
				t.Fatalf("step_started = %+v, %v", result, err)
			}
		},
		"repeated creation": func(t *testing.T, world *World, runID worlds.RunID) {
			_, err := inBand(t, world, runID, worlds.EventTypeStepCreated, "step_63", protocol.StepCreatedData{StepName: "a", Input: []byte(`"other"`)})
			if !errors.Is(err, worlds.ErrEntityConflict) {
				t.Fatalf("second creation = %v, want a conflict", err)
			}
		},
	}
	for name, check := range next {
		for transactions := range 2 {
			t.Run(fmt.Sprintf("%s after %d transactions", name, transactions), func(t *testing.T) {
				runID := lockRun(t, dynamoWorld(t, client, table), "")
				events := make([]worlds.EventsCreateRequest, size)
				for i := range events {
					events[i] = lockEvent(t, worlds.EventTypeStepCreated, fmt.Sprintf("step_%02d", i), protocol.StepCreatedData{StepName: "a", Input: []byte(`"input"`)})
				}
				stopping := dynamoWorld(t, &stopsWriting{dynamoAPI: client, after: transactions}, table)
				_, err := stopping.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runID, InBand: true, ExpectedSeqInBand: new(1), Events: events})
				world := dynamoWorld(t, client, table)
				log, listErr := world.EventsList(ctx, worlds.EventsListInput{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 100}})
				if listErr != nil {
					t.Fatal(listErr)
				}
				if transactions == 0 {
					steps, listErr := world.StepsList(ctx, worlds.StepsListInput{RunID: runID})
					if err == nil || len(log.Data) != 1 || log.Snapshot.SeqInBand != 1 || listErr != nil || len(steps.Data) != 0 {
						t.Fatalf("refused commit = %v, left %d events and %d steps, %v", err, len(log.Data), len(steps.Data), listErr)
					}
					return
				}
				if err != nil || len(log.Data) != size+1 || log.Snapshot.SeqInBand != size+1 {
					t.Fatalf("commit = %v, %d events, in-band count %d", err, len(log.Data), log.Snapshot.SeqInBand)
				}
				check(t, world, runID)
				steps, err := world.StepsList(ctx, worlds.StepsListInput{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 100}})
				if err != nil || len(steps.Data) != size {
					t.Fatalf("steps = %d, %v, want %d", len(steps.Data), err, size)
				}
				if meta, _, err := world.item(ctx, runKey(string(runID))); err != nil || meta[pendingViews] != nil {
					t.Fatalf("pending steps left, %v", err)
				}
			})
		}
	}
}

// helpers

// stopsWriting is a DynamoDB client of a process that stops after so many
// transactions: every later one fails.
type stopsWriting struct {
	dynamoAPI
	after int
}

func (d *stopsWriting) TransactWriteItems(ctx context.Context, input *dynamodb.TransactWriteItemsInput, options ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	if d.after == 0 {
		return nil, errors.New("stopped")
	}
	d.after--
	return d.dynamoAPI.TransactWriteItems(ctx, input, options...)
}

// createLocksAndHooks has the run make n lock calls, each on its own key
// key_<index>, and create n hooks.
func createLocksAndHooks(t *testing.T, world *World, runID worlds.RunID, n int) {
	t.Helper()
	for index := range n {
		call := protocol.LockCreatedData{Key: fmt.Sprintf("key_%d", index), Concurrency: 1, LeaseTtlMs: 60_000}
		if _, err := inBand(t, world, runID, worlds.EventTypeLockCreated, fmt.Sprintf("lock_%d", index), call); err != nil {
			t.Fatal(err)
		}
		hook := protocol.HookCreatedData{Token: fmt.Sprintf("token_%s_%d", runID, index)}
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
	stopped := &stopsAfterCommit{World: world}
	if _, err := runtime.CreateEvent(context.Background(), stopped, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCompleted, Data: marshalData(protocol.RunCompletedData{})}, InBand: true, ExpectedSeqInBand: new(seqInBand(t, world, runID))}); err != nil || stopped.reclaim == nil {
		t.Fatalf("end err = %v reclaim = %v, want a reclaim left", err, stopped.reclaim)
	}
}

// stopsAfterCommit is a World whose process stops once a transaction
// committed: every later transaction fails. reclaim is the run the commit
// left to runs.reclaim.
type stopsAfterCommit struct {
	*World
	committed bool
	reclaim   *protocol.RunID
}

func (w *stopsAfterCommit) Transact(ctx context.Context, write func(worlds.StoreReader) (protocol.StoreCommit, error)) error {
	if w.committed {
		return errors.New("stopped")
	}
	err := w.World.Transact(ctx, func(read worlds.StoreReader) (protocol.StoreCommit, error) {
		commit, err := write(read)
		w.reclaim = commit.Reclaim
		return commit, err
	})
	w.committed = err == nil
	return err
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
