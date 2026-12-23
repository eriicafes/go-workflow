package awsworld

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"time"

	awsv2 "github.com/aws/aws-sdk-go-v2/aws"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/eriicafes/go-workflow/worlds"
)

var _ worlds.Locks = (*World)(nil)

// LocksTick runs a lock tick: it does the housekeeping of the tick's key,
// closing holders whose lease ran out and handing free slots to the queue's
// heads, and names the next tick while the tick's deployment has calls
// waiting on the key: the deployment input names. A tick the World never named, or whose item expired,
// does nothing and names no next tick.
func (w *World) LocksTick(ctx context.Context, input worlds.LocksTickParams) (worlds.LocksTickResult, error) {
	if !worlds.IsLockTickID(input.ID) {
		return worlds.LocksTickResult{}, fmt.Errorf("%w: lock tick ID %q is malformed", worlds.ErrEventInvalid, input.ID)
	}
	tick, found, err := w.item(ctx, lockTickKey(input.ID))
	if err != nil || !found {
		return worlds.LocksTickResult{}, err
	}
	lockKey, tag, owner := read(tick, "key"), read(tick, "tag"), read(tick, "deploymentId")
	for attempt := 0; ; attempt++ {
		result, err := w.lockTick(ctx, input.ID, lockKey, tag, owner, input.DeploymentID)
		if !contended(err) {
			return result, err
		}
		if attempt+1 >= maxAppendAttempts {
			return worlds.LocksTickResult{}, fmt.Errorf("workflow/aws: lock tick still contended after %d attempts: %w", maxAppendAttempts, err)
		}
		if err := sleep(ctx, backoff(attempt, 5*time.Millisecond, 250*time.Millisecond)); err != nil {
			return worlds.LocksTickResult{}, err
		}
	}
}

// lockTick runs a tick once, on the key's state as it reads it: it commits
// the key's new state conditioned on the version it read, with the ends of
// the calls it closed. The tick serves the queue of deployment owner, and
// names its next tick while deployment deploymentID has calls waiting.
func (w *World) lockTick(ctx context.Context, id, lockKey, tag, owner, deploymentID string) (worlds.LocksTickResult, error) {
	itemKey := lockItemKey(lockKey, tag)
	item, found, err := w.item(ctx, itemKey)
	if err != nil {
		return worlds.LocksTickResult{}, err
	}
	var state worlds.LockKeyState
	if found {
		if err := json.Unmarshal([]byte(read(item, "state")), &state); err != nil {
			return worlds.LocksTickResult{}, fmt.Errorf("workflow/aws: decode lock key state: %w", err)
		}
	}
	now := w.now()
	// A release by no call is the key's housekeeping alone.
	decision := worlds.DecideLockRelease(state, worlds.LockCallRef{}, 0, now)
	encoded, err := json.Marshal(decision.State)
	if err != nil {
		return worlds.LocksTickResult{}, err
	}
	table := awsv2.String(w.config.TableName)
	put := &ddb.Put{TableName: table, Item: versioned(merge(itemKey, map[string]ddb.AttributeValue{"state": avs(string(encoded))}))}
	if found {
		put.ConditionExpression, put.ExpressionAttributeValues = awsv2.String("version = :readVersion"), map[string]ddb.AttributeValue{":readVersion": item["version"]}
	} else {
		put.ConditionExpression = awsv2.String("attribute_not_exists(pk)")
	}
	items := []ddb.TransactWriteItem{{Put: put}}
	for _, call := range decision.Closed {
		closed, err := json.Marshal(call)
		if err != nil {
			return worlds.LocksTickResult{}, err
		}
		items = append(items, ddb.TransactWriteItem{Update: &ddb.Update{
			TableName:                 table,
			Key:                       lockCallKey(call.RunID, call.CorrelationID),
			UpdateExpression:          awsv2.String("SET closed = :closed, version = :version"),
			ConditionExpression:       awsv2.String("attribute_exists(pk)"),
			ExpressionAttributeValues: map[string]ddb.AttributeValue{":closed": avs(string(closed)), ":version": avn(rand.Int64())},
		}})
	}
	result := worlds.LocksTickResult{LockHandoffs: decision.Handoffs}
	if lockWaiters(decision.State, deploymentID) {
		result.Next = &worlds.LockTickRef{ID: id, At: lockTickAt(decision.State, now)}
		// The tick's item lives on while the tick runs.
		items = append(items, ddb.TransactWriteItem{Put: &ddb.Put{TableName: table, Item: lockTickItem(id, lockKey, tag, owner, now)}})
	}
	if err := w.transact(ctx, items); err != nil {
		return worlds.LocksTickResult{}, err
	}
	return result, nil
}

// lockTickItem is the item of the tick id, which serves the queue of key of
// tag for deployment deploymentID.
func lockTickItem(id, lockKey, tag, deploymentID string, now time.Time) map[string]ddb.AttributeValue {
	return merge(lockTickKey(id), map[string]ddb.AttributeValue{"key": avs(lockKey), "tag": avs(tag), "deploymentId": avs(deploymentID), "ttl": avn(now.Add(lockTickRetention).Unix())})
}
