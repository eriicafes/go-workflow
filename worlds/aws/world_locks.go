package awsworld

import (
	"context"
	"errors"
	"time"

	awsv2 "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
)

var _ worlds.Locks = (*World)(nil)

// LocksTick runs a lock tick as the World rules decide it: it closes the
// calls of ended runs holding or handed a slot of the tick's key, closes
// holders whose lease ran out, sends back grants nobody claimed, hands free
// slots to the queue's heads, and names the next tick while the tick's
// deployment has calls waiting on the key, keeping the tick's item for
// lockTickRetention more. It commits the key's new state conditioned on the
// version it read, deciding again while another writer changed it. A tick
// the World never named, or whose item expired, is refused with
// worlds.ErrEventInvalid.
func (w *World) LocksTick(ctx context.Context, input worlds.LocksTickParams) (worlds.LocksTickResult, error) {
	decided, err := w.decide(ctx, "", runtime.RulesLocksTick(input), false)
	if err != nil {
		return worlds.LocksTickResult{}, err
	}
	if decided.Result.LockTick == nil {
		return worlds.LocksTickResult{}, errors.New("workflow/aws: the World rules answered a lock tick without its result")
	}
	result := runtime.ToLocksTickResult(*decided.Result.LockTick)
	if result.Next != nil {
		if _, err := w.dynamo.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName:                 awsv2.String(w.config.TableName),
			Key:                       lockTickKey(input.ID),
			UpdateExpression:          awsv2.String("SET #ttl = :ttl"),
			ConditionExpression:       awsv2.String("attribute_exists(pk)"),
			ExpressionAttributeNames:  map[string]string{"#ttl": "ttl"},
			ExpressionAttributeValues: map[string]ddb.AttributeValue{":ttl": avn(w.now().Add(lockTickRetention).Unix())},
		}); err != nil && !conditional(err) {
			return worlds.LocksTickResult{}, err
		}
	}
	return result, nil
}

// lockTickItem is the item of the tick id, which serves the queue of key of
// tag for deployment deploymentID.
func lockTickItem(id, lockKey, tag, deploymentID string, now time.Time) map[string]ddb.AttributeValue {
	return merge(lockTickKey(id), map[string]ddb.AttributeValue{"key": avs(lockKey), "tag": avs(tag), "deploymentId": avs(deploymentID), "ttl": avn(now.Add(lockTickRetention).Unix())})
}
