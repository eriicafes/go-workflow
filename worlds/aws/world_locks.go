package awsworld

import (
	"context"
	"time"

	awsv2 "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
)

var _ worlds.Locks = (*World)(nil)

// LocksTick runs a lock tick as the native core decides it (see
// runtime.TickLock), keeping the tick's item for lockTickRetention more
// while it names a next tick. It commits the key's new state conditioned on
// the version it read, deciding again while another writer changed it. A
// tick the World never named, or whose item expired, is refused with
// worlds.ErrEventInvalid.
func (w *World) LocksTick(ctx context.Context, input worlds.LocksTickParams) (worlds.LocksTickResult, error) {
	result, err := runtime.TickLock(ctx, w, input)
	if err != nil {
		return worlds.LocksTickResult{}, err
	}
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
