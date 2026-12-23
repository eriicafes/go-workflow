package awsworld

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"strings"
	"time"

	awsv2 "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	sch "github.com/aws/aws-sdk-go-v2/service/scheduler/types"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

const (
	// maxBatchWrite is DynamoDB's BatchWriteItem request limit.
	maxBatchWrite = 25
	// reclaimRecoveryDelay is how long after a run's end its reclaim
	// message is delivered.
	reclaimRecoveryDelay = time.Minute
)

// The World rules decide retention. The write that ends a run sets its
// expiredAt Config.DataRetention after its end, and the run's expiry
// delivery, queued for when the run first has something to expire, calls
// runs.expire: it deletes the run's data once expiredAt has passed, its
// hooks whose token retention has ended, and, Config.MetadataRetention after
// the run ended, or once its last retained token's retention ends, the run
// with every item of it. The delivery is queued again for the next time
// runs.expire reports.
//
// When a run's data is deleted, the run, step, event, hook, and token items
// stay, the payloads in the run's event items go, and its streams are left
// empty and closed. The decision sets expiredAt, so the run's payloads are
// unreadable before they are deleted, and the META item's dataPurged is set
// once its items are, so runs.expire deletes again what a deletion cut
// short left.

// firstExpiry returns when a run that just ended first has something to
// expire, or nil when nothing of it ever does: the earliest of its
// expiredAt, unless the commit that ended it purged its data,
// Config.MetadataRetention after its end, and the end of the token
// retention of a hook its end kept, capped at the hook retention limit
// after its end. The expiry delivery reports each later time itself.
func (w *World) firstExpiry(ctx context.Context, store *rulesStore, run worlds.Run, purged bool) (*time.Time, error) {
	var due *time.Time
	earliest := func(at time.Time) {
		if due == nil || at.Before(*due) {
			due = &at
		}
	}
	if run.ExpiredAt != nil && !purged {
		earliest(*run.ExpiredAt)
	}
	if run.CompletedAt == nil {
		return due, nil
	}
	if retention := w.config.MetadataRetention; retention > 0 {
		earliest(run.CompletedAt.Add(retention))
	}
	hooks, err := store.Read(ctx, protocol.RulesRead{RunHooks: &protocol.RulesReadRunHooks{RunID: protocol.RunID(run.RunID)}})
	if err != nil {
		return nil, err
	}
	if hooks.Hooks == nil {
		return due, nil
	}
	limit := run.CompletedAt.Add(w.limits.HookRetention)
	for _, hook := range hooks.Hooks.Hooks {
		if hook.TokenRetentionUntil == nil {
			continue
		}
		// A hook whose retention had ended was deleted with the run's end.
		if until := time.UnixMilli(int64(*hook.TokenRetentionUntil)).UTC(); until.After(*run.CompletedAt) {
			earliest(minTime(until, limit))
		}
	}
	return due, nil
}

// queueExpiry stores the expiry message of runID, due at due, and publishes
// it.
func (w *World) queueExpiry(ctx context.Context, runID worlds.RunID, workflowName string, due time.Time) error {
	return w.queueRunTask(ctx, expiryMessageID(runID), "expire", runID, workflowName, due)
}

// expireRun does what retention has made due for the run of expiry message
// id, a transaction per runs.expire or runs.reclaim, wakes the runs of the
// waiting calls its release handed slots to, and queues the message again
// for the run's next expiry, or deletes it when nothing is left to expire.
func (w *World) expireRun(ctx context.Context, id string, record queueRecord) error {
	runID := record.message.RunID()
	expired, err := runtime.ExpireRun(ctx, runID, w.commitCall)
	w.wake(ctx, expired.LockHandoffs)
	if err != nil {
		return err
	}
	if expired.NextAt != nil && !expired.Deleted {
		workflowName, _ := worlds.QueueWorkflowName(record.queueName)
		return w.queueExpiry(ctx, runID, workflowName, *expired.NextAt)
	}
	return w.deleteQueueRecord(ctx, id)
}

// expiryMessageID returns the ID of the expiry message of run runID.
func expiryMessageID(runID worlds.RunID) string { return "expire-" + string(runID) }

// queueReclaim stores the reclaim message of the run runID, whose end is
// about to commit, due reclaimRecoveryDelay from now, and publishes it. The
// World deletes it once the run's release ends; when the process ending the
// run stops first, its delivery releases what the run still holds.
func (w *World) queueReclaim(ctx context.Context, runID worlds.RunID, workflowName string) error {
	return w.queueRunTask(ctx, reclaimMessageID(runID), "reclaim", runID, workflowName, w.now().Add(reclaimRecoveryDelay))
}

// queueRunTask stores message id, due at due by Config.Now, with the
// attribute kind that says what its delivery does to run runID, and
// publishes it, delayed until due by Config.Now. The message
// names the run as a flow of its workflow would, and is never executed. Its
// ID is fixed per run and kind, so queueing it again replaces the record,
// and a schedule of the same due time that already exists counts as
// published. Without
// Config.Scheduler, a message due beyond the SQS delay limit is sent again
// on each early arrival until it is due.
func (w *World) queueRunTask(ctx context.Context, id, kind string, runID worlds.RunID, workflowName string, due time.Time) error {
	input := worlds.QueueParams{QueueName: worlds.WorkflowQueueName(workflowName), Message: worlds.QueuePayload{WorkflowInvoke: &worlds.WorkflowInvokePayload{RunID: runID}}}
	queue := w.target()
	delay := max(due.Sub(w.now()), 0)
	if w.scheduler == nil {
		delay = min(delay, maxSQSDelay)
	}
	item, err := queueItem(id, input, time.Now())
	if err != nil {
		return err
	}
	item[kind] = avbool(true)
	setTime(item, "notBefore", &due)
	// The schedule is named after the due time too, so queueing the message
	// again for a later time, from its own delivery, while the schedule that
	// delivered it may still exist, creates another.
	schedule := scheduleName(fmt.Sprintf("%s-%d", id, due.Unix()))
	if scheduled(delay) {
		item["schedule"] = avs(schedule)
	}
	if _, err := w.dynamo.PutItem(ctx, &dynamodb.PutItemInput{TableName: awsv2.String(w.config.TableName), Item: item}); err != nil {
		return err
	}
	err = w.publish(ctx, queue, id, input.Message, delay, schedule)
	var exists *sch.ConflictException
	if errors.As(err, &exists) {
		return nil
	}
	return err
}

// recoverReclaim releases what the ended run of a reclaim message still
// holds, and wakes the runs of the waiting calls that handed slots to.
func (w *World) recoverReclaim(ctx context.Context, record queueRecord) error {
	handoffs, err := w.reclaim(ctx, record.message.RunID())
	w.wake(ctx, handoffs)
	return err
}

// wake queues the deliveries that wake the runs handoffs gave slots to.
func (w *World) wake(ctx context.Context, handoffs []worlds.LockHandoff) {
	for _, wake := range runtime.LockHandoffWakes(handoffs) {
		if _, err := w.Queue(ctx, wake); err != nil {
			log.Printf("workflow/aws: wake run %s for its lock slot: %v", wake.Message.WorkflowInvoke.RunID, err)
		}
	}
}

// reclaimMessageID returns the ID of the reclaim message of run runID.
func reclaimMessageID(runID worlds.RunID) string { return "reclaim-" + string(runID) }

// purgeRunItems deletes the items of a run's data, which a committed
// decision purged: the payloads in its event items, which are also its run,
// step, and hook payloads, and its streams' chunks, leaving each stream
// empty and closed. It then sets the run's dataPurged. A run that does not
// exist has nothing to delete.
func (w *World) purgeRunItems(ctx context.Context, runID worlds.RunID) error {
	var events []map[string]ddb.AttributeValue
	var streams []map[string]ddb.AttributeValue
	found := false
	err := w.query(ctx, &dynamodb.QueryInput{
		KeyConditionExpression:    awsv2.String("pk = :pk"),
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":pk": avs(runPartitionKey(string(runID)))},
		ConsistentRead:            awsv2.Bool(true),
	}, func(item map[string]ddb.AttributeValue) bool {
		switch sk := read(item, "sk"); {
		case sk == "META":
			found = true
		case strings.HasPrefix(sk, "EVENT#"):
			events = append(events, item)
		case strings.HasPrefix(sk, "STREAM#"):
			streams = append(streams, item)
		}
		return true
	})
	if err != nil || !found {
		return err
	}
	for _, item := range events {
		event := eventFromItem(item)
		scrubbed := worlds.ScrubEventData(event.EventType, event.Data)
		if bytes.Equal(scrubbed, event.Data) {
			continue
		}
		update := &dynamodb.UpdateItemInput{
			TableName:                awsv2.String(w.config.TableName),
			Key:                      key(read(item, "pk"), read(item, "sk")),
			UpdateExpression:         awsv2.String("REMOVE #data"),
			ExpressionAttributeNames: map[string]string{"#data": "data"},
		}
		if len(scrubbed) > 0 {
			update.UpdateExpression = awsv2.String("SET #data = :data")
			update.ExpressionAttributeValues = map[string]ddb.AttributeValue{":data": avb(scrubbed)}
		}
		if _, err := w.dynamo.UpdateItem(ctx, update); err != nil {
			return err
		}
	}
	for _, item := range streams {
		name, count := read(item, "name"), int(readInt(item, "count"))
		// The stream is empty and closed before its chunks go.
		if _, err := w.dynamo.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName:                 awsv2.String(w.config.TableName),
			Key:                       key(read(item, "pk"), read(item, "sk")),
			UpdateExpression:          awsv2.String("SET #count = :empty, #closed = :true"),
			ExpressionAttributeNames:  map[string]string{"#count": "count", "#closed": "closed"},
			ExpressionAttributeValues: map[string]ddb.AttributeValue{":empty": avn(0), ":true": avbool(true)},
		}); err != nil {
			return err
		}
		chunks := make([]map[string]ddb.AttributeValue, count)
		for index := range count {
			chunks[index] = chunkKey(string(runID), name, index)
		}
		if err := w.deleteItems(ctx, chunks); err != nil {
			return err
		}
	}
	_, err = w.dynamo.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:                 awsv2.String(w.config.TableName),
		Key:                       runKey(string(runID)),
		UpdateExpression:          awsv2.String("SET dataPurged = :true, version = :version"),
		ConditionExpression:       awsv2.String("attribute_exists(pk)"),
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":true": avbool(true), ":version": avn(rand.Int64())},
	})
	if conditional(err) {
		return nil
	}
	return err
}

// deleteRunItems deletes a run a committed decision deleted, with every
// item of it: the items of its partition, which hold its events, steps,
// waits, resumes, start hook rejection, lock calls and streams, the hook,
// disposal and token items of its hooks that still name it, found from its
// hook_created events and its META item's hookIds, its flow lease and its
// reclaim message, then its META item, last, so a deletion cut short is
// decided again. Lock keys, rate limit keys and lock ticks stay.
func (w *World) deleteRunItems(ctx context.Context, runID worlds.RunID) error {
	meta, found, err := w.item(ctx, runKey(string(runID)))
	if err != nil || !found {
		return err
	}
	var keys []map[string]ddb.AttributeValue
	hooks := map[string]bool{}
	for _, id := range readStrings(meta, "hookIds") {
		hooks[id] = true
	}
	var owned []map[string]ddb.AttributeValue
	err = w.query(ctx, &dynamodb.QueryInput{
		KeyConditionExpression:    awsv2.String("pk = :pk"),
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":pk": avs(runPartitionKey(string(runID)))},
		ProjectionExpression:      awsv2.String("pk, sk, eventType, correlationId, #data"),
		ExpressionAttributeNames:  map[string]string{"#data": "data"},
		ConsistentRead:            awsv2.Bool(true),
	}, func(item map[string]ddb.AttributeValue) bool {
		if read(item, "sk") == "META" {
			return true
		}
		keys = append(keys, key(read(item, "pk"), read(item, "sk")))
		if read(item, "eventType") == string(worlds.EventTypeHookCreated) {
			hooks[read(item, "correlationId")] = true
			var created worlds.DataHookCreated
			if json.Unmarshal(readBytes(item, "data"), &created) == nil && created.Token != "" {
				owned = append(owned, tokenKey(created.Token))
			}
		}
		return true
	})
	if err != nil {
		return err
	}
	for id := range hooks {
		item, found, err := w.item(ctx, hookKey(id))
		if err != nil {
			return err
		}
		if found && read(item, "token") != "" {
			owned = append(owned, tokenKey(read(item, "token")))
		}
		owned = append(owned, hookKey(id), disposalKey(id))
	}
	// A hook ID or token another run took over is left to it.
	for _, k := range owned {
		if _, err := w.dynamo.DeleteItem(ctx, &dynamodb.DeleteItemInput{
			TableName:                 awsv2.String(w.config.TableName),
			Key:                       k,
			ConditionExpression:       awsv2.String("runId = :run"),
			ExpressionAttributeValues: map[string]ddb.AttributeValue{":run": avs(string(runID))},
		}); err != nil && !conditional(err) {
			return err
		}
	}
	keys = append(keys, leaseKey(runID), queueKey(reclaimMessageID(runID)))
	if err := w.deleteItems(ctx, keys); err != nil {
		return err
	}
	return w.deleteItems(ctx, []map[string]ddb.AttributeValue{runKey(string(runID))})
}

// deleteItems deletes keys in order, in batches of maxBatchWrite, retrying
// items DynamoDB leaves unprocessed.
func (w *World) deleteItems(ctx context.Context, keys []map[string]ddb.AttributeValue) error {
	for start := 0; start < len(keys); start += maxBatchWrite {
		requests := make([]ddb.WriteRequest, 0, maxBatchWrite)
		for _, k := range keys[start:min(start+maxBatchWrite, len(keys))] {
			requests = append(requests, ddb.WriteRequest{DeleteRequest: &ddb.DeleteRequest{Key: k}})
		}
		pending := map[string][]ddb.WriteRequest{w.config.TableName: requests}
		for attempt := 0; len(pending[w.config.TableName]) > 0; attempt++ {
			if attempt == 10 {
				return fmt.Errorf("workflow/aws: %d deletes left unprocessed", len(pending[w.config.TableName]))
			}
			if attempt > 0 {
				if err := sleep(ctx, backoff(attempt, 50*time.Millisecond, 2*time.Second)); err != nil {
					return err
				}
			}
			result, err := w.dynamo.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: pending})
			if err != nil {
				return err
			}
			pending = result.UnprocessedItems
		}
	}
	return nil
}

// minTime returns the earlier of a and b.
func minTime(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}
