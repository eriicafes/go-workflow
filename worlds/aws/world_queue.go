package awsworld

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	awsv2 "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/oklog/ulid/v2"
)

// maxKeyAttempts bounds how often claimKey retries a claim that races with
// another Queue of the same key.
const maxKeyAttempts = 5

const (
	// sendGrace is how long a message may take to be sent once it is stored.
	// The process sending one that isn't by then is taken to have stopped.
	sendGrace = 5 * time.Second
	// sendPoll is how often a repeat reads whether the message it repeats was
	// sent.
	sendPoll = 50 * time.Millisecond
)

// Queue sends a message to the World's SQS queue. A
// message with an IdempotencyKey is stored once while it lives, for
// worlds.MinDeduplicationWindow from its first send, and a repeat returns the
// first message's ID. When the process that queued the first message stopped
// before it sent it, the repeat sends it.
func (w *World) Queue(ctx context.Context, input worlds.QueueInput) (worlds.QueueResult, error) {
	// Store a QUEUE# record, claim the idempotency key for it, and publish its
	// ID. When publishing fails the record and the claim are removed. A record
	// with a key is marked sent, so a repeat knows whether to send it.
	if err := ctx.Err(); err != nil {
		return worlds.QueueResult{}, err
	}
	queue := w.target()
	delay := input.Opts.Delay
	publishDelay := delay
	if w.scheduler == nil {
		// Without Scheduler a message due later than SQS's longest delay
		// arrives after it, early, and deliver sends it again for the rest,
		// up to maxSQSOnlyDelay. A wait's timer hops every maxSQSDelay, and
		// one for a wait due later is refused with the rest.
		if delay > maxSQSOnlyDelay || waitBeyond(input.Message, time.Now().Add(maxSQSOnlyDelay)) {
			return worlds.QueueResult{}, errDueBeyondSQS
		}
		publishDelay = min(delay, maxSQSDelay)
	}
	id := ulid.Make().String()
	runID := input.Message.RunID()
	now := time.Now()
	item, err := queueItem(id, input, now)
	if err != nil {
		return worlds.QueueResult{}, err
	}
	if delay > 0 {
		notBefore := now.Add(delay)
		setTime(item, "notBefore", &notBefore)
	}
	if input.Opts.Retention > 0 {
		// A message lives for its Retention from when it is first due.
		expiresAt := now.Add(max(delay, 0) + input.Opts.Retention)
		setTime(item, "expiresAt", &expiresAt)
	}
	if scheduled(publishDelay) {
		item["schedule"] = avs(scheduleName(id))
	}
	if err := checkItemSize(item); err != nil {
		return worlds.QueueResult{}, err
	}
	if _, err := w.dynamo.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:           awsv2.String(w.config.TableName),
		Item:                item,
		ConditionExpression: awsv2.String("attribute_not_exists(pk)"),
	}); err != nil {
		return worlds.QueueResult{}, err
	}
	key := input.Opts.IdempotencyKey
	if key != "" {
		existing, err := w.claimKey(ctx, runID, key, id, now)
		if err == nil && existing != "" {
			err = w.deleteQueueRecord(ctx, id)
			return worlds.QueueResult{MessageID: existing}, err
		}
		if err != nil {
			if cleanup := w.deleteQueueRecord(context.WithoutCancel(ctx), id); cleanup != nil {
				return worlds.QueueResult{}, errors.Join(err, cleanup)
			}
			return worlds.QueueResult{}, err
		}
	}
	if err := w.publish(ctx, queue, id, input.Message, publishDelay, scheduleName(id)); err != nil {
		if cleanup := w.discardUnsent(context.WithoutCancel(ctx), runID, key, id); cleanup != nil {
			return worlds.QueueResult{}, errors.Join(err, cleanup)
		}
		return worlds.QueueResult{}, err
	}
	if key != "" {
		w.markSent(context.WithoutCancel(ctx), id)
	}
	return worlds.QueueResult{MessageID: id}, nil
}

// QueueBatch queues the items one after another, and reports an item that
// failed in its result.
func (w *World) QueueBatch(ctx context.Context, input worlds.QueueBatchInput) ([]worlds.QueueBatchResult, error) {
	return worlds.QueueEach(ctx, w.Queue, input), nil
}

// claimKey claims an idempotency key of runID for message id with a DEDUPE#
// item that lasts worlds.MinDeduplicationWindow. It returns the ID of the
// message that holds the key instead, when that message still lives, once it
// is sent. A claim whose window has passed, or whose message was acknowledged
// or failed to send, is taken over.
func (w *World) claimKey(ctx context.Context, runID worlds.RunID, key, id string, now time.Time) (string, error) {
	until := now.Add(worlds.MinDeduplicationWindow)
	item := merge(dedupeKey(runID, key), map[string]ddb.AttributeValue{
		"messageId":   avs(id),
		"dedupeUntil": avn(until.UnixMilli()),
		"ttl":         avn(until.Unix()),
	})
	for range maxKeyAttempts {
		_, err := w.dynamo.PutItem(ctx, &dynamodb.PutItemInput{
			TableName:                 awsv2.String(w.config.TableName),
			Item:                      item,
			ConditionExpression:       awsv2.String("attribute_not_exists(pk) OR dedupeUntil < :now"),
			ExpressionAttributeValues: map[string]ddb.AttributeValue{":now": avn(time.Now().UnixMilli())},
		})
		if err == nil || !conditional(err) {
			return "", err
		}
		claim, found, err := w.item(ctx, dedupeKey(runID, key))
		if err != nil {
			return "", err
		}
		if !found {
			continue
		}
		holder := read(claim, "messageId")
		if holder == id {
			return "", nil
		}
		if lives, err := w.ensureSent(ctx, holder); err != nil {
			return "", err
		} else if lives {
			return holder, nil
		}
		// The holder is gone, so the key is free: take it over unless
		// another Queue did first.
		_, err = w.dynamo.PutItem(ctx, &dynamodb.PutItemInput{
			TableName:                 awsv2.String(w.config.TableName),
			Item:                      item,
			ConditionExpression:       awsv2.String("messageId = :holder"),
			ExpressionAttributeValues: map[string]ddb.AttributeValue{":holder": avs(holder)},
		})
		if err == nil || !conditional(err) {
			return "", err
		}
	}
	return "", fmt.Errorf("workflow/aws: idempotency key %q of run %s is contended", key, runID)
}

// ensureSent waits until message id is sent, and sends it when it isn't
// within sendGrace of being stored. Two repeats may both send it, as SQS may
// deliver any message twice. lives is false when the message is gone:
// acknowledged, or never sent because sending it failed.
func (w *World) ensureSent(ctx context.Context, id string) (lives bool, err error) {
	for {
		record, found, err := w.queueRecord(ctx, id)
		if err != nil || !found {
			return false, err
		}
		if record.sent {
			return true, nil
		}
		if time.Since(record.createdAt) < sendGrace {
			if err := sleep(ctx, sendPoll); err != nil {
				return false, err
			}
			continue
		}
		var delay time.Duration
		if record.notBefore != nil {
			delay = time.Until(*record.notBefore)
		}
		if found, err := w.markResent(ctx, id); err != nil || !found {
			return false, err
		}
		if err := w.resend(ctx, id, record, delay); err != nil {
			return false, err
		}
		w.markSent(context.WithoutCancel(ctx), id)
		return true, nil
	}
}

// markResent records that a repeat is about to send message id, so the process
// that queued it no longer discards it when its own send fails. found is false
// when the message is gone.
func (w *World) markResent(ctx context.Context, id string) (found bool, err error) {
	_, err = w.dynamo.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:                 awsv2.String(w.config.TableName),
		Key:                       queueKey(id),
		UpdateExpression:          awsv2.String("SET resent = :true"),
		ConditionExpression:       awsv2.String("attribute_exists(pk)"),
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":true": avbool(true)},
	})
	if conditional(err) {
		return false, nil
	}
	return err == nil, err
}

// discardUnsent removes message id, whose send failed, and its claim on the
// idempotency key, unless a repeat sends it.
func (w *World) discardUnsent(ctx context.Context, runID worlds.RunID, key, id string) error {
	_, err := w.dynamo.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName:           awsv2.String(w.config.TableName),
		Key:                 queueKey(id),
		ConditionExpression: awsv2.String("attribute_not_exists(resent)"),
	})
	if conditional(err) {
		return nil
	}
	if key != "" {
		err = errors.Join(err, w.releaseKey(ctx, runID, key, id))
	}
	return err
}

// markSent records that message id was sent. Without the mark, a repeat sends
// the message again.
func (w *World) markSent(ctx context.Context, id string) {
	_, err := w.dynamo.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:                 awsv2.String(w.config.TableName),
		Key:                       queueKey(id),
		UpdateExpression:          awsv2.String("SET sent = :true"),
		ConditionExpression:       awsv2.String("attribute_exists(pk)"),
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":true": avbool(true)},
	})
	if err != nil && !conditional(err) {
		slog.Warn("workflow/aws: mark message sent failed", "messageId", id, "error", err)
	}
}

// releaseKey removes message id's claim on an idempotency key of runID.
func (w *World) releaseKey(ctx context.Context, runID worlds.RunID, key, id string) error {
	_, err := w.dynamo.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName:                 awsv2.String(w.config.TableName),
		Key:                       dedupeKey(runID, key),
		ConditionExpression:       awsv2.String("messageId = :id"),
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":id": avs(id)},
	})
	if conditional(err) {
		return nil
	}
	return err
}

func (w *World) queueRecord(ctx context.Context, id string) (queueRecord, bool, error) {
	item, found, err := w.item(ctx, queueKey(id))
	if err != nil || !found {
		return queueRecord{}, false, err
	}
	record := queueRecord{queueName: read(item, "queueName"), createdAt: readTime(item, "createdAt"), notBefore: readTimePtr(item, "notBefore"), schedule: read(item, "schedule"), expire: readBool(item, "expire"), reclaim: readBool(item, "reclaim"), expiresAt: readTimePtr(item, "expiresAt")}
	record.sent = readBool(item, "sent") || readInt(item, "deliveries") > 0
	if err := json.Unmarshal([]byte(read(item, "message")), &record.message); err != nil {
		return queueRecord{}, false, fmt.Errorf("workflow/aws: decode queue record %s: %w", id, err)
	}
	if err := json.Unmarshal([]byte(read(item, "opts")), &record.opts); err != nil {
		return queueRecord{}, false, fmt.Errorf("workflow/aws: decode queue record %s: %w", id, err)
	}
	return record, true, nil
}

// countDelivery counts a delivery of message id that is about to execute and
// returns its DeliveryCount and Attempt: every delivery counts, and Attempt
// leaves out the handoffs. found is false when the record is gone.
func (w *World) countDelivery(ctx context.Context, id string) (deliveryCount, attempt int, found bool, err error) {
	output, err := w.dynamo.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:                 awsv2.String(w.config.TableName),
		Key:                       queueKey(id),
		UpdateExpression:          awsv2.String("ADD deliveries :one"),
		ConditionExpression:       awsv2.String("attribute_exists(pk)"),
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":one": avn(1)},
		ReturnValues:              ddb.ReturnValueAllNew,
	})
	if conditional(err) {
		return 0, 0, false, nil
	}
	if err != nil {
		return 0, 0, false, err
	}
	deliveries := int(readInt(output.Attributes, "deliveries"))
	handoffs := int(readInt(output.Attributes, "handoffs"))
	return deliveries, max(deliveries-handoffs, 1), true, nil
}

// markRedelivery records on message id's record that it is delivered again
// after after. A handoff, with zero after, is counted so the next delivery's
// Attempt leaves it out, and a later redelivery is due at its time so an early
// arrival waits for it. found is false when the record is gone.
func (w *World) markRedelivery(ctx context.Context, id string, after time.Duration) (found bool, err error) {
	update := &dynamodb.UpdateItemInput{
		TableName:           awsv2.String(w.config.TableName),
		Key:                 queueKey(id),
		ConditionExpression: awsv2.String("attribute_exists(pk)"),
	}
	if after == 0 {
		update.UpdateExpression = awsv2.String("ADD handoffs :one")
		update.ExpressionAttributeValues = map[string]ddb.AttributeValue{":one": avn(1)}
	} else {
		update.UpdateExpression = awsv2.String("SET notBefore = :due")
		update.ExpressionAttributeValues = map[string]ddb.AttributeValue{":due": avs(stamp(time.Now().Add(after)))}
	}
	_, err = w.dynamo.UpdateItem(ctx, update)
	if conditional(err) {
		return false, nil
	}
	return err == nil, err
}

func (w *World) deleteQueueRecord(ctx context.Context, id string) error {
	_, err := w.dynamo.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName: awsv2.String(w.config.TableName),
		Key:       queueKey(id),
	})
	return err
}

type queueRecord struct {
	// queueName is the queue the message was sent to.
	queueName string
	message   worlds.QueuePayload
	opts      worlds.QueueOptions
	createdAt time.Time
	notBefore *time.Time
	schedule  string
	// expire marks the message that deletes a finished run's data.
	expire bool
	// reclaim marks the message that releases what an ended run still holds.
	reclaim bool
	// expiresAt is when the message stops living, from its Retention. Nil
	// keeps it until it is acknowledged.
	expiresAt *time.Time
	// sent reports that the message was sent, which its mark or a delivery
	// says. Only a message with an idempotency key has a mark.
	sent bool
}

// queueItem returns the QUEUE# record of message id, created at now, holding
// the queue it was sent to, the message as its JSON and its options.
func queueItem(id string, input worlds.QueueInput, now time.Time) (map[string]ddb.AttributeValue, error) {
	message, err := json.Marshal(input.Message)
	if err != nil {
		return nil, err
	}
	opts, err := json.Marshal(input.Opts)
	if err != nil {
		return nil, err
	}
	return merge(queueKey(id), map[string]ddb.AttributeValue{
		"queueName": avs(input.QueueName),
		"message":   avs(string(message)),
		"opts":      avs(string(opts)),
		"createdAt": avs(stamp(now.Truncate(time.Millisecond))),
	}), nil
}

// dedupeKey is the key of the claim on an idempotency key of runID. The key
// is hashed, so any key fits DynamoDB's key size.
func dedupeKey(runID worlds.RunID, idempotencyKey string) map[string]ddb.AttributeValue {
	sum := sha256.Sum256([]byte(idempotencyKey))
	return key("DEDUPE#"+string(runID)+"#"+base64.RawURLEncoding.EncodeToString(sum[:]), "META")
}
