package awsworld

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"time"

	awsv2 "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/eriicafes/go-workflow/worlds"
)

const (
	defaultChunkLimit = 100
	// maxChunksPerWrite keeps the chunks one TransactWriteItems call writes,
	// their stream and writer updates, and their run check within its limit. A
	// larger write takes several calls.
	maxChunksPerWrite = maxTransactItems - 3
	streamPollMin     = 50 * time.Millisecond
	streamPollMax     = 500 * time.Millisecond
)

var streamNames = map[string]string{"#name": "name", "#count": "count", "#closed": "closed"}

func (w *World) StreamsWrite(ctx context.Context, input worlds.StreamsWriteParams) error {
	return w.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiParams{RunID: input.RunID, Name: input.Name, Chunks: [][]byte{input.Chunk}})
}

func (w *World) StreamsWriteMulti(ctx context.Context, input worlds.StreamsWriteMultiParams) error {
	_, err := w.writeStream(ctx, worlds.StreamsCreateWriteSessionOptions{RunID: input.RunID, Name: input.Name}, 0, input.Chunks)
	return err
}

// StreamsCreateWriteSession returns a writer that is also a
// worlds.StreamWriteDeduper.
func (w *World) StreamsCreateWriteSession(_ context.Context, input worlds.StreamsCreateWriteSessionOptions) (worlds.StreamWriteSession, error) {
	return &streamWriteSession{StreamWriteSession: worlds.NewDirectStreamWriteSession(w, input), world: w, input: input}, nil
}

type streamWriteSession struct {
	worlds.StreamWriteSession
	world *World
	input worlds.StreamsCreateWriteSessionOptions
}

func (s *streamWriteSession) WriteDedupe(ctx context.Context, chunkSeq int, chunks [][]byte) (bool, error) {
	return s.world.writeStream(ctx, s.input, chunkSeq, chunks)
}

// writeStream appends the chunks the writer has not stored, and reports
// whether it had stored them all. A write that names no writer has them all to
// store. A write that fails part way leaves the chunks before the failure
// stored.
func (w *World) writeStream(ctx context.Context, input worlds.StreamsCreateWriteSessionOptions, chunkSeq int, chunks [][]byte) (bool, error) {
	// No chunks write nothing, not even the stream.
	if len(chunks) == 0 {
		return false, ctx.Err()
	}
	duplicate := true
	for batch := range slices.Chunk(chunks, maxChunksPerWrite) {
		stored, err := w.writeChunks(ctx, input, chunkSeq, batch)
		if err != nil {
			return false, err
		}
		duplicate = duplicate && stored
		chunkSeq += len(batch)
	}
	return duplicate, nil
}

// writeChunks is writeStream for at most maxChunksPerWrite chunks.
func (w *World) writeChunks(ctx context.Context, input worlds.StreamsCreateWriteSessionOptions, chunkSeq int, chunks [][]byte) (bool, error) {
	// Concurrent writers race on count and retry. The write's transaction
	// also requires the run's data not to be deleted, so a deleted run's
	// streams, including new ones, take no more data: a new one is closed.
	// A closed stream drops the write.
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		meta, err := w.streamMeta(ctx, input.RunID, input.Name)
		if err != nil {
			return false, err
		}
		if meta.closed {
			return false, nil
		}
		if input.WriterID != "" {
			item, _, err := w.item(ctx, writerKey(string(input.RunID), input.Name, input.WriterID))
			if err != nil {
				return false, err
			}
			skip := max(int(readInt(item, "stored"))-chunkSeq, 0)
			if skip >= len(chunks) {
				return true, nil
			}
			chunkSeq, chunks = chunkSeq+skip, chunks[skip:]
		}
		condition := "attribute_not_exists(pk)"
		if meta.found {
			condition = "#count = :seen AND #closed = :false"
		}
		err = w.appendChunks(ctx, input, chunkSeq, chunks, meta.count, condition)
		if !contended(err) {
			return false, err
		}
		if item, found, err := w.item(ctx, runKey(string(input.RunID))); err != nil {
			return false, err
		} else if found && worlds.RunDataExpired(runFromItem(item).Run, w.now()) {
			return false, w.StreamsClose(ctx, worlds.StreamsCloseParams{RunID: input.RunID, Name: input.Name})
		}
		if attempt+1 >= maxAppendAttempts {
			return false, fmt.Errorf("workflow/aws: stream write still contended after %d attempts: %w", maxAppendAttempts, err)
		}
		if err := sleep(ctx, backoff(attempt, 5*time.Millisecond, 250*time.Millisecond)); err != nil {
			return false, err
		}
	}
}

func (w *World) StreamsClose(ctx context.Context, input worlds.StreamsCloseParams) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := w.updateStream(ctx, input.RunID, input.Name, "SET #closed = :true", "", map[string]ddb.AttributeValue{":true": avbool(true)})
	return err
}

func (w *World) StreamsGetChunks(ctx context.Context, input worlds.StreamsGetChunksOptions) (worlds.StreamChunksResponse, error) {
	// Poll the stream with backoff from 50ms to 500ms while waiting for chunks
	// past the cursor.
	start, err := worlds.StreamsStartIndex(ctx, w, input)
	if err != nil {
		return worlds.StreamChunksResponse{}, err
	}
	if input.Cursor != "" {
		// A cursor that is not one of this World's reads from the start.
		start = 0
		if value, err := strconv.Atoi(input.Cursor); err == nil && value >= 0 {
			start = value
		}
	}
	limit := input.Limit
	if limit <= 0 {
		limit = defaultChunkLimit
	}
	deadline := time.Now().Add(input.Wait)
	delay := streamPollMin
	for {
		if err := ctx.Err(); err != nil {
			return worlds.StreamChunksResponse{}, err
		}
		meta, err := w.streamMeta(ctx, input.RunID, input.Name)
		if err != nil {
			return worlds.StreamChunksResponse{}, err
		}
		remaining := time.Until(deadline)
		if start < meta.count || meta.closed || input.Wait <= 0 || remaining <= 0 {
			return w.chunks(ctx, input.RunID, input.Name, start, limit, meta)
		}
		if err := sleep(ctx, min(delay, remaining)); err != nil {
			return worlds.StreamChunksResponse{}, err
		}
		delay = min(delay*2, streamPollMax)
	}
}

func (w *World) StreamsGetInfo(ctx context.Context, input worlds.StreamsGetInfoParams) (worlds.StreamInfoResponse, error) {
	meta, err := w.streamMeta(ctx, input.RunID, input.Name)
	if err != nil {
		return worlds.StreamInfoResponse{}, err
	}
	return worlds.StreamInfoResponse{TailIndex: meta.count - 1, Done: meta.closed}, nil
}

func (w *World) StreamsList(ctx context.Context, input worlds.StreamsListParams) ([]string, error) {
	names := []string{}
	err := w.query(ctx, &dynamodb.QueryInput{
		KeyConditionExpression:    awsv2.String("pk = :pk AND begins_with(sk, :prefix)"),
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":pk": avs(runPartitionKey(string(input.RunID))), ":prefix": avs("STREAM#")},
		ConsistentRead:            awsv2.Bool(true),
	}, func(item map[string]ddb.AttributeValue) bool {
		names = append(names, read(item, "name"))
		return true
	})
	sort.Strings(names)
	return names, err
}

func (w *World) streamMeta(ctx context.Context, runID worlds.RunID, name string) (streamMeta, error) {
	item, found, err := w.item(ctx, streamKey(string(runID), name))
	if err != nil || !found {
		return streamMeta{}, err
	}
	return streamMeta{
		found:  true,
		closed: readBool(item, "closed"),
		count:  int(readInt(item, "count")),
	}, nil
}

// updateStream applies a conditional update to the STREAM# item, creating
// it when missing. It reports false when the condition failed.
func (w *World) updateStream(ctx context.Context, runID worlds.RunID, name, update, condition string, values map[string]ddb.AttributeValue) (bool, error) {
	values[":name"] = avs(name)
	values[":zero"] = avn(0)
	update += ", #name = :name, #count = if_not_exists(#count, :zero)"
	names, values := usedOnly(streamNames, values, update, condition)
	input := &dynamodb.UpdateItemInput{
		TableName:                 awsv2.String(w.config.TableName),
		Key:                       streamKey(string(runID), name),
		UpdateExpression:          awsv2.String(update),
		ExpressionAttributeNames:  names,
		ExpressionAttributeValues: values,
	}
	if condition != "" {
		input.ConditionExpression = awsv2.String(condition)
	}
	_, err := w.dynamo.UpdateItem(ctx, input)
	if conditional(err) {
		return false, nil
	}
	return err == nil, err
}

// appendChunks writes chunks at count, and advances count and the
// chunks its writer has stored, in one transaction. Every write of a stream
// changes count, so condition also fences the writer's item.
func (w *World) appendChunks(ctx context.Context, input worlds.StreamsCreateWriteSessionOptions, chunkSeq int, chunks [][]byte, count int, condition string) error {
	runID, name := input.RunID, input.Name
	values := map[string]ddb.AttributeValue{
		":seen":  avn(int64(count)),
		":count": avn(int64(count + len(chunks))),
		":name":  avs(name),
		":false": avbool(false),
	}
	update := "SET #count = :count, #name = :name, #closed = if_not_exists(#closed, :false)"
	names, values := usedOnly(streamNames, values, update, condition)
	table := awsv2.String(w.config.TableName)
	items := []ddb.TransactWriteItem{{Update: &ddb.Update{
		TableName:                 table,
		Key:                       streamKey(string(runID), name),
		UpdateExpression:          awsv2.String(update),
		ConditionExpression:       awsv2.String(condition),
		ExpressionAttributeNames:  names,
		ExpressionAttributeValues: values,
	}}}
	for index, chunk := range chunks {
		items = append(items, ddb.TransactWriteItem{Put: &ddb.Put{TableName: table, Item: merge(chunkKey(string(runID), name, count+index), map[string]ddb.AttributeValue{"data": avb(chunk)})}})
	}
	if input.WriterID != "" {
		items = append(items, ddb.TransactWriteItem{Put: &ddb.Put{TableName: table, Item: merge(writerKey(string(runID), name, input.WriterID), map[string]ddb.AttributeValue{"stored": avn(int64(chunkSeq + len(chunks)))})}})
	}
	// The run's data is not deleted. The fixed-width stamps compare as
	// strings.
	items = append(items, ddb.TransactWriteItem{ConditionCheck: &ddb.ConditionCheck{
		TableName:                 table,
		Key:                       runKey(string(runID)),
		ConditionExpression:       awsv2.String("attribute_not_exists(pk) OR attribute_not_exists(expiredAt) OR expiredAt > :now"),
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":now": avs(stamp(w.now()))},
	}})
	return w.transact(ctx, items)
}

func (w *World) chunks(ctx context.Context, runID worlds.RunID, name string, start, limit int, meta streamMeta) (worlds.StreamChunksResponse, error) {
	end := max(min(start+limit, meta.count), start)
	result := worlds.StreamChunksResponse{Done: meta.closed, HasMore: end < meta.count, RetryAfter: streamPollMin, Cursor: strconv.Itoa(end)}
	if end == start {
		return result, nil
	}
	err := w.query(ctx, &dynamodb.QueryInput{
		KeyConditionExpression:    awsv2.String("pk = :pk AND sk BETWEEN :from AND :to"),
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":pk": avs(runPartitionKey(string(runID))), ":from": avs(chunkSortKey(name, start)), ":to": avs(chunkSortKey(name, end-1))},
		ConsistentRead:            awsv2.Bool(true),
	}, func(item map[string]ddb.AttributeValue) bool {
		result.Data = append(result.Data, worlds.StreamChunk{Index: start + len(result.Data), Data: readBytes(item, "data")})
		return true
	})
	if err == nil && len(result.Data) != end-start {
		err = fmt.Errorf("workflow/aws: stream %q of run %s is missing chunks %d-%d", name, runID, start, end-1)
	}
	return result, err
}

// streamMeta is a STREAM# item. Readers only see chunks below count, which
// is advanced in the same transaction that writes them.
type streamMeta struct {
	found  bool
	closed bool
	count  int
}
