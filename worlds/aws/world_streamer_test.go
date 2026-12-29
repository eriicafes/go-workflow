package awsworld

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/eriicafes/go-workflow/worlds"
)

// streamTable is a table that serves only what a stream write calls. It fails
// transactions while failing is set, after the first allow of them.
type streamTable struct {
	dynamoAPI
	items   map[string]map[string]ddb.AttributeValue
	failing bool
	allow   int
	calls   int
}

func (s *streamTable) GetItem(_ context.Context, input *dynamodb.GetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	return &dynamodb.GetItemOutput{Item: s.items[read(input.Key, "sk")]}, nil
}

func (s *streamTable) TransactWriteItems(_ context.Context, input *dynamodb.TransactWriteItemsInput, _ ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	if len(input.TransactItems) > maxTransactItems {
		return nil, fmt.Errorf("%d items in one transaction", len(input.TransactItems))
	}
	if s.failing && s.calls >= s.allow {
		return nil, errors.New("table unavailable")
	}
	s.calls++
	for _, item := range input.TransactItems {
		switch {
		case item.Put != nil:
			s.items[read(item.Put.Item, "sk")] = item.Put.Item
		case item.Update != nil:
			s.items[read(item.Update.Key, "sk")] = merge(item.Update.Key, map[string]ddb.AttributeValue{"count": item.Update.ExpressionAttributeValues[":count"], "closed": avbool(false)})
		}
	}
	return &dynamodb.TransactWriteItemsOutput{}, nil
}

func TestALargeStreamWriteTakesSeveralTransactions(t *testing.T) {
	ctx := context.Background()
	table := &streamTable{items: map[string]map[string]ddb.AttributeValue{}, failing: true, allow: 3}
	world := dynamoWorld(t, table, "workflow")
	input := worlds.StreamsCreateWriteSessionOptions{RunID: runLimits, Name: "out", WriterID: "wrtr_1"}
	var chunks [][]byte
	for index := range 1000 {
		chunks = append(chunks, fmt.Append(nil, index))
	}
	// A write that fails part way goes on from there when it is sent again.
	if _, err := world.writeStream(ctx, input, 0, chunks); err == nil {
		t.Fatal("write succeeded without the table")
	}
	table.failing = false
	for _, want := range []bool{false, true} {
		if duplicate, err := world.writeStream(ctx, input, 0, chunks); err != nil || duplicate != want {
			t.Fatalf("duplicate = %v err = %v, want %v", duplicate, err, want)
		}
	}
	stored := 0
	for sk := range table.items {
		if strings.HasPrefix(sk, "CHUNK#") {
			stored++
		}
	}
	if stored != 1000 {
		t.Fatalf("stored %d chunks, want 1000", stored)
	}
	for index := range 1000 {
		if got := string(readBytes(table.items[chunkSortKey("out", index)], "data")); got != fmt.Sprint(index) {
			t.Fatalf("chunk %d = %q", index, got)
		}
	}
}
