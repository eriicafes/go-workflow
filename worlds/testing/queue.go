package testingworld

import (
	"context"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

func conformQueue(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "queue")
	later := worlds.QueueOptions{Delay: time.Hour}
	keyed := func(key string) worlds.QueueOptions {
		return worlds.QueueOptions{Delay: time.Hour, IdempotencyKey: key}
	}
	flow := worlds.WorkflowInvokePayload{RunID: runID}
	result, err := world.Queue(ctx, sdkMessage(flow, keyed("conformance")))
	if err != nil || result.MessageID == "" {
		t.Fatalf("queue = %#v err=%v", result, err)
	}
	// A second message with the key is absorbed while the first lives, alone
	// or in a batch, and the World answers with the first one's ID.
	again, err := world.Queue(ctx, sdkMessage(flow, keyed("conformance")))
	if err != nil || again.MessageID != result.MessageID {
		t.Fatalf("queue with a repeated key = %#v err=%v, want message %s", again, err, result.MessageID)
	}
	keyedBatch, err := world.QueueBatch(ctx, sdkBatch(sdkMessage(flow, keyed("conformance")), sdkMessage(flow, keyed("conformance-other"))))
	if err != nil || len(keyedBatch) != 2 || keyedBatch[0].MessageID != result.MessageID || keyedBatch[1].MessageID == "" || keyedBatch[1].MessageID == result.MessageID {
		t.Fatalf("batch with a repeated key = %#v err=%v, want message %s first", keyedBatch, err, result.MessageID)
	}
	// Without a key, every message is new.
	a, errA := world.Queue(ctx, sdkMessage(flow, later))
	b, errB := world.Queue(ctx, sdkMessage(flow, later))
	if errA != nil || errB != nil || a.MessageID == "" || a.MessageID == b.MessageID {
		t.Fatalf("unkeyed = %q, %q err=%v %v, want two messages", a.MessageID, b.MessageID, errA, errB)
	}
	batch, err := world.QueueBatch(ctx, sdkBatch(sdkMessage(flow, later), sdkMessage(worlds.WorkflowInvokePayload{RunID: runID, StepID: "step_queue"}, later)))
	if err != nil || len(batch) != 2 || batch[0].MessageID == "" || batch[0].MessageID == batch[1].MessageID {
		t.Fatalf("queue batch = %#v err=%v", batch, err)
	}
}

// sdkBatch returns a batch of messages for one queue.
func sdkBatch(inputs ...worlds.QueueParams) worlds.QueueBatchParams {
	batch := worlds.QueueBatchParams{QueueName: inputs[0].QueueName}
	for _, input := range inputs {
		batch.Items = append(batch.Items, worlds.QueueBatchItem{Message: input.Message, Opts: input.Opts})
	}
	return batch
}
