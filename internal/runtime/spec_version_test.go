package runtime_test

import (
	"context"
	"testing"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
)

// A run from before the oldest supported spec version has no orchestrator
// here, so its first delivery fails it.
func TestDeliveryFailsARunOfAnUnsupportedSpecVersion(t *testing.T) {
	runID := worlds.NewRunID()
	world := &earlierRunWorld{World: testsupport.New(t, nil), run: worlds.Run{RunID: runID, WorkflowName: "order", Status: worlds.StatusRunning, SpecVersion: worlds.SpecVersionMinSupported - 1}}
	message := worlds.QueuePayload{WorkflowInvoke: &worlds.WorkflowInvokePayload{RunID: runID}}
	meta := worlds.QueueMeta{QueueName: worlds.WorkflowQueueName("order"), MessageID: "msg_1", Attempt: 1, DeliveryCount: 1}
	result, err := runtime.New(world).Execute(context.Background(), worlds.Functions{}, message, meta)
	if err != nil {
		t.Fatalf("Execute = %+v, %v", result, err)
	}
	if len(world.created) != 1 || world.created[0] != worlds.EventTypeRunFailed {
		t.Fatalf("the delivery wrote %v, want only run_failed", world.created)
	}
}

// earlierRunWorld holds run, of an earlier spec version, and records the
// events written to it.
type earlierRunWorld struct {
	worlds.World
	run     worlds.Run
	created []worlds.EventType
}

func (w *earlierRunWorld) RunsGet(context.Context, worlds.RunsGetInput) (worlds.Run, error) {
	return w.run, nil
}

func (w *earlierRunWorld) EventsCreate(_ context.Context, input worlds.EventsCreateInput) (worlds.EventResult, error) {
	w.created = append(w.created, input.Event.EventType)
	return worlds.EventResult{Event: &worlds.Event{RunID: w.run.RunID, EventID: worlds.EventIDForSlot(1), EventType: input.Event.EventType, SpecVersion: w.run.SpecVersion, Data: input.Event.Data}}, nil
}
