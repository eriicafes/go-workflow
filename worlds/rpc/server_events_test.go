package rpc

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	"github.com/fxamacker/cbor/v2"
)

func TestRPCEventWritesReturnWorkflowSDKResults(t *testing.T) {
	handler := NewServer(testsupport.New(t, nil))

	// A run created without an ID gets one, and the result carries the run.
	created := createRunRPC(t, handler, worlds.EventsCreateRunInput{WorkflowName: "rpc", Input: []byte(`"in"`)})
	var run worlds.Run
	if err := cbor.Unmarshal(created["run"], &run); err != nil || run.RunID == "" || run.WorkflowName != "rpc" {
		t.Fatalf("run_created run = %#v err=%v", run, err)
	}
	var event worlds.Event
	if err := cbor.Unmarshal(created["event"], &event); err != nil || event.EventType != worlds.EventTypeRunCreated || event.RunID != run.RunID {
		t.Fatalf("run_created event = %#v err=%v", event, err)
	}

	// A step event carries the step it changed, and no run.
	stepData, _ := protocol.Marshal(protocol.StepCreatedData{StepName: "pkg.step", Input: []byte(`1`)})
	step := callRPC(t, handler, "events.create", worlds.EventsCreateInput{RunID: run.RunID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_rpc", Data: stepData}})
	if _, ok := step["run"]; ok {
		t.Fatalf("step event result has a run: %v", step)
	}
	var value worlds.Step
	if err := cbor.Unmarshal(step["step"], &value); err != nil || value.StepID != "step_rpc" || value.StepName != "pkg.step" {
		t.Fatalf("step event step = %#v err=%v", value, err)
	}
	// An out-of-band write allocates no in-band position.
	var allocated int
	if err := cbor.Unmarshal(step["allocated"], &allocated); err != nil || allocated != 0 {
		t.Fatalf("step event allocated = %d err=%v", allocated, err)
	}

	// A batch reports each event's own outcome: a repeated run_started is
	// refused, while the wait is committed.
	waitData, _ := protocol.Marshal(protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(time.Date(2030, time.January, 1, 0, 0, 0, 0, time.UTC).UnixMilli())})
	batch := callRPC(t, handler, "events.createBatch", worlds.EventsCreateBatchInput{RunID: run.RunID, Events: []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeRunStarted},
		{EventType: worlds.EventTypeRunStarted},
		{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_rpc", Data: waitData},
	}})
	var results []struct {
		Status int
		Error  string
		Event  *worlds.Event
	}
	if err := cbor.Unmarshal(batch["results"], &results); err != nil || len(results) != 3 {
		t.Fatalf("batch results = %#v err=%v", results, err)
	}
	if results[0].Status != http.StatusOK || results[1].Status != http.StatusConflict || results[1].Error != "conflict" || results[1].Event != nil {
		t.Fatalf("run_started results = %#v, %#v", results[0], results[1])
	}
	if results[2].Status != http.StatusOK || results[2].Event == nil || results[2].Event.CorrelationID != "wait_rpc" {
		t.Fatalf("wait result = %#v", results[2])
	}
	var allocated2 int
	if err := cbor.Unmarshal(batch["allocated"], &allocated2); err != nil || allocated2 != 0 {
		t.Fatalf("batch allocated = %d err=%v", allocated2, err)
	}
}

func TestRPCBatchDoesNotReappendAfterAnInternalError(t *testing.T) {
	world := testsupport.New(t, nil)
	defer world.Close()
	ctx := context.Background()
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runBatch, WorkflowName: "rpc"}); err != nil {
		t.Fatal(err)
	}
	handler := NewServer(failingBatchWorld{world})
	input := worlds.EventsCreateBatchInput{RunID: runBatch, Events: []worlds.EventsCreateRequest{{EventType: worlds.EventTypeAttrSet, Data: marshalData(protocol.AttrSetData{Writer: protocol.AttributeWriter{Type: worlds.AttributeWriterWorkflow}})}}}
	assertRPCError(t, rpcResponseOf(t, handler, "events.createBatch", input), "internal")
	page, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runBatch})
	if err != nil || len(page.Data) != 2 {
		t.Fatalf("events = %d, err = %v, want run_created and one attr_set", len(page.Data), err)
	}
}

func TestRPCCreatedEventKeepsItsDataWithoutResolveData(t *testing.T) {
	handler := NewServer(testsupport.New(t, nil))
	created := createRunRPC(t, handler, worlds.EventsCreateRunInput{WorkflowName: "rpc"})
	var run worlds.Run
	if err := cbor.Unmarshal(created["run"], &run); err != nil {
		t.Fatal(err)
	}
	stepData, _ := protocol.Marshal(protocol.StepCreatedData{StepName: "pkg.step", Input: []byte(`"in"`)})
	step := callRPC(t, handler, "events.create", worlds.EventsCreateInput{RunID: run.RunID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCreated, CorrelationID: "step_rpc", Data: stepData}, ResolveData: worlds.EventsResolveDataNone})
	var event worlds.Event
	var data protocol.StepCreatedData
	if err := cbor.Unmarshal(step["event"], &event); err != nil || protocol.Unmarshal(event.Data, &data) != nil || data.StepName != "pkg.step" || string(data.Input) != `"in"` {
		t.Fatalf("created event data = %s, err = %v, want %s", event.Data, err, stepData)
	}
}

var runBatch = worlds.NewRunID()

// failingBatchWorld commits a batch and then reports an internal error, as a

// World whose connection drops after the commit would.

type failingBatchWorld struct{ *testsupport.AppendOnlyWorld }

func (w failingBatchWorld) EventsCreateBatch(ctx context.Context, input worlds.EventsCreateBatchInput) (worlds.EventBatchResult, error) {
	if _, err := w.AppendOnlyWorld.EventsCreateBatch(ctx, input); err != nil {
		return worlds.EventBatchResult{}, err
	}
	return worlds.EventBatchResult{}, errors.New("connection reset")
}
