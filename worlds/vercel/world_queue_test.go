package vercelworld

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/worlds"
)

func TestQueueConsumerNamesTheStepsAFlowRan(t *testing.T) {
	all, _, _ := newWorlds(t, 1)
	world := all[0]
	ctx := context.Background()
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "flow", Input: []byte(`devl[[1],null]`)}); err != nil {
		t.Fatal(err)
	}
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}}); err != nil {
		t.Fatal(err)
	}
	created, _ := worlds.MarshalEventData(worlds.EventTypeStepCreated, worlds.DataStepCreated{StepName: "step", Input: []byte(`"x"`)})
	started, _ := worlds.MarshalEventData(worlds.EventTypeStepStarted, worlds.DataStepStarted{StepName: "step", Attempt: 1})
	for _, stepID := range []string{"step_a", "step_b", "step_c"} {
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCreated, CorrelationID: stepID, Data: created}}); err != nil {
			t.Fatal(err)
		}
	}
	// The delivery runs step_a and step_b. It starts step_c too, and stops
	// before it runs it: a start alone names no step.
	var recorder worlds.StepExecutions = world
	handler := &consumer{world: world, execute: func(ctx context.Context, _ worlds.QueuePayload, _ worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepStarted, CorrelationID: "step_c", Data: started}}); err != nil {
			return worlds.QueueHandlerResult{}, err
		}
		recorder.RecordStepExecution(ctx, "step_a")
		recorder.RecordStepExecution(ctx, "step_b")
		return worlds.QueueHandlerResult{}, nil
	}}
	deliver := func(message worlds.WorkflowInvokePayload) *httptest.ResponseRecorder {
		t.Helper()
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, deliveryRequest("msg_1", flowBody(t, message)))
		if response.Code != http.StatusOK {
			t.Fatalf("delivery = %d %s", response.Code, response.Body)
		}
		return response
	}
	if got := deliver(worlds.WorkflowInvokePayload{RunID: runID}).Header().Get(stepIDsHeader); got != `["step_a","step_b"]` {
		t.Fatalf("flow delivery names steps %q, want the two it ran", got)
	}
	// A step's own delivery is linked to its step by its message.
	handler.execute = func(ctx context.Context, _ worlds.QueuePayload, _ worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		recorder.RecordStepExecution(ctx, "step_a")
		return worlds.QueueHandlerResult{}, nil
	}
	if got := deliver(worlds.WorkflowInvokePayload{RunID: runID, StepID: "step_a"}).Header().Get(stepIDsHeader); got != "" {
		t.Fatalf("step delivery names steps %q, want none", got)
	}
	// No more than ten are named.
	handler.execute = func(ctx context.Context, _ worlds.QueuePayload, _ worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		for index := range 2 * maxStepIDs {
			recorder.RecordStepExecution(ctx, worlds.StepID("step_"+string(rune('a'+index))))
			recorder.RecordStepExecution(ctx, "step_a")
		}
		return worlds.QueueHandlerResult{}, nil
	}
	var named []string
	_ = json.Unmarshal([]byte(deliver(worlds.WorkflowInvokePayload{RunID: runID}).Header().Get(stepIDsHeader)), &named)
	if len(named) != maxStepIDs {
		t.Fatalf("flow delivery names %d steps, want %d", len(named), maxStepIDs)
	}
}

// A health check is delivered with its meta, and a body that is no message
// of the SDK's transport is dropped.
func TestQueueConsumerDeliversAHealthCheckAndDropsStrayMessages(t *testing.T) {
	all, _, _ := newWorlds(t, 1)
	world := all[0]
	var delivered []worlds.QueuePayload
	var metas []worlds.QueueMeta
	handler := &consumer{world: world, execute: func(_ context.Context, message worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
		delivered, metas = append(delivered, message), append(metas, meta)
		return worlds.QueueHandlerResult{}, nil
	}}
	check, err := queueEnvelope{Payload: worlds.QueuePayload{HealthCheck: &worlds.HealthCheckPayload{CorrelationID: "c1"}}, QueueName: "__wkf_workflow_health_check", DeploymentID: "dpl_1"}.encode()
	if err != nil {
		t.Fatal(err)
	}
	for id, body := range map[string]string{"health": string(check), "stray": `{"id":"stray"}`} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, deliveryRequest("msg_"+id, body))
		if response.Code != http.StatusOK {
			t.Fatalf("%s delivery = %d %s", id, response.Code, response.Body)
		}
	}
	if len(delivered) != 1 || delivered[0].HealthCheck == nil || delivered[0].HealthCheck.CorrelationID != "c1" {
		t.Fatalf("delivered = %+v, want only the health check", delivered)
	}
	if meta := metas[0]; meta.QueueName != "__wkf_workflow_health_check" || meta.MessageID != "msg_health" || meta.DeploymentID != "dpl_1" {
		t.Fatalf("meta = %+v", meta)
	}
}

type namedStepInput struct{}
type namedStepOutput struct{}

func (namedStepInput) Workflow(namedStepOutput) {}

func namedStep(context.Context, struct{}) (struct{}, error) { return struct{}{}, nil }

func TestFlowDeliveryNamesTheInlineStepTheRuntimeRan(t *testing.T) {
	all, queue, _ := newWorlds(t, 1)
	world := all[0]
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ namedStepInput) (namedStepOutput, error) {
		_, err := workflow.Step(ctx, namedStep, struct{}{})
		return namedStepOutput{}, err
	})
	workflow.RegisterStep(registry, namedStep)
	consumer := Flow(world, registry)
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 10*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, namedStepInput{})
	if err != nil {
		t.Fatal(err)
	}
	// The run's first delivery runs the step itself.
	var named string
	for named == "" && ctx.Err() == nil {
		message, request := queue.next()
		if message == nil {
			time.Sleep(5 * time.Millisecond)
			continue
		}
		response := httptest.NewRecorder()
		consumer.ServeHTTP(response, request.WithContext(ctx))
		queue.pushed(message)
		named = response.Header().Get(stepIDsHeader)
	}
	steps, err := world.StepsList(ctx, worlds.StepsListParams{RunID: worlds.RunID(run.ID())})
	if err != nil || len(steps.Data) != 1 {
		t.Fatalf("steps = %+v, %v", steps, err)
	}
	if want := `["` + string(steps.Data[0].StepID) + `"]`; named != want {
		t.Fatalf("flow delivery names %q, want %s", named, want)
	}
}

// flowInput returns the input that queues message to the queue of
// workflowName.
func flowInput(workflowName string, message worlds.WorkflowInvokePayload) worlds.QueueParams {
	return worlds.QueueParams{QueueName: worlds.WorkflowQueueName(workflowName), Message: worlds.QueuePayload{WorkflowInvoke: &message}}
}

// flowBody returns the body of a Vercel Queues message that carries message
// on the queue of workflow "wf".
func flowBody(t *testing.T, message worlds.WorkflowInvokePayload) string {
	t.Helper()
	body, err := queueEnvelope{Payload: worlds.QueuePayload{WorkflowInvoke: &message}, QueueName: worlds.WorkflowQueueName("wf")}.encode()
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

// readBody reads the message a Vercel Queues message body carries.
func readBody(t *testing.T, body []byte) queueEnvelope {
	t.Helper()
	message, err := decodeQueueEnvelope(body)
	if err != nil {
		t.Fatal(err)
	}
	return message
}

func TestLockTickMessagesRunOneAtATimePerTick(t *testing.T) {
	tick := worlds.QueuePayload{LockTick: &worlds.LockTickPayload{ID: "lock:a", DeploymentID: "dpl_1"}}
	send, err := (&World{}).prepareSend("q", tick, worlds.QueueOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if send.ConcurrencyKey != worlds.LockTickConcurrencyKey("lock:a") {
		t.Fatalf("lock tick concurrency key = %q, want %q", send.ConcurrencyKey, worlds.LockTickConcurrencyKey("lock:a"))
	}
}

// SDK: packages/world/src/start-hook.test.ts > start Hook schemas > keeps the start Hook and the public key on the queued run input
// SDK: packages/world/src/queue.test.ts > RunInputSchema encryptionPublicKey > keeps the run public key, so a resilient start can forward it
func TestSDKQueuedRunInputKeepsTheStartHookAndPublicKey(t *testing.T) {
	until := time.Date(2026, time.November, 1, 0, 0, 0, 0, time.UTC)
	body := flowBody(t, worlds.WorkflowInvokePayload{RunID: "wrun_1", RunInput: &worlds.RunInput{
		WorkflowName:        "wf",
		DeploymentID:        "dpl_1",
		SpecVersion:         worlds.SpecVersion,
		EncryptionPublicKey: "pk",
		StartHook:           &worlds.StartHook{Token: "order:1", TokenRetentionUntil: &until},
	}})
	run := readBody(t, []byte(body)).Payload.WorkflowInvoke.RunInput
	if run == nil || run.EncryptionPublicKey != "pk" || run.StartHook == nil || run.StartHook.Token != "order:1" || run.StartHook.TokenRetentionUntil == nil || !run.StartHook.TokenRetentionUntil.Equal(until) {
		t.Fatalf("queued run input = %+v", run)
	}
}
