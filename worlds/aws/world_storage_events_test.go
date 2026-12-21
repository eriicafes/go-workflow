package awsworld

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

func TestStartHookOfAnExistingRunIsNotAConflict(t *testing.T) {
	dynamo := newFakeDynamo()
	world := testWorld(t, dynamo, &fakeSQS{}, newFakeScheduler())
	now := time.Now()
	// The run and its start hook were created by an earlier attempt.
	runID := worlds.RunID("wrun_retried")
	dynamo.items[itemID(runKey(string(runID)))] = runItem(runView{Run: worlds.Run{RunID: runID, WorkflowName: "wf", Status: worlds.StatusPending, CreatedAt: now, UpdatedAt: now}, eventCount: 1})
	dynamo.items[itemID(tokenKey("tok"))] = tokenItem("tok", tokenView{hookID: worlds.StartHookID(runID), runID: runID})
	input := worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "wf", StartHook: &worlds.StartHook{Token: "tok"}}
	if _, err := world.startHookItems(context.Background(), input, now); !errors.Is(err, worlds.ErrRunAlreadyExists) {
		t.Fatalf("retried create error = %v, want ErrRunAlreadyExists", err)
	}
	// Another run's create with the token conflicts, naming the holder.
	input.RunID = "wrun_other"
	var conflict *worlds.HookConflictError
	if _, err := world.startHookItems(context.Background(), input, now); !errors.As(err, &conflict) || conflict.RunID != runID {
		t.Fatalf("other run's create error = %v", err)
	}
}

func TestEventsReportTheRunsEventCeiling(t *testing.T) {
	for _, test := range []struct {
		env  string
		want int
	}{{"", worlds.DefaultMaxEventsPerRun}, {"100", 100}} {
		t.Setenv("WORKFLOW_MAX_EVENTS", test.env)
		ctx := context.Background()
		client := dynamoClient(t)
		world := dynamoWorld(t, client, newTable(t, client))
		runID := worlds.NewRunID()
		created, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "wf"})
		if err != nil || created.MaxEvents == nil || *created.MaxEvents != test.want {
			t.Fatalf("WORKFLOW_MAX_EVENTS %q: run_created = %+v err = %v, want MaxEvents %d", test.env, created, err, test.want)
		}
		started, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}})
		if err != nil || started.MaxEvents == nil || *started.MaxEvents != test.want {
			t.Fatalf("WORKFLOW_MAX_EVENTS %q: run_started MaxEvents = %v err = %v, want %d", test.env, started.MaxEvents, err, test.want)
		}
		page, err := world.EventsList(ctx, worlds.EventsListParams{RunID: runID})
		if err != nil || page.MaxEvents == nil || *page.MaxEvents != test.want {
			t.Fatalf("WORKFLOW_MAX_EVENTS %q: page MaxEvents = %v err = %v, want %d", test.env, page.MaxEvents, err, test.want)
		}
		missing, err := world.EventsList(ctx, worlds.EventsListParams{RunID: worlds.NewRunID()})
		if err != nil || missing.MaxEvents != nil {
			t.Fatalf("missing run's page MaxEvents = %v err = %v, want none", missing.MaxEvents, err)
		}
	}
}
