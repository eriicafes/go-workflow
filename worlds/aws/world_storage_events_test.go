package awsworld

import (
	"context"
	"testing"

	"github.com/eriicafes/go-workflow/worlds"
)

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
