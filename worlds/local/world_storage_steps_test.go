package localworld

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"

	"github.com/eriicafes/go-workflow/worlds"
)

func TestListsPageStablyWithEqualTimestamps(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		world := callWorld(t)
		// Minted in the bubble, whose clock the World checks it against.
		runID := worlds.NewRunID()
		if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "w"}); err != nil {
			t.Fatal(err)
		}
		for i := range 20 {
			if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCreated, CorrelationID: fmt.Sprintf("step_%02d", i), Data: jsonData(worlds.EventTypeStepCreated, `{"stepName":"s"}`)}}); err != nil {
				t.Fatal(err)
			}
		}
		seen := map[worlds.StepID]bool{}
		pagination := worlds.PaginationOptions{Limit: 5}
		for {
			page, err := world.StepsList(ctx, worlds.StepsListParams{RunID: runID, Pagination: pagination})
			if err != nil {
				t.Fatal(err)
			}
			for _, step := range page.Data {
				seen[step.StepID] = true
			}
			if !page.HasMore {
				break
			}
			pagination.Cursor = page.Cursor
		}
		if len(seen) != 20 {
			t.Fatalf("paged %d distinct steps, want 20", len(seen))
		}
	})
}
