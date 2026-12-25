package localworld

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// TestHookCreatedIsFencedFirst checks an in-band hook_created whose count is
// stale is refused as superseded before its run's state is checked, so a
// superseded writer learns the counters even when the run has finished.
func TestHookCreatedIsFencedFirst(t *testing.T) {
	t.Parallel()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	appendEvent(t, world, runID, worlds.EventTypeRunCancelled, "", nil)
	stale, current := 7, 1
	_, err := claimToken(world, runID, "hook_a", "token", worlds.DataHookCreated{}, worlds.EventsCreateParams{InBand: true, ExpectedSeqInBand: stale})
	superseded, ok := errors.AsType[*worlds.InBandSupersededError](err)
	if !ok || superseded.SeqInBand != 1 || superseded.Seq != 3 {
		t.Fatalf("stale hook_created on a finished run = %v", err)
	}
	_, err = claimToken(world, runID, "hook_a", "token", worlds.DataHookCreated{}, worlds.EventsCreateParams{InBand: true, ExpectedSeqInBand: current})
	if !errors.Is(err, worlds.ErrEntityConflict) {
		t.Fatalf("current hook_created on a finished run = %v, want ErrEntityConflict", err)
	}
}

// TestHookCreatedRefusesANewerRun checks a hook is not created on a run of a
// newer spec version.
func TestHookCreatedRefusesANewerRun(t *testing.T) {
	t.Parallel()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	if err := world.write(t.Context(), func(s *store) error {
		run, err := s.getRun(runID)
		if err != nil {
			return err
		}
		run.SpecVersion = worlds.SpecVersionLocks + 1
		return s.putRun(run)
	}); err != nil {
		t.Fatal(err)
	}
	_, err := claimToken(world, runID, "hook_a", "token", worlds.DataHookCreated{}, worlds.EventsCreateParams{})
	if _, ok := errors.AsType[*worlds.RunNotSupportedError](err); !ok {
		t.Fatalf("hook_created on a newer run = %v, want a RunNotSupportedError", err)
	}
}

// SDK: packages/world-local/src/storage.test.ts > Storage > hooks > create > rejects retention beyond the 30-day default before writing Hook state
func TestSDKHookRetentionPastTheDefaultLimit(t *testing.T) {
	ctx := context.Background()
	t.Setenv("WORKFLOW_LOCAL_HOOK_RETENTION_LIMIT_DAYS", "")
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	before, err := world.EventsList(ctx, worlds.EventsListParams{RunID: runID})
	if err != nil {
		t.Fatal(err)
	}
	until := time.Now().Add(31 * 24 * time.Hour)
	_, err = claimToken(world, runID, "hook_over_retention_limit", "over-retention-limit", worlds.DataHookCreated{TokenRetentionUntil: &until}, worlds.EventsCreateParams{})
	if !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("hook retained for 31 days = %v, want ErrEventInvalid", err)
	}
	if _, err := world.HooksGet(ctx, worlds.HooksGetParams{HookID: "hook_over_retention_limit"}); !is[*worlds.HookNotFoundError](err) {
		t.Fatalf("refused hook = %v, want HookNotFoundError", err)
	}
	if after, err := world.EventsList(ctx, worlds.EventsListParams{RunID: runID}); err != nil || len(after.Data) != len(before.Data) || after.Snapshot != before.Snapshot {
		t.Fatalf("events after the refusal = %d, want %d (err %v)", len(after.Data), len(before.Data), err)
	}
}

// SDK: packages/world-local/src/storage.test.ts > Storage > hooks > create > accepts retention within the configured Local limit
func TestSDKHookRetentionWithinTheConfiguredLimit(t *testing.T) {
	t.Setenv("WORKFLOW_LOCAL_HOOK_RETENTION_LIMIT_DAYS", "60")
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	until := time.Now().Add(31 * 24 * time.Hour)
	result, err := claimToken(world, runID, "hook_custom_retention_limit", "custom-retention-limit", worlds.DataHookCreated{TokenRetentionUntil: &until}, worlds.EventsCreateParams{})
	if err != nil || result.Hook == nil || result.Hook.HookID != "hook_custom_retention_limit" {
		t.Fatalf("hook retained for 31 days = %+v err = %v", result, err)
	}
}
