package rpc

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
)

func TestRPCClassifiesMissingWorldRecordsAsNotFound(t *testing.T) {
	assertRPCError(t, rpcResponseOf(t, NewServer(testsupport.New(t, nil)), "runs.get", worlds.RunsGetParams{RunID: "wrun_missing"}), "not_found")
}

func TestRPCCarriesThrottling(t *testing.T) {
	client := newInMemoryClient(throttledWorld{testsupport.New(t, nil, testsupport.HoldQueue())})
	_, err := client.RunsDeleteDataMany(context.Background(), worlds.RunsDeleteDataManyRequest{RunIDs: []worlds.RunID{"wrun_1"}})
	var throttle *worlds.ThrottleError
	if !errors.As(err, &throttle) || throttle.After != 3*time.Second {
		t.Fatalf("throttled error = %v", err)
	}
}

func TestRPCFailuresCarryEveryErrorOfTheirChain(t *testing.T) {
	world := testsupport.New(t, nil)
	defer world.Close()
	cancel := func(refusal error) error {
		_, err := newInMemoryClient(refusingWorld{World: world, err: refusal}).EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: "wrun_x", Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCancelled}})
		return err
	}

	// A finished run's refusal, as the World rules make it.
	finished := fmt.Errorf("%w: cannot transition a run: %w", worlds.ErrEntityConflict, &worlds.RunExpiredError{RunStatus: worlds.StatusCompleted})
	err := cancel(finished)
	if expired, ok := errors.AsType[*worlds.RunExpiredError](err); !ok || expired.RunStatus != worlds.StatusCompleted || !errors.Is(err, worlds.ErrEntityConflict) {
		t.Fatalf("finished run refusal = %v, want ErrEntityConflict and a *RunExpiredError", err)
	}

	err = cancel(&worlds.StartError{RunID: "wrun_x", Stage: worlds.StartStageAdmission, Cause: worlds.ErrStartHookDisabled})
	start, ok := errors.AsType[*worlds.StartError](err)
	if !ok || start.Stage != worlds.StartStageAdmission || !errors.Is(start.Cause, worlds.ErrStartHookDisabled) {
		t.Fatalf("start refusal = %v, want a *StartError wrapping ErrStartHookDisabled", err)
	}
}

// throttledWorld is a World that refuses deletions for its rate limit.

type throttledWorld struct{ *testsupport.AppendOnlyWorld }

func (throttledWorld) RunsDeleteDataMany(context.Context, worlds.RunsDeleteDataManyRequest) (worlds.RunsDeleteDataManyResult, error) {
	return worlds.RunsDeleteDataManyResult{}, &worlds.ThrottleError{Cause: errors.New("busy"), After: 3 * time.Second}
}

// refusingWorld refuses every event with err.

type refusingWorld struct {
	worlds.World
	err error
}

func (w refusingWorld) EventsCreate(context.Context, worlds.EventsCreateParams) (worlds.EventResult, error) {
	return worlds.EventResult{}, w.err
}
