package rpc

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	"github.com/fxamacker/cbor/v2"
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

func TestRPCFailuresCarryTheSDKsCodeAndStatus(t *testing.T) {
	for _, test := range []struct {
		err    error
		code   string
		status int
	}{
		{worlds.ErrWaitCompletionOutOfBand, "wait-completion-in-band-only", 409},
		{&worlds.RunExpiredError{}, "run-expired", 410},
		{&worlds.StreamExpiredError{}, "stream-expired", 410},
		{&worlds.InBandSupersededError{}, "in-band-superseded", 412},
		{&worlds.LockRefusedError{Code: worlds.LockNotHeld}, "lock-not-held", 422},
		{worlds.ErrStartHookRejected, "START_HOOK_ADMISSION_REJECTED", 400},
		{worlds.ErrEntityConflict, "", 409},
		{runtime.RulesError(protocol.WorldError{Code: "conflict", Sentinel: "batch-earlier-position-failed"}), "batch-earlier-position-failed", 409},
	} {
		data, err := marshalRPC(newRPCError(test.err))
		if err != nil {
			t.Fatal(err)
		}
		var failure wireError
		if err := cbor.Unmarshal(data, &failure); err != nil {
			t.Fatal(err)
		}
		client := newRPCClientError(failure).(rpcClientError)
		if client.ErrorCode() != test.code || client.HTTPStatus() != test.status {
			t.Errorf("%v = code %q, status %d, want %q, %d", test.err, client.ErrorCode(), client.HTTPStatus(), test.code, test.status)
		}
	}
}

func TestRPCBatchItemsCarryTheirFailure(t *testing.T) {
	world := testsupport.New(t, nil)
	defer world.Close()
	refused := refusingBatchWorld{world, &worlds.RunExpiredError{RunStatus: worlds.StatusCompleted}}
	input := worlds.EventsCreateBatchParams{RunID: "wrun_1", Events: []worlds.EventsCreateRequest{{EventType: worlds.EventTypeRunCancelled}}}
	var output eventsCreateBatchOutput
	if err := cbor.Unmarshal(rpcOutput(t, NewServer(refused), "events.createBatch", input), &output); err != nil {
		t.Fatal(err)
	}
	if item := output.Results[0]; item.Status != 410 || item.Error != "run-expired" {
		t.Fatalf("item = %#v", item)
	}
	result, err := newInMemoryClient(refused).EventsCreateBatch(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if expired, ok := errors.AsType[*worlds.RunExpiredError](result.Results[0].Err); !ok || expired.RunStatus != worlds.StatusCompleted {
		t.Fatalf("item error = %v, want a *RunExpiredError", result.Results[0].Err)
	}
}

// refusingBatchWorld refuses the first event of every batch with err.

type refusingBatchWorld struct {
	*testsupport.AppendOnlyWorld
	err error
}

func (w refusingBatchWorld) EventsCreateBatch(context.Context, worlds.EventsCreateBatchParams) (worlds.EventBatchResult, error) {
	return worlds.EventBatchResult{Results: []worlds.EventBatchItemResult{{Err: w.err}}}, nil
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
