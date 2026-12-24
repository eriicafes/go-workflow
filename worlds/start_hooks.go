package worlds

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// StartHook is a hook a World creates in the same write as its run, so a
// second start with the same token is refused before it becomes a run. Its ID
// is StartHookID of the run, and no hook_created is recorded for it:
// run_created stands for it. From then on it is an ordinary hook of the run,
// which the workflow opens with a hook of the same token.
type StartHook struct {
	Token string `json:"token" cbor:"token"`
	// HookID is the hook's ID, which the World sets on what it records.
	HookID HookID `json:"hookId,omitempty" cbor:"hookId,omitempty"`
	// TokenRetentionUntil keeps the token after the run ends until then.
	TokenRetentionUntil *time.Time `json:"tokenRetentionUntil,omitempty" cbor:"tokenRetentionUntil,omitempty"`
	// Metadata is the hook's metadata payload, as a hook_created records
	// it.
	Metadata []byte `json:"metadata,omitempty" cbor:"metadata,omitempty"`
}

// StartHookID returns the ID of the start hook of runID: hook_ and the run
// ID's ULID.
func StartHookID(runID RunID) HookID {
	return HookID("hook_" + strings.TrimPrefix(string(runID), "wrun_"))
}

// StartHookCandidateMaxAge is the age, by its run ID, past which a start hook
// candidate is refused with ErrStartHookRejected: it can never be created,
// and its token is free.
const StartHookCandidateMaxAge = 24 * time.Hour

// StartHookDecision is a World's permanent decision on a start hook
// candidate, by its run ID: accepted, or rejected because ConflictingRunID
// held the token. Every later attempt for the candidate, by run_created or by
// a first delivery's run_started, gets the same decision.
type StartHookDecision struct {
	Token            string `json:"token" cbor:"token"`
	Accepted         bool   `json:"accepted" cbor:"accepted"`
	ConflictingRunID RunID  `json:"conflictingRunId,omitempty" cbor:"conflictingRunId,omitempty"`
}

// Err returns the error a later attempt for a rejected candidate returns.
func (d StartHookDecision) Err() error {
	if d.Accepted {
		return nil
	}
	return &HookConflictError{Token: d.Token, RunID: d.ConflictingRunID, Start: true}
}

// RunStartHook returns the start hook a run_created event records, or nil.
func RunStartHook(data []byte) *StartHook {
	var created protocol.RunCreatedData
	if protocol.Unmarshal(data, &created) != nil || created.StartHook == nil {
		return nil
	}
	hook := created.StartHook
	start := &StartHook{Token: hook.Token, Metadata: hook.Metadata, TokenRetentionUntil: optionalTime(hook.TokenRetentionUntil)}
	if hook.HookID != nil {
		start.HookID = HookID(*hook.HookID)
	}
	return start
}

// startHookOf returns the start hook of input as run_created records it,
// with its ID.
func startHookOf(input EventRunCreatedRequest) *StartHook {
	if input.StartHook == nil {
		return nil
	}
	hook := *input.StartHook
	hook.HookID = StartHookID(input.RunID)
	return &hook
}

// startHookConfirmDelays are the waits before a start hook candidate's
// creation, or the queueing of an admitted one, is sent again.
var startHookConfirmDelays = []time.Duration{100 * time.Millisecond, 300 * time.Millisecond, 900 * time.Millisecond}

// startCandidate starts a run with a start hook, as StartRun says.
func startCandidate(ctx context.Context, world World, input EventRunCreatedRequest) error {
	wait := func(attempt int) bool {
		if attempt >= len(startHookConfirmDelays) {
			return false
		}
		timer := time.NewTimer(startHookConfirmDelays[attempt])
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return false
		case <-timer.C:
			return true
		}
	}
	_, queueErr := QueueMessage(ctx, world, StartQueueParams(world, input))
	if queueErr != nil && !IsRetryableWorldError(queueErr) {
		// Nothing was queued.
		return queueErr
	}
	// A delivery that may have been queued decides the candidate too, so
	// the candidate is decided here either way.
	for attempt := 0; ; attempt++ {
		_, err := world.EventsCreateRun(ctx, input)
		if err == nil {
			break
		}
		// A switched off admission recorded nothing, so it is no decision.
		if !errors.Is(err, ErrStartHookDisabled) && !IsRetryableWorldError(err) {
			return err
		}
		if !wait(attempt) {
			if queueErr != nil {
				return &StartError{RunID: input.RunID, Stage: StartStageQueue, Cause: queueErr}
			}
			return &StartError{RunID: input.RunID, Stage: StartStageAdmission, Cause: err}
		}
	}
	// The candidate is admitted. A delivery that may not have been queued is
	// queued again, so the run starts.
	for attempt := 0; queueErr != nil; attempt++ {
		if _, queueErr = QueueMessage(ctx, world, StartQueueParams(world, input)); queueErr == nil {
			break
		}
		if !IsRetryableWorldError(queueErr) || !wait(attempt) {
			return &StartError{RunID: input.RunID, Stage: StartStageQueue, Cause: queueErr}
		}
	}
	return nil
}
