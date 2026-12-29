package vercelworld

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"

	"github.com/eriicafes/go-workflow/worlds"
)

var _ worlds.Locks = (*World)(nil)

// lockNotGrantedCode is the code of the 425 answering a lock_acquired whose
// call still waits for a slot.
const lockNotGrantedCode = "lock-not-granted"

// lockRefusalCodes are the codes of the lock writes the backend refuses for
// good, with nothing committed.
var lockRefusalCodes = map[string]bool{
	worlds.LockRequestMismatch:        true,
	worlds.LockAcquiredWithoutCreated: true,
	worlds.LockNotHeld:                true,
	worlds.LockCallUnknown:            true,
}

// maxSafeInteger is 2^53 - 1: a float64 holds every integer up to it exactly.
const maxSafeInteger = 1<<53 - 1

// LocksTick runs a lock tick with the backend's POST /v5/lock-ticks: the
// backend hands the free slots of the tick's queue to waiting calls, and
// names when the tick runs next while calls still wait. A malformed handoff
// in the answer is dropped, and a malformed next time reads as none, which
// ends the tick on this deployment until a waiting call's next lock answer
// names it again. A tick ID the backend refuses is an error wrapping
// worlds.ErrEventInvalid.
func (w *World) LocksTick(ctx context.Context, input worlds.LocksTickParams) (worlds.LocksTickResult, error) {
	if err := ctx.Err(); err != nil {
		return worlds.LocksTickResult{}, err
	}
	request := lockTickRequest{ID: input.ID, DeploymentID: input.DeploymentID}
	// Throttling is waited out as for an event write. Nothing else is sent
	// again: the tick is armed again by its queue message.
	answer, err := retryEventWrite(ctx, false, false, func() (map[string]any, error) {
		var answer map[string]any
		err := w.api.do(ctx, http.MethodPost, "/v5/lock-ticks", nil, request, &answer)
		return answer, err
	})
	if statusOf(err) == http.StatusBadRequest {
		return worlds.LocksTickResult{}, fmt.Errorf("%w: %v", worlds.ErrEventInvalid, err)
	}
	if err != nil {
		return worlds.LocksTickResult{}, err
	}
	result := worlds.LocksTickResult{LockHandoffs: decodeLockHandoffs(answer["lockHandoffs"])}
	// The answer names only when the tick runs next. It is the same tick.
	if next, ok := answer["next"].(map[string]any); ok {
		result.Next = decodeLockTick(map[string]any{"id": input.ID, "at": next["at"]})
	}
	return result, nil
}

// lockTickRequest is the body of a lock tick.
type lockTickRequest struct {
	ID           string `cbor:"id"`
	DeploymentID string `cbor:"deploymentId"`
}

// tooEarly returns the TooEarlyError of a 425 answer. A lock_acquired whose
// call still waits, code lock-not-granted, also carries when the call asks
// again, retryAt in the body's details, the slots the refused write handed to
// waiting calls all the same, lockHandoffs beside them, and the tick serving
// the call's queue, lockTick beside them or in the details.
func tooEarly(api *apiError) *worlds.TooEarlyError {
	early := &worlds.TooEarlyError{RetryAfter: api.RetryAfter}
	if api.Code != lockNotGrantedCode {
		return early
	}
	details, _ := api.Fields["details"].(map[string]any)
	if at, ok := asTime(details["retryAt"]); ok {
		early.RetryAt = &at
	}
	early.LockHandoffs = decodeLockHandoffs(api.Fields["lockHandoffs"])
	tick, ok := api.Fields["lockTick"]
	if !ok {
		tick = details["lockTick"]
	}
	early.LockTick = decodeLockTick(tick)
	return early
}

// decodeLockHandoffs returns the well-formed lock handoffs of an answer,
// skipping the rest: a malformed one is dropped rather than failing the
// answer, since the call it names still has its own backstop.
func decodeLockHandoffs(value any) []worlds.LockHandoff {
	items, _ := value.([]any)
	var handoffs []worlds.LockHandoff
	for _, item := range items {
		fields, ok := item.(map[string]any)
		if !ok {
			continue
		}
		runID, runOK := fields["runId"].(string)
		correlationID, correlationOK := fields["correlationId"].(string)
		token, tokenOK := fencingToken(fields["fencingToken"])
		if !runOK || !correlationOK || !tokenOK {
			continue
		}
		handoff := worlds.LockHandoff{RunID: worlds.RunID(runID), CorrelationID: correlationID, FencingToken: token}
		handoff.WorkflowName, _ = fields["workflowName"].(string)
		handoff.DeploymentID, _ = fields["deploymentId"].(string)
		handoffs = append(handoffs, handoff)
	}
	return handoffs
}

// decodeLockTick returns the lock tick an answer names, an object with an
// ID and a time in epoch milliseconds, or nil when value is absent or
// malformed.
func decodeLockTick(value any) *worlds.LockTickRef {
	if value == nil {
		return nil
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil
	}
	return worlds.DecodeLockTickRef(encoded)
}

// fencingToken reads a handoff's fencing token: a positive safe integer.
func fencingToken(value any) (uint64, bool) {
	switch value := value.(type) {
	case uint64:
		return value, value > 0 && value <= maxSafeInteger
	case int64:
		return uint64(value), value > 0 && value <= maxSafeInteger
	case float64:
		return uint64(value), value > 0 && value <= maxSafeInteger && value == math.Trunc(value)
	}
	return 0, false
}
