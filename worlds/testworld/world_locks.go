package testworld

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

var _ worlds.Locks = (*World)(nil)

// LocksTick runs a lock tick the World named on a lock write's answer: it
// hands the free slots of the tick's key to its waiting calls, and names the
// next tick while calls of the tick's deployment still wait. Its handoffs
// also name the calls of the deployment handed a slot earlier that have not
// claimed it yet, so a lost wake is sent again. A tick ID the World never
// named is refused with an error matching worlds.ErrEventInvalid.
func (m *World) LocksTick(ctx context.Context, input worlds.LocksTickInput) (worlds.LocksTickResult, error) {
	if err := ctx.Err(); err != nil {
		return worlds.LocksTickResult{}, err
	}
	if !worlds.IsLockTickID(input.ID) {
		return worlds.LocksTickResult{}, fmt.Errorf("%w: lock tick id %q is malformed", worlds.ErrEventInvalid, input.ID)
	}
	defer m.notify()
	m.mu.Lock()
	defer m.mu.Unlock()
	target, ok := m.lockTicks[input.ID]
	if !ok {
		return worlds.LocksTickResult{}, fmt.Errorf("%w: lock tick %s was not named by this world", worlds.ErrEventInvalid, input.ID)
	}
	now := time.Now()
	// A release of no call only does the key's housekeeping: it closes
	// leases that ran out, sends lapsed grants back, and hands free slots
	// to the queue's heads.
	var outcome lockOutcome
	applyLockDecision(m, target.key, worlds.DecideLockRelease(m.lockStates[target.key], worlds.LockCallRef{}, 0, now), &outcome)
	for _, entry := range m.lockStates[target.key].Entries {
		if entry.Status != worlds.LockEntryGranted || entry.Wake.DeploymentID != target.deploymentID || handedOff(outcome.handoffs, entry) {
			continue
		}
		outcome.handoffs = append(outcome.handoffs, worlds.LockHandoff{
			RunID:         entry.RunID,
			CorrelationID: entry.CorrelationID,
			FencingToken:  entry.FencingToken,
			WorkflowName:  entry.Wake.WorkflowName,
			DeploymentID:  entry.Wake.DeploymentID,
		})
	}
	return worlds.LocksTickResult{LockHandoffs: outcome.handoffs, Next: m.lockTickLocked(target.key, target.deploymentID, now)}, nil
}

// handedOff reports whether handoffs hold a handoff to entry's call.
func handedOff(handoffs []worlds.LockHandoff, entry worlds.LockEntry) bool {
	return slices.ContainsFunc(handoffs, func(handoff worlds.LockHandoff) bool {
		return handoff.RunID == entry.RunID && handoff.CorrelationID == entry.CorrelationID
	})
}
