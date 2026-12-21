package awsworld

import (
	"context"
	"fmt"

	"github.com/eriicafes/go-workflow/worlds"
)

var _ worlds.Locks = (*World)(nil)

// LocksTick runs a lock tick: it does the housekeeping of the tick's key,
// closing holders whose lease ran out and handing free slots to the queue's
// heads, and names the next tick while the tick's deployment has calls
// waiting on the key. A tick the World never named, or whose item expired,
// does nothing and names no next tick.
func (w *World) LocksTick(ctx context.Context, input worlds.LocksTickParams) (worlds.LocksTickResult, error) {
	if err := ctx.Err(); err != nil {
		return worlds.LocksTickResult{}, err
	}
	if !worlds.IsLockTickID(input.ID) {
		return worlds.LocksTickResult{}, fmt.Errorf("%w: lock tick ID %q is malformed", worlds.ErrEventInvalid, input.ID)
	}
	item, found, err := w.item(ctx, lockTickKey(input.ID))
	if err != nil || !found {
		return worlds.LocksTickResult{}, err
	}
	lockKey := read(item, "key")
	var result worlds.LocksTickResult
	err = w.appendRetry(ctx, func(tx *appendTx) error {
		result = worlds.LocksTickResult{}
		entry, err := tx.lockKey(ctx, lockKey)
		if err != nil {
			return err
		}
		// A release of a call the key never had is refused and changes
		// nothing, so the decision is the key's housekeeping alone.
		decision := worlds.DecideLockRelease(entry.state, worlds.LockCallRef{}, 0, tx.now)
		if err := tx.applyLock(ctx, entry, decision.State, decision.Closed, ""); err != nil {
			return err
		}
		result.LockHandoffs = decision.Handoffs
		if lockWaiters(entry.state, input.DeploymentID) {
			result.Next = &worlds.LockTickRef{ID: input.ID, At: lockTickAt(entry.state, tx.now)}
			// The tick's item lives on while the tick runs.
			tx.ticks[input.ID] = lockTickTarget{key: lockKey, deploymentID: read(item, "deploymentId")}
		}
		return nil
	})
	if err != nil {
		return worlds.LocksTickResult{}, err
	}
	return result, nil
}
