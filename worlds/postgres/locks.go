package postgresworld

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"time"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
)

// The World rules decide lock calls and lock ticks. A key's state is its
// workflow_lock_keys row, and each lock call of a run a workflow_lock_calls
// row, which keeps how the call ended for as long as its run lives. A
// call's end is written under its key's lock. A lock tick's
// workflow_lock_ticks row names the scope and key it serves.

var _ worlds.Locks = (*World)(nil)

// lockTickPrefix starts the ID of every lock tick the World names.
const lockTickPrefix = "lk:"

// LocksTick runs a lock tick as the World rules decide it, under its key's
// lock: it closes the calls of ended runs holding or handed a slot of the
// key, closes holders whose lease ran out, sends grants nobody claimed back
// to the queue, and hands free slots to the queue's heads. It names the
// next tick while the tick's deployment still has calls waiting on the key.
// An ID the World did not name is refused with worlds.ErrEventInvalid.
func (w *World) LocksTick(ctx context.Context, input worlds.LocksTickParams) (worlds.LocksTickResult, error) {
	decision, err := w.commitCall(ctx, runtime.RulesLocksTick(input))
	if err != nil {
		return worlds.LocksTickResult{}, err
	}
	if decision.Error != nil {
		return worlds.LocksTickResult{}, runtime.RulesError(*decision.Error)
	}
	if decision.Result == nil || decision.Result.LockTick == nil {
		return worlds.LocksTickResult{}, errors.New("workflow/postgres: the World rules answered a lock tick without its result")
	}
	return runtime.ToLocksTickResult(*decision.Result.LockTick), nil
}

// lockWaiters reports whether calls of deploymentID wait on the key: queued,
// or granted a slot they have not claimed.
func lockWaiters(state worlds.LockKeyState, deploymentID string) bool {
	for _, entry := range state.Entries {
		if entry.Status != worlds.LockEntryHeld && entry.Wake.DeploymentID == deploymentID {
			return true
		}
	}
	return false
}

// nextLockTickAt returns when the key's state next changes without a write:
// the first lease to run out or grant to lapse, or a near-head backstop
// after at when neither comes sooner, and never before at.
func nextLockTickAt(state worlds.LockKeyState, at time.Time) time.Time {
	next := at.Add(worlds.LockNearHeadBackstop)
	for _, entry := range state.Entries {
		var due time.Time
		switch entry.Status {
		case worlds.LockEntryHeld:
			due = entry.LeaseExpiresAt
		case worlds.LockEntryGranted:
			due = grantLapsesAt(entry)
		}
		if !due.IsZero() && due.Before(next) {
			next = due
		}
	}
	if next.Before(at) {
		return at
	}
	return next
}

// grantLapsesAt returns when worlds.LockGraceRanOut first holds for a
// granted entry.
func grantLapsesAt(entry worlds.LockEntry) time.Time {
	comesBy := entry.GrantedAt.Add(worlds.LockNearHeadBackstop)
	if !entry.RetryAt.IsZero() && entry.RetryAt.Before(comesBy) {
		comesBy = entry.RetryAt
	}
	lapses := comesBy.Add(worlds.LockRetrySlack)
	if grace := entry.GrantedAt.Add(worlds.LockGrantGrace); grace.After(lapses) {
		return grace
	}
	return lapses
}

// lockTickID returns the ID of the tick serving key's queue for
// deploymentID.
func lockTickID(key, deploymentID string) string {
	sum := sha256.Sum256([]byte(deploymentID + "\x00" + key))
	return lockTickPrefix + hex.EncodeToString(sum[:20])
}
