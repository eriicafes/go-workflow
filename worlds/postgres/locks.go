package postgresworld

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/jackc/pgx/v5"
)

// The World rules decide lock calls. A key's state is its
// workflow_lock_keys row, and each lock call of a run a workflow_lock_calls
// row, which keeps how the call ended for as long as its run lives. A lock
// tick decides on the key's state with the shared rules of the worlds
// package, under the key's lock, which a call's end is written under.

var _ worlds.Locks = (*World)(nil)

// lockTickPrefix starts the ID of every lock tick the World names.
const lockTickPrefix = "lk:"

// LocksTick runs a lock tick: under its key's lock, it closes holders whose
// lease ran out, sends grants nobody claimed back to the queue, and hands
// free slots to the queue's heads. It names the next tick while the tick's
// deployment still has calls waiting on the key. An ID the World did not
// name is refused with worlds.ErrEventInvalid.
func (w *World) LocksTick(ctx context.Context, input worlds.LocksTickParams) (worlds.LocksTickResult, error) {
	if err := ctx.Err(); err != nil {
		return worlds.LocksTickResult{}, err
	}
	if !worlds.IsLockTickID(input.ID) {
		return worlds.LocksTickResult{}, fmt.Errorf("%w: invalid lock tick %q", worlds.ErrEventInvalid, input.ID)
	}
	var result worlds.LocksTickResult
	err := w.inTx(ctx, func(tx pgx.Tx) error {
		result = worlds.LocksTickResult{}
		var key, deploymentID string
		err := tx.QueryRow(ctx, w.q(`SELECT key, deployment_id FROM workflow.workflow_lock_ticks WHERE id = $1`), input.ID).Scan(&key, &deploymentID)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: unknown lock tick %q", worlds.ErrEventInvalid, input.ID)
		}
		if err != nil {
			return err
		}
		state, err := w.lockKeyState(ctx, tx, key)
		if err != nil {
			return err
		}
		at := w.now()
		// A release of no call does only the key's housekeeping.
		decision := worlds.DecideLockRelease(state, worlds.LockCallRef{}, 0, at)
		if err := w.saveLockDecision(ctx, tx, key, decision.State, decision.Closed); err != nil {
			return err
		}
		result.LockHandoffs = decision.Handoffs
		if lockWaiters(decision.State, deploymentID) {
			result.Next = &worlds.LockTickRef{ID: input.ID, At: nextLockTickAt(decision.State, at)}
		}
		return nil
	})
	if err != nil {
		return worlds.LocksTickResult{}, err
	}
	return result, nil
}

// lockKeyState returns key's state under its lock: empty for a key with
// no row.
func (w *World) lockKeyState(ctx context.Context, tx pgx.Tx, key string) (worlds.LockKeyState, error) {
	if err := w.lockRecord(ctx, tx, lockOfLockKey, key); err != nil {
		return worlds.LockKeyState{}, err
	}
	state, err := scanLockKeyState(tx.QueryRow(ctx, w.q(`SELECT state::text FROM workflow.workflow_lock_keys WHERE key = $1`), key), key)
	if errors.Is(err, pgx.ErrNoRows) {
		return worlds.LockKeyState{}, nil
	}
	return state, err
}

// saveLockDecision stores key's new state, under its lock, and how each
// call it closed ended, on that call's row, which a read of the call reads
// under the same lock.
func (w *World) saveLockDecision(ctx context.Context, tx pgx.Tx, key string, state worlds.LockKeyState, closed []worlds.LockClosedCall) error {
	encoded, err := json.Marshal(state)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, w.q(`INSERT INTO workflow.workflow_lock_keys (key, state) VALUES ($1, $2) ON CONFLICT (key) DO UPDATE SET state = excluded.state`), key, string(encoded)); err != nil {
		return err
	}
	for _, call := range closed {
		var token *int64
		if call.FencingToken != 0 {
			token = new(int64(call.FencingToken))
		}
		if _, err := tx.Exec(ctx, w.q(`UPDATE workflow.workflow_lock_calls SET closed_reason = $3, fencing_token = $4, closed_at_ms = $5 WHERE run_id = $1 AND correlation_id = $2`),
			call.RunID, call.CorrelationID, string(call.Reason), token, call.ClosedAt.UnixMilli()); err != nil {
			return err
		}
	}
	return nil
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
