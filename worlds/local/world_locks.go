package localworld

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// The World runs lock ticks: a lock answer names the tick that serves the
// key's queue for the writer's deployment while that deployment has calls
// waiting on it, and the runtime arms it on the World's queue, where the
// tick's deliveries run one at a time. A waiting call keeps its own retry
// time beside the tick, so a lost tick costs a call its backstop's wait, not
// its slot.

var _ worlds.Locks = (*World)(nil)

// LocksTick runs a tick the World named: it hands the free slots of the
// tick's key to its waiting calls, closing leases that ran out and sending
// back grants nobody claimed, and names the next tick while the tick's
// deployment still has calls waiting on the key. A tick the World does not
// know ends.
func (w *World) LocksTick(ctx context.Context, input worlds.LocksTickParams) (worlds.LocksTickResult, error) {
	if !worlds.IsLockTickID(input.ID) {
		return worlds.LocksTickResult{}, fmt.Errorf("%w: malformed lock tick ID %q", worlds.ErrEventInvalid, input.ID)
	}
	var result worlds.LocksTickResult
	err := w.write(ctx, func(s *store) error {
		result = worlds.LocksTickResult{}
		tick, err := s.getLockTick(input.ID)
		if err != nil || tick == nil {
			return err
		}
		now := w.clock()
		state, err := s.getLockState(tick.key, tick.tag)
		if err != nil {
			return err
		}
		// A release by no call is the key's housekeeping alone.
		decision := worlds.DecideLockRelease(state, worlds.LockCallRef{}, 0, now)
		if err := s.setLockState(tick.key, tick.tag, decision.State); err != nil {
			return err
		}
		if err := s.closeLockCalls(decision.Closed); err != nil {
			return err
		}
		result.LockHandoffs = decision.Handoffs
		if at, waiting := lockTickAt(decision.State, tick.deploymentID, now); waiting {
			result.Next = &worlds.LockTickRef{ID: input.ID, At: at}
		}
		return nil
	})
	return result, err
}

// lockTickAt returns when the key whose state is state next changes by time
// alone: a lease that runs out, or a grant whose grace runs out, at the
// latest a LockMaxBackstop from now and never before now. waiting reports
// whether deploymentID has calls waiting on the key, queued or granted a
// slot they have not claimed.
func lockTickAt(state worlds.LockKeyState, deploymentID string, now time.Time) (at time.Time, waiting bool) {
	at = now.Add(worlds.LockMaxBackstop)
	for _, entry := range state.Entries {
		if entry.Status != worlds.LockEntryHeld && entry.Wake.DeploymentID == deploymentID {
			waiting = true
		}
		var changes time.Time
		switch entry.Status {
		case worlds.LockEntryHeld:
			changes = entry.LeaseExpiresAt
		case worlds.LockEntryGranted:
			changes = graceRunsOut(entry)
		}
		if !changes.IsZero() && changes.Before(at) {
			at = changes
		}
	}
	if at.Before(now) {
		at = now
	}
	return at, waiting
}

// graceRunsOut returns when worlds.LockGraceRanOut first holds for a
// granted entry.
func graceRunsOut(entry worlds.LockEntry) time.Time {
	comesBy := entry.GrantedAt.Add(worlds.LockNearHeadBackstop)
	if !entry.RetryAt.IsZero() && entry.RetryAt.Before(comesBy) {
		comesBy = entry.RetryAt
	}
	at := comesBy.Add(worlds.LockRetrySlack)
	if grace := entry.GrantedAt.Add(worlds.LockGrantGrace); grace.After(at) {
		at = grace
	}
	return at
}

// lockTick is a tick the World named: the key it serves and the deployment
// whose waiting calls it wakes.
type lockTick struct {
	tag          string
	key          string
	deploymentID string
}

// getLockTick returns the tick id, or nil when the World never named it.
func (s *store) getLockTick(id string) (*lockTick, error) {
	var tick lockTick
	err := s.q.QueryRowContext(s.ctx, "SELECT tag, key, deployment_id FROM lock_ticks WHERE tick_id = ?", id).Scan(&tick.tag, &tick.key, &tick.deploymentID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &tick, nil
}

// putLockTick records the tick id of a key and deployment.
func (s *store) putLockTick(id, tag, key, deploymentID string) error {
	return s.exec("INSERT INTO lock_ticks (tick_id, tag, key, deployment_id) VALUES (?, ?, ?, ?) ON CONFLICT (tick_id) DO NOTHING", id, tag, key, deploymentID)
}
