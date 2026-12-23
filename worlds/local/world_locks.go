package localworld

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
)

// The World runs lock ticks: a lock answer names the tick that serves the
// key's queue for the writer's deployment while that deployment has calls
// waiting on it, and the runtime arms it on the World's queue, where the
// tick's deliveries run one at a time. A waiting call keeps its own retry
// time beside the tick, so a lost tick costs a call its backstop's wait, not
// its slot.

var _ worlds.Locks = (*World)(nil)

// LocksTick runs a tick the World named, as the World rules decide it: it
// closes the calls of ended runs holding or handed a slot of the tick's
// key, closes leases that ran out, sends back grants nobody claimed, hands
// the free slots to the key's waiting calls, and names the next tick while
// the tick's deployment still has calls waiting on the key. A tick the
// World does not know is refused with worlds.ErrEventInvalid.
func (w *World) LocksTick(ctx context.Context, input worlds.LocksTickParams) (worlds.LocksTickResult, error) {
	decision, err := w.commitCall(ctx, runtime.RulesLocksTick(input))
	if err != nil {
		return worlds.LocksTickResult{}, err
	}
	if decision.Error != nil {
		return worlds.LocksTickResult{}, runtime.RulesError(*decision.Error)
	}
	if decision.Result == nil || decision.Result.LockTick == nil {
		return worlds.LocksTickResult{}, errors.New("workflow/local: the World rules answered a lock tick without its result")
	}
	return runtime.ToLocksTickResult(*decision.Result.LockTick), nil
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

// lockTick is a tick the World named: the key it serves.
type lockTick struct {
	tag string
	key string
}

// getLockTick returns the tick id, or nil when the World never named it.
func (s *store) getLockTick(id string) (*lockTick, error) {
	var tick lockTick
	err := s.q.QueryRowContext(s.ctx, "SELECT tag, key FROM lock_ticks WHERE tick_id = ?", id).Scan(&tick.tag, &tick.key)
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
