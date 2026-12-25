package localworld

import (
	"context"
	"database/sql"
	"errors"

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

// LocksTick runs a tick the World named, as the native core decides it:
// see runtime.TickLock.
func (w *World) LocksTick(ctx context.Context, input worlds.LocksTickParams) (worlds.LocksTickResult, error) {
	return runtime.TickLock(ctx, w, input)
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
