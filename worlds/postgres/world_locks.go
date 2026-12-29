package postgresworld

import (
	"context"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
)

// The native core decides lock calls and lock ticks. A key's state is its
// workflow_lock_keys row, and each lock call of a run a workflow_lock_calls
// row, which keeps how the call ended for as long as its run lives. A
// call's end is written under its key's lock. A lock tick's
// workflow_lock_ticks row names the scope and key it serves.

var _ worlds.Locks = (*World)(nil)

// LocksTick runs a lock tick as the native core decides it, under its
// key's lock: see runtime.TickLock.
func (w *World) LocksTick(ctx context.Context, input worlds.LocksTickParams) (worlds.LocksTickResult, error) {
	return runtime.TickLock(ctx, w, input)
}
