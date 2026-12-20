package worlds

import (
	"context"
	"time"
)

// Locks is the optional World member that runs lock ticks, which a World
// whose Capabilities report LockTicks implements. A lock tick hands the
// free slots of a lock's queue to its waiting calls.
type Locks interface {
	// LocksTick runs the tick a LockTickPayload names: it hands free slots
	// of the tick's queue to waiting calls, and names the next tick while
	// calls still wait.
	LocksTick(context.Context, LocksTickInput) (LocksTickResult, error)
}

type (
	// LocksTickInput holds the arguments to LocksTick.
	LocksTickInput struct {
		// ID is the tick, as the World named it.
		ID string
		// DeploymentID is the deployment the tick runs on.
		DeploymentID string
	}
	// LocksTickResult is the result of LocksTick.
	LocksTickResult struct {
		// LockHandoffs holds the waiting calls the tick handed slots to.
		LockHandoffs []LockHandoff
		// Next is the next tick, while calls still wait.
		Next *LockTickRef
	}
	// LockHandoff is a waiting lock call a World handed a slot to, whose
	// run is woken to claim it.
	LockHandoff struct {
		RunID         RunID
		CorrelationID string
		// FencingToken is the token the call's claim then holds.
		FencingToken uint64
		// WorkflowName is the run's workflow, which names the queue its
		// wake goes to. A run without one claims its slot at its backstop.
		WorkflowName string
		// DeploymentID is the run's deployment.
		DeploymentID string
	}
	// LockTickRef is a lock tick a World names.
	LockTickRef struct {
		// ID is the tick, chosen by the World.
		ID string
		// At is when the tick should run.
		At time.Time
	}
)
