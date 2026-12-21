package worlds

import (
	"context"
	"encoding/json"
	"math"
	"strconv"
	"time"
)

// Locks is the optional World member that runs lock ticks, which a World
// whose Capabilities report LockTicks implements. A lock tick hands the
// free slots of a lock's queue to its waiting calls.
type Locks interface {
	// LocksTick runs the tick a LockTickPayload names: it hands free slots
	// of the tick's queue to waiting calls, and names the next tick while
	// calls still wait.
	LocksTick(context.Context, LocksTickParams) (LocksTickResult, error)
}

type (
	// LocksTickParams holds the arguments to LocksTick.
	LocksTickParams struct {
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
		WorkflowName string `cbor:"workflowName,omitempty"`
		// DeploymentID is the run's deployment.
		DeploymentID string `cbor:"deploymentId,omitempty"`
	}
	// LockTickRef is a lock tick a World names.
	LockTickRef struct {
		// ID is the tick, chosen by the World.
		ID string
		// At is when the tick should run.
		At time.Time
	}
)

// A World that runs lock ticks keeps one recurring wake per waiting lock
// queue and deployment, run by the runtime on the workflow queue, instead of
// a backstop timer per waiting call. When it answers a lock call it may name
// the tick that serves the key's queue: on a waiting call's answer, and on
// any other lock answer while the deployment still has calls waiting on the
// queue. The run sends the tick's message to its own deployment's lock tick
// queue before its delivery acknowledges. Each tick asks the World which
// waiting calls it owes a slot, the runtime wakes their runs, and the tick is
// armed again while the World names a next one.

const (
	// LockTickGrid is the step of the tick grid. A tick is sent for a grid
	// point, and the point is part of its idempotency key, so the waiters
	// that arm one tick within the same 5 seconds send one message, and a
	// rearm never repeats the key of a tick that is already running. It is
	// coarse enough that a burst of waiters collapses onto one message, and
	// fine enough to add at most 5 seconds to a handoff the tick finds.
	LockTickGrid = 5 * time.Second
	// LockTickRearmMargin is how far past the clock a rearm goes at least:
	// a tick delivered slightly before its grid point by the receiving clock
	// must not rearm that same point, which the queue would take for the
	// message already running.
	LockTickRearmMargin = time.Second
	// maxLockTickIDLength is the longest tick ID.
	maxLockTickIDLength = 256
	// maxLockTickAtMs is the latest tick time a World may name, in
	// milliseconds since the Unix epoch: the latest a JavaScript Date holds.
	maxLockTickAtMs = 8.64e15
)

// LockTickGridTime returns at rounded up to the tick grid, counted in
// milliseconds since the Unix epoch.
func LockTickGridTime(at time.Time) time.Time {
	ms := at.UnixMilli()
	if at.Nanosecond()%int(time.Millisecond) != 0 {
		ms++
	}
	grid := LockTickGrid.Milliseconds()
	points := ms / grid
	if ms%grid > 0 {
		points++
	}
	return time.UnixMilli(points * grid).UTC()
}

// LockTickRearmAt returns when a tick rearms itself: the World's next time,
// but never before the first grid point after now plus LockTickRearmMargin.
// It is taken from the clock on every run, coalesced reruns included, and
// never from the running tick's own grid point: a later tick may already
// have been coalesced into this delivery, and a rearm at its point would be
// dropped as a duplicate of it, ending the chain.
func LockTickRearmAt(nextAt, now time.Time) time.Time {
	earliest := now.Add(LockTickRearmMargin)
	if nextAt.After(earliest) {
		earliest = nextAt
	}
	return LockTickGridTime(earliest)
}

// LockTickMessageKeys returns the idempotency key of a tick's message for
// the grid point gridTime, and its concurrency key, see
// LockTickConcurrencyKey.
func LockTickMessageKeys(id string, gridTime time.Time) (idempotencyKey, concurrencyKey string) {
	return "lock-tick:" + id + ":" + strconv.FormatInt(gridTime.UnixMilli(), 10), LockTickConcurrencyKey(id)
}

// LockTickConcurrencyKey returns the concurrency key a World whose queue has
// one gives every message of the tick id, so one delivery per tick runs at a
// time.
func LockTickConcurrencyKey(id string) string {
	return "lock-tick:" + id
}

// IsLockTickID reports whether id is a tick ID the runtime may put in a
// queue key: 1 to 256 of the characters A-Z, a-z, 0-9, ':', '_' and '-'.
func IsLockTickID(id string) bool {
	if id == "" || len(id) > maxLockTickIDLength {
		return false
	}
	for index := range len(id) {
		switch c := id[index]; {
		case 'A' <= c && c <= 'Z', 'a' <= c && c <= 'z', '0' <= c && c <= '9', c == ':', c == '_', c == '-':
		default:
			return false
		}
	}
	return true
}

// DecodeLockTickRef returns the tick a World's JSON answer names, an object
// with an ID and a time in milliseconds since the Unix epoch, or nil when
// data is absent or malformed: a malformed tick is dropped, as if the World
// named none.
func DecodeLockTickRef(data []byte) *LockTickRef {
	var fields map[string]json.RawMessage
	if json.Unmarshal(data, &fields) != nil || fields == nil {
		return nil
	}
	var id string
	var atMs float64
	if json.Unmarshal(fields["id"], &id) != nil || !IsLockTickID(id) {
		return nil
	}
	if raw := fields["at"]; string(raw) == "null" || json.Unmarshal(raw, &atMs) != nil || atMs < 0 || atMs > maxLockTickAtMs {
		return nil
	}
	whole := math.Floor(atMs)
	at := time.UnixMilli(int64(whole)).Add(time.Duration((atMs - whole) * float64(time.Millisecond))).UTC()
	return &LockTickRef{ID: id, At: at}
}
