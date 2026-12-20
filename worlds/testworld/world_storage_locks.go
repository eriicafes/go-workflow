package testworld

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// A lock write decides on its key's whole state, kept in lockStates, under
// the World's lock, and commits what the decision says in place of the
// request. Each call is recorded with its run in lockCalls, so the run's end
// reclaims it, and a call that ends keeps there how it ended.

// lockCall is a lock call a run made: what it asked for, and how it ended
// once it did.
type lockCall struct {
	call   worlds.LockCall
	closed *worlds.LockClosedCall
}

// lockOutcome is what a write's lock decisions return beside its event:
// the slots they handed to waiting calls, and the tick that serves the
// key's queue.
type lockOutcome struct {
	handoffs []worlds.LockHandoff
	tick     *worlds.LockTickRef
}

// createLockLocked decides a lock_created and returns the event to commit
// in its place: lock_acquired when it holds a slot now, lock_created with
// retryAt when it waits, or lock_failed when the waitlist is full or the
// call already ended. The call is recorded with its run.
func (m *World) createLockLocked(run worlds.Run, requested worlds.EventsCreateEvent, outcome *lockOutcome) (worlds.EventType, []byte, error) {
	correlationID := requested.CorrelationID
	// One call is one lock_created request: a second for the same ID would
	// ask for another slot for a call already decided.
	if m.hasCorrelationEventAfterLocked(run.RunID, correlationID, 0) {
		return "", nil, fmt.Errorf("%w: lock call %s already exists", worlds.ErrEntityConflict, correlationID)
	}
	var request worlds.DataLockCreated
	if err := json.Unmarshal(requested.Data, &request); err != nil {
		return "", nil, fmt.Errorf("%w: lock_created data: %v", worlds.ErrEventInvalid, err)
	}
	call := worlds.LockCall{Key: request.Key, Concurrency: request.Concurrency, LeaseTTL: msDuration(request.LeaseTTLMs)}
	// The reserved-key opt-in is the request's: it never reaches the
	// committed event.
	if err := worlds.ValidateLockCall(call, request.AllowReservedKey); err != nil {
		return "", nil, callRefusal{err}
	}
	// A call already recorded must be the call this one repeats.
	recorded := m.lockCalls[run.RunID][correlationID]
	if recorded != nil {
		if err := lockCallMismatch(correlationID, recorded.call, &call.Key, &call.Concurrency, &request.LeaseTTLMs); err != nil {
			return "", nil, err
		}
	} else {
		recorded = &lockCall{call: call}
		if m.lockCalls[run.RunID] == nil {
			m.lockCalls[run.RunID] = make(map[string]*lockCall)
		}
		m.lockCalls[run.RunID][correlationID] = recorded
	}
	// The World's clock, not the orchestrator's occurredAt.
	now := time.Now()
	state := applyLockDecision(m, call.Key, worlds.DecideLockAcquire(m.lockStates[call.Key], worlds.LockAcquireRequest{
		RunID:         run.RunID,
		CorrelationID: correlationID,
		Concurrency:   call.Concurrency,
		LeaseTTL:      call.LeaseTTL,
		Wake:          lockWake(run),
		Closed:        recorded.closed,
		MaxWaiters:    m.maxLockWaiters,
	}, now), outcome)
	outcome.tick = m.lockTickLocked(call.Key, run.DeploymentID, now)
	eventType, data := worlds.LockStateEventData(call, state)
	// Kept on a waiting call, so the creating message arms its backstop.
	if created, ok := data.(worlds.DataLockCreated); ok {
		created.CreatorMessageID = request.CreatorMessageID
		data = created
	}
	return marshalLock(eventType, data, nil)
}

// acquireLockLocked decides a lock_acquired after a wait: it is checked
// against the lock_created its createdSlot names, then the call's key is
// asked again. It commits lock_acquired once the call holds, or lock_failed
// once its entry ended. While the call still waits, the key's state is kept,
// handoffs included, but no event: the write is refused with a
// *worlds.TooEarlyError.
func (m *World) acquireLockLocked(run worlds.Run, requested worlds.EventsCreateEvent, outcome *lockOutcome) (worlds.EventType, []byte, error) {
	correlationID := requested.CorrelationID
	recorded := m.lockCalls[run.RunID][correlationID]
	if recorded == nil {
		return "", nil, &worlds.LockRefusedError{Code: worlds.LockCallUnknown, Message: fmt.Sprintf("lock call %s has no lock_created in run %s", correlationID, run.RunID)}
	}
	var request worlds.DataLockAcquired
	_ = json.Unmarshal(requested.Data, &request)
	var slot uint64
	var created worlds.DataLockCreated
	if request.CreatedSlot != nil {
		slot = *request.CreatedSlot
	}
	event, ok := m.eventAtLocked(run.RunID, slot)
	if !ok || event.EventType != worlds.EventTypeLockCreated || event.CorrelationID != correlationID ||
		json.Unmarshal(event.Data, &created) != nil || created.RetryAt == nil {
		return "", nil, &worlds.LockRefusedError{Code: worlds.LockAcquiredWithoutCreated, Message: fmt.Sprintf("slot %d does not hold the lock_created of %s", slot, correlationID)}
	}
	call := worlds.LockCall{Key: created.Key, Concurrency: created.Concurrency, LeaseTTL: msDuration(created.LeaseTTLMs)}
	if err := lockCallMismatch(correlationID, call, request.Key, request.Concurrency, request.LeaseTTLMs); err != nil {
		return "", nil, err
	}
	// Settled: acquired or failed.
	if m.hasCorrelationEventAfterLocked(run.RunID, correlationID, slot) {
		return "", nil, fmt.Errorf("%w: %s was already acquired", worlds.ErrEntityConflict, correlationID)
	}
	now := time.Now()
	state := applyLockDecision(m, recorded.call.Key, worlds.DecideLockAcquire(m.lockStates[recorded.call.Key], worlds.LockAcquireRequest{
		RunID:         run.RunID,
		CorrelationID: correlationID,
		Concurrency:   call.Concurrency,
		LeaseTTL:      call.LeaseTTL,
		Wake:          lockWake(run),
		Closed:        recorded.closed,
		MaxWaiters:    m.maxLockWaiters,
	}, now), outcome)
	outcome.tick = m.lockTickLocked(recorded.call.Key, run.DeploymentID, now)
	if state.Status == worlds.LockCallQueued {
		retryAt := state.RetryAt
		return "", nil, &worlds.TooEarlyError{
			RetryAfter:   max(time.Second, ceilSeconds(retryAt.Sub(wholeMs(now)))),
			RetryAt:      &retryAt,
			LockTick:     outcome.tick,
			LockHandoffs: slices.Clone(outcome.handoffs),
		}
	}
	eventType, data := worlds.LockStateEventData(call, state)
	return marshalLock(eventType, data, &slot)
}

// releaseLockLocked decides a lock_released: it gives the call's slot back
// by fencing token, and commits whether the slot was still held. A token the
// call never held is refused, and changes nothing.
func (m *World) releaseLockLocked(run worlds.Run, requested worlds.EventsCreateEvent, outcome *lockOutcome) (worlds.EventType, []byte, error) {
	correlationID := requested.CorrelationID
	var request worlds.DataLockReleased
	if err := json.Unmarshal(requested.Data, &request); err != nil || request.FencingToken < 1 {
		return "", nil, fmt.Errorf("%w: lock_released requires eventData.fencingToken as a positive integer", worlds.ErrEventInvalid)
	}
	recorded := m.lockCalls[run.RunID][correlationID]
	if recorded == nil {
		return "", nil, &worlds.LockRefusedError{Code: worlds.LockCallUnknown, Message: fmt.Sprintf("lock call %s has no lock_created in run %s", correlationID, run.RunID)}
	}
	now := time.Now()
	decision := worlds.DecideLockRelease(m.lockStates[recorded.call.Key], worlds.LockCallRef{RunID: run.RunID, CorrelationID: correlationID, Closed: recorded.closed}, request.FencingToken, now)
	// Refused before anything is kept.
	if decision.Result.NotHeld {
		return "", nil, &worlds.LockRefusedError{Code: worlds.LockNotHeld, Message: fmt.Sprintf("lock call %s does not hold fencing token %d", correlationID, request.FencingToken)}
	}
	result := applyLockDecision(m, recorded.call.Key, decision, outcome)
	outcome.tick = m.lockTickLocked(recorded.call.Key, run.DeploymentID, now)
	data, err := json.Marshal(worlds.DataLockReleased{FencingToken: request.FencingToken, Released: &result.Released, LeaseExpired: &result.LeaseExpired})
	if err != nil {
		return "", nil, err
	}
	return worlds.EventTypeLockReleased, data, nil
}

// reclaimRunLocksLocked gives back every lock call the run made, which
// ended: held slots are freed, places in queues dropped, and a call with no
// entry gets a closed one, so an acquire that lands after it takes no slot.
// It returns the slots that frees, handed to calls of other runs.
func (m *World) reclaimRunLocksLocked(runID worlds.RunID) []worlds.LockHandoff {
	calls := m.lockCalls[runID]
	correlations := make([]string, 0, len(calls))
	for correlationID := range calls {
		correlations = append(correlations, correlationID)
	}
	slices.Sort(correlations)
	now := time.Now()
	var freed lockOutcome
	for _, correlationID := range correlations {
		recorded := calls[correlationID]
		applyLockDecision(m, recorded.call.Key, worlds.DecideLockClose(m.lockStates[recorded.call.Key], worlds.LockCallRef{RunID: runID, CorrelationID: correlationID, Closed: recorded.closed}, worlds.LockClosedReclaimed, now), &freed)
	}
	// A slot handed to another call of this run was closed with it.
	return slices.DeleteFunc(freed.handoffs, func(handoff worlds.LockHandoff) bool { return handoff.RunID == runID })
}

// applyLockDecision stores decision on key: the key's new state, and how
// each call it ended did, with the call's run. It adds the decision's
// handoffs to outcome and returns its result.
func applyLockDecision[R any](m *World, key string, decision worlds.LockDecision[R], outcome *lockOutcome) R {
	m.lockStates[key] = decision.State
	for _, closed := range decision.Closed {
		// A call whose run the World does not hold is skipped.
		if recorded := m.lockCalls[closed.RunID][closed.CorrelationID]; recorded != nil {
			recorded.closed = &closed
		}
	}
	outcome.handoffs = append(outcome.handoffs, decision.Handoffs...)
	return decision.Result
}

// lockTickLocked returns the tick that serves key's queue for deployment,
// while calls of the deployment wait in it, and nil otherwise. It is due
// when the key could next hand a slot on: the earliest of its waiters'
// retry times, its holders' lease ends and its grants' grace ends.
func (m *World) lockTickLocked(key, deploymentID string, now time.Time) *worlds.LockTickRef {
	var at time.Time
	waiting := false
	earliest := func(t time.Time) {
		if !t.IsZero() && (at.IsZero() || t.Before(at)) {
			at = t
		}
	}
	for _, entry := range m.lockStates[key].Entries {
		switch entry.Status {
		case worlds.LockEntryQueued:
			if entry.Wake.DeploymentID == deploymentID {
				waiting = true
				earliest(entry.RetryAt)
			}
		case worlds.LockEntryHeld:
			earliest(entry.LeaseExpiresAt)
		case worlds.LockEntryGranted:
			earliest(entry.GrantedAt.Add(worlds.LockGrantGrace))
		}
	}
	if !waiting {
		return nil
	}
	if at.IsZero() {
		at = now.Add(worlds.LockNearHeadBackstop)
	}
	if at.Before(now) {
		at = now
	}
	id := lockTickID(key, deploymentID)
	m.lockTicks[id] = lockTickTarget{key: key, deploymentID: deploymentID}
	return &worlds.LockTickRef{ID: id, At: wholeMs(at)}
}

// lockTickTarget is the lock key and deployment a tick serves.
type lockTickTarget struct {
	key          string
	deploymentID string
}

// lockTickID returns the ID of the tick that serves key's queue for
// deployment: a digest of both, as a tick ID holds only a few characters.
func lockTickID(key, deploymentID string) string {
	sum := sha256.Sum256([]byte(key + "\x00" + deploymentID))
	return "lock:" + hex.EncodeToString(sum[:16])
}

// lockWake returns where to wake run when a slot is handed to it.
func lockWake(run worlds.Run) worlds.LockWake {
	return worlds.LockWake{DeploymentID: run.DeploymentID, WorkflowName: run.WorkflowName}
}

// lockCallMismatch returns a *worlds.LockRefusedError when a
// key, concurrency or lease that a request names differs from the call it
// repeats, which was made with call.
func lockCallMismatch(correlationID string, call worlds.LockCall, key *string, concurrency, leaseTTLMs *uint64) error {
	field := ""
	switch {
	case key != nil && *key != call.Key:
		field = "key"
	case concurrency != nil && *concurrency != call.Concurrency:
		field = "concurrency"
	case leaseTTLMs != nil && msDuration(*leaseTTLMs) != call.LeaseTTL:
		field = "leaseTtlMs"
	default:
		return nil
	}
	return &worlds.LockRefusedError{Code: worlds.LockRequestMismatch, Message: fmt.Sprintf("lock call %s was created with another %s", correlationID, field)}
}

// marshalLock returns eventType with data encoded, and with createdSlot
// when it is set.
func marshalLock(eventType worlds.EventType, data any, createdSlot *uint64) (worlds.EventType, []byte, error) {
	encoded, err := json.Marshal(data)
	if err != nil {
		return "", nil, err
	}
	if createdSlot == nil {
		return eventType, encoded, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &fields); err != nil {
		return "", nil, err
	}
	fields["createdSlot"], _ = json.Marshal(*createdSlot)
	encoded, err = json.Marshal(fields)
	if err != nil {
		return "", nil, err
	}
	return eventType, encoded, nil
}
