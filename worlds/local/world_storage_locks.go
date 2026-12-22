package localworld

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// Lock calls are decided in the write that admits them, as the Workflow SDK's
// local World decides them, by the shared rules on one key's whole state: a
// lock_created asks its key for a slot and commits what that decided in its
// place, a lock_acquired asks again for a waiting call, and a lock_released
// gives a slot back. A key's state is a row of locks, and every call a run
// made a row of lock_calls, both written in the same transaction as the
// event. A run that ends reclaims its calls in the transaction that ends it.

// lockCall is a run's lock call as lock_calls keeps it: the key it is on,
// the tag that key is scoped to, what it asked for, and how it ended once it
// did.
type lockCall struct {
	correlationID string
	tag           string
	call          worlds.LockCall
	closed        *worlds.LockClosedCall
}

// decideLockCreated asks a lock_created's key for a slot and returns the
// event to commit in its place: lock_acquired when the call holds now,
// lock_created with RetryAt when it waits, or lock_failed when the waitlist
// is full or the call already ended. The call is recorded under its run, so
// the run's end reclaims it.
func (t *txn) decideLockCreated(event worlds.EventsCreateRequest, data worlds.DataLockCreated, now time.Time) (worlds.EventsCreateRequest, error) {
	call := worlds.LockCall{Key: data.Key, Concurrency: data.Concurrency, LeaseTTL: msDuration(data.LeaseTTLMs, worlds.MaxLockLease)}
	// The reserved key opt-in is checked on the request only: it never
	// reaches the committed event.
	if err := worlds.ValidateLockCall(call, data.AllowReservedKey); err != nil {
		return worlds.EventsCreateRequest{}, invalidCall{err}
	}
	// A call already recorded must be the call this one repeats.
	recorded, err := t.s.getLockCall(t.run.RunID, event.CorrelationID)
	if err != nil {
		return worlds.EventsCreateRequest{}, err
	}
	tag := t.s.tag
	var closed *worlds.LockClosedCall
	if recorded != nil {
		if err := checkLockRequest(event.CorrelationID, recorded.call, &call.Key, &call.Concurrency, &call.LeaseTTL); err != nil {
			return worlds.EventsCreateRequest{}, err
		}
		tag, closed = recorded.tag, recorded.closed
	} else if err := t.s.recordLockCall(t.run.RunID, event.CorrelationID, call); err != nil {
		return worlds.EventsCreateRequest{}, err
	}
	state, result, err := onLockKey(t, call.Key, tag, func(state worlds.LockKeyState) worlds.LockDecision[worlds.LockCallState] {
		return worlds.DecideLockAcquire(state, t.lockAcquireRequest(event.CorrelationID, call, closed), now)
	})
	if err != nil {
		return worlds.EventsCreateRequest{}, err
	}
	if err := t.nameLockTick(call.Key, tag, state, now); err != nil {
		return worlds.EventsCreateRequest{}, err
	}
	eventType, value := worlds.LockStateEventData(call, result)
	if created, ok := value.(worlds.DataLockCreated); ok {
		// Kept on a waiting call, so the creating message arms its backstop.
		created.CreatorMessageID = data.CreatorMessageID
		value = created
	}
	return withData(event, eventType, value)
}

// acquireLock decides a lock_acquired after a wait: it is checked against
// the lock_created its CreatedSlot names, then the call's key is asked again.
// It returns lock_acquired once the call holds, or lock_failed when the call
// ended. While the call still waits, the key's state is kept and the write is
// refused with a *worlds.TooEarlyError in a *refused, committing no event.
func (t *txn) acquireLock(event worlds.EventsCreateRequest, data worlds.DataLockAcquired, now time.Time) (worlds.EventsCreateRequest, error) {
	recorded, err := t.s.getLockCall(t.run.RunID, event.CorrelationID)
	if err != nil {
		return worlds.EventsCreateRequest{}, err
	}
	if recorded == nil {
		return worlds.EventsCreateRequest{}, &worlds.LockRefusedError{Code: worlds.LockCallUnknown, Message: fmt.Sprintf("lock call %q has no lock_created in run %q", event.CorrelationID, t.run.RunID)}
	}
	slot := 0
	var created worlds.DataLockCreated
	ok := false
	if data.CreatedSlot != nil && *data.CreatedSlot >= 1 && *data.CreatedSlot <= maxSlot {
		slot = int(*data.CreatedSlot)
		var stored worlds.Event
		if stored, ok, err = t.load(slot); err != nil {
			return worlds.EventsCreateRequest{}, err
		}
		ok = ok && stored.EventType == worlds.EventTypeLockCreated && stored.CorrelationID == event.CorrelationID && json.Unmarshal(stored.Data, &created) == nil && created.RetryAt != nil
	}
	if !ok {
		return worlds.EventsCreateRequest{}, &worlds.LockRefusedError{Code: worlds.LockAcquiredWithoutCreated, Message: fmt.Sprintf("slot %d does not hold the lock_created of %s", slot, event.CorrelationID)}
	}
	call := worlds.LockCall{Key: created.Key, Concurrency: created.Concurrency, LeaseTTL: time.Duration(created.LeaseTTLMs) * time.Millisecond}
	var leaseTTL *time.Duration
	if data.LeaseTTLMs != nil {
		lease := msDuration(*data.LeaseTTLMs, worlds.MaxLockLease)
		leaseTTL = &lease
	}
	if err := checkLockRequest(event.CorrelationID, call, data.Key, data.Concurrency, leaseTTL); err != nil {
		return worlds.EventsCreateRequest{}, err
	}
	// Settled: acquired or failed.
	if after, err := t.hasEventAfter(event.CorrelationID, slot); err != nil {
		return worlds.EventsCreateRequest{}, err
	} else if after {
		return worlds.EventsCreateRequest{}, fmt.Errorf("%w: %s was already acquired", worlds.ErrEntityConflict, event.CorrelationID)
	}
	state, result, err := onLockKey(t, recorded.call.Key, recorded.tag, func(state worlds.LockKeyState) worlds.LockDecision[worlds.LockCallState] {
		return worlds.DecideLockAcquire(state, t.lockAcquireRequest(event.CorrelationID, call, recorded.closed), now)
	})
	if err != nil {
		return worlds.EventsCreateRequest{}, err
	}
	if err := t.nameLockTick(recorded.call.Key, recorded.tag, state, now); err != nil {
		return worlds.EventsCreateRequest{}, err
	}
	if result.Status == worlds.LockCallQueued {
		// The key's state is committed, its housekeeping may have handed
		// slots to others, but no event.
		retryAt := result.RetryAt
		handoffs, tick := t.takeLockAnswer()
		return worlds.EventsCreateRequest{}, &refused{&worlds.TooEarlyError{RetryAfter: max(time.Second, ceilSeconds(retryAt.Sub(now))), RetryAt: &retryAt, LockTick: tick, LockHandoffs: handoffs}}
	}
	// Either way, the event names the lock_created whose wait it ends.
	createdSlot := uint64(slot)
	eventType, value := worlds.LockStateEventData(call, result)
	if acquired, ok := value.(worlds.DataLockAcquired); ok {
		acquired.CreatedSlot = &createdSlot
		return withData(event, eventType, acquired)
	}
	return withData(event, eventType, lockFailedAfterWait{DataLockFailed: value.(worlds.DataLockFailed), CreatedSlot: createdSlot})
}

// lockFailedAfterWait is the Data of a lock_failed that ends a wait: the
// failure, with the slot of the lock_created it ends.
type lockFailedAfterWait struct {
	worlds.DataLockFailed
	CreatedSlot uint64 `json:"createdSlot"`
}

// releaseLock decides a lock_released: it gives the call's slot back by
// fencing token, and commits whether the slot was still held and whether its
// lease had run out. A token the call never held is refused, and the
// transaction rolls the key back.
func (t *txn) releaseLock(event worlds.EventsCreateRequest, data worlds.DataLockReleased, now time.Time) (worlds.EventsCreateRequest, error) {
	if data.FencingToken < 1 || data.FencingToken > maxSlot {
		return worlds.EventsCreateRequest{}, fmt.Errorf("%w: lock_released requires fencingToken as a positive integer", worlds.ErrEventInvalid)
	}
	recorded, err := t.s.getLockCall(t.run.RunID, event.CorrelationID)
	if err != nil {
		return worlds.EventsCreateRequest{}, err
	}
	if recorded == nil {
		return worlds.EventsCreateRequest{}, &worlds.LockRefusedError{Code: worlds.LockCallUnknown, Message: fmt.Sprintf("lock call %q has no lock_created in run %q", event.CorrelationID, t.run.RunID)}
	}
	state, result, err := onLockKey(t, recorded.call.Key, recorded.tag, func(state worlds.LockKeyState) worlds.LockDecision[worlds.LockReleaseResult] {
		return worlds.DecideLockRelease(state, worlds.LockCallRef{RunID: t.run.RunID, CorrelationID: event.CorrelationID, Closed: recorded.closed}, data.FencingToken, now)
	})
	if err != nil {
		return worlds.EventsCreateRequest{}, err
	}
	if result.NotHeld {
		return worlds.EventsCreateRequest{}, &worlds.LockRefusedError{Code: worlds.LockNotHeld, Message: fmt.Sprintf("lock call %q does not hold fencing token %d", event.CorrelationID, data.FencingToken)}
	}
	if err := t.nameLockTick(recorded.call.Key, recorded.tag, state, now); err != nil {
		return worlds.EventsCreateRequest{}, err
	}
	released, expired := result.Released, result.LeaseExpired
	return withData(event, event.EventType, worlds.DataLockReleased{FencingToken: data.FencingToken, Released: &released, LeaseExpired: &expired})
}

// reclaimLocks closes every lock call of the run, which ended: held slots are
// freed, places in queues dropped, and a call with no entry gets a closed
// one, so an acquire that lands after it takes no slot. The slots this frees
// are handed on, and their handoffs returned with the write.
func (t *txn) reclaimLocks(now time.Time) error {
	calls, err := t.s.listLockCalls(t.run.RunID)
	if err != nil {
		return err
	}
	before := len(t.handoffs)
	for _, call := range calls {
		ref := worlds.LockCallRef{RunID: t.run.RunID, CorrelationID: call.correlationID, Closed: call.closed}
		if _, _, err := onLockKey(t, call.call.Key, call.tag, func(state worlds.LockKeyState) worlds.LockDecision[struct{}] {
			return worlds.DecideLockClose(state, ref, worlds.LockClosedReclaimed, now)
		}); err != nil {
			return err
		}
	}
	// A slot handed to another call of this run was closed with it.
	kept := t.handoffs[:before]
	for _, handoff := range t.handoffs[before:] {
		if handoff.RunID != t.run.RunID {
			kept = append(kept, handoff)
		}
	}
	t.handoffs = kept
	return nil
}

// onLockKey decides on one key: it reads the key's state, runs decide on it,
// and writes the new state back, all in the write's transaction, so two
// writes on a key never decide on the same state. The calls the decision
// ended are kept with their runs, and its handoffs returned with the write.
func onLockKey[R any](t *txn, key, tag string, decide func(worlds.LockKeyState) worlds.LockDecision[R]) (worlds.LockKeyState, R, error) {
	var zero R
	state, err := t.s.getLockState(key, tag)
	if err != nil {
		return worlds.LockKeyState{}, zero, err
	}
	decision := decide(state)
	if err := t.s.setLockState(key, tag, decision.State); err != nil {
		return worlds.LockKeyState{}, zero, err
	}
	if err := t.s.closeLockCalls(decision.Closed); err != nil {
		return worlds.LockKeyState{}, zero, err
	}
	t.handoffs = append(t.handoffs, decision.Handoffs...)
	return decision.State, decision.Result, nil
}

// lockAcquireRequest returns the request of the run's call asking its key
// for a slot.
func (t *txn) lockAcquireRequest(correlationID string, call worlds.LockCall, closed *worlds.LockClosedCall) worlds.LockAcquireRequest {
	return worlds.LockAcquireRequest{
		RunID:         t.run.RunID,
		CorrelationID: correlationID,
		Concurrency:   call.Concurrency,
		LeaseTTL:      call.LeaseTTL,
		Wake:          worlds.LockWake{DeploymentID: t.run.DeploymentID, WorkflowName: t.run.WorkflowName},
		Closed:        closed,
	}
}

// nameLockTick names, on the write's answer, the tick that serves the key's
// queue for the run's deployment, while that deployment has calls waiting on
// it.
func (t *txn) nameLockTick(key, tag string, state worlds.LockKeyState, now time.Time) error {
	at, waiting := lockTickAt(state, t.run.DeploymentID, now)
	if !waiting {
		return nil
	}
	id := lockTickID(tag, key, t.run.DeploymentID)
	if err := t.s.putLockTick(id, tag, key, t.run.DeploymentID); err != nil {
		return err
	}
	t.tick = &worlds.LockTickRef{ID: id, At: at}
	return nil
}

// takeLockAnswer returns the handoffs and the tick the write made so far,
// and forgets them, as one write's answer carries them.
func (t *txn) takeLockAnswer() ([]worlds.LockHandoff, *worlds.LockTickRef) {
	handoffs, tick := t.handoffs, t.tick
	t.handoffs, t.tick = nil, nil
	return handoffs, tick
}

// getLockState returns a lock key's state, the zero state for a key no call
// has used.
func (s *store) getLockState(key, tag string) (worlds.LockKeyState, error) {
	var doc string
	err := s.q.QueryRowContext(s.ctx, "SELECT state FROM locks WHERE tag = ? AND key = ?", tag, key).Scan(&doc)
	if errors.Is(err, sql.ErrNoRows) {
		return worlds.LockKeyState{}, nil
	}
	if err != nil {
		return worlds.LockKeyState{}, err
	}
	var state worlds.LockKeyState
	if err := json.Unmarshal([]byte(doc), &state); err != nil {
		return worlds.LockKeyState{}, fmt.Errorf("workflow/local: decode lock state: %w", err)
	}
	return state, nil
}

func (s *store) setLockState(key, tag string, state worlds.LockKeyState) error {
	doc, err := json.Marshal(state)
	if err != nil {
		return err
	}
	return s.exec("INSERT INTO locks (tag, key, state) VALUES (?, ?, ?) ON CONFLICT (tag, key) DO UPDATE SET state = excluded.state", tag, key, string(doc))
}

// recordLockCall records that the run's call is on its key under the store's
// tag, with what it asked for. A call has one key, so it is recorded once.
func (s *store) recordLockCall(runID worlds.RunID, correlationID string, call worlds.LockCall) error {
	return s.exec("INSERT INTO lock_calls (run_id, correlation_id, tag, key, concurrency, lease_ttl_ms) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (run_id, correlation_id) DO NOTHING",
		string(runID), correlationID, s.tag, call.Key, int64(call.Concurrency), call.LeaseTTL.Milliseconds())
}

// getLockCall returns the run's lock call, or nil when the run never made it.
func (s *store) getLockCall(runID worlds.RunID, correlationID string) (*lockCall, error) {
	calls, err := s.queryLockCalls("SELECT correlation_id, tag, key, concurrency, lease_ttl_ms, closed FROM lock_calls WHERE run_id = ? AND correlation_id = ?", string(runID), correlationID)
	if err != nil || len(calls) == 0 {
		return nil, err
	}
	return &calls[0], nil
}

// listLockCalls returns every lock call the run made.
func (s *store) listLockCalls(runID worlds.RunID) ([]lockCall, error) {
	return s.queryLockCalls("SELECT correlation_id, tag, key, concurrency, lease_ttl_ms, closed FROM lock_calls WHERE run_id = ? ORDER BY correlation_id", string(runID))
}

// closeLockCalls keeps how the calls ended, each with its run. A call whose
// run is gone has no row, and is skipped.
func (s *store) closeLockCalls(closed []worlds.LockClosedCall) error {
	for _, call := range closed {
		doc, err := json.Marshal(call)
		if err != nil {
			return err
		}
		if err := s.exec("UPDATE lock_calls SET closed = ? WHERE run_id = ? AND correlation_id = ?", string(doc), string(call.RunID), call.CorrelationID); err != nil {
			return err
		}
	}
	return nil
}

func (s *store) queryLockCalls(query string, args ...any) ([]lockCall, error) {
	rows, err := s.q.QueryContext(s.ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var calls []lockCall
	for rows.Next() {
		var value lockCall
		var concurrency, leaseTTLMs int64
		var closed sql.NullString
		if err := rows.Scan(&value.correlationID, &value.tag, &value.call.Key, &concurrency, &leaseTTLMs, &closed); err != nil {
			return nil, err
		}
		value.call.Concurrency, value.call.LeaseTTL = uint64(concurrency), time.Duration(leaseTTLMs)*time.Millisecond
		if closed.Valid {
			value.closed = &worlds.LockClosedCall{}
			if err := json.Unmarshal([]byte(closed.String), value.closed); err != nil {
				return nil, fmt.Errorf("workflow/local: decode lock call: %w", err)
			}
		}
		calls = append(calls, value)
	}
	return calls, rows.Err()
}

// checkLockRequest returns a *worlds.LockRefusedError when a field a request sets differs
// from the call's recorded one.
func checkLockRequest(correlationID string, call worlds.LockCall, key *string, concurrency *uint64, leaseTTL *time.Duration) error {
	field := ""
	switch {
	case key != nil && *key != call.Key:
		field = "key"
	case concurrency != nil && *concurrency != call.Concurrency:
		field = "concurrency"
	case leaseTTL != nil && *leaseTTL != call.LeaseTTL:
		field = "leaseTtlMs"
	default:
		return nil
	}
	return &worlds.LockRefusedError{Code: worlds.LockRequestMismatch, Message: fmt.Sprintf("lock call %q was created with another %s", correlationID, field)}
}

// lockTickID returns the ID of the tick that serves a key's queue for a
// deployment: a digest, as a key may hold any character.
func lockTickID(tag, key, deploymentID string) string {
	sum := sha256.Sum256([]byte(tag + "\x00" + key + "\x00" + deploymentID))
	return "lt_" + hex.EncodeToString(sum[:16])
}
