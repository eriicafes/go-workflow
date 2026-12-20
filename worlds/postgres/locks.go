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

// A lock key's worlds.LockKeyState is its workflow_lock_keys row, decided
// under that row's lock in the transaction of the lock write, and stored
// before it commits with the event it decided. A call that ends leaves the
// key's state: how it ended is kept on its own workflow_lock_calls row, for
// as long as its run lives, so the key's row stays the size of its holders
// and queue.
//
// Locks are taken in one order everywhere: the run's own rows first, then key
// rows, several of them, a reclaim's, in key order. Two writes on one key
// serialize on its row, and no two writes wait on each other's keys.

var _ worlds.Locks = (*World)(nil)

// lockTickPrefix starts the ID of every lock tick the World names.
const lockTickPrefix = "lk:"

// lockCommit is the event committed in place of a lock write, the slots the
// write handed to waiting calls, and the tick serving the key's queue.
type lockCommit struct {
	eventType worlds.EventType
	data      any
	handoffs  []worlds.LockHandoff
	tick      *worlds.LockTickRef
}

// commitRefusal is a refusal whose write still has key state to commit: a
// lock_acquired still queued commits no event, but its housekeeping and its
// new retry time are kept. The transaction commits, and only then is err
// returned.
type commitRefusal struct{ err error }

func (r commitRefusal) Error() string { return r.err.Error() }

func (r commitRefusal) Unwrap() error { return r.err }

// lockCallRecord is a call of the run as its lock_created recorded it.
type lockCallRecord struct {
	key         string
	concurrency uint64
	leaseTTL    time.Duration
	// closed is how the call ended, once it did.
	closed *worlds.LockClosedCall
}

// createLock decides a new call, its lock_created, and returns what to
// commit in its place: lock_acquired when it holds now, lock_created with
// RetryAt when it waits, or lock_failed when the waitlist is full or the
// call already ended. It records which key the call is on, so the run's end
// reclaims it.
func (a *appender) createLock(ctx context.Context, correlationID string, data []byte) (lockCommit, error) {
	var request worlds.DataLockCreated
	if err := json.Unmarshal(data, &request); err != nil {
		return lockCommit{}, fmt.Errorf("%w: lock_created data: %v", worlds.ErrEventInvalid, err)
	}
	call := worlds.LockCall{Key: request.Key, Concurrency: request.Concurrency, LeaseTTL: time.Duration(request.LeaseTTLMs) * time.Millisecond}
	// The reserved-key opt-in is checked on the request only, and never
	// reaches the committed event.
	if err := worlds.ValidateLockCall(call, request.AllowReservedKey); err != nil {
		return lockCommit{}, fmt.Errorf("%w: %w", worlds.ErrEventInvalid, err)
	}
	recorded, err := a.lockCall(ctx, correlationID)
	if err != nil {
		return lockCommit{}, err
	}
	if recorded != nil {
		lease := uint64(call.LeaseTTL.Milliseconds())
		if err := checkLockRequest(correlationID, worlds.LockCall{Key: recorded.key, Concurrency: recorded.concurrency, LeaseTTL: recorded.leaseTTL}, &call.Key, &call.Concurrency, &lease); err != nil {
			return lockCommit{}, err
		}
	} else if _, err := a.tx.Exec(ctx, a.w.q(`INSERT INTO workflow.workflow_lock_calls (run_id, correlation_id, key, concurrency, lease_ttl_ms) VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (run_id, correlation_id) DO NOTHING`), a.run.RunID, correlationID, call.Key, int64(call.Concurrency), call.LeaseTTL.Milliseconds()); err != nil {
		return lockCommit{}, err
	}
	state, err := a.w.lockKeyState(ctx, a.tx, call.Key)
	if err != nil {
		return lockCommit{}, err
	}
	closed, err := a.closedUnderKeyLock(ctx, correlationID, recorded != nil)
	if err != nil {
		return lockCommit{}, err
	}
	at := time.Now()
	decision := worlds.DecideLockAcquire(state, worlds.LockAcquireRequest{
		RunID:         a.run.RunID,
		CorrelationID: correlationID,
		Concurrency:   call.Concurrency,
		LeaseTTL:      call.LeaseTTL,
		Wake:          a.lockWake(),
		Closed:        closed,
	}, at)
	if err := a.w.saveLockDecision(ctx, a.tx, call.Key, decision.State, decision.Closed, ""); err != nil {
		return lockCommit{}, err
	}
	eventType, committed := worlds.LockStateEventData(call, decision.Result)
	if created, ok := committed.(worlds.DataLockCreated); ok {
		created.CreatorMessageID = request.CreatorMessageID
		committed = created
	}
	tick, err := a.lockTick(ctx, call.Key, decision.State, at)
	if err != nil {
		return lockCommit{}, err
	}
	return lockCommit{eventType: eventType, data: committed, handoffs: decision.Handoffs, tick: tick}, nil
}

// acquireLock checks a lock_acquired against the lock_created its
// CreatedSlot names, asks the key again for the call, and returns what to
// commit: lock_acquired once it holds, or lock_failed once it ended. A call
// still queued is refused with a *worlds.TooEarlyError in a commitRefusal,
// which commits the key's state.
func (a *appender) acquireLock(ctx context.Context, correlationID string, data []byte) (lockCommit, error) {
	var request worlds.DataLockAcquired
	if err := json.Unmarshal(data, &request); err != nil {
		return lockCommit{}, fmt.Errorf("%w: lock_acquired data: %v", worlds.ErrEventInvalid, err)
	}
	recorded, err := a.lockCall(ctx, correlationID)
	if err != nil {
		return lockCommit{}, err
	}
	if recorded == nil {
		return lockCommit{}, &worlds.LockRefusedError{Code: worlds.LockCallUnknown, Message: fmt.Sprintf("lock call %q has no lock_created in run %q", correlationID, a.run.RunID)}
	}
	var slot uint64
	if request.CreatedSlot != nil {
		slot = *request.CreatedSlot
	}
	var created worlds.DataLockCreated
	event, found, err := a.eventAt(ctx, slot)
	if err != nil {
		return lockCommit{}, err
	}
	if slot < 1 || !found || event.EventType != worlds.EventTypeLockCreated || event.CorrelationID != correlationID || json.Unmarshal(event.Data, &created) != nil {
		return lockCommit{}, &worlds.LockRefusedError{Code: worlds.LockAcquiredWithoutCreated, Message: fmt.Sprintf("slot %d does not hold the lock_created of %s", slot, correlationID)}
	}
	if later, err := a.laterEvent(ctx, correlationID, slot); err != nil {
		return lockCommit{}, err
	} else if later {
		return lockCommit{}, fmt.Errorf("%w: %s was already acquired", worlds.ErrEntityConflict, correlationID)
	}
	call := worlds.LockCall{Key: created.Key, Concurrency: created.Concurrency, LeaseTTL: time.Duration(created.LeaseTTLMs) * time.Millisecond}
	// The request may repeat the call, which must be the call it names.
	if err := checkLockRequest(correlationID, call, request.Key, request.Concurrency, request.LeaseTTLMs); err != nil {
		return lockCommit{}, err
	}
	state, err := a.w.lockKeyState(ctx, a.tx, recorded.key)
	if err != nil {
		return lockCommit{}, err
	}
	closed, err := a.closedUnderKeyLock(ctx, correlationID, true)
	if err != nil {
		return lockCommit{}, err
	}
	at := time.Now()
	decision := worlds.DecideLockAcquire(state, worlds.LockAcquireRequest{
		RunID:         a.run.RunID,
		CorrelationID: correlationID,
		Concurrency:   call.Concurrency,
		LeaseTTL:      call.LeaseTTL,
		Wake:          a.lockWake(),
		Closed:        closed,
	}, at)
	if err := a.w.saveLockDecision(ctx, a.tx, recorded.key, decision.State, decision.Closed, ""); err != nil {
		return lockCommit{}, err
	}
	tick, err := a.lockTick(ctx, recorded.key, decision.State, at)
	if err != nil {
		return lockCommit{}, err
	}
	if result := decision.Result; result.Status == worlds.LockCallQueued {
		retryAt := result.RetryAt
		return lockCommit{}, commitRefusal{&worlds.TooEarlyError{
			RetryAfter:   max(time.Second, ceilSeconds(retryAt.Sub(wholeMs(at)))),
			RetryAt:      &retryAt,
			LockTick:     tick,
			LockHandoffs: decision.Handoffs,
		}}
	}
	eventType, committed := worlds.LockStateEventData(call, decision.Result)
	if acquired, ok := committed.(worlds.DataLockAcquired); ok {
		acquired.CreatedSlot = &slot
		committed = acquired
	}
	return lockCommit{eventType: eventType, data: committed, handoffs: decision.Handoffs, tick: tick}, nil
}

// releaseLock gives a held slot back by fencing token and returns the
// lock_released to commit, reporting whether the slot was still held and
// whether its lease had run out. A token the call never held is refused.
func (a *appender) releaseLock(ctx context.Context, correlationID string, data []byte) (lockCommit, error) {
	var request worlds.DataLockReleased
	if err := json.Unmarshal(data, &request); err != nil || request.FencingToken < 1 {
		return lockCommit{}, fmt.Errorf("%w: lock_released requires fencingToken as a positive integer", worlds.ErrEventInvalid)
	}
	recorded, err := a.lockCall(ctx, correlationID)
	if err != nil {
		return lockCommit{}, err
	}
	if recorded == nil {
		return lockCommit{}, &worlds.LockRefusedError{Code: worlds.LockCallUnknown, Message: fmt.Sprintf("lock call %q has no lock_created in run %q", correlationID, a.run.RunID)}
	}
	state, err := a.w.lockKeyState(ctx, a.tx, recorded.key)
	if err != nil {
		return lockCommit{}, err
	}
	closed, err := a.closedUnderKeyLock(ctx, correlationID, true)
	if err != nil {
		return lockCommit{}, err
	}
	at := time.Now()
	decision := worlds.DecideLockRelease(state, worlds.LockCallRef{RunID: a.run.RunID, CorrelationID: correlationID, Closed: closed}, request.FencingToken, at)
	if decision.Result.NotHeld {
		return lockCommit{}, &worlds.LockRefusedError{Code: worlds.LockNotHeld, Message: fmt.Sprintf("lock call %q does not hold fencing token %d", correlationID, request.FencingToken)}
	}
	if err := a.w.saveLockDecision(ctx, a.tx, recorded.key, decision.State, decision.Closed, ""); err != nil {
		return lockCommit{}, err
	}
	tick, err := a.lockTick(ctx, recorded.key, decision.State, at)
	if err != nil {
		return lockCommit{}, err
	}
	released, expired := decision.Result.Released, decision.Result.LeaseExpired
	return lockCommit{
		eventType: worlds.EventTypeLockReleased,
		data:      worlds.DataLockReleased{FencingToken: request.FencingToken, Released: &released, LeaseExpired: &expired},
		handoffs:  decision.Handoffs,
		tick:      tick,
	}, nil
}

// reclaimLocks closes every lock call of the run, which has ended, freeing
// its slots and its places in queues, and forgets them. It returns the
// slots handed to other runs' waiting calls.
func (a *appender) reclaimLocks(ctx context.Context) ([]worlds.LockHandoff, error) {
	type reclaimed struct {
		correlationID string
		closed        *string
	}
	rows, err := a.tx.Query(ctx, a.w.q(`SELECT key, correlation_id, closed_reason FROM workflow.workflow_lock_calls WHERE run_id = $1 ORDER BY key, correlation_id`), a.run.RunID)
	if err != nil {
		return nil, err
	}
	var keys []string
	calls := map[string][]reclaimed{}
	for rows.Next() {
		var key string
		var call reclaimed
		if err := rows.Scan(&key, &call.correlationID, &call.closed); err != nil {
			rows.Close()
			return nil, err
		}
		if len(calls[key]) == 0 {
			keys = append(keys, key)
		}
		calls[key] = append(calls[key], call)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	var handoffs []worlds.LockHandoff
	// Key order, so two reclaims never wait on each other's keys.
	for _, key := range keys {
		state, err := a.w.lockKeyState(ctx, a.tx, key)
		if err != nil {
			return nil, err
		}
		at := time.Now()
		var made []worlds.LockHandoff
		var closed []worlds.LockClosedCall
		for _, call := range calls[key] {
			ref := worlds.LockCallRef{RunID: a.run.RunID, CorrelationID: call.correlationID}
			if call.closed != nil {
				// Ended already: only that it did matters here.
				ref.Closed = &worlds.LockClosedCall{RunID: a.run.RunID, CorrelationID: call.correlationID, Reason: worlds.LockClosedReason(*call.closed)}
			}
			decision := worlds.DecideLockClose(state, ref, worlds.LockClosedReclaimed, at)
			state = decision.State
			made = append(made, decision.Handoffs...)
			closed = append(closed, decision.Closed...)
		}
		// This run's call rows go below. Other runs' calls the housekeeping
		// ended are kept on theirs.
		if err := a.w.saveLockDecision(ctx, a.tx, key, state, closed, a.run.RunID); err != nil {
			return nil, err
		}
		// Only the grants still standing: closing one call of the run can
		// hand a slot to another of its calls that the next close ends.
		for _, handoff := range made {
			entry, ok := state.Entries.Get(worlds.LockEntryID(handoff.RunID, handoff.CorrelationID))
			if ok && entry.Status == worlds.LockEntryGranted && entry.FencingToken == handoff.FencingToken {
				handoffs = append(handoffs, handoff)
			}
		}
	}
	if _, err := a.tx.Exec(ctx, a.w.q(`DELETE FROM workflow.workflow_lock_calls WHERE run_id = $1`), a.run.RunID); err != nil {
		return nil, err
	}
	return handoffs, nil
}

// LocksTick runs a lock tick: under its key's lock, it closes holders whose
// lease ran out, sends grants nobody claimed back to the queue, and hands
// free slots to the queue's heads. It names the next tick while the tick's
// deployment still has calls waiting on the key. An ID the World did not
// name is refused with worlds.ErrEventInvalid.
func (w *World) LocksTick(ctx context.Context, input worlds.LocksTickInput) (worlds.LocksTickResult, error) {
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
		at := time.Now()
		// A release of no call does only the key's housekeeping.
		decision := worlds.DecideLockRelease(state, worlds.LockCallRef{}, 0, at)
		if err := w.saveLockDecision(ctx, tx, key, decision.State, decision.Closed, ""); err != nil {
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

// lockTick returns the tick serving key's queue for the run's deployment,
// naming it, while that deployment has calls waiting on the key, and nil
// otherwise.
func (a *appender) lockTick(ctx context.Context, key string, state worlds.LockKeyState, at time.Time) (*worlds.LockTickRef, error) {
	deploymentID := a.run.DeploymentID
	if !lockWaiters(state, deploymentID) {
		return nil, nil
	}
	id := lockTickID(key, deploymentID)
	if _, err := a.tx.Exec(ctx, a.w.q(`INSERT INTO workflow.workflow_lock_ticks (id, key, deployment_id) VALUES ($1, $2, $3) ON CONFLICT (id) DO NOTHING`), id, key, deploymentID); err != nil {
		return nil, err
	}
	return &worlds.LockTickRef{ID: id, At: nextLockTickAt(state, at)}, nil
}

// lockCall returns the run's call correlationID as its lock_created recorded
// it, or nil.
func (a *appender) lockCall(ctx context.Context, correlationID string) (*lockCallRecord, error) {
	var record lockCallRecord
	var concurrency, leaseTTLMs int64
	var reason *string
	var token, closedAtMs *int64
	err := a.tx.QueryRow(ctx, a.w.q(`SELECT key, concurrency, lease_ttl_ms, closed_reason, fencing_token, closed_at_ms FROM workflow.workflow_lock_calls WHERE run_id = $1 AND correlation_id = $2`),
		a.run.RunID, correlationID).Scan(&record.key, &concurrency, &leaseTTLMs, &reason, &token, &closedAtMs)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	record.concurrency, record.leaseTTL = uint64(concurrency), time.Duration(leaseTTLMs)*time.Millisecond
	if reason != nil {
		record.closed = &worlds.LockClosedCall{RunID: a.run.RunID, CorrelationID: correlationID, Reason: worlds.LockClosedReason(*reason)}
		if token != nil {
			record.closed.FencingToken = uint64(*token)
		}
		if closedAtMs != nil {
			record.closed.ClosedAt = time.UnixMilli(*closedAtMs).UTC()
		}
	}
	return &record, nil
}

// closedUnderKeyLock returns how the call ended, read once its key's row is
// locked: a write that held the lock may have closed the call, a lease
// running out in its housekeeping, while this one waited for it. recorded
// reports that the call had a row before.
func (a *appender) closedUnderKeyLock(ctx context.Context, correlationID string, recorded bool) (*worlds.LockClosedCall, error) {
	if !recorded {
		return nil, nil
	}
	call, err := a.lockCall(ctx, correlationID)
	if err != nil || call == nil {
		return nil, err
	}
	return call.closed, nil
}

// lockWake returns where a slot handed to a call of the run wakes it.
func (a *appender) lockWake() worlds.LockWake {
	return worlds.LockWake{DeploymentID: a.run.DeploymentID, WorkflowName: a.run.WorkflowName}
}

// lockKeyState returns key's state under its row's lock. The row is
// inserted, empty, if missing, then locked before it is read, so two
// transactions inserting a new key serialize on its primary key, and every
// write of a key reads the state the last one committed.
func (w *World) lockKeyState(ctx context.Context, tx pgx.Tx, key string) (worlds.LockKeyState, error) {
	empty, err := json.Marshal(worlds.LockKeyState{})
	if err != nil {
		return worlds.LockKeyState{}, err
	}
	if _, err := tx.Exec(ctx, w.q(`INSERT INTO workflow.workflow_lock_keys (key, state) VALUES ($1, $2) ON CONFLICT (key) DO NOTHING`), key, string(empty)); err != nil {
		return worlds.LockKeyState{}, err
	}
	var raw string
	if err := tx.QueryRow(ctx, w.q(`SELECT state::text FROM workflow.workflow_lock_keys WHERE key = $1 FOR UPDATE`), key).Scan(&raw); err != nil {
		return worlds.LockKeyState{}, err
	}
	var state worlds.LockKeyState
	if err := json.Unmarshal([]byte(raw), &state); err != nil {
		return worlds.LockKeyState{}, fmt.Errorf("workflow/postgres: lock key %q: %w", key, err)
	}
	return state, nil
}

// saveLockDecision stores key's new state, under its row's lock, and how
// each call it closed ended, on that call's row. Every call row it writes is
// on this key, so its writers all hold the key's lock first. The rows of
// skipRunID, a run being reclaimed, are left alone.
func (w *World) saveLockDecision(ctx context.Context, tx pgx.Tx, key string, state worlds.LockKeyState, closed []worlds.LockClosedCall, skipRunID worlds.RunID) error {
	encoded, err := json.Marshal(state)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, w.q(`UPDATE workflow.workflow_lock_keys SET state = $2 WHERE key = $1`), key, string(encoded)); err != nil {
		return err
	}
	for _, call := range closed {
		if skipRunID != "" && call.RunID == skipRunID {
			continue
		}
		var token *int64
		if call.FencingToken != 0 {
			value := int64(call.FencingToken)
			token = &value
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

// checkLockRequest returns a *worlds.LockRefusedError when a field a request
// sets differs from the call's recorded one.
func checkLockRequest(correlationID string, call worlds.LockCall, key *string, concurrency, leaseTTLMs *uint64) error {
	field := ""
	switch {
	case key != nil && *key != call.Key:
		field = "key"
	case concurrency != nil && *concurrency != call.Concurrency:
		field = "concurrency"
	case leaseTTLMs != nil && *leaseTTLMs != uint64(call.LeaseTTL.Milliseconds()):
		field = "leaseTtlMs"
	default:
		return nil
	}
	return &worlds.LockRefusedError{Code: worlds.LockRequestMismatch, Message: fmt.Sprintf("lock call %q was created with another %s", correlationID, field)}
}
