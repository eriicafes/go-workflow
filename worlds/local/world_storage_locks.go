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

// The World rules decide lock calls. A key's state is a row of locks, and
// every call a run made a row of lock_calls, both written in the
// transaction of the event that changed them. A lock tick decides on the
// key's state with the shared rules of the worlds package.

// lockCall is a run's lock call as lock_calls keeps it: the key it is on,
// the tag that key is scoped to, what it asked for, and how it ended once it
// did.
type lockCall struct {
	correlationID string
	tag           string
	call          worlds.LockCall
	closed        *worlds.LockClosedCall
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

// lockTickID returns the ID of the tick that serves a key's queue for a
// deployment: a digest, as a key may hold any character.
func lockTickID(tag, key, deploymentID string) string {
	sum := sha256.Sum256([]byte(tag + "\x00" + key + "\x00" + deploymentID))
	return "lt_" + hex.EncodeToString(sum[:16])
}
