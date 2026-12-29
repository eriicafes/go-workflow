package localworld

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// The World is a Store: the native core's sessions decide its writes, each
// in one SQLite write transaction, whose reads read answers from the
// World's rows. commit appends the events of the transaction's commit and
// applies its writes. Every read of a transaction is in its write
// transaction, so nothing a commit was decided from changes before it.

var _ worlds.Store = (*World)(nil)

// maxSlot is the highest slot a read or write names.
const maxSlot = 1<<53 - 1

// StoreConfig returns the World's tag and limits. Its transactions read
// every record they decide from, so it checks no conditions.
func (w *World) StoreConfig() worlds.StoreConfig {
	return worlds.StoreConfig{Tag: w.tag, Limits: w.limits, Now: w.clock}
}

// Transact runs write in a write transaction and commits what it returns.
// A commit that deleted a run's data returns the space it freed after it.
func (w *World) Transact(ctx context.Context, write func(worlds.StoreReader) (protocol.StoreCommit, error)) error {
	purged := false
	err := w.write(ctx, func(s *store) error {
		commit, err := write(func(reads []protocol.RulesRead) ([]protocol.RulesRecord, error) {
			records := make([]protocol.RulesRecord, len(reads))
			for i, read := range reads {
				var err error
				if records[i], err = s.readRecord(read); err != nil {
					return nil, err
				}
			}
			return records, nil
		})
		if err != nil {
			return err
		}
		purged, err = s.commit(commit)
		return err
	})
	if purged {
		w.maintain(ctx)
	}
	return err
}

// readRecord answers one read of a Store transaction. Every record holds
// its payloads, as its row does.
func (s *store) readRecord(read protocol.RulesRead) (protocol.RulesRecord, error) {
	none := protocol.RulesRecord{None: &protocol.RulesRecordNone{}}
	switch {
	case read.Run != nil, read.RunAnyTag != nil, read.RunPayloads != nil:
		var record runRecord
		var err error
		switch {
		case read.Run != nil:
			record, err = s.getRun(worlds.RunID(read.Run.RunID))
		case read.RunAnyTag != nil:
			record, err = s.getRunAnyTag(worlds.RunID(read.RunAnyTag.RunID))
		default:
			record, err = s.getRunAnyTag(worlds.RunID(read.RunPayloads.RunID))
		}
		if errors.Is(err, worlds.ErrRunNotFound) {
			return none, nil
		}
		if err != nil {
			return none, err
		}
		// The World has no time-based retention: a run's ExpiredAt is set
		// only by the write that purges its data.
		return protocol.RulesRecord{Run: &protocol.RulesRecordRun{Record: protocol.RunRecord{Run: runtime.FromRun(record.Run), EventCount: uint64(record.EventCount), SeqInBand: uint64(record.SeqInBand), DataPurged: record.ExpiredAt != nil}}}, nil
	case read.LastSlot != nil:
		record, err := s.getRunAnyTag(worlds.RunID(read.LastSlot.RunID))
		if errors.Is(err, worlds.ErrRunNotFound) || err == nil && record.EventCount == 0 {
			return none, nil
		}
		if err != nil {
			return none, err
		}
		return protocol.RulesRecord{Slot: &protocol.RulesRecordSlot{Slot: uint64(record.EventCount)}}, nil
	case read.Step != nil:
		return s.stepRecord(read.Step.RunID, read.Step.StepID)
	case read.StepPayloads != nil:
		return s.stepRecord(read.StepPayloads.RunID, read.StepPayloads.StepID)
	case read.Wait != nil:
		wait, err := s.getWait(worlds.RunID(read.Wait.RunID), read.Wait.CorrelationID)
		if err != nil || wait == nil {
			return none, err
		}
		return protocol.RulesRecord{Wait: &protocol.RulesRecordWait{Wait: runtime.FromWait(*wait)}}, nil
	case read.Hook != nil:
		return s.hookRecord(read.Hook.HookID)
	case read.HookPayloads != nil:
		return s.hookRecord(read.HookPayloads.HookID)
	case read.RunHooks != nil:
		records, err := s.runHooks(worlds.RunID(read.RunHooks.RunID))
		if err != nil {
			return none, err
		}
		hooks := make([]protocol.Hook, len(records))
		for i, record := range records {
			hooks[i] = runtime.FromHook(record)
		}
		return protocol.RulesRecord{Hooks: &protocol.RulesRecordHooks{Hooks: hooks}}, nil
	case read.Token != nil:
		owner, err := s.getToken(read.Token.Token)
		if err != nil || owner == nil {
			return none, err
		}
		converted := protocol.TokenOwner{HookID: protocol.HookID(owner.HookID), RunID: protocol.RunID(owner.RunID)}
		if owner.TokenRetentionUntil != nil {
			converted.RetentionUntil = new(protocol.Timestamp(owner.TokenRetentionUntil.UnixMilli()))
		}
		return protocol.RulesRecord{Token: &protocol.RulesRecordToken{Owner: converted}}, nil
	case read.Disposal != nil:
		disposal, err := s.getDisposal(worlds.HookID(read.Disposal.HookID))
		if err != nil || disposal == nil {
			return none, err
		}
		converted := protocol.HookDisposal{RunID: protocol.RunID(disposal.RunID)}
		if disposal.ForceClaimedBy != nil {
			converted.ForceClaimedBy = runtime.FromHookClaim(*disposal.ForceClaimedBy)
		}
		return protocol.RulesRecord{Disposal: &protocol.RulesRecordDisposal{Disposal: converted}}, nil
	case read.Resume != nil:
		hookID, digest, slot, ok, err := s.getResume(worlds.RunID(read.Resume.RunID), read.Resume.ResumeID)
		if err != nil || !ok {
			return none, err
		}
		resume := protocol.HookResume{HookID: protocol.HookID(hookID), Slot: uint64(slot)}
		if digest != "" {
			resume.PayloadDigest = &digest
		}
		return protocol.RulesRecord{Resume: &protocol.RulesRecordResume{Resume: resume}}, nil
	case read.StartHookRejection != nil:
		rejection, err := s.getRejection(worlds.RunID(read.StartHookRejection.RunID))
		if err != nil || rejection == nil {
			return none, err
		}
		return protocol.RulesRecord{StartHookRejection: &protocol.RulesRecordStartHookRejection{Rejection: protocol.StartHookRejection{Token: rejection.Token, ConflictingRunID: protocol.RunID(rejection.ConflictingRunID)}}}, nil
	case read.EventAt != nil:
		event, ok, err := s.readEvent(worlds.RunID(read.EventAt.RunID), int(min(read.EventAt.Slot, maxSlot)))
		if err != nil || !ok {
			return none, err
		}
		return eventRecord(event)
	case read.FindEvent != nil:
		event, ok, err := s.findEvent(worlds.RunID(read.FindEvent.RunID), read.FindEvent.CorrelationID, worlds.EventType(read.FindEvent.EventType))
		if err != nil || !ok {
			return none, err
		}
		return eventRecord(event)
	case read.CorrelationAfter != nil:
		slot, err := s.correlationAfter(worlds.RunID(read.CorrelationAfter.RunID), read.CorrelationAfter.CorrelationID, int(min(read.CorrelationAfter.After, maxSlot)))
		if err != nil || slot == 0 {
			return none, err
		}
		return protocol.RulesRecord{Slot: &protocol.RulesRecordSlot{Slot: uint64(slot)}}, nil
	case read.Events != nil:
		events, err := s.readEvents(worlds.RunID(read.Events.RunID), int(min(read.Events.After, maxSlot))+1, int(min(read.Events.Before, maxSlot))-1)
		if err != nil {
			return none, err
		}
		converted := make([]protocol.Event, len(events))
		for i, event := range events {
			if converted[i], err = runtime.FromEvent(event); err != nil {
				return none, err
			}
		}
		return protocol.RulesRecord{Events: &protocol.RulesRecordEvents{Events: converted}}, nil
	case read.LockKey != nil:
		state, err := s.getLockState(read.LockKey.Key, read.LockKey.Tag)
		if err != nil {
			return none, err
		}
		return protocol.RulesRecord{LockKey: &protocol.RulesRecordLockKey{State: runtime.FromLockKeyState(state)}}, nil
	case read.LockCall != nil:
		call, err := s.getLockCall(worlds.RunID(read.LockCall.RunID), read.LockCall.CorrelationID)
		if err != nil || call == nil {
			return none, err
		}
		return protocol.RulesRecord{LockCall: &protocol.RulesRecordLockCall{Call: *call}}, nil
	case read.RunLockCalls != nil:
		calls, err := s.listLockCalls(worlds.RunID(read.RunLockCalls.RunID))
		if err != nil {
			return none, err
		}
		return protocol.RulesRecord{LockCalls: &protocol.RulesRecordLockCalls{Calls: calls}}, nil
	case read.RateKey != nil:
		tatUs, ok, err := s.getRateKey(read.RateKey.Key)
		if err != nil || !ok {
			return none, err
		}
		return protocol.RulesRecord{RateKey: &protocol.RulesRecordRateKey{State: protocol.RateKeyState{TatUs: tatUs}}}, nil
	}
	return none, errors.New("workflow/local: a session read a record the World does not know")
}

// stepRecord answers a read of a step.
func (s *store) stepRecord(runID protocol.RunID, stepID protocol.StepID) (protocol.RulesRecord, error) {
	step, err := s.getStep(worlds.RunID(runID), worlds.StepID(stepID))
	if err != nil || step == nil {
		return protocol.RulesRecord{None: &protocol.RulesRecordNone{}}, err
	}
	return protocol.RulesRecord{Step: &protocol.RulesRecordStep{Step: runtime.FromStep(*step)}}, nil
}

// hookRecord answers a read of a hook.
func (s *store) hookRecord(hookID protocol.HookID) (protocol.RulesRecord, error) {
	hook, err := s.getHook(worlds.HookID(hookID))
	if err != nil || hook == nil {
		return protocol.RulesRecord{None: &protocol.RulesRecordNone{}}, err
	}
	return protocol.RulesRecord{Hook: &protocol.RulesRecordHook{Hook: runtime.FromHook(*hook)}}, nil
}

// commit appends a commit's events, then applies its writes in order. It reports whether the writes deleted
// a run's data.
func (s *store) commit(commit protocol.StoreCommit) (purged bool, err error) {
	for _, value := range commit.Events {
		event, err := runtime.ToEvent(value)
		if err != nil {
			return false, err
		}
		slot := eventSlot(event)
		if err := s.insertEvent(event); err != nil {
			return false, err
		}
		if err := s.exec("UPDATE runs SET seq = max(seq, ?) WHERE run_id = ?", slot, string(event.RunID)); err != nil {
			return false, err
		}
	}
	for _, write := range commit.Writes {
		switch {
		case write.PutRun != nil:
			err = s.putRun(runRecord{Run: runtime.ToRun(write.PutRun.Record.Run), EventCount: int(write.PutRun.Record.EventCount), SeqInBand: int(write.PutRun.Record.SeqInBand)})
		case write.PutStep != nil:
			err = s.putStep(runtime.ToStep(write.PutStep.Step))
		case write.PutWait != nil:
			err = s.putWait(write.PutWait.CorrelationID, runtime.ToWait(write.PutWait.Wait))
		case write.DeleteRunWaits != nil:
			err = s.deleteWaits(worlds.RunID(write.DeleteRunWaits.RunID))
		case write.PutHook != nil:
			hook := write.PutHook.Hook
			hook.ResumeContext = &protocol.HookResumeContext{}
			err = s.putHook(runtime.ToHook(hook))
		case write.DeleteHook != nil:
			err = s.deleteHook(worlds.HookID(write.DeleteHook.HookID))
		case write.PutToken != nil:
			owner := write.PutToken.Owner
			err = s.putToken(write.PutToken.Token, &tokenRecord{HookID: worlds.HookID(owner.HookID), RunID: worlds.RunID(owner.RunID), TokenRetentionUntil: optionalTime(owner.RetentionUntil)})
		case write.DeleteToken != nil:
			err = s.putToken(write.DeleteToken.Token, nil)
		case write.PutDisposal != nil:
			disposal := &disposalRecord{RunID: worlds.RunID(write.PutDisposal.Disposal.RunID)}
			if claim := write.PutDisposal.Disposal.ForceClaimedBy; claim != nil {
				disposal.ForceClaimedBy = runtime.ToHookClaim(*claim)
			}
			err = s.putDisposal(worlds.HookID(write.PutDisposal.HookID), disposal)
		case write.PutResume != nil:
			resume := write.PutResume.Resume
			digest := ""
			if resume.PayloadDigest != nil {
				digest = *resume.PayloadDigest
			}
			err = s.putResume(worlds.RunID(write.PutResume.RunID), write.PutResume.ResumeID, worlds.HookID(resume.HookID), int(resume.Slot), digest)
		case write.PutStartHookRejection != nil:
			rejection := write.PutStartHookRejection.Rejection
			err = s.putRejection(worlds.RunID(write.PutStartHookRejection.RunID), worlds.StartHookDecision{Token: rejection.Token, ConflictingRunID: worlds.RunID(rejection.ConflictingRunID)})
		case write.PutLockKey != nil:
			err = s.setLockState(write.PutLockKey.Key, write.PutLockKey.Tag, runtime.ToLockKeyState(write.PutLockKey.State))
		case write.PutLockCall != nil:
			err = s.putLockCall(write.PutLockCall.Call)
		case write.PutRateKey != nil:
			err = s.exec("INSERT INTO rate_limits (tag, key, tat_us) VALUES (?, ?, ?) ON CONFLICT (tag, key) DO UPDATE SET tat_us = excluded.tat_us", s.tag, write.PutRateKey.Key, write.PutRateKey.State.TatUs)
		case write.PurgeRun != nil:
			err, purged = s.purgeRun(worlds.RunID(write.PurgeRun.RunID), write.PurgeRun.PurgedBefore), true
		case write.PurgeStepWrite != nil:
			purge := write.PurgeStepWrite
			err = s.purgeStepWrite(worlds.RunID(purge.RunID), worlds.StepID(purge.StepID), int(min(purge.Slot, maxSlot)))
		case write.PutLockTick != nil:
			// The World runs no lock ticks, so nothing reads the record.
		default:
			err = errors.New("workflow/local: a session wrote a record the World does not know")
		}
		if err != nil {
			return false, err
		}
	}
	return purged, nil
}

// getWait returns the run's wait of correlationID, or nil.
func (s *store) getWait(runID worlds.RunID, correlationID string) (*worlds.Wait, error) {
	var doc []byte
	err := s.q.QueryRowContext(s.ctx, "SELECT doc FROM waits WHERE run_id = ? AND wait_id = ?", string(runID), correlationID).Scan(&doc)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	wait, err := decodeWait(doc)
	return &wait, err
}

// findEvent returns the run's first eventType event of correlationID.
func (s *store) findEvent(runID worlds.RunID, correlationID string, eventType worlds.EventType) (worlds.Event, bool, error) {
	events, err := s.queryEvents("SELECT doc FROM events INDEXED BY events_by_correlation WHERE run_id = ? AND correlation_id = ? AND event_type = ? ORDER BY seq LIMIT 1", string(runID), correlationID, string(eventType))
	if err != nil || len(events) == 0 {
		return worlds.Event{}, false, err
	}
	return events[0], true, nil
}

// correlationAfter returns the slot of the run's first event of
// correlationID after slot after, or 0.
func (s *store) correlationAfter(runID worlds.RunID, correlationID string, after int) (int, error) {
	var slot int
	err := s.q.QueryRowContext(s.ctx, "SELECT seq FROM events INDEXED BY events_by_correlation WHERE run_id = ? AND correlation_id = ? AND seq > ? ORDER BY seq LIMIT 1", string(runID), correlationID, after).Scan(&slot)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return slot, err
}

// getRateKey returns a rate limit key's next free slot in microseconds, and
// whether the key has one.
func (s *store) getRateKey(key string) (int64, bool, error) {
	var tatUs int64
	err := s.q.QueryRowContext(s.ctx, "SELECT tat_us FROM rate_limits WHERE tag = ? AND key = ?", s.tag, key).Scan(&tatUs)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	return tatUs, err == nil, err
}

// putLockCall records a run's lock call, with how it ended once it did.
func (s *store) putLockCall(call protocol.LockCallRecord) error {
	var reason, token, closedAt any
	if closed := call.Closed; closed != nil {
		reason, closedAt = string(closed.Reason), closed.ClosedAtMs
		if closed.FencingToken != nil {
			token = int64(*closed.FencingToken)
		}
	}
	return s.exec(`INSERT INTO lock_calls (run_id, correlation_id, tag, key, concurrency, lease_ttl_ms, closed_reason, fencing_token, closed_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (run_id, correlation_id) DO UPDATE SET closed_reason = excluded.closed_reason, fencing_token = excluded.fencing_token, closed_at_ms = excluded.closed_at_ms`,
		string(call.RunID), call.CorrelationID, call.Tag, call.Key, int64(call.Concurrency), int64(call.LeaseTtlMs), reason, token, closedAt)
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
func (s *store) getLockCall(runID worlds.RunID, correlationID string) (*protocol.LockCallRecord, error) {
	calls, err := s.queryLockCalls("run_id = ? AND correlation_id = ?", string(runID), correlationID)
	if err != nil || len(calls) == 0 {
		return nil, err
	}
	return &calls[0], nil
}

// listLockCalls returns every lock call the run made.
func (s *store) listLockCalls(runID worlds.RunID) ([]protocol.LockCallRecord, error) {
	return s.queryLockCalls("run_id = ?", string(runID))
}

func (s *store) queryLockCalls(condition string, args ...any) ([]protocol.LockCallRecord, error) {
	rows, err := s.q.QueryContext(s.ctx, "SELECT run_id, correlation_id, tag, key, concurrency, lease_ttl_ms, closed_reason, fencing_token, closed_at_ms FROM lock_calls WHERE "+condition+" ORDER BY correlation_id", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	calls := []protocol.LockCallRecord{}
	for rows.Next() {
		var call protocol.LockCallRecord
		var reason sql.NullString
		var token, closedAt sql.NullInt64
		if err := rows.Scan(&call.RunID, &call.CorrelationID, &call.Tag, &call.Key, &call.Concurrency, &call.LeaseTtlMs, &reason, &token, &closedAt); err != nil {
			return nil, err
		}
		if reason.Valid {
			call.Closed = &protocol.LockCallClosed{Reason: protocol.LockClosedReason(reason.String), ClosedAtMs: closedAt.Int64}
			if token.Valid {
				call.Closed.FencingToken = new(uint64(token.Int64))
			}
		}
		calls = append(calls, call)
	}
	return calls, rows.Err()
}

func eventRecord(event worlds.Event) (protocol.RulesRecord, error) {
	converted, err := runtime.FromEvent(event)
	if err != nil {
		return protocol.RulesRecord{}, err
	}
	return protocol.RulesRecord{Event: &protocol.RulesRecordEvent{Event: converted}}, nil
}

func optionalTime(ms *protocol.Timestamp) *time.Time {
	if ms == nil {
		return nil
	}
	return new(time.UnixMilli(int64(*ms)).UTC())
}
