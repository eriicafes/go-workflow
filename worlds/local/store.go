package localworld

import (
	"cmp"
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
// applies its writes. A run, step, or hook keeps its payloads in the events
// that hold them, and its row holds their slots: the payload reads load
// them from those events. Every read of a transaction is in its write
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

// readRecord answers one read of a Store transaction. Its records hold no
// payloads, except those of the payload reads.
func (s *store) readRecord(read protocol.RulesRead) (protocol.RulesRecord, error) {
	none := protocol.RulesRecord{None: &protocol.RulesRecordNone{}}
	switch {
	case read.Run != nil, read.RunAnyTag != nil:
		var record runRecord
		var err error
		if read.Run != nil {
			record, err = s.getRun(worlds.RunID(read.Run.RunID))
		} else {
			record, err = s.getRunAnyTag(worlds.RunID(read.RunAnyTag.RunID))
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
		record, err := s.getStep(worlds.RunID(read.Step.RunID), worlds.StepID(read.Step.StepID))
		if err != nil || record == nil {
			return none, err
		}
		return protocol.RulesRecord{Step: &protocol.RulesRecordStep{Step: runtime.FromStep(record.Step)}}, nil
	case read.Wait != nil:
		wait, err := s.getWait(worlds.RunID(read.Wait.RunID), read.Wait.CorrelationID)
		if err != nil || wait == nil {
			return none, err
		}
		return protocol.RulesRecord{Wait: &protocol.RulesRecordWait{Wait: runtime.FromWait(*wait)}}, nil
	case read.Hook != nil:
		record, err := s.getHook(worlds.HookID(read.Hook.HookID))
		if err != nil || record == nil {
			return none, err
		}
		return protocol.RulesRecord{Hook: &protocol.RulesRecordHook{Hook: runtime.FromHook(record.Hook)}}, nil
	case read.RunHooks != nil:
		records, err := s.runHooks(worlds.RunID(read.RunHooks.RunID))
		if err != nil {
			return none, err
		}
		hooks := make([]protocol.Hook, len(records))
		for i, record := range records {
			hooks[i] = runtime.FromHook(record.Hook)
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
		return protocol.RulesRecord{LockCall: &protocol.RulesRecordLockCall{Call: fromLockCall(worlds.RunID(read.LockCall.RunID), *call)}}, nil
	case read.RunLockCalls != nil:
		runID := worlds.RunID(read.RunLockCalls.RunID)
		calls, err := s.listLockCalls(runID)
		if err != nil {
			return none, err
		}
		converted := make([]protocol.LockCallRecord, len(calls))
		for i, call := range calls {
			converted[i] = fromLockCall(runID, call)
		}
		return protocol.RulesRecord{LockCalls: &protocol.RulesRecordLockCalls{Calls: converted}}, nil
	case read.LockTick != nil:
		tick, err := s.getLockTick(read.LockTick.ID)
		if err != nil || tick == nil {
			return none, err
		}
		return runtime.LockTickRecord(tick.key, tick.tag), nil
	case read.RateKey != nil:
		tatUs, ok, err := s.getRateKey(read.RateKey.Key)
		if err != nil || !ok {
			return none, err
		}
		return protocol.RulesRecord{RateKey: &protocol.RulesRecordRateKey{State: protocol.RateKeyState{TatUs: tatUs}}}, nil
	case read.RunPayloads != nil:
		record, err := s.getRunAnyTag(worlds.RunID(read.RunPayloads.RunID))
		if errors.Is(err, worlds.ErrRunNotFound) {
			return none, nil
		}
		if err != nil {
			return none, err
		}
		run, err := runView(record, s.committed(record.RunID), worlds.ResolveDataAll)
		if err != nil {
			return none, err
		}
		return protocol.RulesRecord{Run: &protocol.RulesRecordRun{Record: protocol.RunRecord{Run: runtime.FromRun(run), EventCount: uint64(record.EventCount), SeqInBand: uint64(record.SeqInBand), DataPurged: record.ExpiredAt != nil}}}, nil
	case read.StepPayloads != nil:
		record, err := s.getStep(worlds.RunID(read.StepPayloads.RunID), worlds.StepID(read.StepPayloads.StepID))
		if err != nil || record == nil {
			return none, err
		}
		step, err := stepView(*record, s.committed(record.RunID), worlds.ResolveDataAll)
		if err != nil {
			return none, err
		}
		return protocol.RulesRecord{Step: &protocol.RulesRecordStep{Step: runtime.FromStep(step)}}, nil
	case read.HookPayloads != nil:
		record, err := s.getHook(worlds.HookID(read.HookPayloads.HookID))
		if err != nil || record == nil {
			return none, err
		}
		hook, err := hookView(*record, s.committed(record.RunID), worlds.ResolveDataAll)
		if err != nil {
			return none, err
		}
		return protocol.RulesRecord{Hook: &protocol.RulesRecordHook{Hook: runtime.FromHook(hook)}}, nil
	}
	return none, errors.New("workflow/local: a session read a record the World does not know")
}

// commit appends a commit's events, then applies its writes in order. A
// run, step, or hook keeps its payloads in the events: its record holds the
// slot of each event that holds one. It reports whether the writes deleted
// a run's data.
func (s *store) commit(commit protocol.StoreCommit) (purged bool, err error) {
	slots := payloadSlots{}
	for _, value := range commit.Events {
		event, err := runtime.ToEvent(value)
		if err != nil {
			return false, err
		}
		slot := eventSlot(event)
		slots.record(event, slot)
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
			err = s.applyRun(write.PutRun.Record, slots)
		case write.PutStep != nil:
			err = s.applyStep(write.PutStep.Step, slots)
		case write.PutWait != nil:
			err = s.putWait(write.PutWait.CorrelationID, runtime.ToWait(write.PutWait.Wait))
		case write.DeleteRunWaits != nil:
			err = s.deleteWaits(worlds.RunID(write.DeleteRunWaits.RunID))
		case write.PutHook != nil:
			err = s.applyHook(write.PutHook.Hook, slots)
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
			var run runRecord
			if run, err = s.getRunAnyTag(worlds.RunID(write.PurgeRun.RunID)); err == nil {
				err, purged = s.purgeRun(run), true
			}
		case write.PurgeStepWrite != nil:
			err = s.scrubEvent(worlds.RunID(write.PurgeStepWrite.RunID), int(min(write.PurgeStepWrite.Slot, maxSlot)))
		case write.PutLockTick != nil:
			tick := write.PutLockTick
			err = s.putLockTick(tick.ID, tick.Tag, tick.Key, tick.DeploymentID)
		default:
			err = errors.New("workflow/local: a session wrote a record the World does not know")
		}
		if err != nil {
			return false, err
		}
	}
	return purged, nil
}

// applyRun stores a run the rules wrote, without its payloads. It keeps the
// slots of its output and error, and its event count when its log is
// longer.
func (s *store) applyRun(record protocol.RunRecord, slots payloadSlots) error {
	run := runtime.ToRun(record.Run)
	stored := runRecord{Run: run, EventCount: int(record.EventCount), SeqInBand: int(record.SeqInBand)}
	if existing, err := s.getRunAnyTag(run.RunID); err == nil {
		stored.OutputSlot, stored.ErrorSlot = existing.OutputSlot, existing.ErrorSlot
		stored.EventCount = max(stored.EventCount, existing.EventCount)
	} else if !errors.Is(err, worlds.ErrRunNotFound) {
		return err
	}
	if decided := slots.runs[run.RunID]; decided != nil {
		stored.OutputSlot = cmp.Or(decided[0], stored.OutputSlot)
		stored.ErrorSlot = cmp.Or(decided[1], stored.ErrorSlot)
	}
	stored.Input, stored.Output, stored.Error = nil, nil, nil
	if stored.StartHook != nil {
		hook := *stored.StartHook
		hook.Metadata = nil
		stored.StartHook = &hook
	}
	return s.putRun(stored)
}

// applyStep stores a step the rules wrote, without its payloads. Its input
// is in its step_created, or else the step_started that created it.
func (s *store) applyStep(value protocol.Step, slots payloadSlots) error {
	step := runtime.ToStep(value)
	stored := stepRecord{Step: step}
	existing, err := s.getStep(step.RunID, step.StepID)
	if err != nil {
		return err
	}
	if existing != nil {
		stored.InputSlot, stored.OutputSlot, stored.ErrorSlot = existing.InputSlot, existing.OutputSlot, existing.ErrorSlot
	}
	if decided := slots.steps[stepSlotKey{step.RunID, string(step.StepID)}]; decided != nil {
		if stored.InputSlot == 0 {
			stored.InputSlot = cmp.Or(decided.created, decided.started)
		}
		stored.OutputSlot = cmp.Or(decided.output, stored.OutputSlot)
		stored.ErrorSlot = cmp.Or(decided.error, stored.ErrorSlot)
	}
	stored.Input, stored.Output, stored.Error = nil, nil, nil
	return s.putStep(&stored)
}

// applyHook stores a hook the rules wrote, without its metadata, with the
// resume context of its run.
func (s *store) applyHook(value protocol.Hook, slots payloadSlots) error {
	hook := runtime.ToHook(value)
	stored := hookRecord{Hook: hook}
	existing, err := s.getHook(hook.HookID)
	if err != nil {
		return err
	}
	if existing != nil && existing.RunID == hook.RunID {
		stored.MetadataSlot = existing.MetadataSlot
	}
	stored.MetadataSlot = cmp.Or(slots.hooks[hook.HookID], stored.MetadataSlot)
	if run, err := s.getRunAnyTag(hook.RunID); err == nil {
		stored.ResumeContext = run.HookResumeContext()
	} else if !errors.Is(err, worlds.ErrRunNotFound) {
		return err
	}
	stored.Metadata = nil
	return s.putHook(&stored)
}

// getWait returns the run's wait of correlationID, or nil.
func (s *store) getWait(runID worlds.RunID, correlationID string) (*worlds.Wait, error) {
	var doc string
	err := s.q.QueryRowContext(s.ctx, "SELECT doc FROM waits WHERE run_id = ? AND wait_id = ?", string(runID), correlationID).Scan(&doc)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var wait worlds.Wait
	if err := json.Unmarshal([]byte(doc), &wait); err != nil {
		return nil, fmt.Errorf("workflow/local: decode wait: %w", err)
	}
	return &wait, nil
}

// findEvent returns the run's first eventType event of correlationID.
func (s *store) findEvent(runID worlds.RunID, correlationID string, eventType worlds.EventType) (worlds.Event, bool, error) {
	events, err := s.queryEvents("SELECT "+eventColumns+" FROM events INDEXED BY events_by_correlation WHERE run_id = ? AND correlation_id = ? AND event_type = ? ORDER BY seq LIMIT 1", runID, string(runID), correlationID, string(eventType))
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

// scrubEvent deletes the payload of the run's event in slot.
func (s *store) scrubEvent(runID worlds.RunID, slot int) error {
	event, ok, err := s.readEvent(runID, slot)
	if err != nil || !ok {
		return err
	}
	event.Data = worlds.ScrubEventData(event.EventType, event.Data)
	return s.updateEventData(event)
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
	var closed any
	if ended := call.Closed; ended != nil {
		value := worlds.LockClosedCall{RunID: worlds.RunID(call.RunID), CorrelationID: call.CorrelationID, Reason: worlds.LockClosedReason(ended.Reason), ClosedAt: time.UnixMilli(ended.ClosedAtMs).UTC()}
		if ended.FencingToken != nil {
			value.FencingToken = *ended.FencingToken
		}
		doc, err := json.Marshal(value)
		if err != nil {
			return err
		}
		closed = string(doc)
	}
	return s.exec(`INSERT INTO lock_calls (run_id, correlation_id, tag, key, concurrency, lease_ttl_ms, closed) VALUES (?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (run_id, correlation_id) DO UPDATE SET closed = excluded.closed`,
		string(call.RunID), call.CorrelationID, call.Tag, call.Key, int64(call.Concurrency), int64(call.LeaseTtlMs), closed)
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

// payloadSlots holds the slots of the events of a decision that hold a
// run's, step's, or hook's payloads.
type payloadSlots struct {
	runs  map[worlds.RunID]*[2]int
	steps map[stepSlotKey]*stepSlots
	hooks map[worlds.HookID]int
}

// record notes the payload event takes the slot of.
func (p *payloadSlots) record(event worlds.Event, slot int) {
	if p.runs == nil {
		p.runs, p.steps, p.hooks = map[worlds.RunID]*[2]int{}, map[stepSlotKey]*stepSlots{}, map[worlds.HookID]int{}
	}
	run := p.runs[event.RunID]
	if run == nil {
		run = &[2]int{}
		p.runs[event.RunID] = run
	}
	key := stepSlotKey{event.RunID, event.CorrelationID}
	step := p.steps[key]
	if step == nil {
		step = &stepSlots{}
		p.steps[key] = step
	}
	switch event.EventType {
	case worlds.EventTypeRunCompleted:
		run[0] = slot
	case worlds.EventTypeRunFailed:
		run[1] = slot
	case worlds.EventTypeStepCreated:
		step.created = slot
	case worlds.EventTypeStepStarted:
		if step.started == 0 {
			step.started = slot
		}
	case worlds.EventTypeStepCompleted:
		step.output = slot
	case worlds.EventTypeStepFailed, worlds.EventTypeStepRetrying:
		step.error = slot
	case worlds.EventTypeHookCreated:
		p.hooks[worlds.HookID(event.CorrelationID)] = slot
	}
}

type stepSlotKey struct {
	runID  worlds.RunID
	stepID string
}

// stepSlots are the slots of the events that hold a step's payloads and
// first start.
type stepSlots struct{ created, started, output, error int }

// The World rules decide lock calls and lock ticks. A key's state is a row
// of locks, and every call a run made a row of lock_calls, both written in
// the transaction of the call or tick that changed them.

// lockCall is a run's lock call as lock_calls keeps it.
type lockCall struct {
	correlationID string
	tag           string
	call          worlds.LockCall
	closed        *worlds.LockClosedCall
}

// fromLockCall returns the rules' form of run runID's lock call.
func fromLockCall(runID worlds.RunID, call lockCall) protocol.LockCallRecord {
	converted := protocol.LockCallRecord{RunID: protocol.RunID(runID), CorrelationID: call.correlationID, Key: call.call.Key, Concurrency: call.call.Concurrency, LeaseTtlMs: uint64(call.call.LeaseTTL.Milliseconds()), Tag: call.tag}
	if ended := call.closed; ended != nil {
		converted.Closed = &protocol.LockCallClosed{Reason: protocol.LockClosedReason(ended.Reason), ClosedAtMs: ended.ClosedAt.UnixMilli()}
		if ended.FencingToken != 0 {
			converted.Closed.FencingToken = new(ended.FencingToken)
		}
	}
	return converted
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
