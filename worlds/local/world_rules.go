package localworld

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"reflect"
	"sync"
	"time"

	"github.com/eriicafes/workflow-sdk-native/go/protocol"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
)

// The native core's World rules decide every write of the event log, from
// the World's rows, which rulesStore answers their reads with. A write
// alone, or to a run another write decides on, decides in its write
// transaction. A write that starts while others decide runs them on a
// snapshot of the database, outside the write lock, and keeps each read
// with its answer; its write transaction
// then reads those records again, and when every one is as the rules read
// it, the decision stands: it depends on nothing else. Otherwise the rules
// decide again in the write transaction. Then commit appends the events
// they decided and applies their writes, and the write answers with their
// result, its entities' payloads loaded from the events that hold them, or
// with their refusal, which commits what it recorded too.

// decide runs the World rules on a call to run runID in a write
// transaction, commits what they decided, and calls answer with their
// decision while the transaction is open, unless they refused the call. It
// returns their refusal. A batch with an event refused because its run
// does not exist is refused whole, committing nothing. locks names the tick
// of each lock key the call left calls waiting on, for the run's
// deployment, which answer receives. When the decision ended a run whose
// release Config.MaxRunEndRecords left unfinished, decide releases the
// rest once it committed, and returns the slots that handed on.
func (w *World) decide(ctx context.Context, runID worlds.RunID, call protocol.RulesCall, locks bool, answer func(*store, protocol.RulesDecision, *worlds.LockTickRef) error) ([]worlds.LockHandoff, error) {
	var refusal *protocol.WorldError
	var pending *protocol.RunID
	purged, seq := false, 0
	err := w.decided(ctx, runID, call, func(s *store, decision protocol.RulesDecision) error {
		refusal, pending, purged = nil, nil, false
		var err error
		if batch := decision.Result; batch != nil && batch.EventBatch != nil {
			// A batch for a run that does not exist is refused whole.
			for _, item := range batch.EventBatch.Results {
				if item.Err != nil && item.Err.Sentinel == "run_not_found" {
					return runtime.RulesError(*item.Err)
				}
			}
		}
		if purged, err = s.commit(decision); err != nil {
			return err
		}
		pending = decision.ReclaimPending
		var tick *worlds.LockTickRef
		if locks {
			if tick, err = s.nameLockTick(runID, decision.Writes); err != nil {
				return err
			}
		}
		if decision.Error != nil {
			refusal = decision.Error
			if tick != nil && refusal.Sentinel == "too_early" {
				refusal.LockTick = &protocol.LockTickRef{ID: tick.ID, At: protocol.Timestamp(tick.At.UnixMilli())}
			}
			if refusal.Sentinel == "in_band_superseded" {
				// The refusal carries the run's positions too.
				run, err := s.getRunAnyTag(runID)
				if err != nil {
					return err
				}
				seq = run.EventCount
			}
			return nil
		}
		if decision.Result == nil {
			return errors.New("workflow/local: the World rules answered nothing")
		}
		return answer(s, decision, tick)
	})
	if purged {
		w.maintain(ctx)
	}
	var handoffs []worlds.LockHandoff
	if err == nil && pending != nil {
		handoffs = w.reclaim(ctx, worlds.RunID(*pending))
	}
	if err == nil && refusal != nil {
		err = runtime.RulesError(*refusal)
		if superseded, ok := errors.AsType[*worlds.InBandSupersededError](err); ok {
			superseded.Seq = seq
		}
	}
	return handoffs, err
}

// commitCall runs the World rules on call in a write transaction, commits
// what they decided, and returns their decision. A refusal is in its
// Error.
func (w *World) commitCall(ctx context.Context, call protocol.RulesCall) (protocol.RulesDecision, error) {
	var committed protocol.RulesDecision
	purged := false
	err := w.decided(ctx, "", call, func(s *store, decision protocol.RulesDecision) error {
		var err error
		committed = decision
		purged, err = s.commit(decision)
		return err
	})
	decision := committed
	if purged {
		w.maintain(ctx)
	}
	return decision, err
}

// decided runs the World rules on call, a write to run runID or to no one
// run when it is empty, and calls commit with their decision in a write
// transaction. While another write decides, and none to runID, the rules
// decide on a snapshot first, and the write transaction reads their
// records again and, when one changed since, has them decide again there.
// Writes to one run change its log's records, so a write while another to
// its run decides waits for the write lock to decide. An error of commit
// rolls the write back.
func (w *World) decided(ctx context.Context, runID worlds.RunID, call protocol.RulesCall, commit func(*store, protocol.RulesDecision) error) error {
	defer w.deciding.end(runID)
	if !w.deciding.begin(runID) {
		return w.write(ctx, func(s *store) error {
			decision, err := runtime.Decide(ctx, rulesStore{s}, runtime.NewRulesStart(call, s.clock(), s.tag, w.limits))
			if err != nil {
				return err
			}
			return commit(s, decision)
		})
	}
	var reads recordedReads
	var optimistic protocol.RulesDecision
	err := w.read(ctx, func(s *store) error {
		reads.store = rulesStore{s}
		var err error
		optimistic, err = runtime.Decide(ctx, &reads, runtime.NewRulesStart(call, s.clock(), s.tag, w.limits))
		return err
	})
	if err != nil {
		return err
	}
	return w.write(ctx, func(s *store) error {
		decision := optimistic
		unchanged, err := reads.unchanged(ctx, rulesStore{s})
		if err != nil {
			return err
		}
		if !unchanged {
			if decision, err = runtime.Decide(ctx, rulesStore{s}, runtime.NewRulesStart(call, s.clock(), s.tag, w.limits)); err != nil {
				return err
			}
		}
		return commit(s, decision)
	})
}

// decisions counts the World rules' decisions of writes in progress.
type decisions struct {
	mu   sync.Mutex
	all  int
	runs map[worlds.RunID]int
}

// begin counts a decision of a write to runID and reports whether it
// decides on a snapshot: while another write decides, and none to runID.
func (d *decisions) begin(runID worlds.RunID) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	snapshot := d.all > 0 && (runID == "" || d.runs[runID] == 0)
	d.all++
	if runID != "" {
		if d.runs == nil {
			d.runs = map[worlds.RunID]int{}
		}
		d.runs[runID]++
	}
	return snapshot
}

// end counts the end of a decision begin counted.
func (d *decisions) end(runID worlds.RunID) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.all--
	if runID == "" {
		return
	}
	if d.runs[runID]--; d.runs[runID] == 0 {
		delete(d.runs, runID)
	}
}

// recordedReads answers the World rules' reads from store and keeps each
// read with its answer.
type recordedReads struct {
	store   rulesStore
	reads   []protocol.RulesRead
	answers []protocol.RulesRecord
}

func (r *recordedReads) Read(ctx context.Context, read protocol.RulesRead) (protocol.RulesRecord, error) {
	answer, err := r.store.Read(ctx, read)
	if err != nil {
		return answer, err
	}
	r.reads = append(r.reads, read)
	r.answers = append(r.answers, answer)
	return answer, nil
}

// unchanged reports whether store answers every recorded read as it was
// answered.
func (r *recordedReads) unchanged(ctx context.Context, store rulesStore) (bool, error) {
	for i, read := range r.reads {
		answer, err := store.Read(ctx, read)
		if err != nil {
			return false, err
		}
		if !reflect.DeepEqual(answer, r.answers[i]) {
			return false, nil
		}
	}
	return true, nil
}

// reclaim releases what the ended run runID still holds, a transaction per
// runs.reclaim, and returns the slots that handed on. Its error is logged:
// the run's end has committed, and the World's recovery releases the rest.
func (w *World) reclaim(ctx context.Context, runID worlds.RunID) []worlds.LockHandoff {
	handoffs, err := runtime.ReclaimRun(ctx, runID, w.commitCall)
	if err != nil {
		log.Printf("workflow/local: release the lock calls and hooks of run %s: %v", runID, err)
	}
	return handoffs
}

// appended returns the positions a decision allocated to the event of the
// run's log it answers with: one when it appended the event, zero when the
// event was there already.
func appended(decision protocol.RulesDecision, runID worlds.RunID, eventID worlds.EventID) int {
	for _, event := range decision.Events {
		if worlds.RunID(event.RunID) == runID && worlds.EventID(event.EventID) == eventID {
			return 1
		}
	}
	return 0
}

// maxSlot is the highest slot a read or write names.
const maxSlot = 1<<53 - 1

// rulesStore answers the World rules' reads in a write transaction. Its
// records hold no payloads, which the rules do not read.
type rulesStore struct{ s *store }

func (r rulesStore) Read(_ context.Context, read protocol.RulesRead) (protocol.RulesRecord, error) {
	s := r.s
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
	}
	return none, errors.New("workflow/local: the World rules read a record the World does not know")
}

// commit appends a decision's events, then applies its writes in order. A
// run, step, or hook keeps its payloads in the events: its record holds the
// slot of each event that holds one. It reports whether the writes deleted
// a run's data.
func (s *store) commit(decision protocol.RulesDecision) (purged bool, err error) {
	slots := payloadSlots{}
	for _, value := range decision.Events {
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
	for _, write := range decision.Writes {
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
		default:
			err = errors.New("workflow/local: the World rules wrote a record the World does not know")
		}
		if err != nil {
			return false, err
		}
	}
	return purged, nil
}

// payloadSlots holds the slots of the events of a decision that hold a
// run's, step's, or hook's payloads.
type payloadSlots struct {
	runs  map[worlds.RunID]*[2]int
	steps map[stepSlotKey]*stepSlots
	hooks map[worlds.HookID]int
}

type stepSlotKey struct {
	runID  worlds.RunID
	stepID string
}

// stepSlots are the slots of a step's step_created, its first step_started,
// its step_completed, and its latest step_failed or step_retrying.
type stepSlots struct{ created, started, output, error int }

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

// withPayloads sets the payloads of the run, step, and hook of result that
// the rules left out, from the events that hold them, and the hook's
// resume context as the World keeps it.
func (s *store) withPayloads(result *worlds.EventResult) error {
	if run := result.Run; run != nil {
		record, err := s.getRunAnyTag(run.RunID)
		if err != nil && !errors.Is(err, worlds.ErrRunNotFound) {
			return err
		}
		if err == nil {
			view, err := runView(record, s.committed(run.RunID), worlds.ResolveDataAll)
			if err != nil {
				return err
			}
			if run.Input == nil {
				run.Input = view.Input
			}
			if run.Output == nil && run.Status == worlds.StatusCompleted {
				run.Output = view.Output
			}
			if run.Error == nil && run.Status == worlds.StatusFailed {
				run.Error = view.Error
			}
		}
	}
	if step := result.Step; step != nil {
		record, err := s.getStep(step.RunID, step.StepID)
		if err != nil {
			return err
		}
		if record != nil {
			view, err := stepView(*record, s.committed(step.RunID), worlds.ResolveDataAll)
			if err != nil {
				return err
			}
			if step.Input == nil {
				step.Input = view.Input
			}
			if step.Output == nil && step.Status == worlds.StatusCompleted {
				step.Output = view.Output
			}
			if step.Error == nil {
				step.Error = view.Error
			}
		}
	}
	if hook := result.Hook; hook != nil {
		record, err := s.getHook(hook.HookID)
		if err != nil {
			return err
		}
		if record != nil && record.RunID == hook.RunID {
			view, err := hookView(*record, s.committed(hook.RunID), worlds.ResolveDataAll)
			if err != nil {
				return err
			}
			if hook.Metadata == nil {
				hook.Metadata = view.Metadata
			}
			hook.ResumeContext = view.ResumeContext
		}
	}
	return nil
}

// nameLockTick names the tick that serves the queue of each lock key the
// writes left, for run runID's deployment, while that deployment has calls
// waiting on it, and returns the first.
func (s *store) nameLockTick(runID worlds.RunID, writes []protocol.RulesWrite) (*worlds.LockTickRef, error) {
	var tick *worlds.LockTickRef
	deploymentID, known := "", false
	for _, write := range writes {
		if write.PutLockKey == nil {
			continue
		}
		if !known {
			run, err := s.getRunAnyTag(runID)
			if err != nil {
				return nil, err
			}
			deploymentID, known = run.DeploymentID, true
		}
		key, tag := write.PutLockKey.Key, write.PutLockKey.Tag
		at, waiting := lockTickAt(runtime.ToLockKeyState(write.PutLockKey.State), deploymentID, s.clock())
		if !waiting {
			continue
		}
		id := lockTickID(tag, key, deploymentID)
		if err := s.putLockTick(id, tag, key, deploymentID); err != nil {
			return nil, err
		}
		if tick == nil {
			tick = &worlds.LockTickRef{ID: id, At: at}
		}
	}
	return tick, nil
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
	events, err := s.queryEvents("SELECT seq, event_type, coalesce(correlation_id, ''), doc FROM events INDEXED BY events_by_correlation WHERE run_id = ? AND correlation_id = ? AND event_type = ? ORDER BY seq LIMIT 1", runID, string(runID), correlationID, string(eventType))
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
