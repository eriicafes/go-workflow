package postgresworld

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log"
	"math"
	"slices"
	"time"

	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	"github.com/fxamacker/cbor/v2"
	"github.com/jackc/pgx/v5"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
)

// The native core's World rules decide every write of the event log. A
// write runs them in a transaction: rulesStore answers their reads from the
// World's rows, commit appends the events they decided and applies their
// writes, and the write answers with their result, its entities' payloads
// joined from the events that hold them, or with their refusal, which
// commits what it recorded too.
//
// A transaction reads each record under a transaction-scoped advisory lock
// on it, taken before the read, and takes the lock of each record it writes
// before the write, so every record a decision read is unchanged when it
// commits. A run's lock covers its row, its log, and the records keyed by
// it: its steps, waits, resumes, start hook rejection and lock calls. A
// hook, a token, a lock key, and a rate limit key each have their own. A
// lock call's end is written under its key's lock, which a read of the call
// takes too. Two writes that take the same locks in another order deadlock,
// and inTx runs the one Postgres cancels again.

// Kinds of record a decision locks.
const (
	lockOfRun     = 'r'
	lockOfHook    = 'h'
	lockOfToken   = 't'
	lockOfLockKey = 'l'
	lockOfRateKey = 'q'
)

// decide runs the World rules on a call to run runID in a transaction,
// commits what they decided, and calls answer with their decision while the
// transaction is open, unless they refused the call. It returns their
// refusal. A batch with an event refused because its run does not exist is
// refused whole, committing nothing. swept is the error of a call to a run
// Config.MetadataRetention deleted, or nil for a call that does not check
// for one. locks names the tick of each lock key the call left calls
// waiting on, for the run's deployment, which answer receives. When the
// decision ended a run whose release Config.MaxRunEndRecords left
// unfinished, decide releases the rest once it committed, and returns the
// slots that handed on.
func (w *World) decide(ctx context.Context, runID worlds.RunID, call protocol.RulesCall, swept error, locks bool, answer func(*rulesStore, protocol.RulesDecision, *worlds.LockTickRef) error) ([]worlds.LockHandoff, error) {
	var refusal *protocol.WorldError
	var pending *protocol.RunID
	seq := 0
	err := w.inTx(ctx, func(tx pgx.Tx) error {
		refusal, pending = nil, nil
		s := w.newRulesStore(tx, runID, swept)
		decision, err := runtime.Decide(ctx, s, runtime.NewRulesStart(call, w.now(), w.scope, w.limits))
		if err != nil {
			return err
		}
		if batch := decision.Result; batch != nil && batch.EventBatch != nil {
			// A batch for a run that does not exist is refused whole.
			for _, item := range batch.EventBatch.Results {
				if item.Err != nil && item.Err.Sentinel == "run_not_found" {
					return runtime.RulesError(*item.Err)
				}
			}
		}
		if err := s.commit(ctx, decision); err != nil {
			return err
		}
		pending = decision.ReclaimPending
		var tick *worlds.LockTickRef
		if locks {
			if tick, err = s.nameLockTick(ctx, runID, decision.Writes); err != nil {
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
				count, err := s.eventCount(ctx, runID)
				if err != nil {
					return err
				}
				seq = int(count)
			}
			return s.flush(ctx)
		}
		if decision.Result == nil {
			return errors.New("workflow/postgres: the World rules answered nothing")
		}
		if err := answer(s, decision, tick); err != nil {
			return err
		}
		return s.flush(ctx)
	})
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

// commitCall runs the World rules on call in a transaction, commits what
// they decided, and returns their decision. A refusal is in its Error.
func (w *World) commitCall(ctx context.Context, call protocol.RulesCall) (protocol.RulesDecision, error) {
	var decision protocol.RulesDecision
	err := w.inTx(ctx, func(tx pgx.Tx) error {
		s := w.newRulesStore(tx, "", nil)
		var err error
		if decision, err = runtime.Decide(ctx, s, runtime.NewRulesStart(call, w.now(), w.scope, w.limits)); err != nil {
			return err
		}
		if err := s.commit(ctx, decision); err != nil {
			return err
		}
		return s.flush(ctx)
	})
	return decision, err
}

// reclaim releases what the ended run runID still holds, a transaction per
// runs.reclaim, and returns the slots that handed on. Its error is logged:
// the run's end has committed, and reclaimEndedRuns releases the rest.
func (w *World) reclaim(ctx context.Context, runID worlds.RunID) []worlds.LockHandoff {
	handoffs, err := runtime.ReclaimRun(ctx, runID, w.commitCall)
	if err != nil && ctx.Err() == nil {
		log.Printf("workflow/postgres: release the lock calls and hooks of run %s: %v", runID, err)
	}
	return handoffs
}

// newRulesStore returns the store of a decision in tx on a call to run
// runID, refused with swept once Config.MetadataRetention deleted the run.
func (w *World) newRulesStore(tx pgx.Tx, runID worlds.RunID, swept error) *rulesStore {
	return &rulesStore{w: w, tx: tx, runID: runID, swept: swept, held: map[int64]bool{}, runs: map[worlds.RunID]worlds.Run{}, hookRuns: map[worlds.HookID]worlds.RunID{}, steps: map[stepKey]bool{}}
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

// maxSlot is the highest slot a read names.
const maxSlot = 1<<53 - 1

// rulesStore answers the World rules' reads in a write transaction, and
// commits their decision in it. Its records hold no payloads, which the
// rules do not read.
type rulesStore struct {
	w  *World
	tx pgx.Tx
	// runID is the call's run, and swept the error of a call to it once
	// Config.MetadataRetention deleted it.
	runID worlds.RunID
	swept error
	// held holds the advisory locks the transaction took.
	held map[int64]bool
	// runs holds the runs the transaction read or wrote, whose resume
	// context a hook of theirs takes, and hookRuns the run of each hook it
	// read, whose lock a hook's deletion takes.
	runs     map[worlds.RunID]worlds.Run
	hookRuns map[worlds.HookID]worlds.RunID
	// steps holds, for each step the transaction read, whether a failure of
	// it was stored when it was read.
	steps map[stepKey]bool
	// prefetched holds the records Prefetch read, by their read, until Read
	// answers them.
	prefetched map[string]protocol.RulesRecord
	// pending holds the statements of the decision not sent yet.
	pending *pgx.Batch
}

// Prefetch reads the records of a round of reads, each under its lock, in
// one round trip, for Read to answer them.
func (s *rulesStore) Prefetch(ctx context.Context, reads []protocol.RulesRead) error {
	var keys []string
	var plans []readPlan
	for _, read := range reads {
		plan, ok := s.plan(read)
		if !ok {
			continue
		}
		key, err := protocol.Marshal(read)
		if err != nil {
			return err
		}
		keys, plans = append(keys, string(key)), append(plans, plan)
	}
	if len(plans) < 2 {
		return nil
	}
	records, err := s.run(ctx, plans)
	if err != nil {
		return err
	}
	if s.prefetched == nil {
		s.prefetched = map[string]protocol.RulesRecord{}
	}
	for i, key := range keys {
		s.prefetched[key] = records[i]
	}
	return nil
}

func (s *rulesStore) Read(ctx context.Context, read protocol.RulesRead) (protocol.RulesRecord, error) {
	var record protocol.RulesRecord
	key, err := protocol.Marshal(read)
	if err != nil {
		return record, err
	}
	if prefetched, ok := s.prefetched[string(key)]; ok {
		delete(s.prefetched, string(key))
		record = prefetched
	} else if plan, ok := s.plan(read); ok {
		records, err := s.run(ctx, []readPlan{plan})
		if err != nil {
			return record, err
		}
		record = records[0]
	} else {
		switch {
		case read.LockCall != nil:
			calls, err := s.lockCalls(ctx, worlds.RunID(read.LockCall.RunID), read.LockCall.CorrelationID)
			if err != nil || len(calls) == 0 {
				return protocol.RulesRecord{None: &protocol.RulesRecordNone{}}, err
			}
			return protocol.RulesRecord{LockCall: &protocol.RulesRecordLockCall{Call: calls[0]}}, nil
		case read.RunLockCalls != nil:
			calls, err := s.lockCalls(ctx, worlds.RunID(read.RunLockCalls.RunID), "")
			return protocol.RulesRecord{LockCalls: &protocol.RulesRecordLockCalls{Calls: calls}}, err
		case read.LockTick != nil:
			// A tick's row names its key once and is never changed.
			var scope, key string
			found, err := s.query(ctx, nil, func(row pgx.Row) error { return row.Scan(&scope, &key) }, `SELECT scope, key FROM workflow.workflow_lock_ticks WHERE id = $1`, read.LockTick.ID)
			if err != nil || !found {
				return protocol.RulesRecord{None: &protocol.RulesRecordNone{}}, err
			}
			return runtime.LockTickRecord(key, scope), nil
		}
		return record, errors.New("workflow/postgres: the World rules read a record the World does not know")
	}
	if record.None != nil && s.swept != nil && (read.Run != nil && worlds.RunID(read.Run.RunID) == s.runID || read.RunAnyTag != nil && worlds.RunID(read.RunAnyTag.RunID) == s.runID) {
		// The call's run, once Config.MetadataRetention deleted it, is
		// refused with swept. The World rules' first read of every event
		// asks for its run, a step_completed's and step_retrying's too.
		if swept, err := s.w.runSwept(ctx, s.tx, s.runID); err != nil || swept {
			return record, cmp.Or(err, s.swept)
		}
	}
	return record, nil
}

// readPlan is how a read is answered: the record of kind and key it locks,
// then the query whose rows scan turns into the record.
type readPlan struct {
	kind  byte
	key   string
	query string
	args  []any
	scan  func(pgx.Rows) (protocol.RulesRecord, error)
}

// plan returns how read is answered, or false for a read of lock calls,
// which lock the keys they read.
func (s *rulesStore) plan(read protocol.RulesRead) (readPlan, bool) {
	switch {
	case read.Run != nil, read.RunAnyTag != nil:
		runID := worlds.RunID("")
		if read.Run != nil {
			runID = worlds.RunID(read.Run.RunID)
		} else {
			runID = worlds.RunID(read.RunAnyTag.RunID)
		}
		return readPlan{lockOfRun, string(runID), `SELECT ` + runRecordColumns + ` FROM workflow.workflow_runs r JOIN workflow.workflow_event_slots es ON es.run_id = r.id WHERE r.id = $1`, []any{runID},
			one(func(row pgx.Rows) (protocol.RulesRecord, error) {
				run, seqInBand, last, purged, err := scanRunRecord(row)
				if err != nil {
					return protocol.RulesRecord{}, err
				}
				s.runs[run.RunID] = run
				record := protocol.RunRecord{Run: runtime.FromRun(run), EventCount: slotOf(last), SeqInBand: uint64(max(seqInBand, 0)), DataPurged: purged}
				return protocol.RulesRecord{Run: &protocol.RulesRecordRun{Record: record}}, nil
			})}, true
	case read.LastSlot != nil:
		return readPlan{lockOfRun, string(read.LastSlot.RunID), `SELECT max(id) FROM workflow.workflow_events WHERE run_id = $1`, []any{read.LastSlot.RunID},
			one(func(row pgx.Rows) (protocol.RulesRecord, error) {
				var last *string
				if err := row.Scan(&last); err != nil || last == nil {
					return protocol.RulesRecord{None: &protocol.RulesRecordNone{}}, err
				}
				return protocol.RulesRecord{Slot: &protocol.RulesRecordSlot{Slot: slotOf(last)}}, nil
			})}, true
	case read.Step != nil:
		key := stepKey{worlds.RunID(read.Step.RunID), worlds.StepID(read.Step.StepID)}
		return readPlan{lockOfRun, string(read.Step.RunID), `SELECT ` + stepRecordColumns + `, error_slot IS NOT NULL FROM workflow.workflow_steps WHERE run_id = $1 AND step_id = $2`, []any{read.Step.RunID, read.Step.StepID},
			func(rows pgx.Rows) (protocol.RulesRecord, error) {
				if !rows.Next() {
					s.steps[key] = false
					return protocol.RulesRecord{None: &protocol.RulesRecordNone{}}, rows.Err()
				}
				var step worlds.Step
				var failed bool
				err := rows.Scan(&step.RunID, &step.StepID, &step.StepName, &step.Status, &step.Attempt, &step.SpecVersion, &step.CreatedAt, &step.UpdatedAt, &step.StartedAt, &step.CompletedAt, &step.RetryAfter, &failed)
				s.steps[key] = failed
				return protocol.RulesRecord{Step: &protocol.RulesRecordStep{Step: runtime.FromStep(step)}}, err
			}}, true
	case read.Wait != nil:
		return readPlan{lockOfRun, string(read.Wait.RunID), `SELECT wait_id, run_id, status::text, resume_at, completed_at, created_at, updated_at, coalesce(spec_version, 0) FROM workflow.workflow_waits WHERE wait_id = $1`,
			[]any{waitKey(worlds.RunID(read.Wait.RunID), read.Wait.CorrelationID)},
			one(func(row pgx.Rows) (protocol.RulesRecord, error) {
				wait, err := scanWait(row)
				return protocol.RulesRecord{Wait: &protocol.RulesRecordWait{Wait: runtime.FromWait(wait)}}, err
			})}, true
	case read.Hook != nil:
		return readPlan{lockOfHook, string(read.Hook.HookID), `SELECT ` + hookColumns(worlds.ResolveDataNone) + ` FROM workflow.workflow_hooks h WHERE h.hook_id = $1`, []any{read.Hook.HookID},
			one(func(row pgx.Rows) (protocol.RulesRecord, error) {
				hook, err := scanHook(row)
				s.hookRuns[hook.HookID] = hook.RunID
				return protocol.RulesRecord{Hook: &protocol.RulesRecordHook{Hook: runtime.FromHook(hook)}}, err
			})}, true
	case read.RunHooks != nil:
		return readPlan{lockOfRun, string(read.RunHooks.RunID), `SELECT ` + hookColumns(worlds.ResolveDataNone) + ` FROM workflow.workflow_hooks h WHERE h.run_id = $1 ORDER BY h.hook_id`, []any{read.RunHooks.RunID},
			func(rows pgx.Rows) (protocol.RulesRecord, error) {
				hooks := []protocol.Hook{}
				for rows.Next() {
					hook, err := scanHook(rows)
					if err != nil {
						return protocol.RulesRecord{}, err
					}
					s.hookRuns[hook.HookID] = hook.RunID
					hooks = append(hooks, runtime.FromHook(hook))
				}
				return protocol.RulesRecord{Hooks: &protocol.RulesRecordHooks{Hooks: hooks}}, rows.Err()
			}}, true
	case read.Token != nil:
		return readPlan{lockOfToken, read.Token.Token, `SELECT hook_id, run_id, token_retention_until FROM workflow.workflow_hooks WHERE token = $1 AND claims_token`, []any{read.Token.Token},
			one(func(row pgx.Rows) (protocol.RulesRecord, error) {
				var owner protocol.TokenOwner
				var until *time.Time
				err := row.Scan(&owner.HookID, &owner.RunID, &until)
				owner.RetentionUntil = optionalTimestamp(until)
				return protocol.RulesRecord{Token: &protocol.RulesRecordToken{Owner: owner}}, err
			})}, true
	case read.Disposal != nil:
		// A hook's disposal is its hook_disposed.
		return readPlan{lockOfHook, string(read.Disposal.HookID), `SELECT run_id, payload_cbor FROM workflow.workflow_events WHERE correlation_id = $1 AND type = 'hook_disposed' ORDER BY created_at DESC, id DESC LIMIT 1`, []any{read.Disposal.HookID},
			one(func(row pgx.Rows) (protocol.RulesRecord, error) {
				var disposal protocol.HookDisposal
				var payload []byte
				if err := row.Scan(&disposal.RunID, &payload); err != nil {
					return protocol.RulesRecord{}, err
				}
				by, err := forceClaimedBy(payload)
				if err != nil {
					return protocol.RulesRecord{}, fmt.Errorf("workflow/postgres: hook %s disposal: %w", read.Disposal.HookID, err)
				}
				disposal.ForceClaimedBy = by
				return protocol.RulesRecord{Disposal: &protocol.RulesRecordDisposal{Disposal: disposal}}, nil
			})}, true
	case read.Resume != nil:
		// A committed resume is its hook_received.
		return readPlan{lockOfRun, string(read.Resume.RunID), `SELECT correlation_id, id, resume_payload_digest FROM workflow.workflow_events WHERE run_id = $1 AND resume_id = $2 AND type = 'hook_received'`, []any{read.Resume.RunID, read.Resume.ResumeID},
			one(func(row pgx.Rows) (protocol.RulesRecord, error) {
				var resume protocol.HookResume
				var id string
				err := row.Scan(&resume.HookID, &id, &resume.PayloadDigest)
				resume.Slot = slotOf(&id)
				return protocol.RulesRecord{Resume: &protocol.RulesRecordResume{Resume: resume}}, err
			})}, true
	case read.StartHookRejection != nil:
		return readPlan{lockOfRun, string(read.StartHookRejection.RunID), `SELECT token, conflicting_run_id FROM workflow.workflow_start_hook_admissions WHERE run_id = $1 AND decision = 'rejected'`, []any{read.StartHookRejection.RunID},
			one(func(row pgx.Rows) (protocol.RulesRecord, error) {
				var rejection protocol.StartHookRejection
				err := row.Scan(&rejection.Token, &rejection.ConflictingRunID)
				return protocol.RulesRecord{StartHookRejection: &protocol.RulesRecordStartHookRejection{Rejection: rejection}}, err
			})}, true
	case read.EventAt != nil:
		return readPlan{lockOfRun, string(read.EventAt.RunID), `SELECT ` + eventColumns + ` FROM workflow.workflow_events WHERE run_id = $1 AND id = $2`,
			[]any{read.EventAt.RunID, worlds.EventIDForSlot(min(read.EventAt.Slot, maxSlot))}, one(scanEventRecord)}, true
	case read.FindEvent != nil:
		return readPlan{lockOfRun, string(read.FindEvent.RunID), `SELECT ` + eventColumns + ` FROM workflow.workflow_events WHERE run_id = $1 AND correlation_id = $2 AND type = $3 ORDER BY id LIMIT 1`,
			[]any{read.FindEvent.RunID, read.FindEvent.CorrelationID, read.FindEvent.EventType}, one(scanEventRecord)}, true
	case read.CorrelationAfter != nil:
		return readPlan{lockOfRun, string(read.CorrelationAfter.RunID), `SELECT id FROM workflow.workflow_events WHERE run_id = $1 AND correlation_id = $2 AND id > $3 ORDER BY id LIMIT 1`,
			[]any{read.CorrelationAfter.RunID, read.CorrelationAfter.CorrelationID, worlds.EventIDForSlot(min(read.CorrelationAfter.After, maxSlot))},
			one(func(row pgx.Rows) (protocol.RulesRecord, error) {
				var id string
				err := row.Scan(&id)
				return protocol.RulesRecord{Slot: &protocol.RulesRecordSlot{Slot: slotOf(&id)}}, err
			})}, true
	case read.Events != nil:
		return readPlan{lockOfRun, string(read.Events.RunID), `SELECT ` + eventColumns + ` FROM workflow.workflow_events WHERE run_id = $1 AND id > $2 AND id < $3 ORDER BY id`,
			[]any{read.Events.RunID, worlds.EventIDForSlot(min(read.Events.After, maxSlot)), worlds.EventIDForSlot(min(read.Events.Before, maxSlot))},
			func(rows pgx.Rows) (protocol.RulesRecord, error) {
				events := []protocol.Event{}
				for rows.Next() {
					event, err := scanEvent(rows)
					if err != nil {
						return protocol.RulesRecord{}, err
					}
					converted, err := runtime.FromEvent(event)
					if err != nil {
						return protocol.RulesRecord{}, err
					}
					events = append(events, converted)
				}
				return protocol.RulesRecord{Events: &protocol.RulesRecordEvents{Events: events}}, rows.Err()
			}}, true
	case read.LockKey != nil:
		key := read.LockKey.Key
		return readPlan{lockOfLockKey, lockKeyRecord(read.LockKey.Tag, key), `SELECT state::text FROM workflow.workflow_lock_keys WHERE scope = $1 AND key = $2`, []any{read.LockKey.Tag, key},
			func(rows pgx.Rows) (protocol.RulesRecord, error) {
				var state worlds.LockKeyState
				if rows.Next() {
					var err error
					if state, err = scanLockKeyState(rows, key); err != nil {
						return protocol.RulesRecord{}, err
					}
				}
				return protocol.RulesRecord{LockKey: &protocol.RulesRecordLockKey{State: runtime.FromLockKeyState(state)}}, rows.Err()
			}}, true
	case read.RateKey != nil:
		return readPlan{lockOfRateKey, read.RateKey.Key, `SELECT tat_us FROM workflow.workflow_rate_limits WHERE scope = $1 AND key = $2 AND tat_us IS NOT NULL`, []any{s.w.scope, read.RateKey.Key},
			one(func(row pgx.Rows) (protocol.RulesRecord, error) {
				var tatUs int64
				err := row.Scan(&tatUs)
				return protocol.RulesRecord{RateKey: &protocol.RulesRecordRateKey{State: protocol.RateKeyState{TatUs: tatUs}}}, err
			})}, true
	}
	return readPlan{}, false
}

// run answers plans in one round trip, each query after its lock.
func (s *rulesStore) run(ctx context.Context, plans []readPlan) ([]protocol.RulesRecord, error) {
	batch := &pgx.Batch{}
	locked := make([]bool, len(plans))
	for i, plan := range plans {
		locked[i] = len(s.locks(plan.kind, plan.key)) > 0
		s.lock(batch, plan.kind, plan.key)
		batch.Queue(s.w.q(plan.query), plan.args...)
	}
	results := s.tx.SendBatch(ctx, batch)
	defer results.Close()
	records := make([]protocol.RulesRecord, len(plans))
	for i, plan := range plans {
		if locked[i] {
			if _, err := results.Exec(); err != nil {
				return nil, err
			}
		}
		rows, err := results.Query()
		if err != nil {
			return nil, err
		}
		records[i], err = plan.scan(rows)
		rows.Close()
		if err == nil {
			err = rows.Err()
		}
		if err != nil {
			return nil, err
		}
	}
	return records, results.Close()
}

// one returns a scan of at most one row: none without one.
func one(scan func(pgx.Rows) (protocol.RulesRecord, error)) func(pgx.Rows) (protocol.RulesRecord, error) {
	return func(rows pgx.Rows) (protocol.RulesRecord, error) {
		if !rows.Next() {
			return protocol.RulesRecord{None: &protocol.RulesRecordNone{}}, rows.Err()
		}
		return scan(rows)
	}
}

// scanEventRecord reads an event of the log as the rules read it.
func scanEventRecord(row pgx.Rows) (protocol.RulesRecord, error) {
	event, err := scanEvent(row)
	if err != nil {
		return protocol.RulesRecord{}, err
	}
	converted, err := runtime.FromEvent(event)
	return protocol.RulesRecord{Event: &protocol.RulesRecordEvent{Event: converted}}, err
}

// commit appends a decision's events, then applies its writes in order,
// each under the lock of what it writes. A run, step, or hook keeps its
// payloads in the events: its row holds the slot of each event that holds
// one. The statements go in one round trip, but for a purge's, which the
// answer's reads join; flush sends them when none does.
func (s *rulesStore) commit(ctx context.Context, decision protocol.RulesDecision) error {
	batch := &pgx.Batch{}
	slots := payloadSlots{}
	// digests holds the payload digest of each resume, by its event, which
	// the event's row records.
	digests := map[resumeEvent]*string{}
	for _, write := range decision.Writes {
		// A hook created with its run takes its resume context from it.
		if write.PutRun != nil {
			run := runtime.ToRun(write.PutRun.Record.Run)
			s.runs[run.RunID] = run
		}
		if resume := write.PutResume; resume != nil {
			digests[resumeEvent{worlds.RunID(resume.RunID), worlds.EventIDForSlot(min(resume.Resume.Slot, maxSlot))}] = resume.Resume.PayloadDigest
		}
	}
	// tokens holds the statements of the token writes, which update the
	// hook rows the decision's hook writes leave, so they run after them.
	tokens := &pgx.Batch{}
	for _, value := range decision.Events {
		event, err := runtime.ToEvent(value)
		if err != nil {
			return err
		}
		slot := eventSlot(event)
		slots.record(event, slot)
		data, err := worlds.EncodeEventData(event.EventType, event.Data)
		if err != nil {
			return err
		}
		var consumedThrough *int32
		if through := event.ConsumedThrough; through != nil {
			consumedThrough = new(int32(min(*through, math.MaxInt32)))
		}
		var digest *string
		if event.EventType == worlds.EventTypeHookReceived {
			key := resumeEvent{event.RunID, event.EventID}
			if recorded, ok := digests[key]; ok {
				digest = recorded
				delete(digests, key)
			}
		}
		s.lock(batch, lockOfRun, string(event.RunID))
		batch.Queue(s.w.q(`INSERT INTO workflow.workflow_events (run_id, id, type, correlation_id, payload_cbor, created_at, spec_version, resume_id, resume_payload_digest, consumed_through) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`),
			event.RunID, event.EventID, event.EventType, nullable(event.CorrelationID), data, event.CreatedAt, event.SpecVersion, nullable(event.ResumeID), digest, consumedThrough)
		if event.EventType == worlds.EventTypeRunCreated {
			// A run admitted with a start hook records its admission.
			if run, ok := s.runs[event.RunID]; ok && run.StartHook != nil {
				batch.Queue(s.w.q(`INSERT INTO workflow.workflow_start_hook_admissions (run_id, token, decision) VALUES ($1, $2, 'accepted') ON CONFLICT (run_id) DO NOTHING`),
					event.RunID, run.StartHook.Token)
			}
		}
		notify(s.tx, channelEvents, string(event.RunID))
	}
	for _, write := range decision.Writes {
		var err error
		switch {
		case write.PutRun != nil:
			err = s.putRun(batch, write.PutRun.Record, slots)
		case write.PutStep != nil:
			err = s.putStep(batch, write.PutStep.Step, slots)
		case write.PutWait != nil:
			wait := runtime.ToWait(write.PutWait.Wait)
			s.lock(batch, lockOfRun, string(wait.RunID))
			batch.Queue(s.w.q(`INSERT INTO workflow.workflow_waits (wait_id, run_id, status, resume_at, completed_at, created_at, updated_at, spec_version)
				VALUES ($1, $2, $3::text::workflow.wait_status, $4, $5, $6, $7, $8)
				ON CONFLICT (wait_id) DO UPDATE SET status = excluded.status, resume_at = excluded.resume_at, completed_at = excluded.completed_at, updated_at = excluded.updated_at, spec_version = excluded.spec_version`),
				waitKey(wait.RunID, write.PutWait.CorrelationID), wait.RunID, string(wait.Status), wait.ResumeAt, wait.CompletedAt, wait.CreatedAt, wait.UpdatedAt, wait.SpecVersion)
		case write.DeleteRunWaits != nil:
			s.lock(batch, lockOfRun, string(write.DeleteRunWaits.RunID))
			batch.Queue(s.w.q(`DELETE FROM workflow.workflow_waits WHERE run_id = $1`), write.DeleteRunWaits.RunID)
		case write.PutHook != nil:
			err = s.putHook(ctx, batch, write.PutHook.Hook, slots)
		case write.DeleteHook != nil:
			hookID := worlds.HookID(write.DeleteHook.HookID)
			if runID, ok := s.hookRuns[hookID]; ok {
				s.lock(batch, lockOfRun, string(runID))
			}
			s.lock(batch, lockOfHook, string(hookID))
			batch.Queue(s.w.q(`DELETE FROM workflow.workflow_hooks WHERE hook_id = $1`), hookID)
		case write.PutToken != nil:
			// The token's owner is the hook row that claims it: any other
			// row lets go of it first, as at most one row claims a token.
			owner := write.PutToken.Owner
			s.lock(batch, lockOfToken, write.PutToken.Token)
			tokens.Queue(s.w.q(`UPDATE workflow.workflow_hooks SET claims_token = false WHERE token = $1 AND claims_token AND hook_id <> $2`), write.PutToken.Token, owner.HookID)
			tokens.Queue(s.w.q(`UPDATE workflow.workflow_hooks SET claims_token = true, token_retention_until = $3 WHERE hook_id = $2 AND token = $1`),
				write.PutToken.Token, owner.HookID, optionalTime(owner.RetentionUntil))
		case write.DeleteToken != nil:
			s.lock(batch, lockOfToken, write.DeleteToken.Token)
			tokens.Queue(s.w.q(`UPDATE workflow.workflow_hooks SET claims_token = false WHERE token = $1 AND claims_token`), write.DeleteToken.Token)
		case write.PutDisposal != nil:
			// A disposal is its hook's hook_disposed, which the decision
			// appended. A forced claim of a token a finished run retains
			// appends none, and its disposal is not kept.
			s.lock(batch, lockOfHook, string(write.PutDisposal.HookID))
		case write.PutResume != nil:
			// A resume is its hook_received, which records the digest when
			// the decision appended it.
			resume := write.PutResume.Resume
			s.lock(batch, lockOfRun, string(write.PutResume.RunID))
			id := worlds.EventIDForSlot(min(resume.Slot, maxSlot))
			if digest, ok := digests[resumeEvent{worlds.RunID(write.PutResume.RunID), id}]; ok {
				batch.Queue(s.w.q(`UPDATE workflow.workflow_events SET resume_id = $3, resume_payload_digest = $4 WHERE run_id = $1 AND id = $2`),
					write.PutResume.RunID, id, write.PutResume.ResumeID, digest)
			}
		case write.PutStartHookRejection != nil:
			rejection := write.PutStartHookRejection.Rejection
			s.lock(batch, lockOfRun, string(write.PutStartHookRejection.RunID))
			batch.Queue(s.w.q(`INSERT INTO workflow.workflow_start_hook_admissions (run_id, token, decision, conflicting_run_id) VALUES ($1, $2, 'rejected', $3) ON CONFLICT (run_id) DO NOTHING`),
				write.PutStartHookRejection.RunID, rejection.Token, rejection.ConflictingRunID)
		case write.PutLockKey != nil:
			var encoded []byte
			if encoded, err = json.Marshal(runtime.ToLockKeyState(write.PutLockKey.State)); err != nil {
				return err
			}
			s.lock(batch, lockOfLockKey, lockKeyRecord(write.PutLockKey.Tag, write.PutLockKey.Key))
			batch.Queue(s.w.q(`INSERT INTO workflow.workflow_lock_keys (scope, key, state) VALUES ($1, $2, $3) ON CONFLICT (scope, key) DO UPDATE SET state = excluded.state`),
				write.PutLockKey.Tag, write.PutLockKey.Key, string(encoded))
		case write.PutLockCall != nil:
			call := write.PutLockCall.Call
			var reason *string
			var token, closedAtMs *int64
			if closed := call.Closed; closed != nil {
				reason, closedAtMs = new(string(closed.Reason)), new(closed.ClosedAtMs)
				if closed.FencingToken != nil {
					token = new(int64(*closed.FencingToken))
				}
			}
			s.lock(batch, lockOfRun, string(call.RunID))
			s.lock(batch, lockOfLockKey, lockKeyRecord(call.Tag, call.Key))
			batch.Queue(s.w.q(`INSERT INTO workflow.workflow_lock_calls (run_id, correlation_id, scope, key, concurrency, lease_ttl_ms, closed_reason, fencing_token, closed_at_ms) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
				ON CONFLICT (run_id, correlation_id) DO UPDATE SET closed_reason = excluded.closed_reason, fencing_token = excluded.fencing_token, closed_at_ms = excluded.closed_at_ms`),
				call.RunID, call.CorrelationID, call.Tag, call.Key, int64(call.Concurrency), int64(call.LeaseTtlMs), reason, token, closedAtMs)
		case write.PutRateKey != nil:
			s.lock(batch, lockOfRateKey, write.PutRateKey.Key)
			batch.Queue(s.w.q(`INSERT INTO workflow.workflow_rate_limits (scope, key, tat_us) VALUES ($1, $2, $3) ON CONFLICT (scope, key) DO UPDATE SET tat_us = excluded.tat_us`), s.w.scope, write.PutRateKey.Key, write.PutRateKey.State.TatUs)
		case write.PurgeRun != nil:
			runID := worlds.RunID(write.PurgeRun.RunID)
			s.lock(batch, lockOfRun, string(runID))
			appendBatch(batch, tokens)
			if err = s.send(ctx, batch); err == nil {
				batch = &pgx.Batch{}
				err = s.w.purgeRunData(ctx, s.tx, runID)
			}
		case write.DeleteRun != nil:
			runID := worlds.RunID(write.DeleteRun.RunID)
			s.lock(batch, lockOfRun, string(runID))
			appendBatch(batch, tokens)
			if err = s.send(ctx, batch); err == nil {
				batch = &pgx.Batch{}
				err = s.deleteRun(ctx, runID)
			}
		case write.PurgeStepWrite != nil:
			runID := worlds.RunID(write.PurgeStepWrite.RunID)
			s.lock(batch, lockOfRun, string(runID))
			appendBatch(batch, tokens)
			if err = s.send(ctx, batch); err == nil {
				batch = &pgx.Batch{}
				err = s.scrubEvent(ctx, runID, min(write.PurgeStepWrite.Slot, maxSlot))
			}
		default:
			err = errors.New("workflow/postgres: the World rules wrote a record the World does not know")
		}
		if err != nil {
			return err
		}
	}
	appendBatch(batch, tokens)
	s.pending = batch
	return nil
}

// putRun writes a run the rules wrote, without its payloads, and its
// in-band count. It keeps the slot of its output or error.
func (s *rulesStore) putRun(batch *pgx.Batch, record protocol.RunRecord, slots payloadSlots) error {
	run := runtime.ToRun(record.Run)
	s.runs[run.RunID] = run
	attributes, err := json.Marshal(run.Attributes)
	if err != nil {
		return err
	}
	var executionContext, startHook []byte
	if len(run.ExecutionContext) > 0 {
		if executionContext, err = encodeJSONValue(run.ExecutionContext); err != nil {
			return err
		}
	}
	if run.StartHook != nil {
		hook := *run.StartHook
		hook.Metadata = nil
		if startHook, err = cborEncoding.Marshal(hook); err != nil {
			return err
		}
	}
	var resultSlot *int64
	if slot := slots.runs[run.RunID]; slot != 0 {
		resultSlot = new(int64(slot))
	}
	s.lock(batch, lockOfRun, string(run.RunID))
	batch.Queue(s.w.q(`INSERT INTO workflow.workflow_runs AS r (id, name, status, attributes, deployment_id, encryption_public_key, execution_context_cbor, spec_version, created_at, updated_at, started_at, completed_at, expired_at, error_code, start_hook_cbor, result_slot, data_purged)
		VALUES ($1, $2, $3::text::workflow.status, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
		ON CONFLICT (id) DO UPDATE SET name = excluded.name, status = excluded.status, attributes = excluded.attributes, deployment_id = excluded.deployment_id,
			encryption_public_key = excluded.encryption_public_key, execution_context_cbor = excluded.execution_context_cbor, spec_version = excluded.spec_version,
			updated_at = excluded.updated_at, started_at = excluded.started_at, completed_at = excluded.completed_at, expired_at = excluded.expired_at,
			error_code = excluded.error_code, start_hook_cbor = excluded.start_hook_cbor, result_slot = coalesce(excluded.result_slot, r.result_slot), data_purged = excluded.data_purged`),
		run.RunID, run.WorkflowName, string(run.Status), attributes, run.DeploymentID, nullable(run.EncryptionPublicKey), executionContext, run.SpecVersion,
		run.CreatedAt, run.UpdatedAt, run.StartedAt, run.CompletedAt, run.ExpiredAt, nullable(run.ErrorCode), startHook, resultSlot, record.DataPurged)
	batch.Queue(s.w.q(`INSERT INTO workflow.workflow_event_slots (run_id, seq_in_band) VALUES ($1, $2) ON CONFLICT (run_id) DO UPDATE SET seq_in_band = excluded.seq_in_band`),
		run.RunID, int64(min(record.SeqInBand, maxSlot)))
	if run.Status.Terminal() {
		notify(s.tx, channelRuns, string(run.RunID))
	}
	return nil
}

// putStep writes a step the rules wrote, without its payloads. Its input is
// in its step_created, or else the step_started that created it.
func (s *rulesStore) putStep(batch *pgx.Batch, value protocol.Step, slots payloadSlots) error {
	step := runtime.ToStep(value)
	var input, output, failure *int64
	if decided := slots.steps[stepSlotKey{step.RunID, string(step.StepID)}]; decided != nil {
		if slot := cmp.Or(decided.created, decided.started); slot != 0 {
			input = new(int64(slot))
		}
		if decided.output != 0 {
			output = new(int64(decided.output))
		}
		if decided.error != 0 {
			failure = new(int64(decided.error))
		}
	}
	s.lock(batch, lockOfRun, string(step.RunID))
	batch.Queue(s.w.q(`INSERT INTO workflow.workflow_steps AS s (run_id, step_id, step_name, status, input_slot, output_slot, error_slot, attempt, started_at, completed_at, created_at, updated_at, retry_after, spec_version)
		VALUES ($1, $2, $3, $4::text::workflow.step_status, coalesce($5, 0), $6, $7, $8, $9, $10, $11, $12, $13, $14)
		ON CONFLICT (run_id, step_id) DO UPDATE SET step_name = excluded.step_name, status = excluded.status,
			input_slot = CASE WHEN s.input_slot = 0 THEN excluded.input_slot ELSE s.input_slot END,
			output_slot = coalesce(excluded.output_slot, s.output_slot), error_slot = coalesce(excluded.error_slot, s.error_slot),
			attempt = excluded.attempt, started_at = excluded.started_at, completed_at = excluded.completed_at, created_at = excluded.created_at,
			updated_at = excluded.updated_at, retry_after = excluded.retry_after, spec_version = excluded.spec_version`),
		step.RunID, step.StepID, step.StepName, string(step.Status), input, output, failure, step.Attempt, step.StartedAt, step.CompletedAt, step.CreatedAt, step.UpdatedAt, step.RetryAfter, step.SpecVersion)
	return nil
}

// putHook writes a hook the rules wrote, without its metadata, with the
// resume context of its run. Its metadata is in its hook_created, or a start
// hook's in its run's run_created.
func (s *rulesStore) putHook(ctx context.Context, batch *pgx.Batch, value protocol.Hook, slots payloadSlots) error {
	hook := runtime.ToHook(value)
	s.hookRuns[hook.HookID] = hook.RunID
	run, ok := s.runs[hook.RunID]
	if !ok {
		// The run's record holds the execution context the resume context
		// takes from it.
		if err := s.send(ctx, batch); err != nil {
			return err
		}
		*batch = pgx.Batch{}
		if err := s.loadRun(ctx, hook.RunID); err != nil {
			return err
		}
		run = s.runs[hook.RunID]
	}
	metadataSlot := int64(slots.hooks[hook.HookID])
	if metadataSlot == 0 && hook.HookID == worlds.StartHookID(hook.RunID) {
		metadataSlot = 1
	}
	var claimed []byte
	if hook.ClaimedFrom != nil {
		var err error
		if claimed, err = cbor.Marshal(hook.ClaimedFrom); err != nil {
			return err
		}
	}
	s.lock(batch, lockOfRun, string(hook.RunID))
	s.lock(batch, lockOfHook, string(hook.HookID))
	batch.Queue(s.w.q(`INSERT INTO workflow.workflow_hooks AS h (hook_id, run_id, resume_context, token, metadata_slot, is_webhook, is_system, created_at, token_retention_until, claimed_from, spec_version)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
		ON CONFLICT (hook_id) DO UPDATE SET run_id = excluded.run_id, resume_context = excluded.resume_context, token = excluded.token,
			metadata_slot = CASE WHEN excluded.metadata_slot = 0 AND h.run_id = excluded.run_id THEN h.metadata_slot ELSE excluded.metadata_slot END,
			is_webhook = excluded.is_webhook, is_system = excluded.is_system, created_at = excluded.created_at,
			token_retention_until = excluded.token_retention_until, claimed_from = excluded.claimed_from, spec_version = excluded.spec_version`),
		hook.HookID, hook.RunID, encodeResumeContext(run.HookResumeContext()), hook.Token, metadataSlot, hook.IsWebhook, hook.IsSystem, hook.CreatedAt, hook.TokenRetentionUntil, claimed, hook.SpecVersion)
	return nil
}

// withPayloads sets the payloads of the run, step, and hook of result that
// the rules left out, from the events that hold them, and the hook's
// resume context as the World keeps it.
func (s *rulesStore) withPayloads(ctx context.Context, result *worlds.EventResult) error {
	at := s.w.now()
	batch := s.pending
	if batch == nil {
		batch = &pgx.Batch{}
	}
	s.pending = nil
	queued := batch.Len()
	run, step, hook := result.Run, result.Step, result.Hook
	if run != nil && !(run.Input == nil || run.Output == nil && run.Status == worlds.StatusCompleted || run.Error == nil && run.Status == worlds.StatusFailed) {
		run = nil
	}
	if step != nil && !(step.Input == nil || step.Output == nil && step.Status == worlds.StatusCompleted || step.Error == nil && s.mayHoldError(*step)) {
		step = nil
	}
	if run != nil {
		if s.live(run.RunID, at) {
			batch.Queue(s.w.q(runSelect(worlds.ResolveDataAll, "")+` WHERE r.id = $1`), run.RunID)
		} else {
			batch.Queue(s.w.q(runSelect(worlds.ResolveDataAll, "$2")+` WHERE r.id = $1`), run.RunID, at)
		}
	}
	if step != nil {
		if s.live(step.RunID, at) {
			batch.Queue(s.w.q(stepSelect(worlds.ResolveDataAll, "")+` WHERE s.run_id = $1 AND s.step_id = $2`), step.RunID, step.StepID)
		} else {
			batch.Queue(s.w.q(stepSelect(worlds.ResolveDataAll, "$3")+` WHERE s.run_id = $1 AND s.step_id = $2`), step.RunID, step.StepID, at)
		}
	}
	if hook != nil {
		batch.Queue(s.w.q(`SELECT `+hookColumns(worlds.ResolveDataAll)+` FROM workflow.workflow_hooks h`+hookJoin(worlds.ResolveDataAll, "$2")+` WHERE h.hook_id = $1`), hook.HookID, at)
	}
	if batch.Len() == 0 {
		return nil
	}
	results := s.tx.SendBatch(ctx, batch)
	defer results.Close()
	for range queued {
		if _, err := results.Exec(); err != nil {
			return err
		}
	}
	if run != nil {
		view, err := scanRun(results.QueryRow())
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if err == nil {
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
	if step != nil {
		view, err := scanStep(results.QueryRow())
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if err == nil {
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
	if hook != nil {
		view, err := scanHook(results.QueryRow())
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if err == nil && view.RunID == hook.RunID {
			if hook.Metadata == nil {
				hook.Metadata = view.Metadata
			}
			hook.ResumeContext = view.ResumeContext
		}
	}
	return results.Close()
}

// live reports whether the transaction holds the run runID, as it read or
// wrote it, with its data unexpired at at: its payloads are then read
// without checking its expiry again.
func (s *rulesStore) live(runID worlds.RunID, at time.Time) bool {
	run, ok := s.runs[runID]
	return ok && (run.ExpiredAt == nil || run.ExpiredAt.After(at))
}

// mayHoldError reports whether step may hold a failure the result of a
// decision on it leaves out: one stored before the decision, or by a write
// to it the transaction did not read it for.
func (s *rulesStore) mayHoldError(step worlds.Step) bool {
	failed, read := s.steps[stepKey{step.RunID, step.StepID}]
	return failed || !read
}

// stepKey names a step of a run.
type stepKey struct {
	runID  worlds.RunID
	stepID worlds.StepID
}

// nameLockTick names the tick that serves the queue of each lock key the
// writes left, for run runID's deployment, while that deployment has calls
// waiting on it, and returns the first.
func (s *rulesStore) nameLockTick(ctx context.Context, runID worlds.RunID, writes []protocol.RulesWrite) (*worlds.LockTickRef, error) {
	var tick *worlds.LockTickRef
	for _, write := range writes {
		if write.PutLockKey == nil {
			continue
		}
		run, ok := s.runs[runID]
		if !ok {
			if err := s.loadRun(ctx, runID); err != nil {
				return nil, err
			}
			run = s.runs[runID]
		}
		key, state := write.PutLockKey.Key, runtime.ToLockKeyState(write.PutLockKey.State)
		if !lockWaiters(state, run.DeploymentID) {
			continue
		}
		id := lockTickID(key, run.DeploymentID)
		if s.pending == nil {
			s.pending = &pgx.Batch{}
		}
		s.pending.Queue(s.w.q(`INSERT INTO workflow.workflow_lock_ticks (id, scope, key, deployment_id) VALUES ($1, $2, $3, $4) ON CONFLICT (id) DO NOTHING`), id, write.PutLockKey.Tag, key, run.DeploymentID)
		if tick == nil {
			tick = &worlds.LockTickRef{ID: id, At: nextLockTickAt(state, s.w.now())}
		}
	}
	return tick, nil
}

// eventCount returns the highest slot of the run's log.
func (s *rulesStore) eventCount(ctx context.Context, runID worlds.RunID) (uint64, error) {
	if err := s.flush(ctx); err != nil {
		return 0, err
	}
	var last *string
	err := s.tx.QueryRow(ctx, s.w.q(`SELECT max(id) FROM workflow.workflow_events WHERE run_id = $1`), runID).Scan(&last)
	return slotOf(last), err
}

// loadRun reads a run under its lock into runs.
func (s *rulesStore) loadRun(ctx context.Context, runID worlds.RunID) error {
	if err := s.flush(ctx); err != nil {
		return err
	}
	plan, _ := s.plan(protocol.RulesRead{Run: &protocol.RulesReadRun{RunID: protocol.RunID(runID)}})
	_, err := s.run(ctx, []readPlan{plan})
	return err
}

// lockCalls returns the run's lock call correlationID, or every lock call
// of the run when it is empty, by correlation ID. A call's end is written
// under its key's lock, so the calls are read again once their keys are
// locked, in key order.
func (s *rulesStore) lockCalls(ctx context.Context, runID worlds.RunID, correlationID string) ([]protocol.LockCallRecord, error) {
	query, args := `SELECT correlation_id, scope, key, concurrency, lease_ttl_ms, closed_reason, fencing_token, closed_at_ms FROM workflow.workflow_lock_calls WHERE run_id = $1 ORDER BY correlation_id`, []any{runID}
	if correlationID != "" {
		query, args = `SELECT correlation_id, scope, key, concurrency, lease_ttl_ms, closed_reason, fencing_token, closed_at_ms FROM workflow.workflow_lock_calls WHERE run_id = $1 AND correlation_id = $2`, []any{runID, correlationID}
	}
	locks := s.locks(lockOfRun, string(runID))
	for {
		calls := []protocol.LockCallRecord{}
		if _, err := s.query(ctx, locks, func(row pgx.Row) error {
			call := protocol.LockCallRecord{RunID: protocol.RunID(runID)}
			var concurrency, leaseTTLMs int64
			var reason *string
			var token, closedAtMs *int64
			if err := row.Scan(&call.CorrelationID, &call.Tag, &call.Key, &concurrency, &leaseTTLMs, &reason, &token, &closedAtMs); err != nil {
				return err
			}
			call.Concurrency, call.LeaseTtlMs = uint64(concurrency), uint64(leaseTTLMs)
			if reason != nil {
				call.Closed = &protocol.LockCallClosed{Reason: protocol.LockClosedReason(*reason)}
				if closedAtMs != nil {
					call.Closed.ClosedAtMs = *closedAtMs
				}
				if token != nil {
					call.Closed.FencingToken = new(uint64(*token))
				}
			}
			calls = append(calls, call)
			return nil
		}, query, args...); err != nil {
			return nil, err
		}
		var keys []string
		for _, call := range calls {
			keys = append(keys, lockKeyRecord(call.Tag, call.Key))
		}
		slices.Sort(keys)
		locks = nil
		for _, key := range slices.Compact(keys) {
			locks = append(locks, s.locks(lockOfLockKey, key)...)
		}
		if len(locks) == 0 {
			return calls, nil
		}
	}
}

// deleteRun deletes the run runID and every row of it, under the locks of
// the hooks it disposed and of the tokens its hooks claim, and records its ID in
// workflow_swept_runs, so a late write to it is refused rather than creating
// it again. Lock keys, rate limit keys and lock ticks stay. The run's row is
// locked first: a stream write holds its share lock until it commits, so
// the chunk deletion, a later statement, sees what the write appended, and
// a write that waits for the deletion finds the run gone (see streamRun).
func (s *rulesStore) deleteRun(ctx context.Context, runID worlds.RunID) error {
	var hooks, tokens []string
	if _, err := s.query(ctx, nil, func(row pgx.Row) error {
		var kind, key string
		if err := row.Scan(&kind, &key); err != nil {
			return err
		}
		if kind == "hook" {
			hooks = append(hooks, key)
		} else {
			tokens = append(tokens, key)
		}
		return nil
	}, `SELECT DISTINCT 'hook', correlation_id FROM workflow.workflow_events WHERE run_id = $1 AND type = 'hook_disposed' AND correlation_id IS NOT NULL
		UNION ALL SELECT 'token', token FROM workflow.workflow_hooks WHERE run_id = $1 AND claims_token`, runID); err != nil {
		return err
	}
	slices.Sort(hooks)
	slices.Sort(tokens)
	batch := &pgx.Batch{}
	for _, hookID := range hooks {
		s.lock(batch, lockOfHook, hookID)
	}
	for _, token := range tokens {
		s.lock(batch, lockOfToken, token)
	}
	batch.Queue(s.w.q(`SELECT 1 FROM workflow.workflow_runs WHERE id = $1 FOR UPDATE`), runID)
	batch.Queue(s.w.q(`INSERT INTO workflow.workflow_swept_runs (run_id) VALUES ($1) ON CONFLICT DO NOTHING`), runID)
	for _, table := range []string{"workflow_steps", "workflow_hooks", "workflow_waits", "workflow_events", "workflow_event_slots", "workflow_stream_chunks", "workflow_lock_calls", "workflow_start_hook_admissions", "workflow_queue", "workflow_runs"} {
		column := "run_id"
		if table == "workflow_runs" {
			column = "id"
		}
		batch.Queue(s.w.q(`DELETE FROM workflow.`+table+` WHERE `+column+` = $1`), runID)
	}
	return s.send(ctx, batch)
}

// scrubEvent deletes the payload of the run's event in slot.
func (s *rulesStore) scrubEvent(ctx context.Context, runID worlds.RunID, slot uint64) error {
	event, err := scanEvent(s.tx.QueryRow(ctx, s.w.q(`SELECT `+eventColumns+` FROM workflow.workflow_events WHERE run_id = $1 AND id = $2`), runID, worlds.EventIDForSlot(slot)))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	data, err := worlds.EncodeEventData(event.EventType, worlds.ScrubEventData(event.EventType, event.Data))
	if err != nil {
		return err
	}
	_, err = s.tx.Exec(ctx, s.w.q(`UPDATE workflow.workflow_events SET payload_cbor = $3 WHERE run_id = $1 AND id = $2`), runID, event.EventID, data)
	return err
}

// locks returns the advisory lock of a record of kind, unless the
// transaction holds it.
func (s *rulesStore) locks(kind byte, key string) []int64 {
	id := s.w.recordLock(kind, key)
	if s.held[id] {
		return nil
	}
	return []int64{id}
}

// lock queues the advisory lock of a record of kind on batch, unless the
// transaction holds it.
func (s *rulesStore) lock(batch *pgx.Batch, kind byte, key string) {
	for _, id := range s.locks(kind, key) {
		s.held[id] = true
		batch.Queue(`SELECT pg_advisory_xact_lock($1)`, id)
	}
}

// query takes locks, then runs query and calls scan on each row, in one
// round trip. It reports whether there was a row.
func (s *rulesStore) query(ctx context.Context, locks []int64, scan func(pgx.Row) error, query string, args ...any) (bool, error) {
	batch := &pgx.Batch{}
	for _, id := range locks {
		s.held[id] = true
		batch.Queue(`SELECT pg_advisory_xact_lock($1)`, id)
	}
	batch.Queue(s.w.q(query), args...)
	results := s.tx.SendBatch(ctx, batch)
	defer results.Close()
	for range locks {
		if _, err := results.Exec(); err != nil {
			return false, err
		}
	}
	rows, err := results.Query()
	if err != nil {
		return false, err
	}
	defer rows.Close()
	found := false
	for rows.Next() {
		found = true
		if err := scan(rows); err != nil {
			return false, err
		}
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	return found, results.Close()
}

// flush sends the statements of the decision not sent yet.
func (s *rulesStore) flush(ctx context.Context) error {
	batch := s.pending
	s.pending = nil
	if batch == nil {
		return nil
	}
	return s.send(ctx, batch)
}

// send runs the statements queued on batch, in one round trip.
func (s *rulesStore) send(ctx context.Context, batch *pgx.Batch) error {
	if batch.Len() == 0 {
		return nil
	}
	return s.tx.SendBatch(ctx, batch).Close()
}

// recordLock returns the advisory lock of a record of kind in the World's
// schema.
func (w *World) recordLock(kind byte, key string) int64 {
	hash := fnv.New64a()
	hash.Write([]byte(w.prefix))
	hash.Write([]byte{0, kind, 0})
	hash.Write([]byte(key))
	return int64(hash.Sum64())
}

// lockRecord takes the advisory lock of a record of kind in tx.
func (w *World) lockRecord(ctx context.Context, tx pgx.Tx, kind byte, key string) error {
	_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, w.recordLock(kind, key))
	return err
}

// payloadSlots holds the slots of the events of a decision that hold a
// run's, step's, or hook's payloads.
type payloadSlots struct {
	runs  map[worlds.RunID]int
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
		p.runs, p.steps, p.hooks = map[worlds.RunID]int{}, map[stepSlotKey]*stepSlots{}, map[worlds.HookID]int{}
	}
	key := stepSlotKey{event.RunID, event.CorrelationID}
	step := p.steps[key]
	if step == nil {
		step = &stepSlots{}
		p.steps[key] = step
	}
	switch event.EventType {
	case worlds.EventTypeRunCompleted, worlds.EventTypeRunFailed:
		p.runs[event.RunID] = slot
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

// runRecordColumns are the columns scanRunRecord reads from runs as r and
// event_slots as es.
const runRecordColumns = `r.id, r.name, r.status::text, r.attributes, r.deployment_id, coalesce(r.encryption_public_key, ''), coalesce(r.error_code, ''), coalesce(r.spec_version, 0),
	r.created_at, r.updated_at, r.started_at, r.completed_at, r.expired_at, r.execution_context_cbor, r.start_hook_cbor, es.seq_in_band,
	(SELECT max(e.id) FROM workflow.workflow_events e WHERE e.run_id = r.id), r.data_purged`

func scanRunRecord(row pgx.Row) (run worlds.Run, seqInBand int64, last *string, purged bool, err error) {
	var attributes, executionContext, startHook []byte
	if err := row.Scan(&run.RunID, &run.WorkflowName, &run.Status, &attributes, &run.DeploymentID, &run.EncryptionPublicKey, &run.ErrorCode, &run.SpecVersion,
		&run.CreatedAt, &run.UpdatedAt, &run.StartedAt, &run.CompletedAt, &run.ExpiredAt, &executionContext, &startHook, &seqInBand, &last, &purged); err != nil {
		return worlds.Run{}, 0, nil, false, err
	}
	run.Attributes = map[string]string{}
	if err := json.Unmarshal(attributes, &run.Attributes); err != nil {
		return worlds.Run{}, 0, nil, false, err
	}
	if len(executionContext) > 0 {
		if err := cborDecoding.Unmarshal(executionContext, &run.ExecutionContext); err != nil {
			return worlds.Run{}, 0, nil, false, err
		}
	}
	if len(startHook) > 0 {
		if err := cborDecoding.Unmarshal(startHook, &run.StartHook); err != nil {
			return worlds.Run{}, 0, nil, false, err
		}
		// A fractional epoch time reads back to the millisecond it was.
		if until := run.StartHook.TokenRetentionUntil; until != nil {
			run.StartHook.TokenRetentionUntil = new(until.Round(time.Millisecond).UTC())
		}
	}
	return run, seqInBand, last, purged, nil
}

// stepRecordColumns are the columns of a step the rules read.
const stepRecordColumns = `run_id, step_id, step_name, status::text, attempt, coalesce(spec_version, 0), created_at, updated_at, started_at, completed_at, retry_after`

func scanWait(row pgx.Row) (worlds.Wait, error) {
	var wait worlds.Wait
	err := row.Scan(&wait.WaitID, &wait.RunID, &wait.Status, &wait.ResumeAt, &wait.CompletedAt, &wait.CreatedAt, &wait.UpdatedAt, &wait.SpecVersion)
	return wait, err
}

// scanLockKeyState reads a lock key's state.
func scanLockKeyState(row pgx.Row, key string) (worlds.LockKeyState, error) {
	var raw string
	if err := row.Scan(&raw); err != nil {
		return worlds.LockKeyState{}, err
	}
	var state worlds.LockKeyState
	if err := json.Unmarshal([]byte(raw), &state); err != nil {
		return worlds.LockKeyState{}, fmt.Errorf("workflow/postgres: lock key %q: %w", key, err)
	}
	return state, nil
}

// resumeEvent names the hook_received of a resume.
type resumeEvent struct {
	runID   worlds.RunID
	eventID worlds.EventID
}

// forceClaimedBy returns the hook that took a disposed hook's token, from
// its hook_disposed's data, keeping only its run and hook IDs.
func forceClaimedBy(payload []byte) (*protocol.HookForceClaim, error) {
	data, err := eventData(worlds.EventTypeHookDisposed, payload)
	if err != nil || len(data) == 0 {
		return nil, err
	}
	var disposed worlds.DataHookDisposed
	if err := json.Unmarshal(data, &disposed); err != nil {
		return nil, err
	}
	if disposed.ForceClaimedBy == nil {
		return nil, nil
	}
	return runtime.FromHookClaim(worlds.HookClaimedFrom{RunID: disposed.ForceClaimedBy.RunID, HookID: disposed.ForceClaimedBy.HookID}), nil
}

// lockKeyRecord returns the record key of a lock key in scope, which its
// advisory lock is taken on.
func lockKeyRecord(scope, key string) string {
	return scope + "\x00" + key
}

// appendBatch moves the statements queued on from to the end of batch.
func appendBatch(batch, from *pgx.Batch) {
	batch.QueuedQueries = append(batch.QueuedQueries, from.QueuedQueries...)
	from.QueuedQueries = nil
}

// waitKey returns the wait_id of the run's wait of correlationID.
func waitKey(runID worlds.RunID, correlationID string) string {
	return string(runID) + "-" + correlationID
}

// eventSlot returns the slot of an event the World allocated.
func eventSlot(event worlds.Event) int {
	slot, _ := worlds.EventSlot(event.EventID)
	return int(slot)
}

func optionalTimestamp(t *time.Time) *protocol.Timestamp {
	if t == nil {
		return nil
	}
	return new(protocol.Timestamp(t.UnixMilli()))
}

func optionalTime(ms *protocol.Timestamp) *time.Time {
	if ms == nil {
		return nil
	}
	return new(time.UnixMilli(int64(*ms)).UTC())
}
