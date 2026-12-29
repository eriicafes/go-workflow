package postgresworld

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"slices"
	"strconv"
	"time"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// The World is a Store: the native core's sessions decide its writes, each
// in one Postgres transaction. rulesStore answers their reads from the
// World's rows, and commit appends the events of the transaction's commit
// and applies its writes.
//
// A transaction reads each record under a transaction-scoped advisory lock
// on it, taken before the read, and takes the lock of each record it writes
// before the write, so every record a commit was decided from is unchanged
// when it commits. A run's lock covers its row, its log, and the records
// keyed by it: its steps, waits, resumes, start hook rejection and lock
// calls. A hook, a token, a lock key, and a rate limit key each have their
// own. A lock call's end is written under its key's lock, which a read of
// the call takes too. Two writes that take the same locks in another order
// deadlock, and inTx runs the one Postgres cancels again. The payload reads
// take no lock: they read what the transaction holds already.

// Kinds of record a decision locks.
const (
	lockOfRun     = 'r'
	lockOfHook    = 'h'
	lockOfToken   = 't'
	lockOfLockKey = 'l'
	lockOfRateKey = 'q'
)

var _ worlds.Store = (*World)(nil)

const (
	// maxSlot is the highest slot a read names.
	maxSlot = 1<<53 - 1
	// entityCreationUnique is the index that keeps an entity's creation, and
	// a correlated attr_set, to one event.
	entityCreationUnique = "workflow_events_entity_creation_unique"
)

// StoreConfig returns the World's scope and limits. Its transactions read
// every record they decide from, so it checks no conditions.
func (w *World) StoreConfig() worlds.StoreConfig {
	return worlds.StoreConfig{Tag: w.appPrefix, Limits: w.limits, Now: w.now}
}

// Transact runs write in a transaction and commits what it returns.
func (w *World) Transact(ctx context.Context, write func(worlds.StoreReader) (protocol.StoreCommit, error)) error {
	err := w.inTx(ctx, func(tx pgx.Tx) error {
		s := w.newRulesStore(tx)
		commit, err := write(func(reads []protocol.RulesRead) ([]protocol.RulesRecord, error) {
			return s.read(ctx, reads)
		})
		if err != nil {
			return err
		}
		if err := s.commit(ctx, commit); err != nil {
			return err
		}
		return s.flush(ctx)
	})
	// The World rules take an attr_set from a step or another writer whatever
	// its correlation ID; the index refuses a repeated one.
	if refused, ok := errors.AsType[*pgconn.PgError](err); ok && refused.ConstraintName == entityCreationUnique {
		return fmt.Errorf("%w: %s", worlds.ErrEntityConflict, refused.Message)
	}
	return err
}

// newRulesStore returns the store of a transaction in tx.
func (w *World) newRulesStore(tx pgx.Tx) *rulesStore {
	return &rulesStore{w: w, tx: tx, held: map[int64]bool{}, hookRuns: map[protocol.HookID]protocol.RunID{}}
}

// recordLock returns the advisory lock of a record of kind in the World's
// schema.
func (w *World) recordLock(kind byte, key string) int64 {
	hash := fnv.New64a()
	hash.Write([]byte(w.schema))
	hash.Write([]byte{0, kind, 0})
	hash.Write([]byte(key))
	return int64(hash.Sum64())
}

// lockRecord takes the advisory lock of a record of kind in tx.
func (w *World) lockRecord(ctx context.Context, tx pgx.Tx, kind byte, key string) error {
	_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, w.recordLock(kind, key))
	return err
}

// rulesStore answers a Store transaction's reads, and commits its commit
// in it. Its records hold no payloads, except those of the payload reads.
type rulesStore struct {
	w  *World
	tx pgx.Tx
	// held holds the advisory locks the transaction took.
	held map[int64]bool
	// hookRuns holds the run of each hook the transaction read, whose lock a
	// hook's deletion takes.
	hookRuns map[protocol.HookID]protocol.RunID
	// pending holds the statements of the decision not sent yet.
	pending *pgx.Batch
}

// read answers a round of reads: those of one record in one round trip,
// each under its lock, then those of lock calls. A run
// Config.MetadataRetention deleted is read as swept.
func (s *rulesStore) read(ctx context.Context, reads []protocol.RulesRead) ([]protocol.RulesRecord, error) {
	records := make([]protocol.RulesRecord, len(reads))
	var planned []int
	var plans []readPlan
	for i, read := range reads {
		if plan, ok := s.plan(read); ok {
			planned, plans = append(planned, i), append(plans, plan)
		}
	}
	if len(plans) > 0 {
		answers, err := s.run(ctx, plans)
		if err != nil {
			return nil, err
		}
		for i, index := range planned {
			records[index] = answers[i]
		}
	}
	none := protocol.RulesRecord{None: &protocol.RulesRecordNone{}}
	for i, read := range reads {
		switch {
		case read.LockCall != nil:
			calls, err := s.lockCalls(ctx, worlds.RunID(read.LockCall.RunID), read.LockCall.CorrelationID)
			if err != nil {
				return nil, err
			}
			records[i] = none
			if len(calls) > 0 {
				records[i] = protocol.RulesRecord{LockCall: &protocol.RulesRecordLockCall{Call: calls[0]}}
			}
		case read.RunLockCalls != nil:
			calls, err := s.lockCalls(ctx, worlds.RunID(read.RunLockCalls.RunID), "")
			if err != nil {
				return nil, err
			}
			records[i] = protocol.RulesRecord{LockCalls: &protocol.RulesRecordLockCalls{Calls: calls}}
		case read.LockTick != nil:
			// The World runs no lock ticks.
			records[i] = none
		case read.Run != nil, read.RunAnyTag != nil:
			if records[i].None == nil || s.w.limits.MetadataRetention <= 0 {
				continue
			}
			var runID worlds.RunID
			if read.Run != nil {
				runID = worlds.RunID(read.Run.RunID)
			} else {
				runID = worlds.RunID(read.RunAnyTag.RunID)
			}
			swept, err := s.w.runSwept(ctx, s.tx, runID)
			if err != nil {
				return nil, err
			}
			if swept {
				records[i] = protocol.RulesRecord{Swept: &protocol.RulesRecordSwept{}}
			}
		default:
			if records[i].None == nil && records[i] == (protocol.RulesRecord{}) {
				return nil, errors.New("workflow/postgres: a session read a record the World does not know")
			}
		}
	}
	return records, nil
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
		return readPlan{lockOfRun, string(runID), `SELECT ` + runColumns + `, ` + noPayloads + `, r.expired_at IS NOT NULL, es.seq_in_band,
			(SELECT max(e.id) FROM workflow.workflow_events e WHERE e.run_id = r.id)
			FROM workflow.workflow_runs r JOIN workflow.workflow_event_slots es ON es.run_id = r.id WHERE r.id = $1`, []any{runID},
			one(func(row pgx.Rows) (protocol.RulesRecord, error) {
				var record protocol.RunRecord
				var last *string
				var err error
				record.Run, err = scanRunRow(row, &record.DataPurged, &record.SeqInBand, &last)
				record.EventCount = slotOf(last)
				return protocol.RulesRecord{Run: &protocol.RulesRecordRun{Record: record}}, err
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
		return readPlan{lockOfRun, string(read.Step.RunID), `SELECT ` + stepColumns + `, ` + noPayloads + ` FROM workflow.workflow_steps s WHERE s.run_id = $1 AND s.step_id = $2`, []any{read.Step.RunID, read.Step.StepID}, one(scanStepRecord)}, true
	case read.RunPayloads != nil:
		return readPlan{0, "", runSelect(worlds.ResolveDataAll) + ` WHERE r.id = $1`, []any{read.RunPayloads.RunID},
			one(func(row pgx.Rows) (protocol.RulesRecord, error) {
				run, err := scanRunRow(row)
				return protocol.RulesRecord{Run: &protocol.RulesRecordRun{Record: protocol.RunRecord{Run: run}}}, err
			})}, true
	case read.StepPayloads != nil:
		return readPlan{0, "", stepSelect(worlds.ResolveDataAll) + ` WHERE s.run_id = $1 AND s.step_id = $2`, []any{read.StepPayloads.RunID, read.StepPayloads.StepID}, one(scanStepRecord)}, true
	case read.HookPayloads != nil:
		return readPlan{0, "", hookSelect(worlds.ResolveDataAll) + ` WHERE h.hook_id = $1`, []any{read.HookPayloads.HookID},
			one(func(row pgx.Rows) (protocol.RulesRecord, error) {
				hook, err := scanHookRow(row)
				return protocol.RulesRecord{Hook: &protocol.RulesRecordHook{Hook: hook}}, err
			})}, true
	case read.Wait != nil:
		return readPlan{lockOfRun, string(read.Wait.RunID), `SELECT wait_id, run_id, status::text, resume_at, completed_at, created_at, updated_at, coalesce(spec_version, 0) FROM workflow.workflow_waits WHERE wait_id = $1`,
			[]any{waitKey(worlds.RunID(read.Wait.RunID), read.Wait.CorrelationID)},
			one(func(row pgx.Rows) (protocol.RulesRecord, error) {
				wait, err := scanWait(row)
				return protocol.RulesRecord{Wait: &protocol.RulesRecordWait{Wait: runtime.FromWait(wait)}}, err
			})}, true
	case read.Hook != nil:
		return readPlan{lockOfHook, string(read.Hook.HookID), hookSelect(worlds.ResolveDataNone) + ` WHERE h.hook_id = $1`, []any{read.Hook.HookID},
			one(func(row pgx.Rows) (protocol.RulesRecord, error) {
				hook, err := scanHookRow(row)
				s.hookRuns[hook.HookID] = hook.RunID
				return protocol.RulesRecord{Hook: &protocol.RulesRecordHook{Hook: hook}}, err
			})}, true
	case read.RunHooks != nil:
		return readPlan{lockOfRun, string(read.RunHooks.RunID), hookSelect(worlds.ResolveDataNone) + ` WHERE h.run_id = $1 ORDER BY h.hook_id`, []any{read.RunHooks.RunID},
			func(rows pgx.Rows) (protocol.RulesRecord, error) {
				hooks := []protocol.Hook{}
				for rows.Next() {
					hook, err := scanHookRow(rows)
					if err != nil {
						return protocol.RulesRecord{}, err
					}
					s.hookRuns[hook.HookID] = hook.RunID
					hooks = append(hooks, hook)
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
		return readPlan{lockOfRateKey, read.RateKey.Key, `SELECT tat_us FROM workflow.workflow_rate_limits WHERE scope = $1 AND key = $2 AND tat_us IS NOT NULL`, []any{s.w.appPrefix, read.RateKey.Key},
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
		if plan.kind != 0 {
			locked[i] = len(s.locks(plan.kind, plan.key)) > 0
			s.lock(batch, plan.kind, plan.key)
		}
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

// commit appends a commit's events, then applies its writes in order,
// each under the lock of what it writes. The rules read a run, step or hook
// without its payloads, so a write that has none keeps the row's. The
// statements go in one round trip, but for a purge's, which the
// answer's reads join; flush sends them when none does.
func (s *rulesStore) commit(ctx context.Context, commit protocol.StoreCommit) error {
	batch := &pgx.Batch{}
	// digests holds the payload digest of each resume, by its event, which
	// the event's row records.
	digests := map[resumeEvent]*string{}
	startHooks := map[protocol.RunID]*protocol.StartHook{}
	for _, write := range commit.Writes {
		if write.PutRun != nil {
			startHooks[write.PutRun.Record.Run.RunID] = write.PutRun.Record.Run.StartHook
		}
		if resume := write.PutResume; resume != nil {
			digests[resumeEvent{worlds.RunID(resume.RunID), worlds.EventIDForSlot(min(resume.Resume.Slot, maxSlot))}] = resume.Resume.PayloadDigest
		}
	}
	// tokens holds the statements of the token writes, which update the
	// hook rows the decision's hook writes leave, so they run after them.
	tokens := &pgx.Batch{}
	woken := map[worlds.RunID]bool{}
	for _, value := range commit.Events {
		event, err := runtime.ToEvent(value)
		if err != nil {
			return err
		}
		data, err := encodeCBOR(event.Data)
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
			if hook := startHooks[value.RunID]; hook != nil {
				batch.Queue(s.w.q(`INSERT INTO workflow.workflow_start_hook_admissions (run_id, token, decision) VALUES ($1, $2, 'accepted') ON CONFLICT (run_id) DO NOTHING`),
					event.RunID, hook.Token)
			}
		}
		if wakes(event.EventType) {
			woken[event.RunID] = true
		}
		notify(s.tx, channelEvents, string(event.RunID))
	}
	for _, write := range commit.Writes {
		var err error
		switch {
		case write.PutRun != nil:
			err = s.putRun(batch, write.PutRun.Record)
		case write.PutStep != nil:
			s.putStep(batch, write.PutStep.Step)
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
			err = s.putHook(batch, write.PutHook.Hook)
		case write.DeleteHook != nil:
			hookID := write.DeleteHook.HookID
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
			batch.Queue(s.w.q(`INSERT INTO workflow.workflow_rate_limits (scope, key, tat_us) VALUES ($1, $2, $3) ON CONFLICT (scope, key) DO UPDATE SET tat_us = excluded.tat_us`), s.w.appPrefix, write.PutRateKey.Key, write.PutRateKey.State.TatUs)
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
				err = s.purgeStepWrite(ctx, runID, write.PurgeStepWrite.StepID, min(write.PurgeStepWrite.Slot, maxSlot))
			}
		case write.PutLockTick != nil:
			// The World runs no lock ticks, so nothing reads the record.
		default:
			err = errors.New("workflow/postgres: a session wrote a record the World does not know")
		}
		if err != nil {
			return err
		}
	}
	appendBatch(batch, tokens)
	for runID := range woken {
		batch.Queue(s.w.q(`UPDATE workflow.workflow_runs SET wake_pending = true WHERE id = $1 AND NOT wake_pending`), runID)
	}
	s.pending = batch
	return nil
}

// wakes reports whether an event leaves its run something to deliver. Such
// an event sets the run's wake_pending, so that startup recovery does not find
// the run parked before a flow has read the event.
func wakes(eventType worlds.EventType) bool {
	switch eventType {
	case worlds.EventTypeRunStarted, worlds.EventTypeStepCompleted, worlds.EventTypeStepFailed, worlds.EventTypeWaitCompleted, worlds.EventTypeHookReceived, worlds.EventTypeHookDisposed:
		return true
	default:
		return false
	}
}

// putRun writes a run the rules wrote, and its in-band count.
func (s *rulesStore) putRun(batch *pgx.Batch, record protocol.RunRecord) error {
	run := record.Run
	attributes := []byte("{}")
	var executionContext, startHook []byte
	var err error
	if len(run.Attributes) > 0 {
		if attributes, err = json.Marshal(run.Attributes); err != nil {
			return err
		}
	}
	if len(run.ExecutionContext) > 0 {
		if executionContext, err = encodeColumn(run.ExecutionContext); err != nil {
			return err
		}
	}
	if run.StartHook != nil {
		if startHook, err = encodeColumn(run.StartHook); err != nil {
			return err
		}
	}
	s.lock(batch, lockOfRun, string(run.RunID))
	batch.Queue(s.w.q(`INSERT INTO workflow.workflow_runs AS r (id, name, status, attributes, deployment_id, encryption_public_key, execution_context_cbor, spec_version, created_at, updated_at, started_at, completed_at, expired_at, error_code, start_hook_cbor, input_cbor, output_cbor, error_cbor, job_prefix, app_prefix)
		VALUES ($1, $2, $3::text::workflow.status, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20)
		ON CONFLICT (id) DO UPDATE SET name = excluded.name, status = excluded.status, attributes = excluded.attributes, deployment_id = excluded.deployment_id,
			encryption_public_key = excluded.encryption_public_key, execution_context_cbor = coalesce(excluded.execution_context_cbor, r.execution_context_cbor), spec_version = excluded.spec_version,
			created_at = excluded.created_at, updated_at = excluded.updated_at, started_at = excluded.started_at, completed_at = excluded.completed_at, expired_at = excluded.expired_at,
			error_code = excluded.error_code, start_hook_cbor = excluded.start_hook_cbor,
			input_cbor = coalesce(excluded.input_cbor, r.input_cbor), output_cbor = coalesce(excluded.output_cbor, r.output_cbor), error_cbor = coalesce(excluded.error_cbor, r.error_cbor)`),
		run.RunID, run.WorkflowName, string(run.Status), attributes, run.DeploymentID, nullable(run.EncryptionPublicKey), executionContext, strconv.FormatUint(uint64(run.SpecVersion), 10),
		timeOf(run.CreatedAt), timeOf(run.UpdatedAt), optionalTime(run.StartedAt), optionalTime(run.CompletedAt), optionalTime(run.ExpiredAt), nullable(run.ErrorCode), startHook,
		encodePayload(run.Input), encodePayload(run.Output), encodePayload(run.Error), s.w.jobPrefix, s.w.appPrefix)
	batch.Queue(s.w.q(`INSERT INTO workflow.workflow_event_slots (run_id, seq_in_band) VALUES ($1, $2) ON CONFLICT (run_id) DO UPDATE SET seq_in_band = excluded.seq_in_band`),
		run.RunID, int64(min(record.SeqInBand, math.MaxInt32)))
	if worlds.Status(run.Status).Terminal() {
		notify(s.tx, channelRuns, string(run.RunID))
	}
	return nil
}

// putStep writes a step the rules wrote.
func (s *rulesStore) putStep(batch *pgx.Batch, step protocol.Step) {
	s.lock(batch, lockOfRun, string(step.RunID))
	batch.Queue(s.w.q(`INSERT INTO workflow.workflow_steps AS s (run_id, step_id, step_name, status, input_cbor, output_cbor, error_cbor, attempt, started_at, completed_at, created_at, updated_at, retry_after, spec_version)
		VALUES ($1, $2, $3, $4::text::workflow.step_status, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
		ON CONFLICT (step_id) DO UPDATE SET run_id = excluded.run_id, step_name = excluded.step_name, status = excluded.status,
			input_cbor = coalesce(excluded.input_cbor, s.input_cbor), output_cbor = coalesce(excluded.output_cbor, s.output_cbor), error_cbor = coalesce(excluded.error_cbor, s.error_cbor),
			attempt = excluded.attempt, started_at = excluded.started_at, completed_at = excluded.completed_at, created_at = excluded.created_at,
			updated_at = excluded.updated_at, retry_after = excluded.retry_after, spec_version = excluded.spec_version`),
		step.RunID, step.StepID, step.StepName, string(step.Status), encodePayload(step.Input), encodePayload(step.Output), encodePayload(step.Error), int64(step.Attempt),
		optionalTime(step.StartedAt), optionalTime(step.CompletedAt), timeOf(step.CreatedAt), timeOf(step.UpdatedAt), optionalTime(step.RetryAfter), int64(step.SpecVersion))
}

// putHook writes a hook the rules wrote.
func (s *rulesStore) putHook(batch *pgx.Batch, hook protocol.Hook) error {
	s.hookRuns[hook.HookID] = hook.RunID
	var resume, claimed []byte
	var err error
	if hook.ResumeContext != nil {
		if resume, err = encodeColumn(hook.ResumeContext); err != nil {
			return err
		}
	}
	if hook.ClaimedFrom != nil {
		if claimed, err = encodeColumn(hook.ClaimedFrom); err != nil {
			return err
		}
	}
	s.lock(batch, lockOfRun, string(hook.RunID))
	s.lock(batch, lockOfHook, string(hook.HookID))
	batch.Queue(s.w.q(`INSERT INTO workflow.workflow_hooks AS h (hook_id, run_id, token, owner_id, project_id, environment, resume_context, metadata_cbor, is_webhook, is_system, created_at, token_retention_until, claimed_from, spec_version)
		VALUES ($1, $2, $3, '', '', '', $4, $5, $6, $7, $8, $9, $10, $11)
		ON CONFLICT (hook_id) DO UPDATE SET run_id = excluded.run_id, token = excluded.token, resume_context = excluded.resume_context,
			metadata_cbor = coalesce(excluded.metadata_cbor, h.metadata_cbor), is_webhook = excluded.is_webhook, is_system = excluded.is_system, created_at = excluded.created_at,
			token_retention_until = excluded.token_retention_until, claimed_from = excluded.claimed_from, spec_version = excluded.spec_version`),
		hook.HookID, hook.RunID, hook.Token, resume, encodePayload(hook.Metadata), hook.IsWebhook, hook.IsSystem, timeOf(hook.CreatedAt), optionalTime(hook.TokenRetentionUntil), claimed, int64(hook.SpecVersion))
	return nil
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
// it again. Lock keys and rate limit keys stay. The run's row is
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
	for _, table := range []string{"workflow_steps", "workflow_hooks", "workflow_waits", "workflow_events", "workflow_event_slots", "workflow_stream_chunks", "workflow_stream_writers", "workflow_lock_calls", "workflow_start_hook_admissions", "workflow_runs"} {
		column := "run_id"
		if table == "workflow_runs" {
			column = "id"
		}
		batch.Queue(s.w.q(`DELETE FROM workflow.`+table+` WHERE `+column+` = $1`), runID)
	}
	return s.send(ctx, batch)
}

// purgeStepWrite deletes what a step still running when its run's data was
// deleted wrote since: its output and error, and the payload of its event in
// slot.
func (s *rulesStore) purgeStepWrite(ctx context.Context, runID worlds.RunID, stepID protocol.StepID, slot uint64) error {
	if _, err := s.tx.Exec(ctx, s.w.q(`UPDATE workflow.workflow_steps SET output_cbor = NULL, error_cbor = NULL WHERE run_id = $1 AND step_id = $2`), runID, stepID); err != nil {
		return err
	}
	rows, err := s.tx.Query(ctx, s.w.q(`SELECT `+eventColumns+` FROM workflow.workflow_events WHERE run_id = $1 AND id = $2`), runID, worlds.EventIDForSlot(slot))
	if err != nil {
		return err
	}
	events, err := collect(rows, scanEvent)
	if err != nil {
		return err
	}
	return s.w.scrubEvents(ctx, s.tx, events)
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

// readPlan is how a read is answered: the record of kind and key it locks,
// none for kind zero, then the query whose rows scan turns into the
// record.
type readPlan struct {
	kind  byte
	key   string
	query string
	args  []any
	scan  func(pgx.Rows) (protocol.RulesRecord, error)
}

// resumeEvent names the hook_received of a resume.
type resumeEvent struct {
	runID   worlds.RunID
	eventID worlds.EventID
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

func scanStepRecord(row pgx.Rows) (protocol.RulesRecord, error) {
	step, err := scanStepRow(row)
	return protocol.RulesRecord{Step: &protocol.RulesRecordStep{Step: step}}, err
}

func scanWait(row pgx.Row) (worlds.Wait, error) {
	var wait worlds.Wait
	err := row.Scan(&wait.WaitID, &wait.RunID, &wait.Status, &wait.ResumeAt, &wait.CompletedAt, &wait.CreatedAt, &wait.UpdatedAt, &wait.SpecVersion)
	return wait, err
}

// scanLockKeyState reads a lock key's state. A jsonb object keeps no order,
// so its entries take their places in the queue's.
func scanLockKeyState(row pgx.Row, key string) (worlds.LockKeyState, error) {
	var raw string
	if err := row.Scan(&raw); err != nil {
		return worlds.LockKeyState{}, err
	}
	var state worlds.LockKeyState
	if err := json.Unmarshal([]byte(raw), &state); err != nil {
		return worlds.LockKeyState{}, fmt.Errorf("workflow/postgres: lock key %q: %w", key, err)
	}
	slices.SortFunc(state.Entries, func(a, b worlds.LockEntry) int {
		return cmp.Or(cmp.Compare(a.Seq, b.Seq), cmp.Compare(worlds.LockEntryID(a.RunID, a.CorrelationID), worlds.LockEntryID(b.RunID, b.CorrelationID)))
	})
	return state, nil
}

// forceClaimedBy returns the hook that took a disposed hook's token, from
// its hook_disposed's data, keeping only its run and hook IDs.
func forceClaimedBy(payload []byte) (*protocol.HookForceClaim, error) {
	var disposed protocol.HookDisposedData
	if err := decodeColumn(payload, &disposed); err != nil {
		return nil, err
	}
	if claim := disposed.ForceClaimedBy; claim != nil {
		return &protocol.HookForceClaim{RunID: claim.RunID, HookID: claim.HookID}, nil
	}
	return nil, nil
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

func timeOf(ms protocol.Timestamp) time.Time { return time.UnixMilli(int64(ms)).UTC() }

func timestamp(t time.Time) protocol.Timestamp { return protocol.Timestamp(t.UnixMilli()) }

func optionalTimestamp(t *time.Time) *protocol.Timestamp {
	if t == nil {
		return nil
	}
	return new(timestamp(*t))
}

func optionalTime(ms *protocol.Timestamp) *time.Time {
	if ms == nil {
		return nil
	}
	return new(timeOf(*ms))
}
