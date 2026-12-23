package postgresworld

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/fxamacker/cbor/v2"
	"github.com/jackc/pgx/v5"
)

// startHookDecisionAge is how long a start hook candidate's decision is kept:
// an hour past the age at which every attempt for the candidate is refused
// anyway.
const startHookDecisionAge = worlds.StartHookCandidateMaxAge + time.Hour

// startHookDecisionBatch is the most lapsed decisions one admission deletes,
// so no admission pays for a backlog.
const startHookDecisionBatch = 100

// errAdmissionRetry restarts a run's creation that another write for the
// same run or token overtook.
var errAdmissionRetry = errors.New("workflow/postgres: run was decided by another write while being created")

func (w *World) EventsCreateRun(ctx context.Context, input worlds.EventRunCreatedRequest) (worlds.EventResult, error) {
	if err := ctx.Err(); err != nil {
		return worlds.EventResult{}, err
	}
	if input.RunID == "" {
		return worlds.EventResult{}, worlds.ErrEventInvalid
	}
	if err := worlds.CheckRunCreation(input, w.now()); err != nil {
		return worlds.EventResult{}, err
	}
	payload, err := worlds.RunCreatedData(input)
	if err != nil {
		return worlds.EventResult{}, err
	}
	data, err := worlds.EncodeEventData(worlds.EventTypeRunCreated, payload)
	if err != nil {
		return worlds.EventResult{}, err
	}
	attributes := input.Attributes
	if attributes == nil {
		attributes = map[string]string{}
	}
	encodedAttributes, err := json.Marshal(attributes)
	if err != nil {
		return worlds.EventResult{}, err
	}
	var executionContext []byte
	if len(input.ExecutionContext) > 0 {
		if executionContext, err = encodeJSONValue(input.ExecutionContext); err != nil {
			return worlds.EventResult{}, err
		}
	}
	var startHook []byte
	if echo := worlds.RunEchoStartHook(payload); echo != nil {
		if startHook, err = cborEncoding.Marshal(echo); err != nil {
			return worlds.EventResult{}, err
		}
	}
	// A run is created at the newest spec version the World's
	// capabilities allow.
	specVersion := cmp.Or(input.SpecVersion, worlds.MintedSpecVersion(w.Capabilities()))
	for attempt := 1; ; attempt++ {
		at := w.now()
		// A candidate's decision, the start hook, and the run commit
		// together. A refusal commits too, and is returned once it has.
		var repeat *worlds.EventResult
		var refusal error
		err = w.inTx(ctx, func(tx pgx.Tx) error {
			repeat, refusal = nil, nil
			if input.StartHook != nil {
				admitted, err := w.admitStartHook(ctx, tx, input, at)
				if err != nil {
					return err
				}
				if !admitted.created {
					repeat, refusal = admitted.repeat, admitted.refusal
					return nil
				}
			}
			// A run retention deleted is not created again: its queued
			// start may outlive it.
			if swept, err := w.runSwept(ctx, tx, input.RunID); err != nil || swept {
				return cmp.Or(err, worlds.ErrRunNotFound)
			}
			tag, err := tx.Exec(ctx, w.q(`INSERT INTO workflow.workflow_runs (id, name, status, attributes, deployment_id, encryption_public_key, execution_context_cbor, spec_version, created_at, updated_at, start_hook_cbor)
				VALUES ($1, $2, 'pending', $3, $4, $5, $6, $7, $8, $8, $9) ON CONFLICT (id) DO NOTHING`),
				input.RunID, input.WorkflowName, encodedAttributes, input.DeploymentID, nullable(input.EncryptionPublicKey), executionContext, specVersion, at, startHook)
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				if input.StartHook != nil {
					// The run was created since its candidate was admitted.
					return errAdmissionRetry
				}
				repeat, err = w.existingRun(ctx, tx, input)
				return err
			}
			// run_created takes the first position, which counts as in-band.
			if _, err := tx.Exec(ctx, w.q(`INSERT INTO workflow.workflow_events (run_id, id, type, payload_cbor, created_at, spec_version) VALUES ($1, $2, $3, $4, $5, $6)`),
				input.RunID, worlds.EventIDForSlot(1), worlds.EventTypeRunCreated, data, at, specVersion); err != nil {
				return err
			}
			_, err = tx.Exec(ctx, w.q(`INSERT INTO workflow.workflow_event_slots (run_id, seq_in_band) VALUES ($1, 1)`), input.RunID)
			return err
		})
		if errors.Is(err, errAdmissionRetry) && attempt < claimAttempts {
			continue
		}
		switch {
		case err != nil:
			return worlds.EventResult{}, err
		case refusal != nil:
			return worlds.EventResult{}, refusal
		case repeat != nil:
			return *repeat, nil
		}
		return worlds.EventResult{EventID: worlds.EventIDForSlot(1), EventType: worlds.EventTypeRunCreated, CreatedAt: at, Allocated: 1}, nil
	}
}

// existingRun answers a creation of a run that exists: the run_created of
// the accepted start it repeats, or the error it is refused with.
func (w *World) existingRun(ctx context.Context, tx pgx.Tx, input worlds.EventRunCreatedRequest) (*worlds.EventResult, error) {
	created, err := scanEvent(tx.QueryRow(ctx, w.q(`SELECT `+eventColumns+` FROM workflow.workflow_events WHERE run_id = $1 AND id = $2`), input.RunID, worlds.EventIDForSlot(1)))
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	if err := worlds.ExistingRunRefusal(created.Data, input); err != nil {
		return nil, err
	}
	return &worlds.EventResult{EventID: created.EventID, EventType: created.EventType, CreatedAt: created.CreatedAt}, nil
}

// startHookAdmission is what admitStartHook decided. created is set for a
// candidate accepted now, whose start hook is written and whose run the caller
// creates. repeat is the run_created of a candidate accepted before. refusal
// is the error of a rejected one, which the caller returns once the
// transaction that recorded it has committed.
type startHookAdmission struct {
	created bool
	repeat  *worlds.EventResult
	refusal error
}

// admitStartHook decides a start hook candidate in the transaction that
// creates its run, so its decision, its hook, and its run commit together. A
// recorded decision is permanent and answers every later attempt. A new
// candidate is accepted when no other run holds its token, which writes its
// start hook and its decision. Otherwise it is rejected, which writes the
// decision naming the holder.
func (w *World) admitStartHook(ctx context.Context, tx pgx.Tx, input worlds.EventRunCreatedRequest, at time.Time) (startHookAdmission, error) {
	start := input.StartHook
	if start.Token == "" {
		return startHookAdmission{}, worlds.ErrEventInvalid
	}
	if decided, admission, err := w.decidedStartHook(ctx, tx, input); err != nil || decided {
		return admission, err
	}
	if worlds.StartHookCandidateExpired(input.RunID, at) {
		return startHookAdmission{}, worlds.ErrStartHookRejected
	}
	if start.TokenRetentionUntil != nil && start.TokenRetentionUntil.After(at.Add(w.hookRetentionLimit)) {
		return startHookAdmission{}, fmt.Errorf("%w: hook retention cannot exceed %s in the Postgres World", worlds.ErrStartHookRejected, w.hookRetentionLimit)
	}
	// A run that exists was created without this candidate's decision.
	if err := w.runExistsIn(ctx, tx, input.RunID); err == nil {
		repeat, err := w.existingRun(ctx, tx, input)
		return startHookAdmission{repeat: repeat}, err
	} else if !errors.Is(err, worlds.ErrRunNotFound) {
		return startHookAdmission{}, err
	}
	// Decisions past every candidate's window decide nothing. Rows another
	// admission is deleting are left to it.
	if _, err := tx.Exec(ctx, w.q(`DELETE FROM workflow.workflow_start_hook_admissions WHERE run_id IN (
			SELECT run_id FROM workflow.workflow_start_hook_admissions WHERE created_at < $1 LIMIT $2 FOR UPDATE SKIP LOCKED)`),
		at.Add(-startHookDecisionAge), startHookDecisionBatch); err != nil {
		return startHookAdmission{}, err
	}
	holder, err := w.lockToken(ctx, tx, start.Token, at)
	if err != nil {
		return startHookAdmission{}, err
	}
	owner := holder.runID
	if holder.hookID == "" {
		// metadata_slot 1 joins run_created, which holds the hook's metadata.
		// The other copy of this candidate inserts the same hook as well as
		// the same claim, so any conflict is left to the checks below.
		resume := encodeResumeContext(input.HookResumeContext())
		tag, err := tx.Exec(ctx, w.q(`INSERT INTO workflow.workflow_hooks (hook_id, run_id, resume_context, token, claims_token, metadata_slot, is_webhook, created_at, token_retention_until, spec_version)
			VALUES ($1, $2, $3, $4, true, 1, false, $5, $6, $7)
			ON CONFLICT DO NOTHING`), worlds.StartHookID(input.RunID), input.RunID, resume, start.Token, at, start.TokenRetentionUntil, worlds.SpecVersion)
		if err != nil {
			return startHookAdmission{}, err
		}
		if tag.RowsAffected() == 1 {
			if recorded, err := w.recordStartHookDecision(ctx, tx, input, "accepted", "", at); err != nil {
				return startHookAdmission{}, err
			} else if !recorded {
				// A refusal recorded first wins, and this hook is rolled back.
				return startHookAdmission{}, errAdmissionRetry
			}
			return startHookAdmission{created: true}, nil
		}
		// Another claim committed first: the other copy of this candidate,
		// whose decision is now recorded, or another run.
		if decided, admission, err := w.decidedStartHook(ctx, tx, input); err != nil || decided {
			return admission, err
		}
		err = tx.QueryRow(ctx, w.q(`SELECT run_id FROM workflow.workflow_hooks WHERE token = $1 AND claims_token AND run_id <> $2`), start.Token, input.RunID).Scan(&owner)
		if errors.Is(err, pgx.ErrNoRows) {
			// The token changed owner meanwhile.
			return startHookAdmission{}, errAdmissionRetry
		}
		if err != nil {
			return startHookAdmission{}, err
		}
	}
	if recorded, err := w.recordStartHookDecision(ctx, tx, input, "rejected", owner, at); err != nil {
		return startHookAdmission{}, err
	} else if !recorded {
		// The other copy of this candidate decided first, and its decision
		// answers this attempt.
		decided, admission, err := w.decidedStartHook(ctx, tx, input)
		if err == nil && !decided {
			err = errAdmissionRetry
		}
		return admission, err
	}
	return startHookAdmission{refusal: worlds.StartHookDecision{Token: start.Token, ConflictingRunID: owner}.Err()}, nil
}

// decidedStartHook answers a candidate from its recorded decision, and
// reports whether there is one: an accepted candidate with its run_created,
// and a rejected one with its refusal. A candidate decided for another token
// is refused with ErrStartHookRejected.
func (w *World) decidedStartHook(ctx context.Context, tx pgx.Tx, input worlds.EventRunCreatedRequest) (bool, startHookAdmission, error) {
	var decision, conflicting, token string
	err := tx.QueryRow(ctx, w.q(`SELECT decision, coalesce(conflicting_run_id, ''), token FROM workflow.workflow_start_hook_admissions WHERE run_id = $1`), input.RunID).Scan(&decision, &conflicting, &token)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, startHookAdmission{}, nil
	}
	if err != nil {
		return false, startHookAdmission{}, err
	}
	if token != input.StartHook.Token {
		return true, startHookAdmission{}, fmt.Errorf("%w: run %s was already admitted with a different start hook token", worlds.ErrStartHookRejected, input.RunID)
	}
	if decision == "rejected" {
		return true, startHookAdmission{refusal: worlds.StartHookRejectionRefusal(input, worlds.StartHookDecision{Token: token, ConflictingRunID: worlds.RunID(conflicting)})}, nil
	}
	if err := w.runExistsIn(ctx, tx, input.RunID); err != nil {
		return true, startHookAdmission{}, err
	}
	repeat, err := w.existingRun(ctx, tx, input)
	return true, startHookAdmission{repeat: repeat}, err
}

// recordStartHookDecision records a candidate's decision, and reports
// whether it did: a decision recorded before stays.
func (w *World) recordStartHookDecision(ctx context.Context, tx pgx.Tx, input worlds.EventRunCreatedRequest, decision string, conflicting worlds.RunID, at time.Time) (bool, error) {
	tag, err := tx.Exec(ctx, w.q(`INSERT INTO workflow.workflow_start_hook_admissions (run_id, token, decision, conflicting_run_id, created_at) VALUES ($1, $2, $3, $4, $5) ON CONFLICT (run_id) DO NOTHING`),
		input.RunID, input.StartHook.Token, decision, nullable(string(conflicting)), at)
	return tag.RowsAffected() == 1, err
}

// runExistsIn returns ErrRunNotFound unless tx sees the run.
func (w *World) runExistsIn(ctx context.Context, tx pgx.Tx, runID worlds.RunID) error {
	var exists bool
	if err := tx.QueryRow(ctx, w.q(`SELECT EXISTS (SELECT 1 FROM workflow.workflow_runs WHERE id = $1)`), runID).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		return worlds.ErrRunNotFound
	}
	return nil
}

func (w *World) EventsCreate(ctx context.Context, input worlds.EventsCreateParams) (worlds.EventResult, error) {
	if input.Event.EventType == worlds.EventTypeHookCreated {
		return w.createHook(ctx, input)
	}
	if err := ctx.Err(); err != nil {
		return worlds.EventResult{}, err
	}
	if !validEvent(input.Event) {
		return worlds.EventResult{}, worlds.ErrEventInvalid
	}
	if input.Event.EventType == worlds.EventTypeRunStarted {
		// A first delivery's run_started creates a run whose run_created never
		// landed, and is stored without the creation it carries.
		if err := worlds.CreateRunForStart(ctx, w, input.RunID, input.Event); err != nil {
			return worlds.EventResult{}, err
		}
		input.Event.Data = nil
	}
	var result worlds.EventResult
	// refusal is a lock write's refusal that commits the key's state.
	var refusal error
	err := w.inTx(ctx, func(tx pgx.Tx) error {
		refusal = nil
		value := input.Event
		a, err := w.lockRun(ctx, tx, input.RunID)
		if err != nil {
			return err
		}
		if err := a.fence(input.InBand, input.ExpectedSeqInBand); err != nil {
			return err
		}
		if err := worlds.CheckResumeDigest(input.Event, input.ResumePayloadDigest); err != nil {
			return err
		}
		// A resume is stored with its payload's digest, which a caller may
		// leave out.
		resumeID, digest := "", ""
		if input.Event.EventType == worlds.EventTypeHookReceived && input.ResumeID != "" {
			resumeID = input.ResumeID
			digest = cmp.Or(input.ResumePayloadDigest, worlds.ResumeDigest(worlds.DecodeHookReceived(input.Event.Data)))
		}
		replay, err := a.resumed(ctx, input.Event, resumeID, digest)
		if err != nil {
			return err
		}
		if replay == nil && resumeID != "" {
			// A resume that committed stays accepted after its run ends. A
			// new one finds the run finished before it looks for its hook,
			// which went with the run.
			if err := worlds.FinishedRunHookRefusal(a.run.Status, input.Event); err != nil {
				return err
			}
		}
		if replay == nil {
			if replay, err = a.admit(ctx, input.Event); err != nil {
				return err
			}
		}
		delta, err := a.delta(ctx, input)
		if err != nil {
			return err
		}
		if replay != nil {
			result = *replay
			result.Events = delta
			return nil
		}
		if callEvent(value.EventType) {
			// A rate limit or lock write commits what it decided in place
			// of the request.
			value, err = a.decideCall(ctx, value)
			if committed, ok := errors.AsType[commitRefusal](err); ok {
				refusal = committed.err
				return nil
			}
			if err != nil {
				return err
			}
		}
		event, err := a.append(ctx, value)
		if err != nil {
			return err
		}
		if resumeID != "" {
			if _, err := tx.Exec(ctx, w.q(`UPDATE workflow.workflow_events SET resume_id = $3, resume_payload_digest = $4 WHERE run_id = $1 AND id = $2`),
				event.RunID, event.EventID, resumeID, digest); err != nil {
				return err
			}
			event.ResumeID = resumeID
		}
		a.advance(input.InBand, 1)
		if result, err = a.result(ctx, event, true); err != nil {
			return err
		}
		result.Events = delta
		if err := a.flush(ctx); err != nil {
			return err
		}
		return a.answer(ctx, &result, value.CorrelationID)
	})
	if err != nil {
		return worlds.EventResult{}, err
	}
	if refusal != nil {
		return worlds.EventResult{}, refusal
	}
	return result, nil
}

// EventsCreateBatch appends a batch's events in one transaction. Each event
// is admitted against the log as the earlier events of the batch left it,
// before it is inserted, so a refused event appends nothing and the others
// are still appended.
func (w *World) EventsCreateBatch(ctx context.Context, input worlds.EventsCreateBatchParams) (worlds.EventBatchResult, error) {
	if err := ctx.Err(); err != nil {
		return worlds.EventBatchResult{}, err
	}
	for _, value := range input.Events {
		if !validEvent(value) || value.EventType == worlds.EventTypeHookCreated || !batchable(value.EventType) {
			return worlds.EventBatchResult{}, worlds.ErrEventInvalid
		}
	}
	var result worlds.EventBatchResult
	err := w.inTx(ctx, func(tx pgx.Tx) error {
		result = worlds.EventBatchResult{Results: make([]worlds.EventBatchItemResult, len(input.Events))}
		a, err := w.lockRun(ctx, tx, input.RunID)
		if err != nil {
			return err
		}
		if err := a.fence(input.InBand, input.ExpectedSeqInBand); err != nil {
			return err
		}
		if input.EventCount != nil {
			if result.Events, err = a.delta(ctx, worlds.EventsCreateParams{EventCount: input.EventCount}); err != nil {
				return err
			}
		}
		refused := map[string]bool{}
		// barred is set once an in-band batch has an outcome refused: every
		// later item is refused too.
		barred := false
		for index, value := range input.Events {
			item := &result.Results[index]
			if barred {
				item.Err = fmt.Errorf("%w: an earlier outcome of the batch was refused", worlds.ErrStepNotStartable)
				continue
			}
			if value.CorrelationID != "" && refused[value.CorrelationID] {
				item.Err = fmt.Errorf("%w: an earlier event of %s was refused", worlds.ErrStepNotStartable, value.CorrelationID)
				barred = a.inBand && batchOutcome(value.EventType)
				continue
			}
			replay, err := a.admit(ctx, value)
			if err != nil && !worlds.IsEventRefusal(err) {
				return err
			}
			if err == nil && replay != nil {
				err = fmt.Errorf("%w: batch repeats %s %s", worlds.ErrEntityConflict, value.EventType, value.CorrelationID)
			}
			if err == nil && callEvent(value.EventType) {
				// A rate limit write commits what it decided in place of
				// the request.
				if value, err = a.decideCall(ctx, value); err != nil && !worlds.IsEventRefusal(err) {
					return err
				}
			}
			if err != nil {
				item.Err = err
				refused[value.CorrelationID] = value.CorrelationID != ""
				barred = a.inBand && batchOutcome(value.EventType)
				continue
			}
			event, err := a.append(ctx, value)
			if err != nil {
				return err
			}
			if item.EventResult, err = a.result(ctx, event, true); err != nil {
				return err
			}
			result.Allocated++
		}
		a.advance(input.InBand, result.Allocated)
		if err := a.flush(ctx); err != nil {
			return err
		}
		for index := range result.Results {
			if item := &result.Results[index]; item.Err == nil {
				if err := a.answer(ctx, &item.EventResult, input.Events[index].CorrelationID); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return worlds.EventBatchResult{}, err
	}
	return result, nil
}

func (w *World) EventsGet(ctx context.Context, input worlds.EventsGetParams) (worlds.Event, error) {
	if _, err := worlds.EventSlot(input.EventID); err == nil {
		event, err := scanEvent(w.pool.QueryRow(ctx, w.q(`SELECT `+eventColumns+` FROM workflow.workflow_events WHERE run_id = $1 AND id = $2`), input.RunID, input.EventID))
		if err == nil {
			resolve := input.ResolveData
			if expired, err := w.runDataExpired(ctx, input.RunID); err != nil {
				return worlds.Event{}, err
			} else if expired {
				resolve = worlds.EventsResolveDataNone
			}
			event.Data = worlds.ResolveEventData(event.EventType, event.Data, resolve)
			return event, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return worlds.Event{}, err
		}
	}
	if err := w.runExists(ctx, input.RunID); err != nil {
		return worlds.Event{}, err
	}
	return worlds.Event{}, worlds.ErrEventNotFound
}

func (w *World) runExists(ctx context.Context, runID worlds.RunID) error {
	var exists bool
	if err := w.pool.QueryRow(ctx, w.q(`SELECT EXISTS (SELECT 1 FROM workflow.workflow_runs WHERE id = $1)`), runID).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		return worlds.ErrRunNotFound
	}
	return nil
}

// EventsList reads the run's counters before its page, so the page covers
// every position the snapshot counts.
func (w *World) EventsList(ctx context.Context, input worlds.EventsListParams) (worlds.EventsListResponse, error) {
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderAscending, worlds.DefaultMaxEventsPerRun)
	var inBandCount int64
	var last *string
	err := w.pool.QueryRow(ctx, w.q(`SELECT s.seq_in_band, (SELECT max(e.id) FROM workflow.workflow_events e WHERE e.run_id = s.run_id)
		FROM workflow.workflow_event_slots s WHERE s.run_id = $1`), input.RunID).Scan(&inBandCount, &last)
	if errors.Is(err, pgx.ErrNoRows) {
		// A missing run has no events and no snapshot.
		return worlds.EventsListResponse{PaginatedResponse: worlds.PaginatedResponse[worlds.Event]{Data: []worlds.Event{}}}, nil
	}
	if err != nil {
		return worlds.EventsListResponse{}, err
	}
	page, err := w.listEvents(ctx, input.RunID, nil, input.Pagination, input.ResolveData)
	if err != nil {
		return worlds.EventsListResponse{}, err
	}
	return worlds.EventsListResponse{PaginatedResponse: page, Snapshot: worlds.EventLogSnapshot{Seq: int(slotOf(last)), SeqInBand: int(inBandCount)}}, nil
}

func (w *World) EventsListByCorrelationID(ctx context.Context, input worlds.EventsListByCorrelationIDParams) (worlds.PaginatedResponse[worlds.Event], error) {
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderAscending, 100)
	return w.listEvents(ctx, input.RunID, &input.CorrelationID, input.Pagination, input.ResolveData)
}

// listEvents pages a run's events by slot. The cursor is the last returned
// event ID in either direction.
func (w *World) listEvents(ctx context.Context, runID worlds.RunID, correlationID *string, pagination worlds.PaginationOptions, resolve worlds.EventsResolveData) (worlds.PaginatedResponse[worlds.Event], error) {
	var q query
	q.where("run_id = " + q.arg(runID))
	if correlationID != nil {
		q.where("coalesce(correlation_id, '') = " + q.arg(*correlationID))
	}
	descending := pagination.SortOrder == worlds.SortOrderDescending
	if pagination.Cursor != "" {
		slot, err := worlds.EventSlot(worlds.EventID(pagination.Cursor))
		if err != nil {
			return worlds.PaginatedResponse[worlds.Event]{}, errInvalidCursor
		}
		if descending {
			q.where("id < " + q.arg(worlds.EventIDForSlot(slot)))
		} else {
			q.where("id > " + q.arg(worlds.EventIDForSlot(slot)))
		}
	}
	sql := `SELECT ` + eventColumns + ` FROM workflow.workflow_events` + q.clause() + " ORDER BY id"
	if descending {
		sql += " DESC"
	}
	rows, err := w.pool.Query(ctx, w.q(sql+q.limit(pagination.Limit)), q.args...)
	if err != nil {
		return worlds.PaginatedResponse[worlds.Event]{}, err
	}
	events, err := collect(rows, scanEvent)
	if err != nil {
		return worlds.PaginatedResponse[worlds.Event]{}, err
	}
	if expired, err := w.runDataExpired(ctx, runID); err != nil {
		return worlds.PaginatedResponse[worlds.Event]{}, err
	} else if expired {
		resolve = worlds.EventsResolveDataNone
	}
	events = worlds.ResolveEvents(events, resolve)
	// A missing run has no events. The last page's cursor resumes after its
	// last event.
	page := worlds.PaginatedResponse[worlds.Event]{Data: events}
	if pagination.Limit > 0 && len(events) > pagination.Limit {
		page.Data, page.HasMore = events[:pagination.Limit], true
	}
	if len(page.Data) > 0 {
		page.Cursor = string(page.Data[len(page.Data)-1].EventID)
	}
	return page, nil
}

// appender appends events to one run inside a transaction holding that run's
// row and event slot locks. Admission reads see the transaction's own
// earlier appends, so a batch is admitted against its in-progress state.
type appender struct {
	w           *World
	tx          pgx.Tx
	run         worlds.Run
	count       uint64
	inBandCount int
	wasTerminal bool
	// inBand reports that the write passed the in-band fence, so its events
	// take their OccurredAt as their creation time.
	inBand bool
	// resultSlot is the run's run_completed or run_failed slot, and
	// errorCode its run_failed's code, which flush writes.
	resultSlot *int64
	errorCode  *string
	// handoffs and tick are the lock handoffs and tick of the event being
	// appended, which its result carries.
	handoffs []worlds.LockHandoff
	tick     *worlds.LockTickRef
}

// admit applies the transition rules. An event that repeats a creation the
// log holds is refused with ErrEntityConflict. It returns a non-nil result,
// holding no event, for a run_started of a run that started before, which
// appends nothing.
func (a *appender) admit(ctx context.Context, event worlds.EventsCreateRequest) (*worlds.EventResult, error) {
	// A run of a newer spec version is a newer release's, and is refused.
	if err := worlds.CheckRunSpecVersion(a.run.RunID, a.run.SpecVersion); err != nil {
		return nil, err
	}
	if callEvent(event.EventType) || event.EventType == worlds.EventTypeRateFailed || event.EventType == worlds.EventTypeLockFailed {
		return nil, a.checkCall(ctx, event)
	}
	var step *worlds.Step
	switch event.EventType {
	case worlds.EventTypeStepCreated, worlds.EventTypeStepStarted, worlds.EventTypeStepCompleted, worlds.EventTypeStepFailed, worlds.EventTypeStepRetrying:
		found, err := a.w.getStep(ctx, a.tx, a.run.RunID, worlds.StepID(event.CorrelationID))
		if err != nil && !errors.Is(err, worlds.ErrStepNotFound) {
			return nil, err
		}
		if err == nil {
			step = &found
		}
	}
	if a.run.Status.Terminal() {
		if err := worlds.FinishedRunRefusal(a.run.Status, event); err != nil {
			return nil, err
		}
	}
	if err := worlds.CheckWaitCompletion(event, a.inBand, a.run.SpecVersion); err != nil {
		return nil, err
	}
	switch event.EventType {
	case worlds.EventTypeRunStarted:
		if a.run.Status == worlds.StatusRunning {
			// A run that started before is not started again.
			return &worlds.EventResult{}, nil
		}
	case worlds.EventTypeStepCreated, worlds.EventTypeStepStarted, worlds.EventTypeStepCompleted, worlds.EventTypeStepFailed, worlds.EventTypeStepRetrying:
		// A step is created once, and its other events need it unfinished.
		// A started step may be started again, and each start records a new
		// attempt.
		var status worlds.Status
		var retryAfter *time.Time
		if step != nil {
			status, retryAfter = step.Status, step.RetryAfter
		}
		if err := worlds.CheckStepEvent(event, step != nil, status, retryAfter, a.run.Status, a.w.now()); err != nil {
			return nil, err
		}
	case worlds.EventTypeWaitCreated, worlds.EventTypeWaitCompleted, worlds.EventTypeAttrSet:
		if event.EventType == worlds.EventTypeAttrSet {
			if err := worlds.CheckAttrSet(a.run.Attributes, event.Data); err != nil {
				return nil, err
			}
		}
		// A wait is created and completed once, and an attribute write of
		// the workflow is recorded once.
		if event.CorrelationID == "" || event.EventType == worlds.EventTypeAttrSet && !worlds.WorkflowAttrSet(event.Data) {
			break
		}
		if event.EventType == worlds.EventTypeWaitCompleted {
			// A wait completes once it was created.
			created, err := a.replay(ctx, worlds.EventTypeWaitCreated, event.CorrelationID, false)
			if err != nil {
				return nil, err
			}
			if created.EventID == "" {
				return nil, fmt.Errorf("%w: wait %s not found", worlds.ErrEventNotFound, event.CorrelationID)
			}
		}
		earlier, err := a.replay(ctx, event.EventType, event.CorrelationID, false)
		if err != nil {
			return nil, err
		}
		if earlier.EventID != "" {
			return nil, fmt.Errorf("%w: %s %s already recorded", worlds.ErrEntityConflict, event.EventType, event.CorrelationID)
		}

	case worlds.EventTypeHookReceived:
		hook, found, err := a.w.loadHook(ctx, a.tx, worlds.HookID(event.CorrelationID), worlds.ResolveDataNone)
		if err != nil {
			return nil, err
		}
		if !found {
			// A disposed hook is gone. One another run took over redirects
			// the delivery.
			claimed, err := a.forceClaimed(ctx, event.CorrelationID)
			if err != nil {
				return nil, err
			}
			if claimed != nil {
				return nil, claimed
			}
			return nil, &worlds.HookNotFoundError{Token: event.CorrelationID}
		}
		if hook.RunID != a.run.RunID {
			return nil, &worlds.HookNotFoundError{Token: event.CorrelationID}
		}
		owner, err := a.w.tokenOwner(ctx, a.tx, hook.Token)
		if err != nil {
			return nil, err
		}
		if owner != hook.HookID {
			return nil, &worlds.HookNotFoundError{Token: hook.Token}
		}
		if err := worlds.FinishedRunHookRefusal(a.run.Status, event); err != nil {
			return nil, err
		}

	case worlds.EventTypeHookDisposed:
		hook, found, err := a.w.loadHook(ctx, a.tx, worlds.HookID(event.CorrelationID), worlds.ResolveDataNone)
		if err != nil {
			return nil, err
		}
		// A disposed hook is gone, so disposing it again finds no hook.
		if !found || hook.RunID != a.run.RunID {
			return nil, &worlds.HookNotFoundError{Token: event.CorrelationID}
		}

	case worlds.EventTypeHookCreated:
		var created worlds.DataHookCreated
		if json.Unmarshal(event.Data, &created) != nil {
			return nil, nil
		}
		holder, err := a.w.lockToken(ctx, a.tx, created.Token, a.w.now())
		if err != nil {
			return nil, err
		}
		if holder.hookID != "" {
			return nil, &worlds.HookConflictError{Token: created.Token, RunID: holder.runID}
		}
	}
	return nil, nil
}

// forceClaimed returns the refusal of a delivery to a hook of the run that a
// forced claim of its token disposed, or nil for a hook that was not taken
// over. It names the token and the hook holding it now, the end of a chain
// of takeovers, or else the claimant the hook's hook_disposed names.
func (a *appender) forceClaimed(ctx context.Context, hookID string) (*worlds.HookForceClaimedError, error) {
	var data []byte
	err := a.tx.QueryRow(ctx, a.w.q(`SELECT payload_cbor FROM workflow.workflow_events WHERE run_id = $1 AND correlation_id = $2 AND type = $3 LIMIT 1`),
		a.run.RunID, hookID, worlds.EventTypeHookDisposed).Scan(&data)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	decoded, err := eventData(worlds.EventTypeHookDisposed, data)
	if err != nil {
		return nil, err
	}
	var disposed worlds.DataHookDisposed
	if len(decoded) == 0 || json.Unmarshal(decoded, &disposed) != nil || disposed.ForceClaimedBy == nil {
		return nil, nil
	}
	claimed := &worlds.HookForceClaimedError{Token: disposed.Token, RunID: disposed.ForceClaimedBy.RunID, HookID: disposed.ForceClaimedBy.HookID}
	if disposed.Token == "" {
		return claimed, nil
	}
	err = a.tx.QueryRow(ctx, a.w.q(`SELECT run_id, hook_id FROM workflow.workflow_hooks WHERE token = $1 AND claims_token`), disposed.Token).Scan(&claimed.RunID, &claimed.HookID)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	return claimed, nil
}

// replay finds the latest event of eventType for correlationID, or the
// earliest when latest is false. A missing event yields an empty result.
func (a *appender) replay(ctx context.Context, eventType worlds.EventType, correlationID string, latest bool) (*worlds.EventResult, error) {
	direction := "ASC"
	if latest {
		direction = "DESC"
	}
	var id worlds.EventID
	err := a.tx.QueryRow(ctx, a.w.q(`SELECT id FROM workflow.workflow_events WHERE run_id = $1 AND type = $2 AND coalesce(correlation_id, '') = $3
		ORDER BY id `+direction+` LIMIT 1`), a.run.RunID, eventType, correlationID).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return &worlds.EventResult{}, nil
	}
	if err != nil {
		return nil, err
	}
	return &worlds.EventResult{EventID: id, EventType: eventType}, nil
}

// delta returns the events selected by options from the log as it is before
// this call's append.
func (a *appender) delta(ctx context.Context, params worlds.EventsCreateParams) ([]worlds.Event, error) {
	start := a.count
	if params.EventCount != nil {
		start = uint64(min(max(*params.EventCount, 0), int(a.count)))
	} else if params.SinceCursor != "" {
		if slot, err := worlds.EventSlot(worlds.EventID(params.SinceCursor)); err == nil {
			start = min(slot, a.count)
		}
	}
	if start >= a.count {
		return nil, nil
	}
	rows, err := a.tx.Query(ctx, a.w.q(`SELECT `+eventColumns+` FROM workflow.workflow_events WHERE run_id = $1 AND id > $2 ORDER BY id`), a.run.RunID, worlds.EventIDForSlot(start))
	if err != nil {
		return nil, err
	}
	events, err := collect(rows, scanEvent)
	return worlds.ResolveEvents(events, params.ResolveData), err
}

// createdAt returns the creation time of value: its OccurredAt for an
// in-band write that sets one, and now otherwise.
func (a *appender) createdAt(value worlds.EventsCreateRequest) time.Time {
	if a.inBand && !value.OccurredAt.IsZero() {
		return value.OccurredAt.UTC().Truncate(time.Microsecond)
	}
	return a.w.now()
}

func (a *appender) append(ctx context.Context, value worlds.EventsCreateRequest) (worlds.Event, error) {
	a.count++
	event := worlds.Event{RunID: a.run.RunID, EventID: worlds.EventIDForSlot(a.count), EventType: value.EventType, CorrelationID: value.CorrelationID, Data: value.Data, CreatedAt: a.createdAt(value), SpecVersion: worlds.EventSpecVersion(value.SpecVersion)}
	if worlds.RunDataExpired(a.run, event.CreatedAt) {
		// A step still running when its run's data was deleted settles after
		// it. What it brought is deleted as it lands.
		event.Data = worlds.ScrubEventData(event.EventType, event.Data)
	}
	data, err := worlds.EncodeEventData(event.EventType, event.Data)
	if err != nil {
		return worlds.Event{}, err
	}
	// An in-band write's consumedThrough is stored with its event.
	var consumedThrough *int64
	if through := value.ConsumedThrough; a.inBand && through != nil && *through <= maxSafeInteger {
		event.ConsumedThrough = new(*through)
		consumedThrough = new(int64(*through))
	}
	if _, err := a.tx.Exec(ctx, a.w.q(`INSERT INTO workflow.workflow_events (run_id, id, type, correlation_id, payload_cbor, created_at, spec_version, consumed_through) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`),
		event.RunID, event.EventID, event.EventType, nullable(event.CorrelationID), data, event.CreatedAt, event.SpecVersion, consumedThrough); err != nil {
		return worlds.Event{}, err
	}
	return event, a.materialize(ctx, event, int64(a.count))
}

// materialize applies event, appended at slot, to the views. Payloads stay in
// the event log, and the views record the slots holding them.
func (a *appender) materialize(ctx context.Context, event worlds.Event, slot int64) (err error) {
	at := event.CreatedAt
	if !a.run.Status.Terminal() {
		defer func() {
			if a.run.Status.Terminal() && err == nil {
				// A run's lock calls end with it, freeing their slots and
				// places in queues for other runs' calls.
				var handoffs []worlds.LockHandoff
				handoffs, err = a.reclaimLocks(ctx)
				a.handoffs = append(a.handoffs, handoffs...)
			}
		}()
	}
	// The run itself changes, and is updated, only on its own events.
	switch event.EventType {
	case worlds.EventTypeRunStarted:
		a.run.UpdatedAt = at
		a.run.Status, a.run.StartedAt = worlds.StatusRunning, &at
	case worlds.EventTypeRunCompleted:
		a.run.UpdatedAt = at
		a.run.Status, a.run.CompletedAt, a.resultSlot = worlds.StatusCompleted, &at, &slot
	case worlds.EventTypeRunFailed:
		a.run.UpdatedAt = at
		a.run.Status, a.run.CompletedAt, a.resultSlot = worlds.StatusFailed, &at, &slot
		if code := worlds.RunFailedErrorCode(event.Data); code != "" {
			a.run.ErrorCode, a.errorCode = code, &code
		}
	case worlds.EventTypeRunCancelled:
		if a.run.Status != worlds.StatusCancelled {
			a.run.UpdatedAt = at
			a.run.Status, a.run.CompletedAt = worlds.StatusCancelled, &at
		}
	case worlds.EventTypeAttrSet:
		a.run.UpdatedAt = at
		var value worlds.DataAttrSet
		if json.Unmarshal(event.Data, &value) == nil {
			for _, change := range value.Changes {
				if change.Value == nil {
					delete(a.run.Attributes, change.Key)
				} else {
					a.run.Attributes[change.Key] = *change.Value
				}
			}
		}
	case worlds.EventTypeStepCreated:
		var value worlds.DataStepCreated
		_ = json.Unmarshal(event.Data, &value)
		_, err := a.tx.Exec(ctx, a.w.q(`INSERT INTO workflow.workflow_steps (run_id, step_id, step_name, status, input_slot, created_at, updated_at, spec_version)
			VALUES ($1, $2, $3, 'pending', $4, $5, $5, $6)
			ON CONFLICT (run_id, step_id) DO UPDATE SET step_name = excluded.step_name, status = excluded.status, input_slot = excluded.input_slot,
				output_slot = NULL, error_slot = NULL, attempt = 0, created_at = excluded.created_at, updated_at = excluded.updated_at,
				started_at = NULL, completed_at = NULL, retry_after = NULL, spec_version = excluded.spec_version`),
			event.RunID, event.CorrelationID, value.StepName, slot, at, event.SpecVersion)
		return err
	case worlds.EventTypeStepStarted:
		if worlds.StartCreatesStep(event.Data) {
			// An inline step's first step_started creates it and holds its
			// input, as a step_created would.
			var value worlds.DataStepStarted
			_ = json.Unmarshal(event.Data, &value)
			if _, err := a.tx.Exec(ctx, a.w.q(`INSERT INTO workflow.workflow_steps (run_id, step_id, step_name, status, input_slot, created_at, updated_at, spec_version)
				VALUES ($1, $2, $3, 'pending', $4, $5, $5, $6)`),
				event.RunID, event.CorrelationID, value.StepName, slot, at, event.SpecVersion); err != nil {
				return err
			}
		}
		return a.updateStep(ctx, event, worlds.StatusRunning, slot)
	case worlds.EventTypeStepCompleted:
		return a.updateStep(ctx, event, worlds.StatusCompleted, slot)
	case worlds.EventTypeStepFailed:
		return a.updateStep(ctx, event, worlds.StatusFailed, slot)
	case worlds.EventTypeStepRetrying:
		return a.updateStep(ctx, event, worlds.StatusPending, slot)
	case worlds.EventTypeWaitCreated, worlds.EventTypeWaitCompleted:
		return a.updateWait(ctx, event)
	case worlds.EventTypeHookCreated:
		return a.createHook(ctx, event, slot)
	case worlds.EventTypeHookDisposed:
		// Disposal deletes the hook, which releases its token. The event
		// records the disposal and any forced claim.
		_, err := a.tx.Exec(ctx, a.w.q(`DELETE FROM workflow.workflow_hooks WHERE hook_id = $1`), event.CorrelationID)
		return err
	}
	return nil
}

// updateStep applies a step event at slot. A step_completed becomes the
// step's output slot, and a step_failed or step_retrying its error slot,
// which a later step_completed keeps. A step_retrying sets the step's retry
// time, which its next start clears.
func (a *appender) updateStep(ctx context.Context, event worlds.Event, status worlds.Status, slot int64) error {
	var result worlds.DataStepResult
	_ = json.Unmarshal(event.Data, &result)
	_, err := a.tx.Exec(ctx, a.w.q(`UPDATE workflow.workflow_steps SET status = $3::text::workflow.step_status, updated_at = $4,
			attempt = attempt + CASE WHEN $3::text = 'running' THEN 1 ELSE 0 END,
			started_at = CASE WHEN $3::text = 'running' THEN coalesce(started_at, $4) ELSE started_at END,
			completed_at = CASE WHEN $3::text IN ('completed', 'failed') THEN $4 ELSE completed_at END,
			output_slot = CASE WHEN $5::text = 'step_completed' THEN $6::bigint ELSE output_slot END,
			error_slot = CASE WHEN $5::text IN ('step_failed', 'step_retrying') THEN $6::bigint ELSE error_slot END,
			retry_after = CASE $5::text WHEN 'step_started' THEN NULL WHEN 'step_retrying' THEN $7::timestamptz ELSE retry_after END
		WHERE run_id = $1 AND step_id = $2`),
		event.RunID, event.CorrelationID, string(status), event.CreatedAt, string(event.EventType), slot, result.RetryAfter)
	return err
}

// updateWait writes the wait of a wait_created or wait_completed, as the
// run's events now record it. A finished run's waits are gone.
func (a *appender) updateWait(ctx context.Context, event worlds.Event) error {
	if a.run.Status.Terminal() {
		return nil
	}
	wait, err := a.wait(ctx, event)
	if err != nil || wait == nil {
		return err
	}
	_, err = a.tx.Exec(ctx, a.w.q(`INSERT INTO workflow.workflow_waits (wait_id, run_id, status, resume_at, completed_at, created_at, updated_at, spec_version)
		VALUES ($1, $2, $3::text::workflow.wait_status, $4, $5, $6, $7, $8)
		ON CONFLICT (wait_id) DO UPDATE SET status = excluded.status, resume_at = excluded.resume_at, completed_at = excluded.completed_at, updated_at = excluded.updated_at`),
		wait.WaitID, wait.RunID, string(wait.Status), wait.ResumeAt, wait.CompletedAt, wait.CreatedAt, wait.UpdatedAt, wait.SpecVersion)
	return err
}

// wait returns the wait of a wait event as the transaction's events record
// it, this one included.
func (a *appender) wait(ctx context.Context, event worlds.Event) (*worlds.Wait, error) {
	rows, err := a.tx.Query(ctx, a.w.q(`SELECT `+eventColumns+` FROM workflow.workflow_events WHERE run_id = $1 AND correlation_id = $2 AND type IN ($3, $4) ORDER BY id`),
		event.RunID, event.CorrelationID, worlds.EventTypeWaitCreated, worlds.EventTypeWaitCompleted)
	if err != nil {
		return nil, err
	}
	events, err := collect(rows, scanEvent)
	if err != nil {
		return nil, err
	}
	return worlds.WaitOfEvents(event.RunID, event.CorrelationID, events), nil
}

func (a *appender) createHook(ctx context.Context, event worlds.Event, slot int64) error {
	var value worlds.DataHookCreated
	_ = json.Unmarshal(event.Data, &value)
	// claimed_from is CBOR, and NULL for a hook that claimed nothing.
	var claimed []byte
	if value.ForceClaimedFrom != nil {
		claimed, _ = cbor.Marshal(value.ForceClaimedFrom)
	}
	// The token had no holder when admission checked it, so a concurrent
	// claimant may have claimed it since. Losing that race is a conflict.
	// The hook's resume context copies the run's execution context, which
	// lockRun does not read.
	run := a.run
	var executionContext []byte
	if err := a.tx.QueryRow(ctx, a.w.q(`SELECT execution_context_cbor FROM workflow.workflow_runs WHERE id = $1`), event.RunID).Scan(&executionContext); err != nil {
		return err
	}
	if len(executionContext) > 0 {
		if err := cborDecoding.Unmarshal(executionContext, &run.ExecutionContext); err != nil {
			return err
		}
	}
	resume := encodeResumeContext(run.HookResumeContext())
	tag, err := a.tx.Exec(ctx, a.w.q(`INSERT INTO workflow.workflow_hooks (hook_id, run_id, resume_context, token, claims_token, metadata_slot, is_webhook, is_system, created_at, token_retention_until, claimed_from, spec_version)
		VALUES ($1, $2, $3, $4, $12, $5, $6, $7, $8, $9, $10, $11)
		ON CONFLICT (token) WHERE claims_token DO NOTHING`),
		event.CorrelationID, event.RunID, resume, value.Token, slot, value.IsWebhook, value.IsSystem, event.CreatedAt, value.TokenRetentionUntil, claimed, event.SpecVersion, value.Token != "")
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return &worlds.HookConflictError{Token: value.Token}
	}
	return nil
}

// fence returns an *InBandSupersededError when an in-band write's expected
// position is not the locked run's in-band position.
func (a *appender) fence(inBand bool, expected int) error {
	if inBand && expected != a.inBandCount {
		return &worlds.InBandSupersededError{Seq: int(a.count), SeqInBand: a.inBandCount}
	}
	a.inBand = inBand
	return nil
}

// advance adds appended in-band events to the fence, which flush writes.
func (a *appender) advance(inBand bool, appended int) {
	if inBand {
		a.inBandCount += appended
	}
}

func (a *appender) result(ctx context.Context, event worlds.Event, created bool) (worlds.EventResult, error) {
	result := worlds.EventResult{EventID: event.EventID, EventType: event.EventType, CreatedAt: event.CreatedAt, Data: event.Data}
	if created {
		result.Allocated = 1
	}
	result.LockHandoffs, result.LockTick = a.handoffs, a.tick
	a.handoffs, a.tick = nil, nil
	if event.ConsumedThrough != nil {
		// The answer carries the event, with its consumedThrough.
		answered := event
		result.Event = &answered
	}
	if event.EventType == worlds.EventTypeHookCreated {
		hook, _, err := a.w.loadHook(ctx, a.tx, worlds.HookID(event.CorrelationID), worlds.ResolveDataAll)
		if err != nil {
			return worlds.EventResult{}, err
		}
		result.Hook = &hook
	}
	if event.EventType == worlds.EventTypeWaitCreated || event.EventType == worlds.EventTypeWaitCompleted {
		wait, err := a.wait(ctx, event)
		if err != nil {
			return worlds.EventResult{}, err
		}
		result.Wait = wait
	}
	if event.EventType != worlds.EventTypeStepCreated {
		return result, nil
	}
	step, err := a.w.getStep(ctx, a.tx, event.RunID, worlds.StepID(event.CorrelationID))
	if errors.Is(err, worlds.ErrStepNotFound) {
		return result, nil
	}
	if err != nil {
		return worlds.EventResult{}, err
	}
	result.Step, result.StepCreated = &step, created
	return result, nil
}

// flush writes the run view and its fence, notifying the run's event
// subscribers, and its waiters when the run became terminal. Notifications
// are delivered on commit.
func (a *appender) flush(ctx context.Context) error {
	attributes, err := json.Marshal(a.run.Attributes)
	if err != nil {
		return err
	}
	if _, err := a.tx.Exec(ctx, a.w.q(`UPDATE workflow.workflow_runs SET status = $2::text::workflow.status, result_slot = $3, attributes = $4, updated_at = $5,
			started_at = $6, completed_at = $7, error_code = coalesce($8, error_code) WHERE id = $1`),
		a.run.RunID, string(a.run.Status), a.resultSlot, attributes, a.run.UpdatedAt, a.run.StartedAt, a.run.CompletedAt, a.errorCode); err != nil {
		return err
	}
	if _, err := a.tx.Exec(ctx, a.w.q(`UPDATE workflow.workflow_event_slots SET seq_in_band = $2 WHERE run_id = $1`), a.run.RunID, a.inBandCount); err != nil {
		return err
	}
	notify(a.tx, channelEvents, string(a.run.RunID))
	if !a.wasTerminal && a.run.Status.Terminal() {
		// A run's waits go when it ends, and so do its hooks but those
		// whose token is retained, which stay until their retention ends.
		if _, err := a.tx.Exec(ctx, a.w.q(`DELETE FROM workflow.workflow_waits WHERE run_id = $1`), a.run.RunID); err != nil {
			return err
		}
		if _, err := a.tx.Exec(ctx, a.w.q(`DELETE FROM workflow.workflow_hooks WHERE run_id = $1 AND (token_retention_until IS NULL OR token_retention_until <= $2)`), a.run.RunID, a.w.now()); err != nil {
			return err
		}
		if err := a.expire(ctx); err != nil {
			return err
		}
		notify(a.tx, channelRuns, string(a.run.RunID))
	}
	return nil
}

// expire applies the retention of a run that has just finished. A run with
// $retention "0" loses its data in this transaction, before waiters are
// notified. Otherwise Config.DataRetention sets the run's expired_at, and
// Worker deletes its data once it has passed.
func (a *appender) expire(ctx context.Context) error {
	if worlds.ReadRunRetention(a.run.Attributes) == worlds.RetainNone {
		return a.w.purgeRunData(ctx, a.tx, a.run.RunID)
	}
	retention := a.w.dataRetention
	if retention <= 0 || a.run.CompletedAt == nil {
		return nil
	}
	_, err := a.tx.Exec(ctx, a.w.q(`UPDATE workflow.workflow_runs SET expired_at = $2 WHERE id = $1 AND expired_at IS NULL`), a.run.RunID, a.run.CompletedAt.Add(retention))
	return err
}

// eventColumns are the columns scanEvent reads. Data is always read, since
// worlds.ResolveEventData keeps its metadata when payloads are omitted.
const eventColumns = "run_id, id, type, coalesce(correlation_id, ''), payload_cbor, created_at, coalesce(spec_version, 0), coalesce(resume_id, ''), consumed_through"

func scanEvent(row pgx.Row) (worlds.Event, error) {
	var event worlds.Event
	var data []byte
	var consumedThrough *int64
	if err := row.Scan(&event.RunID, &event.EventID, &event.EventType, &event.CorrelationID, &data, &event.CreatedAt, &event.SpecVersion, &event.ResumeID, &consumedThrough); err != nil {
		return worlds.Event{}, err
	}
	if consumedThrough != nil {
		event.ConsumedThrough = new(uint64(*consumedThrough))
	}
	var err error
	if event.Data, err = worlds.DecodeEventData(event.EventType, data); err != nil {
		return worlds.Event{}, fmt.Errorf("workflow/postgres: event %s of run %s: %w", event.EventID, event.RunID, err)
	}
	event.CreatedAt = event.CreatedAt.UTC()
	return event, nil
}

// eventData returns the JSON Data of an event's payload_cbor, or nil.
func eventData(eventType worlds.EventType, data []byte) ([]byte, error) {
	if data == nil {
		return nil, nil
	}
	return worlds.DecodeEventData(eventType, data)
}

// slotOf returns the slot of an event ID, or 0 for none.
func slotOf(id *string) uint64 {
	if id == nil {
		return 0
	}
	slot, _ := worlds.EventSlot(worlds.EventID(*id))
	return slot
}

func validEvent(event worlds.EventsCreateRequest) bool {
	return event.EventType.Creatable()
}

func nullable(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

// lockRun locks the run's row and its event slot row, and reads its next
// position from the log under them.
func (w *World) lockRun(ctx context.Context, tx pgx.Tx, runID worlds.RunID) (*appender, error) {
	a := &appender{w: w, tx: tx}
	var attributes []byte
	err := tx.QueryRow(ctx, w.q(`SELECT id, name, deployment_id, coalesce(encryption_public_key, ''), status::text, result_slot, attributes, updated_at, started_at, completed_at, expired_at, spec_version
		FROM workflow.workflow_runs WHERE id = $1 FOR UPDATE`), runID).
		Scan(&a.run.RunID, &a.run.WorkflowName, &a.run.DeploymentID, &a.run.EncryptionPublicKey, &a.run.Status, &a.resultSlot, &attributes, &a.run.UpdatedAt, &a.run.StartedAt, &a.run.CompletedAt, &a.run.ExpiredAt, &a.run.SpecVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		// A run retention deleted was finished, and is refused as one.
		if swept, err := w.runSwept(ctx, tx, runID); err != nil || swept {
			return nil, cmp.Or(err, sweptRunError(runID))
		}
		return nil, worlds.ErrRunNotFound
	}
	if err != nil {
		return nil, err
	}
	var last *string
	var inBandCount int64
	if err := tx.QueryRow(ctx, w.q(`SELECT seq_in_band, (SELECT max(e.id) FROM workflow.workflow_events e WHERE e.run_id = s.run_id)
		FROM workflow.workflow_event_slots s WHERE s.run_id = $1 FOR UPDATE OF s`), runID).Scan(&inBandCount, &last); err != nil {
		return nil, err
	}
	a.run.Attributes = map[string]string{}
	if err := json.Unmarshal(attributes, &a.run.Attributes); err != nil {
		return nil, err
	}
	a.count = slotOf(last)
	a.inBandCount = int(inBandCount)
	a.wasTerminal = a.run.Status.Terminal()
	return a, nil
}

// EventsSubscribe pushes the run's events after afterSlot as they commit,
// woken by the workflow_run_events notification each write sends.
func (w *World) EventsSubscribe(ctx context.Context, runID worlds.RunID, afterSlot uint64, onEvent func(worlds.Event), onError func(error)) func() {
	return worlds.FeedEvents(ctx, w, runID, afterSlot, func() (<-chan struct{}, func()) {
		return w.notifier.wait(channelEvents, string(runID))
	}, onEvent, onError)
}

// resumed returns the result of the hook_received the resume resumeID
// committed, or nil when it committed none. A repeat of the resume for
// another hook or payload digest is refused with ErrEventInvalid.
func (a *appender) resumed(ctx context.Context, requested worlds.EventsCreateRequest, resumeID, digest string) (*worlds.EventResult, error) {
	if resumeID == "" {
		return nil, nil
	}
	var id worlds.EventID
	var committed string
	err := a.tx.QueryRow(ctx, a.w.q(`SELECT id, coalesce(resume_payload_digest, '') FROM workflow.workflow_events WHERE run_id = $1 AND resume_id = $2 AND type = $3`),
		a.run.RunID, resumeID, worlds.EventTypeHookReceived).Scan(&id, &committed)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	event, err := scanEvent(a.tx.QueryRow(ctx, a.w.q(`SELECT `+eventColumns+` FROM workflow.workflow_events WHERE run_id = $1 AND id = $2`), a.run.RunID, id))
	if err != nil {
		return nil, err
	}
	if committed != digest || event.CorrelationID != requested.CorrelationID {
		return nil, fmt.Errorf("%w: resume %s was sent with other contents", worlds.ErrEventInvalid, resumeID)
	}
	result, err := a.result(ctx, event, false)
	return &result, err
}

// checkCall refuses a rate limit or lock write the run cannot take, before
// any key is touched: one only the World writes, one on a run older than
// the event's spec version, one that is not in-band, one on a finished run,
// and a second call of one correlation ID.
func (a *appender) checkCall(ctx context.Context, event worlds.EventsCreateRequest) error {
	minimum := worlds.SpecVersionLocks
	switch event.EventType {
	case worlds.EventTypeRateFailed, worlds.EventTypeLockFailed:
		return fmt.Errorf("%w: %s is written only by the World", worlds.ErrEventInvalid, event.EventType)
	case worlds.EventTypeRateCreated, worlds.EventTypeRateAcquired:
		minimum = worlds.SpecVersionRateLimits
	}
	switch {
	case event.CorrelationID == "":
		return fmt.Errorf("%w: %s requires a correlation ID", worlds.ErrEventInvalid, event.EventType)
	case a.run.SpecVersion < minimum:
		return fmt.Errorf("%w: %s can only be written to a run of spec version %d or later", worlds.ErrEventInvalid, event.EventType, minimum)
	case !a.inBand:
		return fmt.Errorf("%w: %s is written only by the run's orchestrator, in-band", worlds.ErrEventInvalid, event.EventType)
	case a.run.Status.Terminal():
		return fmt.Errorf("%w: cannot write %s on a run in terminal state %s", worlds.ErrEntityConflict, event.EventType, a.run.Status)
	}
	if event.EventType == worlds.EventTypeRateCreated || event.EventType == worlds.EventTypeLockCreated {
		// One call is one request: a second for the same ID would decide
		// again for a call already decided.
		var exists bool
		if err := a.tx.QueryRow(ctx, a.w.q(`SELECT EXISTS (SELECT 1 FROM workflow.workflow_events WHERE run_id = $1 AND correlation_id = $2)`), a.run.RunID, event.CorrelationID).Scan(&exists); err != nil {
			return err
		}
		if exists {
			return fmt.Errorf("%w: call %q already exists", worlds.ErrEntityConflict, event.CorrelationID)
		}
	}
	return nil
}

// decideCall decides a rate limit or lock write admitted by checkCall and
// returns the event to commit in place of value, which it returns unchanged
// with an error. A lock write's handoffs and tick go on its result.
func (a *appender) decideCall(ctx context.Context, value worlds.EventsCreateRequest) (worlds.EventsCreateRequest, error) {
	// The committed event's creation time, which a rate limit slot acquired
	// at once is never after.
	at := a.createdAt(value)
	var eventType worlds.EventType
	var data any
	var err error
	switch value.EventType {
	case worlds.EventTypeRateCreated:
		var request worlds.DataRateCreated
		if json.Unmarshal(value.Data, &request) != nil {
			return value, fmt.Errorf("%w: rate_created data", worlds.ErrEventInvalid)
		}
		// The reserved namespace is checked on the request only: a call
		// reserved again was checked when it was made.
		if err := worlds.CheckRateLimitKeyAllowed(request.Key, request.AllowReservedKey); err != nil {
			return value, fmt.Errorf("%w: %w", worlds.ErrEventInvalid, err)
		}
		eventType, data, err = a.reserveRate(ctx, request, 0, at)
	case worlds.EventTypeRateAcquired:
		eventType, data, err = a.acquireRate(ctx, value.CorrelationID, value.Data, at)
	default:
		var commit lockCommit
		switch value.EventType {
		case worlds.EventTypeLockCreated:
			commit, err = a.createLock(ctx, value.CorrelationID, value.Data)
		case worlds.EventTypeLockAcquired:
			commit, err = a.acquireLock(ctx, value.CorrelationID, value.Data)
		default:
			commit, err = a.releaseLock(ctx, value.CorrelationID, value.Data)
		}
		eventType, data = commit.eventType, commit.data
		a.handoffs, a.tick = commit.handoffs, commit.tick
	}
	if err != nil {
		return value, err
	}
	encoded, err := json.Marshal(data)
	if err != nil {
		return value, err
	}
	value.EventType, value.Data, value.OccurredAt = eventType, encoded, at
	return value, nil
}

// answer completes a result that carries its event, as a write's answer
// that holds the event holds the entity it changed too: the run of a run
// event and the step of a step event. It runs after flush, which writes the
// run's view.
func (a *appender) answer(ctx context.Context, result *worlds.EventResult, correlationID string) error {
	if result.Event == nil {
		return nil
	}
	switch result.EventType {
	case worlds.EventTypeRunStarted, worlds.EventTypeRunCompleted, worlds.EventTypeRunFailed, worlds.EventTypeRunCancelled, worlds.EventTypeAttrSet:
		run, err := scanRun(a.tx.QueryRow(ctx, a.w.q(runSelect(worlds.ResolveDataAll, "$2")+` WHERE r.id = $1`), a.run.RunID, a.w.now()))
		if err != nil {
			return err
		}
		result.Run = &run
	case worlds.EventTypeStepCreated, worlds.EventTypeStepStarted, worlds.EventTypeStepCompleted, worlds.EventTypeStepFailed, worlds.EventTypeStepRetrying:
		if result.Step != nil {
			return nil
		}
		step, err := a.w.getStep(ctx, a.tx, a.run.RunID, worlds.StepID(correlationID))
		if errors.Is(err, worlds.ErrStepNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		result.Step = &step
	}
	return nil
}

// maxSafeInteger is JavaScript's Number.MAX_SAFE_INTEGER, the largest
// consumedThrough a World stores.
const maxSafeInteger = 1<<53 - 1

// callEvent reports whether t is a rate limit or lock write a World decides.
func callEvent(t worlds.EventType) bool {
	switch t {
	case worlds.EventTypeRateCreated, worlds.EventTypeRateAcquired,
		worlds.EventTypeLockCreated, worlds.EventTypeLockAcquired, worlds.EventTypeLockReleased:
		return true
	}
	return false
}

// batchable reports whether events of type t may be written with
// EventsCreateBatch: any but lock events, which are written one at a time.
func batchable(t worlds.EventType) bool {
	switch t {
	case worlds.EventTypeLockCreated, worlds.EventTypeLockAcquired, worlds.EventTypeLockReleased, worlds.EventTypeLockFailed:
		return false
	}
	return true
}

// batchOutcome reports whether t is an outcome a workflow consumes before it
// decides what follows: once an in-band batch has one refused, every later
// item is refused too.
func batchOutcome(t worlds.EventType) bool {
	switch t {
	case worlds.EventTypeStepCompleted, worlds.EventTypeStepFailed, worlds.EventTypeStepRetrying,
		worlds.EventTypeWaitCompleted, worlds.EventTypeRateAcquired:
		return true
	}
	return false
}
