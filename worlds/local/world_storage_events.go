package localworld

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// txn stages appends to one run inside a write transaction. Records are
// loaded lazily, and commit writes the appended events and the records they
// changed. A refused append or batch is discarded by dropping the txn, and
// the write transaction commits everything together.
type txn struct {
	s        *store
	run      runRecord
	appended []worlds.Event
	// digests holds the payload digest of each appended deduplicated resume
	// by its slot.
	digests map[int]string
	steps   map[worlds.StepID]*stepRecord
	// hooks holds the staged hooks, nil for one the txn deleted.
	hooks map[worlds.HookID]*hookRecord
	// disposals holds the hooks the txn disposed.
	disposals map[worlds.HookID]*disposalRecord
	tokens    map[string]*tokenRecord
	waits     map[string]*worlds.Wait
	dirty     map[any]bool
	// purged reports that the commit deleted the run's data.
	purged bool
	// handoffs are the slots the lock decisions of the write handed to
	// waiting calls, and tick the lock tick it names, which its answer
	// returns.
	handoffs []worlds.LockHandoff
	tick     *worlds.LockTickRef
}

type (
	stepKey  worlds.StepID
	hookKey  worlds.HookID
	tokenKey string
	waitKey  string
)

func newTxn(s *store, run runRecord) *txn {
	run.Attributes = maps.Clone(run.Attributes)
	if run.Attributes == nil {
		run.Attributes = map[string]string{}
	}
	return &txn{s: s, run: run, digests: map[int]string{}, steps: map[worlds.StepID]*stepRecord{}, hooks: map[worlds.HookID]*hookRecord{}, disposals: map[worlds.HookID]*disposalRecord{}, tokens: map[string]*tokenRecord{}, waits: map[string]*worlds.Wait{}, dirty: map[any]bool{}}
}

// begin stages appends to a run the store's tag sees.
func begin(s *store, runID worlds.RunID) (*txn, error) {
	run, err := s.getRun(runID)
	if err != nil {
		return nil, err
	}
	return newTxn(s, run), nil
}

func (t *txn) step(id worlds.StepID) (*stepRecord, error) {
	if value, ok := t.steps[id]; ok {
		return value, nil
	}
	value, err := t.s.getStep(t.run.RunID, id)
	if err == nil {
		t.steps[id] = value
	}
	return value, err
}

func (t *txn) hook(id worlds.HookID) (*hookRecord, error) {
	if value, ok := t.hooks[id]; ok {
		return value, nil
	}
	value, err := t.s.getHook(id)
	if err == nil {
		t.hooks[id] = value
	}
	return value, err
}

// disposal returns the hook's disposal, or nil when it was not disposed.
func (t *txn) disposal(id worlds.HookID) (*disposalRecord, error) {
	if value, ok := t.disposals[id]; ok {
		return value, nil
	}
	return t.s.getDisposal(id)
}

func (t *txn) token(token string) (*tokenRecord, error) {
	if value, ok := t.tokens[token]; ok {
		return value, nil
	}
	value, err := t.s.getToken(token)
	if err == nil {
		t.tokens[token] = value
	}
	return value, err
}

func (t *txn) setStep(value *stepRecord) {
	t.steps[value.StepID], t.dirty[stepKey(value.StepID)] = value, true
}

func (t *txn) setHook(value *hookRecord) {
	t.hooks[value.HookID], t.dirty[hookKey(value.HookID)] = value, true
}

// deleteHook deletes the hook, once it is disposed or done with its token.
func (t *txn) deleteHook(id worlds.HookID) {
	t.hooks[id], t.dirty[hookKey(id)] = nil, true
}

func (t *txn) setToken(token string, value *tokenRecord) {
	t.tokens[token], t.dirty[tokenKey(token)] = value, true
}

func (t *txn) setWait(value *worlds.Wait, correlationID string) {
	t.waits[correlationID], t.dirty[waitKey(correlationID)] = value, true
}

// releaseToken frees token when hookID still owns it.
func (t *txn) releaseToken(token string, hookID worlds.HookID) error {
	owner, err := t.token(token)
	if err != nil || owner == nil || owner.HookID != hookID {
		return err
	}
	t.setToken(token, nil)
	return nil
}

// noEvent is admit's answer for an event accepted without appending
// anything: a run_started for a run that started before.
const noEvent worlds.EventID = "-"

// admit applies the transition rules to the staged state. An event that
// repeats a creation the log holds is refused with ErrEntityConflict. A
// non-empty event ID is noEvent. inBand says whether the run's orchestrator
// writes event.
func (t *txn) admit(event worlds.EventsCreateRequest, inBand bool, now time.Time) (worlds.EventID, error) {
	// A run of a newer spec version is a newer release's, and is refused.
	if err := worlds.CheckRunSpecVersion(t.run.RunID, t.run.SpecVersion); err != nil {
		return "", err
	}
	if t.run.Status.Terminal() {
		if err := finishedRunRefusal(t.run.Status, event); err != nil {
			return "", err
		}
	}
	if err := worlds.CheckWaitCompletion(event, inBand, t.run.SpecVersion); err != nil {
		return "", err
	}
	switch event.EventType {
	case worlds.EventTypeRunStarted:
		if t.run.Status == worlds.StatusRunning {
			// A run that started before is not started again.
			return noEvent, nil
		}
	case worlds.EventTypeStepCreated, worlds.EventTypeStepStarted, worlds.EventTypeStepCompleted, worlds.EventTypeStepFailed, worlds.EventTypeStepRetrying:
		// A step is created once, and its other events need it unfinished.
		// A started step can be started again, as a new attempt, after its
		// worker dies.
		step, err := t.step(worlds.StepID(event.CorrelationID))
		if err != nil {
			return "", err
		}
		var status worlds.Status
		var retryAfter *time.Time
		if step != nil {
			status, retryAfter = step.Status, step.RetryAfter
		}
		if err := worlds.CheckStepEvent(event, step != nil, status, retryAfter, t.run.Status, now); err != nil {
			return "", err
		}
	case worlds.EventTypeWaitCreated, worlds.EventTypeWaitCompleted, worlds.EventTypeAttrSet:
		if event.EventType == worlds.EventTypeAttrSet {
			if err := worlds.CheckAttrSet(t.run.Attributes, event.Data); err != nil {
				return "", err
			}
		}
		// A wait is created and completed once, and an attribute write of
		// the workflow is recorded once.
		if event.CorrelationID == "" || event.EventType == worlds.EventTypeAttrSet && !worlds.WorkflowAttrSet(event.Data) {
			break
		}
		if event.EventType == worlds.EventTypeWaitCompleted {
			// A wait completes once it was created.
			created, err := t.findEvent(worlds.EventTypeWaitCreated, event.CorrelationID)
			if err != nil {
				return "", err
			}
			if created == "" {
				return "", fmt.Errorf("%w: wait %s not found", worlds.ErrEventNotFound, event.CorrelationID)
			}
		}
		earlier, err := t.findEvent(event.EventType, event.CorrelationID)
		if err != nil {
			return "", err
		}
		if earlier != "" {
			return "", fmt.Errorf("%w: %s %s already recorded", worlds.ErrEntityConflict, event.EventType, event.CorrelationID)
		}

	case worlds.EventTypeHookDisposed:
		// A disposed hook is gone, so disposing it again finds no hook.
		hook, err := t.hook(worlds.HookID(event.CorrelationID))
		if err != nil {
			return "", err
		}
		if hook == nil || hook.RunID != t.run.RunID {
			return "", &worlds.HookNotFoundError{Token: event.CorrelationID}
		}

	case worlds.EventTypeHookReceived:
		// A disposed hook refuses deliveries, redirecting them when another
		// run took its token.
		disposal, err := t.disposal(worlds.HookID(event.CorrelationID))
		if err != nil {
			return "", err
		}
		if disposal != nil && disposal.RunID == t.run.RunID {
			if disposal.ForceClaimedBy != nil {
				return "", t.forceClaimed(worlds.HookID(event.CorrelationID), disposal.ForceClaimedBy)
			}
			return "", &worlds.HookNotFoundError{Token: event.CorrelationID}
		}
		hook, err := t.hook(worlds.HookID(event.CorrelationID))
		if err != nil {
			return "", err
		}
		if hook == nil || hook.RunID != t.run.RunID {
			return "", &worlds.HookNotFoundError{Token: event.CorrelationID}
		}
		owner, err := t.token(hook.Token)
		if err != nil {
			return "", err
		}
		if owner == nil || owner.HookID != hook.HookID {
			return "", &worlds.HookNotFoundError{Token: hook.Token}
		}
		if err := worlds.FinishedRunHookRefusal(t.run.Status, event); err != nil {
			return "", err
		}

	case worlds.EventTypeHookCreated:
		var created worlds.DataHookCreated
		if json.Unmarshal(event.Data, &created) != nil || created.Token == "" {
			return "", nil
		}
		owner, err := t.token(created.Token)
		if err != nil {
			return "", err
		}
		if held, err := t.s.tokenHeld(owner, now); err != nil {
			return "", err
		} else if held {
			return "", &worlds.HookConflictError{Token: created.Token, RunID: owner.RunID}
		}
	}
	return "", nil
}

// finishedRunRefusal returns the refusal of event on a run in status that
// has finished, as worlds.FinishedRunRefusal says, or nil. A rate limit or
// lock call is not made on a finished run, nor a waiting call acquired: its
// calls were reclaimed when it ended. A release and the events only the
// World writes are left to the call's own rules.
func finishedRunRefusal(status worlds.Status, event worlds.EventsCreateRequest) error {
	switch event.EventType {
	case worlds.EventTypeRateCreated, worlds.EventTypeLockCreated:
		return fmt.Errorf("%w: cannot record %s: %w", worlds.ErrEntityConflict, event.EventType, &worlds.RunExpiredError{RunStatus: status})
	case worlds.EventTypeRateAcquired, worlds.EventTypeLockAcquired:
		return fmt.Errorf("%w: cannot acquire %s: %w", worlds.ErrEntityConflict, event.CorrelationID, &worlds.RunExpiredError{RunStatus: status})
	case worlds.EventTypeLockReleased, worlds.EventTypeRateFailed, worlds.EventTypeLockFailed:
		return nil
	}
	return worlds.FinishedRunRefusal(status, event)
}

// decide decides a rate limit or lock call once the write was admitted, and
// returns the event to commit in its place. Any other event is returned as
// it is. A call is made only in band, on a run whose spec version has it.
// createdAt is the time the committed event records, and now the World's
// clock, which decides the call.
func (t *txn) decide(event worlds.EventsCreateRequest, inBand bool, createdAt, now time.Time) (worlds.EventsCreateRequest, error) {
	var since int
	switch event.EventType {
	case worlds.EventTypeRateCreated, worlds.EventTypeRateAcquired, worlds.EventTypeRateFailed:
		since = worlds.SpecVersionRateLimits
	case worlds.EventTypeLockCreated, worlds.EventTypeLockAcquired, worlds.EventTypeLockReleased, worlds.EventTypeLockFailed:
		since = worlds.SpecVersionLocks
	default:
		return event, nil
	}
	switch {
	case event.EventType == worlds.EventTypeRateFailed || event.EventType == worlds.EventTypeLockFailed:
		return worlds.EventsCreateRequest{}, fmt.Errorf("%w: %s is written only by the World", worlds.ErrEventInvalid, event.EventType)
	case t.run.SpecVersion < since:
		return worlds.EventsCreateRequest{}, fmt.Errorf("%w: %s can only be written to a run of spec version %d or later", worlds.ErrEventInvalid, event.EventType, since)
	case !inBand:
		return worlds.EventsCreateRequest{}, fmt.Errorf("%w: %s is written only by the run's orchestrator, in band", worlds.ErrEventInvalid, event.EventType)
	}
	switch event.EventType {
	case worlds.EventTypeRateCreated, worlds.EventTypeLockCreated:
		// One call is one request: a second for the same correlation ID
		// would ask again for a call already decided.
		events, err := t.correlated(event.CorrelationID)
		if err != nil {
			return worlds.EventsCreateRequest{}, err
		}
		if len(events) > 0 {
			return worlds.EventsCreateRequest{}, fmt.Errorf("%w: call %s already exists", worlds.ErrEntityConflict, event.CorrelationID)
		}
	}
	switch event.EventType {
	case worlds.EventTypeRateCreated:
		var data worlds.DataRateCreated
		if err := decodeCall(event, &data); err != nil {
			return worlds.EventsCreateRequest{}, err
		}
		// The reserved namespace is checked on the request only: a call
		// reserved again was checked when it was made.
		if err := worlds.CheckRateLimitKeyAllowed(data.Key, data.AllowReservedKey); err != nil {
			return worlds.EventsCreateRequest{}, invalidCall{err}
		}
		return t.decideRateCreated(event, data, 0, createdAt, now)
	case worlds.EventTypeRateAcquired:
		var data worlds.DataRateAcquired
		if err := decodeCall(event, &data); err != nil {
			return worlds.EventsCreateRequest{}, err
		}
		return t.acquireRate(event, data, createdAt, now)
	case worlds.EventTypeLockCreated:
		var data worlds.DataLockCreated
		if err := decodeCall(event, &data); err != nil {
			return worlds.EventsCreateRequest{}, err
		}
		return t.decideLockCreated(event, data, now)
	case worlds.EventTypeLockAcquired:
		var data worlds.DataLockAcquired
		if err := decodeCall(event, &data); err != nil {
			return worlds.EventsCreateRequest{}, err
		}
		return t.acquireLock(event, data, now)
	}
	var data worlds.DataLockReleased
	if err := decodeCall(event, &data); err != nil {
		return worlds.EventsCreateRequest{}, err
	}
	return t.releaseLock(event, data, now)
}

// decodeCall decodes a rate limit or lock event's Data into value.
func decodeCall(event worlds.EventsCreateRequest, value any) error {
	if err := json.Unmarshal(event.Data, value); err != nil {
		return fmt.Errorf("%w: malformed %s data: %w", worlds.ErrEventInvalid, event.EventType, err)
	}
	return nil
}

// forceClaimed returns the redirect a delivery to the run's force-claimed
// hook id is refused with. It names the token and the hook that holds it
// now, which is not the claimant once the token was taken again, and the
// claimant when the token has no owner.
func (t *txn) forceClaimed(id worlds.HookID, claimant *worlds.HookClaimedFrom) error {
	redirect := &worlds.HookForceClaimedError{RunID: claimant.RunID, HookID: claimant.HookID}
	token, err := t.hookToken(id)
	if err != nil {
		return err
	}
	if token == "" {
		return redirect
	}
	redirect.Token = token
	owner, err := t.token(token)
	if err != nil {
		return err
	}
	if owner != nil {
		redirect.RunID, redirect.HookID = owner.RunID, owner.HookID
	}
	return redirect
}

// hookToken returns the token the run's hook id was created with, from the
// run's log, or "" when the log does not record it.
func (t *txn) hookToken(id worlds.HookID) (string, error) {
	if id == worlds.StartHookID(t.run.RunID) {
		if t.run.StartHook != nil {
			return t.run.StartHook.Token, nil
		}
		return "", nil
	}
	events, err := t.correlated(string(id))
	if err != nil {
		return "", err
	}
	for _, event := range events {
		if event.EventType == worlds.EventTypeHookCreated {
			var created worlds.DataHookCreated
			_ = json.Unmarshal(event.Data, &created)
			return created.Token, nil
		}
	}
	return "", nil
}

// correlated returns the run's eventType events for correlationID,
// committed then staged.
func (t *txn) correlated(correlationID string) ([]worlds.Event, error) {
	committed, err := t.s.correlated(t.run.RunID, correlationID)
	if err != nil {
		return nil, err
	}
	for _, event := range t.appended {
		if event.CorrelationID == correlationID {
			committed = append(committed, event)
		}
	}
	return committed, nil
}

// hasEventAfter reports whether the run has an event of correlationID,
// committed or staged, after slot.
func (t *txn) hasEventAfter(correlationID string, slot int) (bool, error) {
	events, err := t.correlated(correlationID)
	if err != nil {
		return false, err
	}
	for _, event := range events {
		if eventSlot(event) > slot {
			return true, nil
		}
	}
	return false, nil
}

// findEvent returns the ID of the run's first eventType event for
// correlationID, committed or staged, or "" when it has none.
func (t *txn) findEvent(eventType worlds.EventType, correlationID string) (worlds.EventID, error) {
	events, err := t.correlated(correlationID)
	if err != nil {
		return "", err
	}
	for _, event := range events {
		if event.EventType == eventType {
			return event.EventID, nil
		}
	}
	return "", nil
}

// eventTime returns the creation time of event: its OccurredAt, to the
// millisecond, for an in-band write that sets one, and now otherwise.
func eventTime(event worlds.EventsCreateRequest, inBand *int, now time.Time) time.Time {
	if inBand != nil && !event.OccurredAt.IsZero() {
		return event.OccurredAt.UTC().Truncate(time.Millisecond)
	}
	return now
}

// append stages the next slot and materializes it. An in-band write keeps
// its ConsumedThrough.
func (t *txn) append(value worlds.EventsCreateRequest, inBand *int, now time.Time) (worlds.Event, error) {
	event := worlds.Event{
		RunID:         t.run.RunID,
		EventID:       worlds.EventIDForSlot(uint64(t.run.EventCount + len(t.appended) + 1)),
		EventType:     value.EventType,
		CorrelationID: value.CorrelationID,
		Data:          bytes.Clone(value.Data),
		CreatedAt:     now,
		SpecVersion:   worlds.EventSpecVersion(value.SpecVersion),
	}
	if inBand != nil && value.ConsumedThrough != nil {
		through := *value.ConsumedThrough
		event.ConsumedThrough = &through
	}
	t.appended = append(t.appended, event)
	return event, t.materialize(event)
}

func (t *txn) materialize(event worlds.Event) (err error) {
	run := &t.run
	now := event.CreatedAt
	if !run.Status.Terminal() {
		// A run that ends reclaims its lock calls.
		defer func() {
			if err == nil && run.Status.Terminal() {
				err = t.reclaimLocks(t.s.clock())
			}
		}()
	}
	// The run itself changes, and is updated, only on its own events.
	switch event.EventType {
	case worlds.EventTypeRunStarted:
		run.UpdatedAt = now
		run.Status, run.StartedAt, run.StartedEventID = worlds.StatusRunning, &now, event.EventID
	case worlds.EventTypeRunCompleted:
		run.UpdatedAt = now
		run.Status, run.CompletedAt, run.OutputSlot = worlds.StatusCompleted, &now, eventSlot(event)
	case worlds.EventTypeRunFailed:
		run.UpdatedAt = now
		run.Status, run.CompletedAt, run.ErrorSlot = worlds.StatusFailed, &now, eventSlot(event)
		run.ErrorCode = worlds.RunFailedErrorCode(event.Data)
	case worlds.EventTypeRunCancelled:
		if run.Status != worlds.StatusCancelled {
			run.UpdatedAt = now
			run.Status, run.CompletedAt, run.CancelledEventID = worlds.StatusCancelled, &now, event.EventID
		}
	case worlds.EventTypeAttrSet:
		run.UpdatedAt = now
		var value worlds.DataAttrSet
		if json.Unmarshal(event.Data, &value) == nil {
			for _, change := range value.Changes {
				if change.Value == nil {
					delete(run.Attributes, change.Key)
				} else {
					run.Attributes[change.Key] = *change.Value
				}
			}
		}
	case worlds.EventTypeStepCreated:
		var value worlds.DataStepCreated
		_ = json.Unmarshal(event.Data, &value)
		id := worlds.StepID(event.CorrelationID)
		t.setStep(&stepRecord{Step: worlds.Step{RunID: run.RunID, StepID: id, StepName: value.StepName, Status: worlds.StatusPending, SpecVersion: event.SpecVersion, CreatedAt: now, UpdatedAt: now}, InputSlot: eventSlot(event)})
	case worlds.EventTypeStepStarted:
		if worlds.StartCreatesStep(event.Data) {
			// An inline step is created by its first step_started, which
			// holds its input.
			id := worlds.StepID(event.CorrelationID)
			current, err := t.step(id)
			if err != nil {
				return err
			}
			if current == nil {
				var value worlds.DataStepStarted
				_ = json.Unmarshal(event.Data, &value)
				t.setStep(&stepRecord{Step: worlds.Step{RunID: run.RunID, StepID: id, StepName: value.StepName, Status: worlds.StatusPending, SpecVersion: event.SpecVersion, CreatedAt: now, UpdatedAt: now}, InputSlot: eventSlot(event)})
			}
		}
		return t.updateStep(event, worlds.StatusRunning)
	case worlds.EventTypeStepCompleted:
		return t.updateStep(event, worlds.StatusCompleted)
	case worlds.EventTypeStepFailed:
		return t.updateStep(event, worlds.StatusFailed)
	case worlds.EventTypeStepRetrying:
		return t.updateStep(event, worlds.StatusPending)
	case worlds.EventTypeWaitCreated, worlds.EventTypeWaitCompleted:
		if !run.Status.Terminal() {
			events, err := t.correlated(event.CorrelationID)
			if err != nil {
				return err
			}
			if wait := worlds.WaitOfEvents(run.RunID, event.CorrelationID, events); wait != nil {
				t.setWait(wait, event.CorrelationID)
			}
		}
	case worlds.EventTypeHookCreated:
		var value worlds.DataHookCreated
		_ = json.Unmarshal(event.Data, &value)
		id := worlds.HookID(event.CorrelationID)
		hook := &hookRecord{Hook: worlds.Hook{RunID: run.RunID, ResumeContext: run.HookResumeContext(), HookID: id, Token: value.Token, IsWebhook: value.IsWebhook, IsSystem: value.IsSystem, TokenRetentionUntil: value.TokenRetentionUntil, ClaimedFrom: value.ForceClaimedFrom, SpecVersion: event.SpecVersion, CreatedAt: now}, MetadataSlot: eventSlot(event)}
		t.setHook(hook)
		if value.Token != "" {
			// A previous owner whose claim lapsed is deleted with its token.
			previous, err := t.token(value.Token)
			if err != nil {
				return err
			}
			if previous != nil && previous.HookID != id {
				t.deleteHook(previous.HookID)
			}
			t.setToken(value.Token, &tokenRecord{HookID: id, RunID: run.RunID, TokenRetentionUntil: value.TokenRetentionUntil})
		}
	case worlds.EventTypeHookDisposed:
		id := worlds.HookID(event.CorrelationID)
		var disposed worlds.HookDisposedEventData
		_ = json.Unmarshal(event.Data, &disposed)
		t.disposals[id] = &disposalRecord{RunID: run.RunID, ForceClaimedBy: disposed.ForceClaimedBy}
		hook, err := t.hook(id)
		if err != nil || hook == nil {
			return err
		}
		t.deleteHook(id)
		return t.releaseToken(hook.Token, hook.HookID)
	}

	if event.EventType == worlds.EventTypeRunCompleted || event.EventType == worlds.EventTypeRunFailed || event.EventType == worlds.EventTypeRunCancelled {
		// A hook whose token is retained stays until its retention ends,
		// holding the token. Every other hook of the run is deleted and its
		// token released.
		hooks, err := t.s.runHooks(run.RunID)
		if err != nil {
			return err
		}
		for _, hook := range hooks {
			if staged, ok := t.hooks[hook.HookID]; ok {
				if staged == nil {
					continue
				}
				hook = *staged
			}
			if hook.TokenRetentionUntil != nil && hook.TokenRetentionUntil.After(now) {
				continue
			}
			owner, err := t.token(hook.Token)
			if err != nil {
				return err
			}
			if owner != nil && owner.HookID == hook.HookID {
				t.setToken(hook.Token, nil)
			}
			t.deleteHook(hook.HookID)
		}
	}
	return nil
}

func (t *txn) updateStep(event worlds.Event, status worlds.Status) error {
	current, err := t.step(worlds.StepID(event.CorrelationID))
	if err != nil || current == nil {
		return err
	}
	step := *current
	at := event.CreatedAt
	step.Status, step.UpdatedAt = status, at
	switch status {
	case worlds.StatusRunning:
		step.Attempt++
		if step.StartedAt == nil {
			step.StartedAt = &at
		}
	case worlds.StatusCompleted, worlds.StatusFailed:
		step.CompletedAt = &at
	}
	// A result keeps the rest of the step, so a completed step keeps the
	// error of its last retry. A start ends the wait for a retry.
	switch event.EventType {
	case worlds.EventTypeStepStarted:
		step.RetryAfter = nil
	case worlds.EventTypeStepCompleted:
		step.OutputSlot = eventSlot(event)
	case worlds.EventTypeStepFailed:
		step.ErrorSlot = eventSlot(event)
	case worlds.EventTypeStepRetrying:
		var result worlds.DataStepResult
		if json.Unmarshal(event.Data, &result) == nil {
			step.RetryAfter = result.RetryAfter
		}
		step.ErrorSlot = eventSlot(event)
	}
	t.setStep(&step)
	return nil
}

// commit writes the appended events, the records they changed, and the run
// in the write transaction. When they finish a run with $retention "0", the
// run's data is deleted with them.
func (t *txn) commit() error {
	if len(t.appended) == 0 {
		return nil
	}
	purge := t.applyRetention(t.s.clock())
	for _, event := range t.appended {
		if err := t.s.insertEvent(event); err != nil {
			return err
		}
		if event.ResumeID != "" {
			if err := t.s.putResume(event, t.digests[eventSlot(event)]); err != nil {
				return err
			}
		}
	}
	for key := range t.dirty {
		var err error
		switch key := key.(type) {
		case stepKey:
			err = t.s.putStep(t.steps[worlds.StepID(key)])
		case hookKey:
			if hook := t.hooks[worlds.HookID(key)]; hook != nil {
				err = t.s.putHook(hook)
			} else {
				err = t.s.deleteHook(worlds.HookID(key))
			}
		case tokenKey:
			err = t.s.putToken(string(key), t.tokens[string(key)])
		case waitKey:
			if !t.run.Status.Terminal() {
				err = t.s.putWait(string(key), *t.waits[string(key)])
			}
		}
		if err != nil {
			return err
		}
	}
	for id, disposal := range t.disposals {
		if err := t.s.putDisposal(id, disposal); err != nil {
			return err
		}
	}
	if t.run.Status.Terminal() {
		// A run's waits go when it ends.
		if err := t.s.deleteWaits(t.run.RunID); err != nil {
			return err
		}
	}
	t.run.EventCount += len(t.appended)
	if err := t.s.putRun(t.run); err != nil {
		return err
	}
	if purge {
		t.purged = true
		return t.s.purgeRun(t.run)
	}
	return nil
}

// applyRetention deletes the payloads of the appended events of a run whose
// data is gone, as a step still running when its run's data was deleted
// settles after it. When the appends finish a run with $retention "0", it
// sets the run's ExpiredAt and reports that the rest of the run's data is to
// be deleted with them.
func (t *txn) applyRetention(now time.Time) bool {
	finished := false
	for _, event := range t.appended {
		switch event.EventType {
		case worlds.EventTypeRunCompleted, worlds.EventTypeRunFailed, worlds.EventTypeRunCancelled:
			finished = true
		}
	}
	purge := finished && worlds.ReadRunRetention(t.run.Attributes) == worlds.RetainNone && t.run.ExpiredAt == nil
	if purge {
		t.run.ExpiredAt = &now
	}
	if purge || worlds.RunDataExpired(t.run.Run, now) {
		for index, event := range t.appended {
			t.appended[index].Data = worlds.ScrubEventData(event.EventType, event.Data)
		}
	}
	return purge
}

// fence returns an *InBandSupersededError when an in-band write's count is not the
// run's current InBandCount.
func (t *txn) fence(count *int) error {
	if count != nil && *count != t.run.InBandCount {
		return &worlds.InBandSupersededError{EventCount: t.run.EventCount, InBandCount: t.run.InBandCount}
	}
	return nil
}

// advance stages appended more in-band events on the run, which commits them
// with the events.
func (t *txn) advance(count *int, appended int) {
	if count != nil {
		t.run.InBandCount += appended
	}
}

// eventSlot returns the slot of an event this World allocated.
func eventSlot(event worlds.Event) int {
	slot, _ := worlds.EventSlot(event.EventID)
	return int(slot)
}

// load returns the event in slot, from the staged appends or the committed log.
func (t *txn) load(slot int) (worlds.Event, bool, error) {
	for _, event := range t.appended {
		if eventSlot(event) == slot {
			return event, true, nil
		}
	}
	return t.s.readEvent(t.run.RunID, slot)
}

// result returns the result of appending event. A step_created or
// hook_created result carries the view as event left it, with the payload
// already in hand.
func (t *txn) result(event worlds.Event, delta []worlds.Event) (worlds.EventResult, error) {
	result := worlds.EventResult{EventID: event.EventID, EventType: event.EventType, CreatedAt: event.CreatedAt, Data: bytes.Clone(event.Data), Events: delta, AllocatedEventCount: 1, InBandCount: t.run.InBandCount}
	result.LockHandoffs, result.LockTick = t.takeLockAnswer()
	if event.EventType == worlds.EventTypeHookCreated {
		if hook := t.hooks[worlds.HookID(event.CorrelationID)]; hook != nil {
			value := hook.Hook
			value.Metadata = worlds.EventPayload(event)
			result.Hook = &value
		}
	}
	if event.EventType == worlds.EventTypeStepCreated {
		if step := t.steps[worlds.StepID(event.CorrelationID)]; step != nil {
			value := step.Step
			value.Input = worlds.EventPayload(event)
			result.Step, result.StepCreated = &value, true
		}
	}
	if event.EventType == worlds.EventTypeWaitCreated || event.EventType == worlds.EventTypeWaitCompleted {
		events, err := t.correlated(event.CorrelationID)
		if err != nil {
			return worlds.EventResult{}, err
		}
		result.Wait = worlds.WaitOfEvents(t.run.RunID, event.CorrelationID, events)
	}
	return result, nil
}

// delta returns the committed events selected by options.
func (s *store) delta(run runRecord, params worlds.EventsCreateParams) ([]worlds.Event, error) {
	start := run.EventCount
	if params.EventCount != nil {
		start = min(max(*params.EventCount, 0), run.EventCount)
	} else if slot := eventCursor(params.SinceCursor); slot > 0 {
		start = min(slot, run.EventCount)
	}
	if start >= run.EventCount {
		return nil, nil
	}
	events, err := s.readEvents(run.RunID, start+1, run.EventCount)
	return worlds.ResolveEvents(events, params.ResolveData), err
}

// refused is a refusal a write commits: the transaction keeps what it
// recorded, such as a start hook candidate's permanent rejection, and the
// call returns err.
type refused struct{ err error }

func (r *refused) Error() string { return r.err.Error() }

// commitRefusal runs fn in a write transaction, committing it when fn returns
// nil or a *refused, whose error it then returns.
func (w *World) commitRefusal(ctx context.Context, fn func(*store) error) error {
	var refusal *refused
	err := w.write(ctx, func(s *store) error {
		refusal = nil
		err := fn(s)
		if errors.As(err, &refusal) {
			return nil
		}
		return err
	})
	if err == nil && refusal != nil {
		return refusal.err
	}
	return err
}

func (w *World) EventsCreateRun(ctx context.Context, input worlds.EventRunCreatedRequest) (worlds.EventResult, error) {
	result, err := w.eventsCreateRun(ctx, input)
	if err == nil {
		result.MaxEvents = new(worlds.MaxEventsPerRun())
	}
	return result, err
}

// eventsCreateRun creates the run input describes.
func (w *World) eventsCreateRun(ctx context.Context, input worlds.EventRunCreatedRequest) (worlds.EventResult, error) {
	if input.RunID == "" {
		return worlds.EventResult{}, worlds.ErrEventInvalid
	}
	if err := checkID("run ID", string(input.RunID)); err != nil {
		return worlds.EventResult{}, err
	}
	var result worlds.EventResult
	err := w.commitRefusal(ctx, func(s *store) error {
		var err error
		result, err = w.createRun(s, input, w.clock())
		return err
	})
	return result, err
}

// createRun creates a run and its run_created event, with its start hook. A
// start hook candidate the World refuses returns a *refused, which commits
// the refusal.
func (w *World) createRun(s *store, input worlds.EventRunCreatedRequest, now time.Time) (worlds.EventResult, error) {
	// The run ID and attributes are checked.
	if err := worlds.CheckRunCreation(input, now); err != nil {
		return worlds.EventResult{}, err
	}
	if input.StartHook != nil {
		// A refused candidate stays refused.
		if decision, err := s.getRejection(input.RunID); err != nil {
			return worlds.EventResult{}, err
		} else if decision != nil {
			return worlds.EventResult{}, worlds.StartHookRejectionRefusal(input, *decision)
		}
	}
	if existing, err := s.getRunAnyTag(input.RunID); err == nil {
		// A repeat of an accepted start returns its run_created.
		created, _, err := s.readEvent(existing.RunID, 1)
		if err != nil {
			return worlds.EventResult{}, err
		}
		if err := worlds.ExistingRunRefusal(created.Data, input); err != nil {
			return worlds.EventResult{}, err
		}
		return worlds.EventResult{EventID: created.EventID, EventType: created.EventType, CreatedAt: created.CreatedAt, InBandCount: 1}, nil
	} else if !errors.Is(err, worlds.ErrRunNotFound) {
		return worlds.EventResult{}, err
	}
	payload, err := worlds.RunCreatedData(input)
	if err != nil {
		return worlds.EventResult{}, err
	}
	attributes := maps.Clone(input.Attributes)
	if attributes == nil {
		attributes = map[string]string{}
	}
	// A run is created at the newest spec version the World's capabilities
	// allow, so its calls can use them.
	specVersion := cmp.Or(input.SpecVersion, worlds.MintedSpecVersion(w.Capabilities()))
	run := runRecord{Run: worlds.Run{RunID: input.RunID, WorkflowName: input.WorkflowName, Status: worlds.StatusPending, Attributes: attributes, DeploymentID: input.DeploymentID, EncryptionPublicKey: input.EncryptionPublicKey, ExecutionContext: input.ExecutionContext, InBandCount: 1, SpecVersion: specVersion, CreatedAt: now, UpdatedAt: now, StartHook: worlds.RunEchoStartHook(payload)}, EventCount: 1}
	event := worlds.Event{RunID: input.RunID, EventID: worlds.EventIDForSlot(1), EventType: worlds.EventTypeRunCreated, Data: payload, CreatedAt: now, SpecVersion: specVersion}
	if start := input.StartHook; start != nil {
		if start.Token == "" {
			return worlds.EventResult{}, worlds.ErrEventInvalid
		}
		if worlds.StartHookCandidateExpired(input.RunID, now) {
			return worlds.EventResult{}, worlds.ErrStartHookRejected
		}
		if start.TokenRetentionUntil != nil && start.TokenRetentionUntil.After(now.Add(w.hookRetentionLimit)) {
			return worlds.EventResult{}, fmt.Errorf("%w: hook retention cannot exceed %s in the local World", worlds.ErrStartHookRejected, w.hookRetentionLimit)
		}
		// The start hook claims its token with the run, or no run is
		// created, and the candidate's refusal is permanent.
		owner, err := s.getToken(start.Token)
		if err != nil {
			return worlds.EventResult{}, err
		}
		if held, err := s.tokenHeld(owner, now); err != nil {
			return worlds.EventResult{}, err
		} else if held {
			decision := worlds.StartHookDecision{Token: start.Token, ConflictingRunID: owner.RunID}
			if err := s.putRejection(input.RunID, decision); err != nil {
				return worlds.EventResult{}, err
			}
			return worlds.EventResult{}, &refused{decision.Err()}
		}
		hook := &hookRecord{Hook: worlds.Hook{RunID: input.RunID, HookID: worlds.StartHookID(input.RunID), Token: start.Token, TokenRetentionUntil: start.TokenRetentionUntil, ResumeContext: input.HookResumeContext(), SpecVersion: specVersion, CreatedAt: now}}
		if owner != nil {
			// The previous owner's claim lapsed: it goes with its token.
			if err := s.deleteHook(owner.HookID); err != nil {
				return worlds.EventResult{}, err
			}
		}
		if err := s.putHook(hook); err != nil {
			return worlds.EventResult{}, err
		}
		if err := s.putToken(start.Token, &tokenRecord{HookID: hook.HookID, RunID: input.RunID, TokenRetentionUntil: start.TokenRetentionUntil}); err != nil {
			return worlds.EventResult{}, err
		}
	}
	if err := s.insertEvent(event); err != nil {
		return worlds.EventResult{}, err
	}
	if err := s.putRun(run); err != nil {
		return worlds.EventResult{}, err
	}
	// run_created takes the first position, which counts as in-band.
	return worlds.EventResult{EventID: event.EventID, EventType: event.EventType, CreatedAt: now, AllocatedEventCount: 1, InBandCount: 1}, nil
}

func (w *World) EventsCreate(ctx context.Context, input worlds.EventsCreateParams) (worlds.EventResult, error) {
	result, err := w.eventsCreate(ctx, input)
	if err == nil {
		result.MaxEvents = new(worlds.MaxEventsPerRun())
	}
	return result, err
}

// eventsCreate appends input's event.
func (w *World) eventsCreate(ctx context.Context, input worlds.EventsCreateParams) (worlds.EventResult, error) {
	if err := checkAppendIDs(input.RunID, input.Event); err != nil {
		return worlds.EventResult{}, err
	}
	if input.Event.EventType == worlds.EventTypeHookCreated {
		return w.createHook(ctx, input)
	}
	if !validAppend(input.Event.EventType) {
		return worlds.EventResult{}, worlds.ErrEventInvalid
	}
	var result worlds.EventResult
	purged := false
	err := w.commitRefusal(ctx, func(s *store) error {
		var err error
		result, purged, err = w.appendEvent(s, input)
		return err
	})
	if purged {
		w.maintain(ctx)
	}
	return result, err
}

// appendEvent appends one event in the write transaction s.
func (w *World) appendEvent(s *store, input worlds.EventsCreateParams) (worlds.EventResult, bool, error) {
	now := s.clock()
	if input.Event.EventType == worlds.EventTypeRunStarted {
		// A first delivery's run_started creates a run whose run_created never
		// landed, and is stored without the creation it carries.
		var created worlds.DataRunCreated
		if json.Unmarshal(input.Event.Data, &created) == nil && created.WorkflowName != "" {
			if _, err := s.getRunAnyTag(input.RunID); errors.Is(err, worlds.ErrRunNotFound) {
				creation := worlds.EventRunCreatedRequest{RunID: input.RunID, WorkflowName: created.WorkflowName, Input: created.Input, Attributes: created.Attributes, DeploymentID: created.DeploymentID, EncryptionPublicKey: created.EncryptionPublicKey, ExecutionContext: created.ExecutionContext, StartHook: created.StartHook, AllowReservedAttributes: created.AllowReservedAttributes, FromRunStarted: true, SpecVersion: input.Event.SpecVersion}
				if _, err := w.createRun(s, creation, now); err != nil && !errors.Is(err, worlds.ErrRunAlreadyExists) {
					return worlds.EventResult{}, false, err
				}
			} else if err != nil {
				return worlds.EventResult{}, false, err
			}
		}
		input.Event.Data = nil
	}
	t, err := begin(s, input.RunID)
	if err != nil {
		return worlds.EventResult{}, false, err
	}
	if err := t.fence(input.InBandCount); err != nil {
		return worlds.EventResult{}, false, err
	}
	resumeID := ""
	if input.Event.EventType == worlds.EventTypeHookReceived {
		resumeID = input.ResumeID
	}
	var replay worlds.EventID
	if hookID, digest, slot, ok, err := s.getResume(t.run.RunID, resumeID); err != nil {
		return worlds.EventResult{}, false, err
	} else if ok && resumeID != "" {
		// A repeat of a resume returns the event it committed, whatever
		// happened to the hook or run since.
		if err := worlds.CheckResumeReplay(input.Event, input.ResumePayloadDigest, hookID, digest); err != nil {
			return worlds.EventResult{}, false, err
		}
		replay = worlds.EventIDForSlot(uint64(slot))
	} else if replay, err = t.admit(input.Event, input.InBandCount != nil, now); err != nil {
		return worlds.EventResult{}, false, err
	}
	createdAt := eventTime(input.Event, input.InBandCount, now)
	if replay == "" {
		if input.Event, err = t.decide(input.Event, input.InBandCount != nil, createdAt, now); err != nil {
			return worlds.EventResult{}, false, err
		}
	}
	delta, err := s.delta(t.run, input)
	if err != nil {
		return worlds.EventResult{}, false, err
	}
	if replay == noEvent {
		return worlds.EventResult{Events: delta, InBandCount: t.run.InBandCount}, false, nil
	}
	if replay != "" {
		// A repeat of a resume returns the event it committed.
		result := worlds.EventResult{EventID: replay, EventType: input.Event.EventType, Events: delta, InBandCount: t.run.InBandCount}
		if earlier, ok, err := t.load(eventSlot(worlds.Event{EventID: replay})); err != nil {
			return worlds.EventResult{}, false, err
		} else if ok {
			result.CreatedAt, result.Data = earlier.CreatedAt, earlier.Data
		}
		return result, false, nil
	}
	event, err := t.append(input.Event, input.InBandCount, createdAt)
	if err != nil {
		return worlds.EventResult{}, false, err
	}
	if resumeID != "" {
		t.appended[len(t.appended)-1].ResumeID, event.ResumeID = resumeID, resumeID
		t.digests[eventSlot(event)] = input.ResumePayloadDigest
	}
	t.advance(input.InBandCount, 1)
	if err := t.commit(); err != nil {
		return worlds.EventResult{}, false, err
	}
	result, err := t.result(event, delta)
	return result, t.purged, err
}

// EventsCreateBatch stages each admitted event in one txn and commits them
// together. A refused event is left out without touching the staged state,
// so the others keep their own outcomes.
func (w *World) EventsCreateBatch(ctx context.Context, input worlds.EventsCreateBatchParams) (worlds.EventBatchResult, error) {
	for _, value := range input.Events {
		if !validAppend(value.EventType) || value.EventType == worlds.EventTypeHookCreated {
			return worlds.EventBatchResult{}, worlds.ErrEventInvalid
		}
		if lockEvent(value.EventType) {
			// A lock write answers with its handoffs and tick, or is refused
			// while it waits keeping what it decided: it goes alone.
			return worlds.EventBatchResult{}, fmt.Errorf("%w: %s cannot be written in a batch", worlds.ErrEventInvalid, value.EventType)
		}
		if err := checkAppendIDs(input.RunID, value); err != nil {
			return worlds.EventBatchResult{}, err
		}
	}
	var result worlds.EventBatchResult
	purged := false
	err := w.write(ctx, func(s *store) error {
		var err error
		result, purged, err = appendBatch(s, input)
		return err
	})
	if purged {
		w.maintain(ctx)
	}
	return result, err
}

func appendBatch(s *store, input worlds.EventsCreateBatchParams) (worlds.EventBatchResult, bool, error) {
	t, err := begin(s, input.RunID)
	if err != nil {
		return worlds.EventBatchResult{}, false, err
	}
	if err := t.fence(input.InBandCount); err != nil {
		return worlds.EventBatchResult{}, false, err
	}
	result := worlds.EventBatchResult{Results: make([]worlds.EventBatchItemResult, len(input.Events))}
	if input.EventCount != nil {
		if result.Events, err = s.delta(t.run, worlds.EventsCreateParams{EventCount: input.EventCount}); err != nil {
			return worlds.EventBatchResult{}, false, err
		}
	}
	// A refused event refuses the later events of its correlation ID, and
	// in band a refused outcome refuses every later event.
	refusedIDs := map[string]bool{}
	barrier := false
	for index, value := range input.Events {
		if barrier {
			result.Results[index].Err = fmt.Errorf("%w: an earlier outcome of the batch was refused", worlds.ErrStepNotStartable)
			continue
		}
		if value.CorrelationID != "" && refusedIDs[value.CorrelationID] {
			result.Results[index].Err = fmt.Errorf("%w: an earlier event of %s was refused", worlds.ErrStepNotStartable, value.CorrelationID)
			barrier = input.InBandCount != nil && batchOutcome(value.EventType)
			continue
		}
		now := s.clock()
		createdAt := eventTime(value, input.InBandCount, now)
		replay, err := t.admit(value, input.InBandCount != nil, now)
		if err == nil && replay != "" {
			err = fmt.Errorf("%w: batch repeats %s %s", worlds.ErrEntityConflict, value.EventType, value.CorrelationID)
		}
		decided := value
		if err == nil {
			decided, err = t.decide(value, input.InBandCount != nil, createdAt, now)
		}
		if err != nil && !worlds.IsEventRefusal(err) {
			return worlds.EventBatchResult{}, false, err
		}
		if err != nil {
			result.Results[index].Err = err
			refusedIDs[value.CorrelationID] = value.CorrelationID != ""
			barrier = input.InBandCount != nil && batchOutcome(value.EventType)
			continue
		}
		event, err := t.append(decided, input.InBandCount, createdAt)
		if err != nil {
			return worlds.EventBatchResult{}, false, err
		}
		if result.Results[index].EventResult, err = t.result(event, nil); err != nil {
			return worlds.EventBatchResult{}, false, err
		}
		result.AllocatedEventCount++
	}
	t.advance(input.InBandCount, result.AllocatedEventCount)
	if err := t.commit(); err != nil {
		return worlds.EventBatchResult{}, false, err
	}
	result.InBandCount = t.run.InBandCount
	for index := range result.Results {
		result.Results[index].InBandCount = result.InBandCount
	}
	return result, t.purged, nil
}

func (w *World) EventsGet(ctx context.Context, input worlds.EventsGetParams) (worlds.Event, error) {
	if err := errors.Join(checkID("run ID", string(input.RunID)), checkID("event ID", string(input.EventID))); err != nil {
		return worlds.Event{}, err
	}
	var event worlds.Event
	err := w.read(ctx, func(s *store) error {
		// A run's events are read whatever its tag: only runs are scoped by
		// tag.
		run, err := s.getRunAnyTag(input.RunID)
		if err != nil {
			return err
		}
		slot, err := worlds.EventSlot(input.EventID)
		if err != nil || int(slot) > run.EventCount {
			return worlds.ErrEventNotFound
		}
		events, err := s.readEvents(input.RunID, int(slot), int(slot))
		if err != nil {
			return err
		}
		if len(events) == 0 {
			return worlds.ErrEventNotFound
		}
		event = worlds.ResolveEvents(events, input.ResolveData)[0]
		return nil
	})
	return event, err
}

func (w *World) EventsList(ctx context.Context, input worlds.EventsListParams) (worlds.EventsListResponse, error) {
	if err := checkID("run ID", string(input.RunID)); err != nil {
		return worlds.EventsListResponse{}, err
	}
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderAscending, worlds.DefaultMaxEventsPerRun)
	// Pages are by slot. The cursor names the last returned event, in either
	// order, and a page ends early once it holds maxEventPageBytes.
	var page worlds.EventsListResponse
	err := w.read(ctx, func(s *store) error {
		// A run's events are read whatever its tag, and a missing run has
		// none.
		run, err := s.getRunAnyTag(input.RunID)
		if errors.Is(err, worlds.ErrRunNotFound) {
			page = worlds.EventsListResponse{PaginatedResponse: worlds.PaginatedResponse[worlds.Event]{Data: []worlds.Event{}}, Snapshot: worlds.EventLogSnapshot{InBandCount: 1}}
			return nil
		}
		if err != nil {
			return err
		}
		events, hasMore, err := s.listEvents(eventQuery{runID: input.RunID, after: eventCursor(input.Pagination.Cursor), descending: input.Pagination.SortOrder == worlds.SortOrderDescending, limit: input.Pagination.Limit, capped: true})
		if err != nil {
			return err
		}
		// The run's row holds both counters, read in the page's snapshot.
		page = worlds.EventsListResponse{PaginatedResponse: eventsPage(worlds.ResolveEvents(events, input.ResolveData), hasMore), Snapshot: worlds.EventLogSnapshot{EventCount: run.EventCount, InBandCount: run.InBandCount}, MaxEvents: new(worlds.MaxEventsPerRun())}
		return nil
	})
	return page, err
}

func (w *World) EventsListByCorrelationID(ctx context.Context, input worlds.EventsListByCorrelationIDParams) (worlds.PaginatedResponse[worlds.Event], error) {
	if err := errors.Join(checkID("run ID", string(input.RunID)), checkID("correlation ID", input.CorrelationID)); err != nil {
		return worlds.PaginatedResponse[worlds.Event]{}, err
	}
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderAscending, 20)
	var page worlds.PaginatedResponse[worlds.Event]
	err := w.read(ctx, func(s *store) error {
		// A missing run has no events.
		events, hasMore, err := s.listEvents(eventQuery{runID: input.RunID, correlationID: input.CorrelationID, after: eventCursor(input.Pagination.Cursor), descending: input.Pagination.SortOrder == worlds.SortOrderDescending, limit: input.Pagination.Limit, capped: true})
		if err != nil {
			return err
		}
		page = eventsPage(worlds.ResolveEvents(events, input.ResolveData), hasMore)
		return nil
	})
	return page, err
}

// checkAppendIDs refuses an append whose run ID or correlation ID, when it
// has one, is unsafe. A step, hook, or wait event names its entity by its
// correlation ID, so it must have one.
func checkAppendIDs(runID worlds.RunID, event worlds.EventsCreateRequest) error {
	if runID != "" {
		if err := checkID("run ID", string(runID)); err != nil {
			return err
		}
	}
	if event.CorrelationID != "" || correlated(event.EventType) {
		return checkID("correlation ID", event.CorrelationID)
	}
	return nil
}

// correlated reports whether an event of eventType belongs to the step,
// hook, wait, or rate limit or lock call its correlation ID names.
func correlated(eventType worlds.EventType) bool {
	switch eventType {
	case worlds.EventTypeStepCreated, worlds.EventTypeStepStarted, worlds.EventTypeStepCompleted, worlds.EventTypeStepFailed, worlds.EventTypeStepRetrying,
		worlds.EventTypeHookCreated, worlds.EventTypeHookReceived, worlds.EventTypeHookDisposed,
		worlds.EventTypeWaitCreated, worlds.EventTypeWaitCompleted,
		worlds.EventTypeRateCreated, worlds.EventTypeRateAcquired, worlds.EventTypeRateFailed,
		worlds.EventTypeLockCreated, worlds.EventTypeLockAcquired, worlds.EventTypeLockReleased, worlds.EventTypeLockFailed:
		return true
	}
	return false
}

// lockEvent reports whether eventType is a lock call's.
func lockEvent(eventType worlds.EventType) bool {
	switch eventType {
	case worlds.EventTypeLockCreated, worlds.EventTypeLockAcquired, worlds.EventTypeLockReleased, worlds.EventTypeLockFailed:
		return true
	}
	return false
}

// batchOutcome reports whether an in-band batch's event of eventType is an
// outcome, whose refusal refuses every later event of the batch: what a
// later step may have been decided from.
func batchOutcome(eventType worlds.EventType) bool {
	switch eventType {
	case worlds.EventTypeStepCompleted, worlds.EventTypeStepFailed, worlds.EventTypeStepRetrying, worlds.EventTypeWaitCompleted, worlds.EventTypeRateAcquired:
		return true
	}
	return false
}

func validAppend(eventType worlds.EventType) bool {
	return eventType.Creatable()
}

func eventsPage(events []worlds.Event, hasMore bool) worlds.PaginatedResponse[worlds.Event] {
	page := worlds.PaginatedResponse[worlds.Event]{Data: events, HasMore: hasMore && len(events) > 0}
	// The last page's cursor resumes after it.
	if len(events) > 0 {
		page.Cursor = eventCursorPrefix + string(events[len(events)-1].EventID)
	}
	return page
}

// maintain returns the space a purge freed, after its commit.
func (w *World) maintain(ctx context.Context) {
	if db, err := w.usable(); err == nil {
		db.maintain(ctx)
	}
}
