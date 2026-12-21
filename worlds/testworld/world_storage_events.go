package testworld

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"sort"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

func (m *World) EventsCreate(ctx context.Context, input worlds.EventsCreateParams) (worlds.EventResult, error) {
	result, err := m.eventsCreate(ctx, input)
	if err == nil {
		result.MaxEvents = new(worlds.DefaultMaxEventsPerRun)
	}
	return result, err
}

// eventsCreate appends input's event.
func (m *World) eventsCreate(ctx context.Context, input worlds.EventsCreateParams) (worlds.EventResult, error) {
	if input.Event.EventType == worlds.EventTypeHookCreated {
		return m.createHook(ctx, input)
	}
	if err := ctx.Err(); err != nil {
		return worlds.EventResult{}, err
	}
	if !input.Event.EventType.Creatable() {
		return worlds.EventResult{}, worlds.ErrEventInvalid
	}
	if input.Event.EventType == worlds.EventTypeRunStarted {
		// A first delivery's run_started creates a run whose run_created never
		// landed, and is stored without the creation it carries.
		if err := worlds.CreateRunForStart(ctx, m, input.RunID, input.Event); err != nil {
			return worlds.EventResult{}, err
		}
		input.Event.Data = nil
	}
	defer m.notify()
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.runs[input.RunID]; !ok {
		return worlds.EventResult{}, worlds.ErrRunNotFound
	}
	if err := m.fenceLocked(input.RunID, input.InBandCount); err != nil {
		return worlds.EventResult{}, err
	}
	resumeKey := ""
	if input.Event.EventType == worlds.EventTypeHookReceived && input.ResumeID != "" {
		// A repeat of a resume returns the event it committed.
		resumeKey = string(input.RunID) + "/" + input.ResumeID
		if claim, ok := m.resumes[resumeKey]; ok {
			if err := worlds.CheckResumeReplay(input.Event, input.ResumePayloadDigest, claim.hookID, claim.digest); err != nil {
				return worlds.EventResult{}, err
			}
			for _, event := range m.events[input.RunID] {
				if event.EventID == claim.eventID {
					result := m.eventResultLocked(event, nil, false)
					result.Events = worlds.ResolveEvents(m.deltaLocked(input.RunID, input.EventCount, input.SinceCursor), input.ResolveData)
					result.InBandCount = m.runs[input.RunID].InBandCount
					return result, nil
				}
			}
		}
	}
	if result, duplicate, err := m.admitLocked(input.RunID, input.Event, input.InBandCount != nil); err != nil || duplicate {
		if duplicate {
			result.Events = worlds.ResolveEvents(m.deltaLocked(input.RunID, input.EventCount, input.SinceCursor), input.ResolveData)
			result.InBandCount = m.runs[input.RunID].InBandCount
		}
		return result, err
	}
	// A rate limit or lock write commits what the World decided in its
	// place.
	at := m.createdAt(input.Event, input.InBandCount)
	var outcome lockOutcome
	decided, err := m.decideLocked(input.RunID, input.Event, input.InBandCount != nil, at, &outcome)
	if err != nil {
		return worlds.EventResult{}, err
	}
	event := m.newEventLocked(input.RunID, decided, input.InBandCount, at)
	if resumeKey != "" {
		event.ResumeID = input.ResumeID
		m.resumes[resumeKey] = resumeClaim{hookID: worlds.HookID(input.Event.CorrelationID), digest: input.ResumePayloadDigest, eventID: event.EventID}
	}
	before := worlds.ResolveEvents(m.deltaLocked(input.RunID, input.EventCount, input.SinceCursor), input.ResolveData)
	m.appendLocked(event, &outcome)
	result := m.eventResultLocked(event, before, true)
	result.InBandCount = m.advanceLocked(input.RunID, input.InBandCount, 1)
	result.LockHandoffs, result.LockTick = outcome.handoffs, outcome.tick
	return result, nil
}

// newEventLocked returns the event that appends value to the run's log at
// its next slot, created at at. An in-band write keeps its ConsumedThrough.
func (m *World) newEventLocked(runID worlds.RunID, value worlds.EventsCreateRequest, inBand *int, at time.Time) worlds.Event {
	event := worlds.Event{RunID: runID, EventID: worlds.EventIDForSlot(uint64(len(m.events[runID]) + 1)), EventType: value.EventType, CorrelationID: value.CorrelationID, Data: bytes.Clone(value.Data), CreatedAt: at, SpecVersion: worlds.EventSpecVersion(value.SpecVersion)}
	if inBand != nil && value.ConsumedThrough != nil {
		through := *value.ConsumedThrough
		event.ConsumedThrough = &through
	}
	return event
}

// appendLocked appends event to its run's log and updates the views it
// changes. A run that ends gives back its lock calls, and the slots that
// frees are handed off in outcome.
func (m *World) appendLocked(event worlds.Event, outcome *lockOutcome) {
	m.events[event.RunID] = append(m.events[event.RunID], event)
	m.materializeLocked(event)
	switch event.EventType {
	case worlds.EventTypeRunCompleted, worlds.EventTypeRunFailed, worlds.EventTypeRunCancelled:
		outcome.handoffs = append(outcome.handoffs, m.reclaimRunLocksLocked(event.RunID)...)
	}
}

// decideLocked returns the event a write commits: a rate limit or lock
// write's decision, or requested itself. A lock write's handoffs and tick
// go in outcome.
func (m *World) decideLocked(runID worlds.RunID, requested worlds.EventsCreateRequest, inBand bool, at time.Time, outcome *lockOutcome) (worlds.EventsCreateRequest, error) {
	var (
		eventType worlds.EventType
		data      []byte
		err       error
	)
	switch requested.EventType {
	case worlds.EventTypeRateCreated, worlds.EventTypeRateAcquired, worlds.EventTypeRateFailed:
		if err := checkCallWrite(requested.EventType, m.runs[runID].SpecVersion, worlds.SpecVersionRateLimits, inBand); err != nil {
			return requested, err
		}
		if requested.EventType == worlds.EventTypeRateCreated {
			eventType, data, err = m.createRateLocked(runID, requested, at)
		} else {
			eventType, data, err = m.acquireRateLocked(runID, requested, at)
		}
	case worlds.EventTypeLockCreated, worlds.EventTypeLockAcquired, worlds.EventTypeLockReleased, worlds.EventTypeLockFailed:
		if err := checkCallWrite(requested.EventType, m.runs[runID].SpecVersion, worlds.SpecVersionLocks, inBand); err != nil {
			return requested, err
		}
		run := m.runs[runID]
		switch requested.EventType {
		case worlds.EventTypeLockCreated:
			eventType, data, err = m.createLockLocked(run, requested, outcome)
		case worlds.EventTypeLockAcquired:
			eventType, data, err = m.acquireLockLocked(run, requested, outcome)
		default:
			eventType, data, err = m.releaseLockLocked(run, requested, outcome)
		}
	default:
		return requested, nil
	}
	if err != nil {
		return requested, err
	}
	requested.EventType, requested.Data = eventType, data
	return requested, nil
}

// checkCallWrite returns an error matching worlds.ErrEventInvalid for a rate
// limit or lock write a World never decides: a rate_failed or lock_failed,
// which only the World writes, one on a run older than minVersion, the spec
// version that added it, or one out of band.
func checkCallWrite(eventType worlds.EventType, runVersion, minVersion int, inBand bool) error {
	switch {
	case eventType == worlds.EventTypeRateFailed || eventType == worlds.EventTypeLockFailed:
		return fmt.Errorf("%w: %s is written only by the world", worlds.ErrEventInvalid, eventType)
	case runVersion < minVersion:
		return fmt.Errorf("%w: %s can only be written to a run stamped at spec version %d or later", worlds.ErrEventInvalid, eventType, minVersion)
	case !inBand:
		return fmt.Errorf("%w: %s is written only by the run's orchestrator, in band", worlds.ErrEventInvalid, eventType)
	}
	return nil
}

// createdAt returns the creation time of event: its OccurredAt for an
// in-band write that sets one, and now otherwise.
func (m *World) createdAt(event worlds.EventsCreateRequest, inBand *int) time.Time {
	if inBand != nil && !event.OccurredAt.IsZero() {
		return event.OccurredAt.UTC()
	}
	return m.now()
}

// fenceLocked returns an *InBandSupersededError when an in-band write's count is
// not the run's current InBandCount.
func (m *World) fenceLocked(runID worlds.RunID, count *int) error {
	if count != nil && *count != m.runs[runID].InBandCount {
		return &worlds.InBandSupersededError{EventCount: len(m.events[runID]), InBandCount: m.runs[runID].InBandCount}
	}
	return nil
}

// advanceLocked adds appended to the run's InBandCount for an in-band write
// and returns the count.
func (m *World) advanceLocked(runID worlds.RunID, count *int, appended int) int {
	run := m.runs[runID]
	if count != nil {
		run.InBandCount += appended
		m.runs[runID] = run
	}
	return run.InBandCount
}

func (m *World) EventsCreateRun(ctx context.Context, input worlds.EventRunCreatedRequest) (worlds.EventResult, error) {
	result, err := m.eventsCreateRun(ctx, input)
	if err == nil {
		result.MaxEvents = new(worlds.DefaultMaxEventsPerRun)
	}
	return result, err
}

// eventsCreateRun creates the run input describes.
func (m *World) eventsCreateRun(ctx context.Context, input worlds.EventRunCreatedRequest) (worlds.EventResult, error) {
	if err := ctx.Err(); err != nil {
		return worlds.EventResult{}, err
	}
	defer m.notify()
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.createRunLocked(input)
}

func (m *World) createRunLocked(input worlds.EventRunCreatedRequest) (worlds.EventResult, error) {
	if input.RunID == "" {
		return worlds.EventResult{}, worlds.ErrEventInvalid
	}
	// The run ID and attributes are checked.
	if err := worlds.CheckRunCreation(input, m.now()); err != nil {
		return worlds.EventResult{}, err
	}
	if decision, ok := m.startDecisions[input.RunID]; ok && input.StartHook != nil {
		// A refused candidate stays refused.
		return worlds.EventResult{}, worlds.StartHookRejectionRefusal(input, decision)
	}
	if _, exists := m.runs[input.RunID]; exists {
		created := m.events[input.RunID][0]
		if err := worlds.ExistingRunRefusal(created.Data, input); err != nil {
			return worlds.EventResult{}, err
		}
		return worlds.EventResult{EventID: created.EventID, EventType: created.EventType, CreatedAt: created.CreatedAt, InBandCount: m.runs[input.RunID].InBandCount}, nil
	}
	now := m.now()
	if input.StartHook != nil {
		if input.StartHook.Token == "" {
			return worlds.EventResult{}, worlds.ErrEventInvalid
		}
		if worlds.StartHookCandidateExpired(input.RunID, now) {
			return worlds.EventResult{}, worlds.ErrStartHookRejected
		}
		// The start hook claims its token with the run, or no run is
		// created, and the candidate's refusal is permanent.
		m.expireTokenLocked(input.StartHook.Token, now)
		if owner := m.tokens[input.StartHook.Token]; owner != "" {
			decision := worlds.StartHookDecision{Token: input.StartHook.Token, ConflictingRunID: m.hooks[owner].RunID}
			m.startDecisions[input.RunID] = decision
			return worlds.EventResult{}, decision.Err()
		}
	}
	payload, err := worlds.RunCreatedData(input)
	if err != nil {
		return worlds.EventResult{}, err
	}
	// run_created takes the first position, which counts as in-band.
	run := worlds.Run{RunID: input.RunID, WorkflowName: input.WorkflowName, Status: worlds.StatusPending, Attributes: maps.Clone(input.Attributes), DeploymentID: input.DeploymentID, EncryptionPublicKey: input.EncryptionPublicKey, ExecutionContext: input.ExecutionContext, InBandCount: 1, SpecVersion: cmp.Or(input.SpecVersion, worlds.MintedSpecVersion(m.Capabilities())), CreatedAt: now, UpdatedAt: now, StartHook: worlds.RunEchoStartHook(payload)}
	if run.Attributes == nil {
		run.Attributes = make(map[string]string)
	}
	m.runs[input.RunID] = run
	m.events[input.RunID] = []worlds.Event{{RunID: input.RunID, EventID: worlds.EventIDForSlot(1), EventType: worlds.EventTypeRunCreated, Data: payload, CreatedAt: now, SpecVersion: run.SpecVersion}}
	if hook := input.StartHook; hook != nil {
		id := worlds.StartHookID(input.RunID)
		m.hooks[id] = worlds.Hook{RunID: input.RunID, HookID: id, Token: hook.Token, TokenRetentionUntil: hook.TokenRetentionUntil, ResumeContext: run.HookResumeContext(), SpecVersion: run.SpecVersion, CreatedAt: now}
		m.tokens[hook.Token] = id
	}
	return worlds.EventResult{EventID: worlds.EventIDForSlot(1), EventType: worlds.EventTypeRunCreated, CreatedAt: now, AllocatedEventCount: 1, InBandCount: 1}, nil
}

func (m *World) EventsCreateBatch(ctx context.Context, input worlds.EventsCreateBatchParams) (worlds.EventBatchResult, error) {
	if err := ctx.Err(); err != nil {
		return worlds.EventBatchResult{}, err
	}
	for _, value := range input.Events {
		if value.EventType == worlds.EventTypeHookCreated || !value.EventType.Creatable() {
			return worlds.EventBatchResult{}, worlds.ErrEventInvalid
		}
		// A lock write goes one at a time: its answer is the key's state.
		if lockEvent(value.EventType) {
			return worlds.EventBatchResult{}, fmt.Errorf("%w: %s cannot be batched", worlds.ErrEventInvalid, value.EventType)
		}
	}
	defer m.notify()
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.runs[input.RunID]; !ok {
		return worlds.EventBatchResult{}, worlds.ErrRunNotFound
	}
	if err := m.fenceLocked(input.RunID, input.InBandCount); err != nil {
		return worlds.EventBatchResult{}, err
	}
	result := worlds.EventBatchResult{Results: make([]worlds.EventBatchItemResult, len(input.Events))}
	if input.EventCount != nil {
		result.Events = worlds.ResolveEvents(m.deltaLocked(input.RunID, input.EventCount, ""), "")
	}
	inBand := input.InBandCount != nil
	refused := map[string]bool{}
	// An in-band batch is ordered at outcomes: once it refuses one, it
	// refuses every item after it.
	barrier := false
	for index, value := range input.Events {
		if barrier {
			result.Results[index].Err = fmt.Errorf("%w: an outcome before %s %s in the batch was refused", worlds.ErrEntityConflict, value.EventType, value.CorrelationID)
			continue
		}
		if value.CorrelationID != "" && refused[value.CorrelationID] {
			result.Results[index].Err = fmt.Errorf("%w: an earlier event of %s was refused", worlds.ErrStepNotStartable, value.CorrelationID)
			continue
		}
		at := m.createdAt(value, input.InBandCount)
		var outcome lockOutcome
		_, duplicate, err := m.admitLocked(input.RunID, value, inBand)
		if err == nil && duplicate {
			err = fmt.Errorf("%w: batch repeats %s %s", worlds.ErrEntityConflict, value.EventType, value.CorrelationID)
		}
		decided := value
		if err == nil {
			decided, err = m.decideLocked(input.RunID, value, inBand, at, &outcome)
		}
		if err != nil {
			result.Results[index].Err = err
			refused[value.CorrelationID] = value.CorrelationID != ""
			barrier = inBand && batchOutcome(value.EventType)
			continue
		}
		event := m.newEventLocked(input.RunID, decided, input.InBandCount, at)
		m.appendLocked(event, &outcome)
		result.Results[index].EventResult = m.eventResultLocked(event, nil, true)
		result.Results[index].LockHandoffs = outcome.handoffs
		result.AllocatedEventCount++
	}
	result.InBandCount = m.advanceLocked(input.RunID, input.InBandCount, result.AllocatedEventCount)
	for index := range result.Results {
		result.Results[index].InBandCount = result.InBandCount
	}
	return result, nil
}

func (m *World) EventsGet(ctx context.Context, input worlds.EventsGetParams) (worlds.Event, error) {
	if err := ctx.Err(); err != nil {
		return worlds.Event{}, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, event := range m.events[input.RunID] {
		if event.EventID == input.EventID {
			result := cloneEvent(event)
			result.Data = worlds.ResolveEventData(result.EventType, result.Data, input.ResolveData)
			return result, nil
		}
	}
	if _, ok := m.runs[input.RunID]; !ok {
		return worlds.Event{}, worlds.ErrRunNotFound
	}
	return worlds.Event{}, worlds.ErrEventNotFound
}

func (m *World) createHook(ctx context.Context, input worlds.EventsCreateParams) (worlds.EventResult, error) {
	// Serialize token ownership and record a forced takeover in the previous
	// owner's run before making the token visible to the claimant.
	if err := ctx.Err(); err != nil {
		return worlds.EventResult{}, err
	}
	if input.Event.EventType != worlds.EventTypeHookCreated {
		return worlds.EventResult{}, worlds.ErrEventInvalid
	}
	var created worlds.DataHookCreated
	if err := json.Unmarshal(input.Event.Data, &created); err != nil || created.Token == "" || input.Event.CorrelationID == string(worlds.StartHookID(input.RunID)) {
		// The start hook's ID is the start hook's alone.
		return worlds.EventResult{}, worlds.ErrEventInvalid
	}
	defer m.notify()
	m.mu.Lock()
	defer m.mu.Unlock()
	claimant, ok := m.runs[input.RunID]
	if !ok {
		return worlds.EventResult{}, worlds.ErrRunNotFound
	}
	if claimant.Status.Terminal() {
		return worlds.EventResult{}, worlds.FinishedRunRefusal(claimant.Status, input.Event)
	}
	if err := m.fenceLocked(input.RunID, input.InBandCount); err != nil {
		return worlds.EventResult{}, err
	}
	// A hook is created once.
	if _, disposed := m.disposals[worlds.HookID(input.Event.CorrelationID)]; disposed || m.hasEventLocked(input.RunID, worlds.EventTypeHookCreated, input.Event.CorrelationID) {
		return worlds.EventResult{}, fmt.Errorf("%w: hook %s already created", worlds.ErrEntityConflict, input.Event.CorrelationID)
	}
	m.expireTokenLocked(created.Token, m.now())
	before := len(m.events[input.RunID])
	result := worlds.EventResult{Events: m.deltaLocked(input.RunID, input.EventCount, input.SinceCursor)}

	if ownerID := m.tokens[created.Token]; ownerID != "" {
		owner := m.hooks[ownerID]
		if !created.Force {
			created.ConflictingRunID = owner.RunID
			input.Event.EventType = worlds.EventTypeHookConflict
		} else {
			// A live owner is woken to read its disposal, so the claim names
			// its workflow. A finished one's hook is disposed of quietly.
			by := &worlds.HookClaimedFrom{RunID: input.RunID, HookID: worlds.HookID(input.Event.CorrelationID)}
			created.ForceClaimedFrom = &worlds.HookClaimedFrom{RunID: owner.RunID, HookID: ownerID}
			if victim, ok := m.runs[owner.RunID]; !ok || victim.Status.Terminal() {
				delete(m.tokens, created.Token)
				delete(m.hooks, ownerID)
				m.disposals[ownerID] = hookDisposal{runID: owner.RunID, forceClaimedBy: by}
			} else {
				created.ForceClaimedFrom.WorkflowName, created.ForceClaimedFrom.DeploymentID, created.ForceClaimedFrom.RunSpecVersion = victim.WorkflowName, victim.DeploymentID, victim.SpecVersion
				data, _ := json.Marshal(worlds.HookDisposedEventData{Token: created.Token, ForceClaimedBy: by})
				forced := worlds.Event{RunID: owner.RunID, EventID: worlds.EventIDForSlot(uint64(len(m.events[owner.RunID]) + 1)), EventType: worlds.EventTypeHookDisposed, CorrelationID: string(ownerID), Data: data, CreatedAt: m.now(), SpecVersion: worlds.SpecVersion}
				m.events[owner.RunID] = append(m.events[owner.RunID], forced)
				m.materializeLocked(forced)
			}
		}
	}
	input.Event.Data, _ = json.Marshal(created)

	event := m.newEventLocked(input.RunID, input.Event, input.InBandCount, m.now())
	m.events[input.RunID] = append(m.events[input.RunID], event)
	m.materializeLocked(event)
	result.Events = append(result.Events, m.events[input.RunID][before:len(m.events[input.RunID])-1]...)
	result = m.eventResultLocked(event, result.Events, true)
	result.AllocatedEventCount = len(m.events[input.RunID]) - before
	result.InBandCount = m.advanceLocked(input.RunID, input.InBandCount, result.AllocatedEventCount)
	return result, nil
}

// admitLocked implements the state-based queue fence. A duplicate start is
// inert and returns the previously committed lifecycle event instead of
// granting another execution. inBand says whether the run's orchestrator
// writes requested.
func (m *World) admitLocked(runID worlds.RunID, requested worlds.EventsCreateRequest, inBand bool) (worlds.EventResult, bool, error) {
	run := m.runs[runID]
	// A run of a newer spec version is a newer release's, and is refused.
	if err := worlds.CheckRunSpecVersion(runID, run.SpecVersion); err != nil {
		return worlds.EventResult{}, false, err
	}
	step, stepExists := m.steps[runID][worlds.StepID(requested.CorrelationID)]
	if run.Status.Terminal() {
		if err := finishedRunRefusal(run.Status, requested); err != nil {
			return worlds.EventResult{}, false, err
		}
	}
	if err := worlds.CheckWaitCompletion(requested, inBand, run.SpecVersion); err != nil {
		return worlds.EventResult{}, false, err
	}
	if requested.EventType == worlds.EventTypeRunStarted && run.Status == worlds.StatusRunning {
		// The run started before: no second run_started is appended, and
		// the answer holds no event.
		return worlds.EventResult{}, true, nil
	}
	// A step is created once, and its other events need it unfinished. A
	// started step may be started again: each start records a new attempt.
	if err := worlds.CheckStepEvent(requested, stepExists, step.Status, step.RetryAfter, run.Status, m.now()); err != nil {
		return worlds.EventResult{}, false, err
	}
	if requested.EventType == worlds.EventTypeAttrSet {
		if err := worlds.CheckAttrSet(run.Attributes, requested.Data); err != nil {
			return worlds.EventResult{}, false, err
		}
	}

	switch requested.EventType {
	case worlds.EventTypeWaitCreated, worlds.EventTypeWaitCompleted, worlds.EventTypeAttrSet:
		// A wait completes once it was created.
		if requested.EventType == worlds.EventTypeWaitCompleted && !m.hasEventLocked(runID, worlds.EventTypeWaitCreated, requested.CorrelationID) {
			return worlds.EventResult{}, false, fmt.Errorf("%w: wait %s not found", worlds.ErrEventNotFound, requested.CorrelationID)
		}
		// A wait is created and completed once, and an attribute write of
		// the workflow is recorded once.
		once := requested.EventType != worlds.EventTypeAttrSet || worlds.WorkflowAttrSet(requested.Data)
		if once && requested.CorrelationID != "" && m.hasEventLocked(runID, requested.EventType, requested.CorrelationID) {
			return worlds.EventResult{}, false, fmt.Errorf("%w: %s %s already recorded", worlds.ErrEntityConflict, requested.EventType, requested.CorrelationID)
		}
	case worlds.EventTypeHookDisposed:
		// A disposed hook is gone, so disposing it again finds no hook.
		hook, exists := m.hooks[worlds.HookID(requested.CorrelationID)]
		if !exists || hook.RunID != runID {
			return worlds.EventResult{}, false, &worlds.HookNotFoundError{Token: requested.CorrelationID}
		}
	}

	if requested.EventType == worlds.EventTypeHookReceived {
		if disposal, disposed := m.disposals[worlds.HookID(requested.CorrelationID)]; disposed && disposal.runID == runID {
			if disposal.forceClaimedBy != nil {
				return worlds.EventResult{}, false, &worlds.HookForceClaimedError{RunID: disposal.forceClaimedBy.RunID, HookID: disposal.forceClaimedBy.HookID}
			}
			return worlds.EventResult{}, false, &worlds.HookNotFoundError{Token: requested.CorrelationID}
		}
		hook := m.hooks[worlds.HookID(requested.CorrelationID)]
		if hook.HookID == "" || hook.RunID != runID || m.tokens[hook.Token] != hook.HookID {
			return worlds.EventResult{}, false, &worlds.HookNotFoundError{Token: requested.CorrelationID}
		}
		if err := worlds.FinishedRunHookRefusal(run.Status, requested); err != nil {
			return worlds.EventResult{}, false, err
		}
	}

	if requested.EventType == worlds.EventTypeHookCreated {
		var created worlds.DataHookCreated
		if json.Unmarshal(requested.Data, &created) == nil {
			m.expireTokenLocked(created.Token, m.now())
			if owner, exists := m.tokens[created.Token]; exists {
				return worlds.EventResult{}, false, &worlds.HookConflictError{Token: created.Token, RunID: m.hooks[owner].RunID}
			}
		}
	}
	return worlds.EventResult{}, false, nil
}

// finishedRunRefusal returns the error refusing requested on a run in
// status, which has finished, or nil. A finished run makes no rate limit or
// lock call and claims no slot: its calls were reclaimed when it ended, and
// a slot it reserved again would only use up a key every run shares. A
// release goes on to find its call reclaimed, and a rate_failed or
// lock_failed to be refused as one only the World writes.
func finishedRunRefusal(status worlds.Status, requested worlds.EventsCreateRequest) error {
	switch requested.EventType {
	case worlds.EventTypeRateCreated, worlds.EventTypeLockCreated:
		return fmt.Errorf("%w: cannot create new entities on run in terminal state %s", worlds.ErrEntityConflict, status)
	case worlds.EventTypeRateAcquired:
		return fmt.Errorf("%w: cannot acquire a rate limit slot on run in terminal state %s", worlds.ErrEntityConflict, status)
	case worlds.EventTypeLockAcquired:
		return fmt.Errorf("%w: cannot acquire a lock on run in terminal state %s", worlds.ErrEntityConflict, status)
	case worlds.EventTypeLockReleased, worlds.EventTypeRateFailed, worlds.EventTypeLockFailed:
		return nil
	}
	return worlds.FinishedRunRefusal(status, requested)
}

// batchOutcome reports whether a batch item of eventType is an outcome the
// workflow consumes before it decides what follows it.
func batchOutcome(eventType worlds.EventType) bool {
	switch eventType {
	case worlds.EventTypeStepCompleted, worlds.EventTypeStepFailed, worlds.EventTypeStepRetrying, worlds.EventTypeWaitCompleted, worlds.EventTypeRateAcquired:
		return true
	}
	return false
}

// lockEvent reports whether eventType is a lock write's.
func lockEvent(eventType worlds.EventType) bool {
	switch eventType {
	case worlds.EventTypeLockCreated, worlds.EventTypeLockAcquired, worlds.EventTypeLockReleased, worlds.EventTypeLockFailed:
		return true
	}
	return false
}

// hasEventLocked reports whether the run's log holds an eventType event of
// correlation.
func (m *World) hasEventLocked(runID worlds.RunID, eventType worlds.EventType, correlation string) bool {
	for _, event := range m.events[runID] {
		if event.EventType == eventType && event.CorrelationID == correlation {
			return true
		}
	}
	return false
}

func (m *World) firstResultLocked(runID worlds.RunID, eventType worlds.EventType, correlation string) worlds.EventResult {
	for _, event := range m.events[runID] {
		if event.EventType == eventType && event.CorrelationID == correlation {
			return m.eventResultLocked(event, nil, false)
		}
	}
	return worlds.EventResult{}
}

func (m *World) lastResultLocked(runID worlds.RunID, eventType worlds.EventType, correlation string) worlds.EventResult {
	for index := len(m.events[runID]) - 1; index >= 0; index-- {
		event := m.events[runID][index]
		if event.EventType == eventType && (correlation == "" || event.CorrelationID == correlation) {
			return m.eventResultLocked(event, nil, false)
		}
	}
	return worlds.EventResult{}
}

func (m *World) eventResultLocked(event worlds.Event, events []worlds.Event, created bool) worlds.EventResult {
	result := worlds.EventResult{EventID: event.EventID, EventType: event.EventType, CreatedAt: event.CreatedAt, Events: events, Data: bytes.Clone(event.Data)}
	if created {
		result.AllocatedEventCount = 1
	}
	if event.EventType == worlds.EventTypeWaitCreated || event.EventType == worlds.EventTypeWaitCompleted {
		result.Wait = worlds.WaitOfEvents(event.RunID, event.CorrelationID, m.events[event.RunID])
	}
	if event.EventType == worlds.EventTypeHookCreated {
		hook := m.hookPayloadLocked(cloneHook(m.hooks[worlds.HookID(event.CorrelationID)]), worlds.ResolveDataAll)
		result.Hook = &hook
	}
	if event.EventType != worlds.EventTypeStepCreated {
		return result
	}
	step := m.steps[event.RunID][worlds.StepID(event.CorrelationID)]
	if step.StepID == "" {
		return result
	}
	step = m.stepPayloadsLocked(step, worlds.ResolveDataAll)
	result.Step = &step
	result.StepCreated = created
	return result
}

func (m *World) deltaLocked(runID worlds.RunID, count *int, cursor string) []worlds.Event {
	log := m.events[runID]
	start := len(log)
	if count != nil {
		start = min(max(*count, 0), len(log))
	} else if cursor != "" {
		if slot, err := worlds.EventSlot(worlds.EventID(cursor)); err == nil {
			start = min(int(slot), len(log))
		}
	}
	result := make([]worlds.Event, 0, len(log)-start)
	for _, event := range log[start:] {
		result = append(result, cloneEvent(event))
	}
	return result
}

func (m *World) materializeLocked(event worlds.Event) {
	run := m.runs[event.RunID]
	now := event.CreatedAt
	// The run itself changes, and is updated, only on its own events.
	switch event.EventType {
	case worlds.EventTypeRunStarted:
		run.UpdatedAt = now
		run.Status, run.StartedAt = worlds.StatusRunning, &now
	case worlds.EventTypeRunCompleted:
		run.UpdatedAt = now
		run.Status, run.CompletedAt = worlds.StatusCompleted, &now
	case worlds.EventTypeRunFailed:
		run.UpdatedAt = now
		run.Status, run.CompletedAt = worlds.StatusFailed, &now
		run.ErrorCode = worlds.RunFailedErrorCode(event.Data)
	case worlds.EventTypeRunCancelled:
		if run.Status != worlds.StatusCancelled {
			run.UpdatedAt = now
			run.Status, run.CompletedAt = worlds.StatusCancelled, &now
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
		if m.steps[event.RunID] == nil {
			m.steps[event.RunID] = make(map[worlds.StepID]worlds.Step)
		}
		id := worlds.StepID(event.CorrelationID)
		m.steps[event.RunID][id] = worlds.Step{RunID: event.RunID, StepID: id, StepName: value.StepName, Status: worlds.StatusPending, SpecVersion: event.SpecVersion, CreatedAt: now, UpdatedAt: now}
	case worlds.EventTypeStepStarted:
		if worlds.StartCreatesStep(event.Data) {
			var value worlds.DataStepStarted
			_ = json.Unmarshal(event.Data, &value)
			if m.steps[event.RunID] == nil {
				m.steps[event.RunID] = make(map[worlds.StepID]worlds.Step)
			}
			id := worlds.StepID(event.CorrelationID)
			m.steps[event.RunID][id] = worlds.Step{RunID: event.RunID, StepID: id, StepName: value.StepName, Status: worlds.StatusPending, SpecVersion: event.SpecVersion, CreatedAt: now, UpdatedAt: now}
		}
		m.updateStepLocked(event, worlds.StatusRunning)
	case worlds.EventTypeStepCompleted:
		m.updateStepLocked(event, worlds.StatusCompleted)
	case worlds.EventTypeStepFailed:
		m.updateStepLocked(event, worlds.StatusFailed)
	case worlds.EventTypeStepRetrying:
		m.updateStepLocked(event, worlds.StatusPending)
	case worlds.EventTypeHookCreated:
		var value worlds.DataHookCreated
		_ = json.Unmarshal(event.Data, &value)
		id := worlds.HookID(event.CorrelationID)
		hook := worlds.Hook{RunID: event.RunID, ResumeContext: run.HookResumeContext(), HookID: id, Token: value.Token, IsWebhook: value.IsWebhook, IsSystem: value.IsSystem, TokenRetentionUntil: value.TokenRetentionUntil, ClaimedFrom: value.ForceClaimedFrom, SpecVersion: event.SpecVersion, CreatedAt: now}
		m.hooks[id], m.tokens[value.Token] = hook, id
	case worlds.EventTypeHookDisposed:
		id := worlds.HookID(event.CorrelationID)
		var disposed worlds.HookDisposedEventData
		_ = json.Unmarshal(event.Data, &disposed)
		m.disposals[id] = hookDisposal{runID: event.RunID, forceClaimedBy: disposed.ForceClaimedBy}
		if hook, ok := m.hooks[id]; ok && m.tokens[hook.Token] == id {
			delete(m.tokens, hook.Token)
		}
		delete(m.hooks, id)

	}
	m.runs[event.RunID] = run
	if event.EventType == worlds.EventTypeRunCompleted || event.EventType == worlds.EventTypeRunFailed || event.EventType == worlds.EventTypeRunCancelled {
		// A hook whose token is retained stays until its retention ends.
		// Every other hook of the run is deleted.
		for id, hook := range m.hooks {
			if hook.RunID == event.RunID && (hook.TokenRetentionUntil == nil || !hook.TokenRetentionUntil.After(now)) {
				if m.tokens[hook.Token] == id {
					delete(m.tokens, hook.Token)
				}
				delete(m.hooks, id)
			}
		}
		if worlds.ReadRunRetention(run.Attributes) == worlds.RetainNone {
			m.purgeLocked(event.RunID, now)
		}
	} else if worlds.RunDataExpired(run, now) {
		// A step still running when its run's data was deleted settles
		// after it. What it brought is deleted as it lands.
		m.scrubLastEventLocked(event.RunID)
	}
}

func (m *World) expireTokenLocked(token string, now time.Time) {
	id := m.tokens[token]
	if id == "" {
		return
	}
	if m.lapsedLocked(m.hooks[id], now) {
		delete(m.tokens, token)
		delete(m.hooks, id)
	}
}

// lapsedLocked reports whether hook outlived its run only for its token's
// retention, which has passed at now, so it is no longer read.
func (m *World) lapsedLocked(hook worlds.Hook, now time.Time) bool {
	return m.runs[hook.RunID].Status.Terminal() && hook.TokenRetentionUntil != nil && !hook.TokenRetentionUntil.After(now)
}

func (m *World) updateStepLocked(event worlds.Event, status worlds.Status) {
	step := m.steps[event.RunID][worlds.StepID(event.CorrelationID)]
	if step.StepID == "" {
		return
	}
	step.Status, step.UpdatedAt = status, event.CreatedAt
	if status == worlds.StatusRunning {
		step.Attempt++
		if step.StartedAt == nil {
			step.StartedAt = &event.CreatedAt
		}
	}
	if status == worlds.StatusCompleted || status == worlds.StatusFailed {
		step.CompletedAt = &event.CreatedAt
	}
	// A start ends the wait for a retry, which a step_retrying sets, and a
	// result keeps.
	switch event.EventType {
	case worlds.EventTypeStepStarted:
		step.RetryAfter = nil
	case worlds.EventTypeStepRetrying:
		var result worlds.DataStepResult
		if json.Unmarshal(event.Data, &result) == nil {
			step.RetryAfter = result.RetryAfter
		}
	}
	m.steps[event.RunID][step.StepID] = step
}

func (m *World) EventsList(ctx context.Context, input worlds.EventsListParams) (worlds.EventsListResponse, error) {
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderAscending, worlds.DefaultMaxEventsPerRun)
	if err := ctx.Err(); err != nil {
		return worlds.EventsListResponse{}, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	log, ok := m.events[input.RunID]
	if !ok {
		// A missing run has no events.
		return worlds.EventsListResponse{PaginatedResponse: worlds.PaginatedResponse[worlds.Event]{Data: []worlds.Event{}}, Snapshot: worlds.EventLogSnapshot{InBandCount: 1}}, nil
	}
	snapshot := worlds.EventLogSnapshot{EventCount: len(log), InBandCount: m.runs[input.RunID].InBandCount}
	values := make([]worlds.Event, len(log))
	for i := range log {
		values[i] = cloneEvent(log[i])
	}
	if input.Pagination.SortOrder == worlds.SortOrderDescending {
		for i, j := 0, len(values)-1; i < j; i, j = i+1, j-1 {
			values[i], values[j] = values[j], values[i]
		}
	}
	values = worlds.ResolveEvents(values, input.ResolveData)
	return worlds.EventsListResponse{PaginatedResponse: eventPage(values, input.Pagination), Snapshot: snapshot, MaxEvents: new(worlds.DefaultMaxEventsPerRun)}, nil
}

func (m *World) EventsListByCorrelationID(ctx context.Context, input worlds.EventsListByCorrelationIDParams) (worlds.PaginatedResponse[worlds.Event], error) {
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderAscending, 20)
	all, err := m.EventsList(ctx, worlds.EventsListParams{RunID: input.RunID, ResolveData: input.ResolveData, Pagination: worlds.PaginationOptions{SortOrder: input.Pagination.SortOrder, Limit: -1}})
	if err != nil {
		return worlds.PaginatedResponse[worlds.Event]{}, err
	}
	filtered := make([]worlds.Event, 0)
	for _, event := range all.Data {
		if event.CorrelationID == input.CorrelationID {
			filtered = append(filtered, event)
		}
	}
	return eventPage(filtered, input.Pagination), nil
}

func (m *World) analyticsRunsGet(ctx context.Context, input worlds.AnalyticsRunsGetParams) (worlds.AnalyticsRun, error) {
	run, err := m.RunsGet(ctx, worlds.RunsGetParams{RunID: input.RunID})
	if err != nil {
		return worlds.AnalyticsRun{}, err
	}
	return worlds.NewAnalyticsRun(run), nil
}

func (m *World) analyticsRunsList(ctx context.Context, input worlds.AnalyticsRunsListParams) (worlds.PaginatedResponse[worlds.AnalyticsRun], error) {
	runs, err := m.RunsList(ctx, worlds.RunsListParams{WorkflowName: input.WorkflowName, Status: input.Status, Pagination: worlds.PaginationOptions{SortOrder: worlds.SortOrderAscending, Limit: -1}})
	if err != nil {
		return worlds.PaginatedResponse[worlds.AnalyticsRun]{}, err
	}
	values := make([]worlds.AnalyticsRun, 0, len(runs.Data))
	for _, run := range runs.Data {
		if input.StartTime != nil && run.CreatedAt.Before(*input.StartTime) {
			continue
		}
		if input.EndTime != nil && run.CreatedAt.After(*input.EndTime) {
			continue
		}
		matched := true
		for key, value := range input.Attributes {
			if run.Attributes[key] != value {
				matched = false
				break
			}
		}
		if matched {
			values = append(values, worlds.NewAnalyticsRun(run))
		}
	}
	return page(values, input.Pagination), nil
}
func (m *World) analyticsAttributesList(ctx context.Context, input worlds.AnalyticsAttributesListParams) (worlds.PaginatedResponse[worlds.AnalyticsAttribute], error) {
	runs, err := m.analyticsRunsList(ctx, worlds.AnalyticsRunsListParams{WorkflowName: input.WorkflowName, StartTime: input.StartTime, EndTime: input.EndTime})
	if err != nil {
		return worlds.PaginatedResponse[worlds.AnalyticsAttribute]{}, err
	}
	items := map[string]worlds.AnalyticsAttribute{}
	for _, run := range runs.Data {
		for key := range run.Attributes {
			item := items[key]
			if item.Key == "" {
				item = worlds.AnalyticsAttribute{Key: key, FirstSeenAt: run.CreatedAt}
			}
			item.RunCount++
			item.LastSeenAt = run.UpdatedAt
			items[key] = item
		}
	}
	values := make([]worlds.AnalyticsAttribute, 0, len(items))
	for _, item := range items {
		values = append(values, item)
	}
	sort.Slice(values, func(i, j int) bool { return values[i].Key < values[j].Key })
	return page(values, input.Pagination), nil
}

// eventPage pages events listed in pagination's order. The cursor is the
// last event ID of the previous page.
func eventPage(values []worlds.Event, pagination worlds.PaginationOptions) worlds.PaginatedResponse[worlds.Event] {
	start := 0
	if pagination.Cursor != "" {
		if cursor, err := worlds.EventSlot(worlds.EventID(pagination.Cursor)); err == nil {
			descending := pagination.SortOrder == worlds.SortOrderDescending
			for start < len(values) {
				slot, _ := worlds.EventSlot(values[start].EventID)
				if descending && slot < cursor || !descending && slot > cursor {
					break
				}
				start++
			}
		}
	}
	limit := pagination.Limit
	if limit <= 0 {
		limit = len(values) - start
	}
	end := min(start+limit, len(values))
	result := worlds.PaginatedResponse[worlds.Event]{Data: values[start:end], HasMore: end < len(values)}
	// The last page's cursor resumes after it.
	if end > start {
		result.Cursor = string(values[end-1].EventID)
	}
	return result
}

// EventsSubscribe pushes the run's events after afterSlot as they commit.
func (m *World) EventsSubscribe(ctx context.Context, runID worlds.RunID, afterSlot uint64, onEvent func(worlds.Event), onError func(error)) func() {
	return worlds.FeedEvents(ctx, m, runID, afterSlot, func() (<-chan struct{}, func()) { return m.changed(), func() {} }, onEvent, onError)
}
