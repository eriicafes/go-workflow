package runtime

import (
	"context"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	native "github.com/eriicafes/workflow-sdk-native/go/core"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// The World rules are the native core's decision of an events.create,
// events.createBatch, locks.tick, runs.reclaim, runs.deleteData or
// runs.expire call. A World runs them inside the transaction it commits in: Decide answers the reads they ask for from the World's
// RulesStore, and the World appends the decision's events, applies its
// writes in order, and answers with its result or its refusal. A refusal's
// events and writes commit too.

// RulesStore answers the World rules' reads from a World's records.
type RulesStore interface {
	// Read returns the record read names, or a record with None set when
	// the World holds none.
	Read(ctx context.Context, read protocol.RulesRead) (protocol.RulesRecord, error)
}

// RulesPrefetcher is a RulesStore that reads the records of a round of
// reads together: Decide calls Prefetch with every read of a round before
// Read answers each of them.
type RulesPrefetcher interface {
	Prefetch(ctx context.Context, reads []protocol.RulesRead) error
}

// Decide runs the World rules on start until they decide, answering each
// read from store, and returns their decision. It returns store's errors as
// they are.
//
// The rules receive the call's payloads of protocol.ReferencedPayloadSize or
// more as references, and the decision Decide returns holds the payloads
// themselves. start is left as it was, so a World may decide it again.
func Decide(ctx context.Context, store RulesStore, start protocol.RulesStart) (protocol.RulesDecision, error) {
	start.Call = detachEventData(start.Call)
	payloads := protocol.ReferencePayloads(&start.Call)
	message, err := protocol.Marshal(start)
	if err != nil {
		return protocol.RulesDecision{}, fmt.Errorf("workflow: encode the World rules' start: %w", err)
	}
	instance, err := rulesInstances.acquire(ctx)
	if err != nil {
		return protocol.RulesDecision{}, fmt.Errorf("workflow: the World rules: %w", err)
	}
	decision, reusable, err := decide(ctx, instance, store, message)
	rulesInstances.release(ctx, instance, reusable)
	if err != nil {
		return protocol.RulesDecision{}, err
	}
	if err := payloads.Resolve(&decision); err != nil {
		return protocol.RulesDecision{}, fmt.Errorf("workflow: the World rules: %w", err)
	}
	return decision, nil
}

// RulesLimits are a World's limits on what the World rules decide.
type RulesLimits struct {
	// HookRetention is the longest a hook token's retention may reach past
	// the World's clock.
	HookRetention time.Duration
	// MaxLockWaiters is the most calls that may wait on one lock key; a call
	// that would wait beyond it fails with waitlist_full. Zero leaves the
	// Workflow SDK's 100,000.
	MaxLockWaiters int
	// MaxLockConcurrency is the most concurrency a lock call may ask for; a
	// call asking for more fails with concurrency_too_high. Zero sets no
	// maximum.
	MaxLockConcurrency int
	// MaxRunEndRecords is the most record writes the release of an ended
	// run adds to one decision; what doesn't fit is left to runs.reclaim,
	// see ReclaimRun. Zero releases everything with the run's end.
	MaxRunEndRecords int
	// DataRetention is how long after a run ends its data is kept: the write
	// that ends a run sets its ExpiredAt that long after its end, and
	// runs.expire deletes the data once that has passed, see ExpireRun. Zero
	// keeps the data.
	DataRetention time.Duration
	// MetadataRetention is how long after a run ends runs.expire deletes the
	// run with every record of it, or later, once the token retention of its
	// last retained hook ends. Zero keeps the runs.
	MetadataRetention time.Duration
}

// NewRulesStart returns the start of the World rules on call at now, for a
// World of tag ("" for none) with limits.
func NewRulesStart(call protocol.RulesCall, now time.Time, tag string, limits RulesLimits) protocol.RulesStart {
	start := protocol.RulesStart{Call: call, Now: protocol.Timestamp(now.UnixMilli()), Limits: protocol.RulesLimits{
		MaxEvents:         uint32(worlds.MaxEventsPerRun()),
		HookRetentionDays: limits.HookRetention.Hours() / 24,
	}}
	if tag != "" {
		start.Tag = &tag
	}
	if limits.MaxLockWaiters > 0 {
		start.Limits.MaxLockWaiters = new(uint64(limits.MaxLockWaiters))
	}
	if limits.MaxLockConcurrency > 0 {
		start.Limits.MaxLockConcurrency = new(uint64(limits.MaxLockConcurrency))
	}
	if limits.MaxRunEndRecords > 0 {
		start.Limits.MaxRunEndRecords = new(uint32(min(limits.MaxRunEndRecords, math.MaxUint32)))
	}
	if limits.DataRetention > 0 {
		start.Limits.DataRetentionMs = new(retentionMs(limits.DataRetention))
	}
	if limits.MetadataRetention > 0 {
		start.Limits.MetadataRetentionMs = new(retentionMs(limits.MetadataRetention))
	}
	return start
}

// RulesCreateRun returns the World rules call that creates the run input
// describes with its run_created, at input's SpecVersion.
func RulesCreateRun(input worlds.EventRunCreatedRequest) (protocol.RulesCall, error) {
	data, err := worlds.RunCreatedData(input)
	if err != nil {
		return protocol.RulesCall{}, fmt.Errorf("%w: run_created: %w", worlds.ErrEventInvalid, err)
	}
	return RulesCreate(worlds.EventsCreateParams{RunID: input.RunID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCreated, Data: data, SpecVersion: input.SpecVersion}})
}

// RulesCreate returns the World rules call that appends input's event. The
// events the writer skipped are those after EventCount; SinceCursor is the
// World's to turn into a count.
func RulesCreate(input worlds.EventsCreateParams) (protocol.RulesCall, error) {
	event, err := fromNewEvent(input.Event)
	if err != nil {
		return protocol.RulesCall{}, err
	}
	options := &protocol.EventsCreateOptions{InBand: input.InBand, AfterStepBody: input.AfterStepBody, EventCount: optionalCount(input.EventCount)}
	if input.InBand {
		options.ExpectedSeqInBand = new(uint64(max(input.ExpectedSeqInBand, 0)))
	}
	if input.ResumeID != "" {
		options.ResumeID = &input.ResumeID
	}
	if input.ResumePayloadDigest != "" {
		options.ResumePayloadDigest = &input.ResumePayloadDigest
	}
	if !input.StepCreatedAt.IsZero() {
		options.StepCreatedAt = new(timestamp(input.StepCreatedAt))
	}
	return protocol.RulesCall{EventsCreate: &protocol.RulesCallEventsCreate{Input: protocol.EventsCreateInput{RunID: protocol.RunID(input.RunID), Event: event, Options: options}}}, nil
}

// RulesCreateBatch returns the World rules call that appends input's
// events.
func RulesCreateBatch(input worlds.EventsCreateBatchParams) (protocol.RulesCall, error) {
	batch := protocol.EventsCreateBatchInput{RunID: protocol.RunID(input.RunID), InBand: input.InBand, EventCount: optionalCount(input.EventCount), Events: make([]protocol.NewEvent, len(input.Events))}
	if input.InBand {
		batch.ExpectedSeqInBand = new(uint64(max(input.ExpectedSeqInBand, 0)))
	}
	for i, value := range input.Events {
		event, err := fromNewEvent(value)
		if err != nil {
			return protocol.RulesCall{}, err
		}
		batch.Events[i] = event
	}
	return protocol.RulesCall{EventsCreateBatch: &protocol.RulesCallEventsCreateBatch{Input: batch}}, nil
}

// RulesLocksTick returns the World rules call that runs the lock tick
// input names.
func RulesLocksTick(input worlds.LocksTickParams) protocol.RulesCall {
	return protocol.RulesCall{LocksTick: &protocol.RulesCallLocksTick{Input: protocol.LockTickParams{ID: input.ID, DeploymentID: input.DeploymentID}}}
}

// RulesReclaim returns the World rules call that continues the release of
// the ended run runID.
func RulesReclaim(runID worlds.RunID) protocol.RulesCall {
	return protocol.RulesCall{RunsReclaim: &protocol.RulesCallRunsReclaim{Input: protocol.RunsReclaimParams{RunID: protocol.RunID(runID)}}}
}

// RulesDeleteData returns the World rules call that deletes the data of the
// run runID, one run of RunsDeleteDataMany.
func RulesDeleteData(runID worlds.RunID) protocol.RulesCall {
	return protocol.RulesCall{RunsDeleteData: &protocol.RulesCallRunsDeleteData{Input: protocol.RunsDeleteDataParams{RunID: protocol.RunID(runID)}}}
}

// RulesExpire returns the World rules call that does what retention has
// made due for the run runID.
func RulesExpire(runID worlds.RunID) protocol.RulesCall {
	return protocol.RulesCall{RunsExpire: &protocol.RulesCallRunsExpire{Input: protocol.RunsExpireParams{RunID: protocol.RunID(runID)}}}
}

// DeleteRunsData deletes the data of the runs input names, as
// RunsDeleteDataMany does: it checks input, then calls commit, which
// decides and commits a World rules call in a transaction of its own, with
// runs.deleteData for each run in order, and counts the outcomes. A run whose
// commit fails is failed with internal_error, retryable, and the others are
// deleted still. It returns ctx's error once ctx is done.
func DeleteRunsData(ctx context.Context, input worlds.RunsDeleteDataManyRequest, commit func(context.Context, protocol.RulesCall) (protocol.RulesDecision, error)) (worlds.RunsDeleteDataManyResult, error) {
	if err := worlds.CheckDeleteDataInput(input); err != nil {
		return worlds.RunsDeleteDataManyResult{}, err
	}
	results := make([]worlds.RunsDeleteDataResult, len(input.RunIDs))
	for i, id := range input.RunIDs {
		decision, err := commit(ctx, RulesDeleteData(id))
		if err == nil && decision.Error != nil {
			err = RulesError(*decision.Error)
		}
		if err == nil && (decision.Result == nil || decision.Result.RunDataDeleted == nil) {
			err = errors.New("workflow: the World rules answered runs.deleteData without its outcome")
		}
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return worlds.RunsDeleteDataManyResult{}, ctxErr
			}
			results[i] = worlds.RunsDeleteDataResult{RunID: id, Outcome: worlds.DeleteDataFailed, Code: "internal_error", Retryable: true}
			continue
		}
		results[i] = ToDeleteRunDataResult(*decision.Result.RunDataDeleted)
	}
	return worlds.NewDeleteDataResult(results), nil
}

// ToDeleteRunDataResult returns the World's form of one run's outcome of
// runs.deleteData.
func ToDeleteRunDataResult(result protocol.DeleteRunDataResult) worlds.RunsDeleteDataResult {
	converted := worlds.RunsDeleteDataResult{RunID: worlds.RunID(result.RunID), Outcome: worlds.DeleteDataOutcome(result.Outcome)}
	if result.Reason != nil {
		converted.Reason = *result.Reason
	}
	if result.Status != nil {
		converted.Status = worlds.Status(*result.Status)
	}
	if result.Code != nil {
		converted.Code = *result.Code
	}
	if result.Retryable != nil {
		converted.Retryable = *result.Retryable
	}
	return converted
}

// RunExpired is what ExpireRun did to a run.
type RunExpired struct {
	// Purged reports that the run's data was deleted.
	Purged bool
	// HooksDeleted counts the run's hooks deleted with their tokens, their
	// token retention over.
	HooksDeleted int
	// Deleted reports that the run was deleted with every record of it.
	Deleted bool
	// NextAt is when the run next has something due, or nil when nothing is
	// left to expire or the run hasn't ended.
	NextAt *time.Time
	// LockHandoffs are the slots the run's release handed on, whose runs
	// the World wakes.
	LockHandoffs []worlds.LockHandoff
}

// ExpireRun does what retention has made due for the run runID at the
// World's clock: it calls commit, which decides and commits a World rules
// call in a transaction of its own, with runs.expire. When the decision
// leaves the run's release unfinished, it continues it with ReclaimRun and
// calls runs.expire again, which then finds the release done.
func ExpireRun(ctx context.Context, runID worlds.RunID, commit func(context.Context, protocol.RulesCall) (protocol.RulesDecision, error)) (RunExpired, error) {
	var expired RunExpired
	for range maxExpireRounds {
		decision, err := commit(ctx, RulesExpire(runID))
		if err != nil {
			return expired, err
		}
		if decision.Error != nil {
			return expired, RulesError(*decision.Error)
		}
		if decision.Result == nil || decision.Result.RunExpired == nil {
			return expired, errors.New("workflow: the World rules answered runs.expire without its result")
		}
		result := decision.Result.RunExpired
		expired.Purged = expired.Purged || result.Purged
		expired.HooksDeleted += int(result.HooksDeleted)
		expired.Deleted = expired.Deleted || result.Deleted
		expired.NextAt = optionalTime(result.NextAt)
		expired.LockHandoffs = append(expired.LockHandoffs, ToLockHandoffs(decision.LockHandoffs)...)
		if pending := decision.ReclaimPending; pending == nil || worlds.RunID(*pending) != runID {
			return expired, nil
		}
		handoffs, err := ReclaimRun(ctx, runID, commit)
		expired.LockHandoffs = append(expired.LockHandoffs, handoffs...)
		if err != nil {
			return expired, err
		}
	}
	return expired, fmt.Errorf("workflow: the expiry of run %s left its release unfinished after %d rounds", runID, maxExpireRounds)
}

// maxExpireRounds bounds the runs.expire calls of one ExpireRun: the
// release a first call leaves is done by ReclaimRun, so the second finds
// none.
const maxExpireRounds = 4

// ReclaimRun continues the release of the ended run runID, which a
// committed decision named in ReclaimPending: it calls reclaim, which
// decides and commits a runs.reclaim call, until a decision no longer
// names the run, and returns the slots the reclaims handed on. Each
// reclaim releases at least one of the run's lock calls or hooks, so the
// run's events bound the calls; past that bound it returns an error.
func ReclaimRun(ctx context.Context, runID worlds.RunID, reclaim func(context.Context, protocol.RulesCall) (protocol.RulesDecision, error)) ([]worlds.LockHandoff, error) {
	var handoffs []worlds.LockHandoff
	call := RulesReclaim(runID)
	for range worlds.MaxEventsPerRun() + 1 {
		decision, err := reclaim(ctx, call)
		if err != nil {
			return handoffs, err
		}
		if decision.Error != nil {
			return handoffs, RulesError(*decision.Error)
		}
		handoffs = append(handoffs, ToLockHandoffs(decision.LockHandoffs)...)
		if pending := decision.ReclaimPending; pending == nil || worlds.RunID(*pending) != runID {
			return handoffs, nil
		}
	}
	return handoffs, fmt.Errorf("workflow: the release of run %s did not end after %d reclaims", runID, worlds.MaxEventsPerRun()+1)
}

// AddReclaimHandoffs adds the slots a run's reclaims handed on to the
// batch result whose event ended the run: to that event's result, or to the
// batch's last appended event when none ended a run.
func AddReclaimHandoffs(result *worlds.EventBatchResult, handoffs []worlds.LockHandoff) {
	if len(handoffs) == 0 {
		return
	}
	target := -1
	for i, item := range result.Results {
		if item.Err != nil {
			continue
		}
		target = i
		if item.EventType == worlds.EventTypeRunCompleted || item.EventType == worlds.EventTypeRunFailed || item.EventType == worlds.EventTypeRunCancelled {
			break
		}
	}
	if target >= 0 {
		result.Results[target].LockHandoffs = append(result.Results[target].LockHandoffs, handoffs...)
	}
}

// LockHandoffWakes returns the deliveries that wake the runs handoffs gave
// slots to, one per run, for a World that hands slots on outside a call's
// answer, such as in its recovery. A run whose workflow the World did not
// name claims its slot at its backstop.
func LockHandoffWakes(handoffs []worlds.LockHandoff) []worlds.QueueParams {
	var wakes []worlds.QueueParams
	woken := map[worlds.RunID]bool{}
	for _, handoff := range handoffs {
		if handoff.WorkflowName == "" || woken[handoff.RunID] {
			continue
		}
		woken[handoff.RunID] = true
		wakes = append(wakes, worlds.QueueParams{
			QueueName: worlds.WorkflowQueueName(handoff.WorkflowName),
			Message:   worlds.QueuePayload{WorkflowInvoke: &worlds.WorkflowInvokePayload{RunID: handoff.RunID, RunSpecVersion: worlds.SpecVersionLocks}},
			Opts:      worlds.QueueOptions{DeploymentID: handoff.DeploymentID, SpecVersion: worlds.SpecVersionLocks},
		})
	}
	return wakes
}

// LockTickRecord returns the record of a lock tick the World named for
// the lock key key of tag.
func LockTickRecord(key, tag string) protocol.RulesRecord {
	return protocol.RulesRecord{LockTick: &protocol.RulesRecordLockTick{Tick: protocol.LockTickRecord{Key: key, Tag: tag}}}
}

// ToLocksTickResult returns the World's form of a lock tick's result.
func ToLocksTickResult(result protocol.LockTickResult) worlds.LocksTickResult {
	converted := worlds.LocksTickResult{LockHandoffs: ToLockHandoffs(result.LockHandoffs)}
	if next := result.Next; next != nil {
		converted.Next = &worlds.LockTickRef{ID: next.ID, At: timeOf(next.At)}
	}
	return converted
}

// ToEventResult returns the World's form of an event's result. StepCreated
// is also set for a step_created that holds its step.
func ToEventResult(result protocol.EventResult) (worlds.EventResult, error) {
	event, err := ToEvent(result.Event)
	if err != nil {
		return worlds.EventResult{}, err
	}
	converted := worlds.EventResult{EventID: event.EventID, EventType: event.EventType, CreatedAt: event.CreatedAt, Data: event.Data, Event: &event, HasMore: result.HasMore, StepCreated: result.StepCreated, LockHandoffs: ToLockHandoffs(result.LockHandoffs)}
	for _, skipped := range result.Events {
		value, err := ToEvent(skipped)
		if err != nil {
			return worlds.EventResult{}, err
		}
		converted.Events = append(converted.Events, value)
	}
	if result.Run != nil {
		converted.Run = new(ToRun(*result.Run))
	}
	if result.Step != nil {
		converted.Step = new(ToStep(*result.Step))
		converted.StepCreated = converted.StepCreated || event.EventType == worlds.EventTypeStepCreated
	}
	if result.Hook != nil {
		converted.Hook = new(ToHook(*result.Hook))
	}
	if result.Wait != nil {
		converted.Wait = new(ToWait(*result.Wait))
	}
	if result.Allocated != nil {
		converted.Allocated = int(*result.Allocated)
	}
	if result.MaxEvents != nil {
		converted.MaxEvents = new(int(*result.MaxEvents))
	}
	if tick := result.LockTick; tick != nil {
		converted.LockTick = &worlds.LockTickRef{ID: tick.ID, At: timeOf(tick.At)}
	}
	return converted, nil
}

// ToEventBatchResult returns the World's form of a batch's result. A
// refused event's Err is its RulesError.
func ToEventBatchResult(result protocol.EventBatchResult) (worlds.EventBatchResult, error) {
	converted := worlds.EventBatchResult{Results: make([]worlds.EventBatchItemResult, len(result.Results)), HasMore: result.HasMore}
	for i, item := range result.Results {
		switch {
		case item.Err != nil:
			converted.Results[i].Err = RulesError(*item.Err)
		case item.Ok != nil:
			value, err := ToEventResult(*item.Ok)
			if err != nil {
				return worlds.EventBatchResult{}, err
			}
			converted.Results[i].EventResult = value
		}
	}
	for _, skipped := range result.Events {
		value, err := ToEvent(skipped)
		if err != nil {
			return worlds.EventBatchResult{}, err
		}
		converted.Events = append(converted.Events, value)
	}
	if result.Allocated != nil {
		converted.Allocated = int(*result.Allocated)
	}
	return converted, nil
}

// ToRun returns the World's form of a run.
func ToRun(run protocol.Run) worlds.Run {
	converted := worlds.Run{
		RunID: worlds.RunID(run.RunID), WorkflowName: run.WorkflowName, Status: worlds.Status(run.Status),
		Input: run.Input, Output: run.Output, Error: run.Error, ErrorCode: run.ErrorCode,
		Attributes: run.Attributes, DeploymentID: run.DeploymentID, EncryptionPublicKey: run.EncryptionPublicKey,
		SpecVersion: int(run.SpecVersion),
		CreatedAt:   timeOf(run.CreatedAt), UpdatedAt: timeOf(run.UpdatedAt),
		StartedAt: optionalTime(run.StartedAt), CompletedAt: optionalTime(run.CompletedAt),
		ExecutionContext: run.ExecutionContext, ExpiredAt: optionalTime(run.ExpiredAt),
	}
	if converted.Attributes == nil {
		converted.Attributes = map[string]string{}
	}
	if hook := run.StartHook; hook != nil {
		converted.StartHook = &worlds.StartHook{Token: hook.Token, Metadata: hook.Metadata, TokenRetentionUntil: optionalTime(hook.TokenRetentionUntil)}
		if hook.HookID != nil {
			converted.StartHook.HookID = worlds.HookID(*hook.HookID)
		}
	}
	return converted
}

// ToStep returns the World's form of a step.
func ToStep(step protocol.Step) worlds.Step {
	return worlds.Step{
		RunID: worlds.RunID(step.RunID), StepID: worlds.StepID(step.StepID), StepName: step.StepName, Status: worlds.Status(step.Status),
		Input: step.Input, Output: step.Output, Error: step.Error, Attempt: int(step.Attempt), SpecVersion: int(step.SpecVersion),
		CreatedAt: timeOf(step.CreatedAt), UpdatedAt: timeOf(step.UpdatedAt),
		StartedAt: optionalTime(step.StartedAt), CompletedAt: optionalTime(step.CompletedAt), RetryAfter: optionalTime(step.RetryAfter),
	}
}

// ToHook returns the World's form of a hook.
func ToHook(hook protocol.Hook) worlds.Hook {
	converted := worlds.Hook{
		RunID: worlds.RunID(hook.RunID), HookID: worlds.HookID(hook.HookID), Token: hook.Token,
		IsWebhook: hook.IsWebhook, IsSystem: hook.IsSystem, Metadata: hook.Metadata, SpecVersion: int(hook.SpecVersion),
		CreatedAt: timeOf(hook.CreatedAt), TokenRetentionUntil: optionalTime(hook.TokenRetentionUntil),
		ResumeContext: worlds.HookResumeContext{
			WorkflowName: hook.ResumeContext.WorkflowName, RunSpecVersion: int(hook.ResumeContext.RunSpecVersion),
			DeploymentID: hook.ResumeContext.DeploymentID, EncryptionPublicKey: hook.ResumeContext.EncryptionPublicKey,
			WorkflowCoreVersion: hook.ResumeContext.WorkflowCoreVersion,
		},
	}
	if claim := hook.ClaimedFrom; claim != nil {
		converted.ClaimedFrom = ToHookClaim(*claim)
	}
	return converted
}

// ToHookClaim returns the World's form of a forced claim's other side.
func ToHookClaim(claim protocol.HookForceClaim) *worlds.HookClaimedFrom {
	converted := &worlds.HookClaimedFrom{RunID: worlds.RunID(claim.RunID), HookID: worlds.HookID(claim.HookID), DeploymentID: claim.DeploymentID, WorkflowName: claim.WorkflowName}
	if claim.RunSpecVersion != nil {
		converted.RunSpecVersion = int(*claim.RunSpecVersion)
	}
	return converted
}

// FromHookClaim returns the protocol's form of a forced claim's other side.
func FromHookClaim(claim worlds.HookClaimedFrom) *protocol.HookForceClaim {
	converted := &protocol.HookForceClaim{RunID: protocol.RunID(claim.RunID), HookID: protocol.HookID(claim.HookID), DeploymentID: claim.DeploymentID, WorkflowName: claim.WorkflowName}
	if claim.RunSpecVersion != 0 {
		converted.RunSpecVersion = new(uint32(claim.RunSpecVersion))
	}
	return converted
}

// ToWait returns the World's form of a wait.
func ToWait(wait protocol.Wait) worlds.Wait {
	return worlds.Wait{
		WaitID: wait.WaitID, RunID: worlds.RunID(wait.RunID), Status: worlds.WaitStatus(wait.Status),
		CreatedAt: timeOf(wait.CreatedAt), UpdatedAt: timeOf(wait.UpdatedAt), SpecVersion: int(wait.SpecVersion),
		CompletedAt: optionalTime(wait.CompletedAt), ResumeAt: optionalTime(wait.ResumeAt),
	}
}

// ToEvent returns the World's form of an event, its Data in JSON.
func ToEvent(event protocol.Event) (worlds.Event, error) {
	data, err := toEventData("Event", event.EventType, event.Data)
	if err != nil {
		return worlds.Event{}, fmt.Errorf("event %s: %w", event.EventID, err)
	}
	converted := worlds.Event{
		RunID: worlds.RunID(event.RunID), EventID: worlds.EventID(event.EventID), EventType: worlds.EventType(event.EventType),
		CorrelationID: event.CorrelationID, Data: data, CreatedAt: timeOf(event.CreatedAt),
		OccurredAt: optionalTime(event.OccurredAt), SpecVersion: int(event.SpecVersion),
	}
	if event.ConsumedThrough != nil {
		converted.ConsumedThrough = new(*event.ConsumedThrough)
	}
	if event.ResumeID != nil {
		converted.ResumeID = *event.ResumeID
	}
	return converted, nil
}

// ToLockHandoffs returns the World's form of the slots a write handed on.
func ToLockHandoffs(handoffs []protocol.LockHandoff) []worlds.LockHandoff {
	var converted []worlds.LockHandoff
	for _, handoff := range handoffs {
		item := worlds.LockHandoff{RunID: worlds.RunID(handoff.RunID), CorrelationID: handoff.CorrelationID, FencingToken: handoff.FencingToken}
		if handoff.DeploymentID != nil {
			item.DeploymentID = *handoff.DeploymentID
		}
		if handoff.WorkflowName != nil {
			item.WorkflowName = *handoff.WorkflowName
		}
		converted = append(converted, item)
	}
	return converted
}

// FromLockKeyState returns the protocol's form of a lock key's state.
func FromLockKeyState(state worlds.LockKeyState) protocol.LockKeyState {
	converted := protocol.LockKeyState{LastSeq: state.LastSeq, LastToken: state.LastToken}
	for _, entry := range state.Entries {
		item := protocol.LockEntry{
			RunID: protocol.RunID(entry.RunID), CorrelationID: entry.CorrelationID, Status: protocol.LockEntryStatus(entry.Status),
			Concurrency: entry.Concurrency, LeaseTtlMs: uint64(entry.LeaseTTL.Milliseconds()),
			GrantedAtMs: optionalMs(entry.GrantedAt), HeldAtMs: optionalMs(entry.HeldAt), LeaseExpiresAtMs: optionalMs(entry.LeaseExpiresAt), RetryAtMs: optionalMs(entry.RetryAt),
			Wake: &protocol.LockWake{},
		}
		if entry.Seq != 0 {
			item.Seq = new(entry.Seq)
		}
		if entry.FencingToken != 0 {
			item.FencingToken = new(entry.FencingToken)
		}
		if entry.Wake.DeploymentID != "" {
			item.Wake.DeploymentID = new(entry.Wake.DeploymentID)
		}
		if entry.Wake.WorkflowName != "" {
			item.Wake.WorkflowName = new(entry.Wake.WorkflowName)
		}
		converted.Entries = append(converted.Entries, item)
	}
	return converted
}

// ToLockKeyState returns the World's form of a lock key's state.
func ToLockKeyState(state protocol.LockKeyState) worlds.LockKeyState {
	converted := worlds.LockKeyState{LastSeq: state.LastSeq, LastToken: state.LastToken}
	for _, entry := range state.Entries {
		item := worlds.LockEntry{
			RunID: worlds.RunID(entry.RunID), CorrelationID: entry.CorrelationID, Status: worlds.LockEntryStatus(entry.Status),
			Concurrency: entry.Concurrency, LeaseTTL: time.Duration(entry.LeaseTtlMs) * time.Millisecond,
			GrantedAt: msTime(entry.GrantedAtMs), HeldAt: msTime(entry.HeldAtMs), LeaseExpiresAt: msTime(entry.LeaseExpiresAtMs), RetryAt: msTime(entry.RetryAtMs),
		}
		if entry.Seq != nil {
			item.Seq = *entry.Seq
		}
		if entry.FencingToken != nil {
			item.FencingToken = *entry.FencingToken
		}
		if wake := entry.Wake; wake != nil {
			if wake.DeploymentID != nil {
				item.Wake.DeploymentID = *wake.DeploymentID
			}
			if wake.WorkflowName != nil {
				item.Wake.WorkflowName = *wake.WorkflowName
			}
		}
		converted.Entries = append(converted.Entries, item)
	}
	return converted
}

// RulesError returns the World rules' refusal failure as an error. It
// matches the errors the worlds package reports the same refusal with,
// listed below, and CallWorld answers with failure as it is.
//
//	run_not_found                           ErrRunNotFound
//	entity_conflict                         ErrEntityConflict, and a *RunExpiredError
//	                                        on a run in a terminal state;
//	                                        ErrRunAlreadyExists alone for a run
//	                                        that exists
//	run_expired                             *RunExpiredError
//	hook_not_found                          *HookNotFoundError
//	hook_conflict                           *HookConflictError
//	hook_force_claimed                      *HookForceClaimedError
//	in_band_superseded                      *InBandSupersededError
//	batch-earlier-item-failed               ErrStepNotStartable
//	batch-earlier-position-failed           ErrStepNotStartable
//	too_early                               *TooEarlyError
//	run_already_started                     ErrEntityConflict
//	START_HOOK_ADMISSION_REJECTED           ErrStartHookRejected
//	wait-completion-in-band-only            ErrWaitCompletionOutOfBand
//	lock-request-mismatch, lock-not-held,
//	lock-acquired-without-lock-created,
//	lock-call-unknown                       *LockRefusedError
//	AttributeValidationError                ErrAttributeInvalid
//	RunNotSupportedError                    *RunNotSupportedError
//	"Step ... not found"                    ErrStepNotFound
//	"Wait ... not found"                    ErrEventNotFound
//	an invalid rate limit call              ErrRateLimitCallInvalid, ErrEventInvalid
//	an invalid lock call                    ErrLockCallInvalid, ErrEventInvalid
//	"Invalid runId ..."                     ErrEventInvalid
//	unimplemented                           errors.ErrUnsupported
//	any other invalid_argument              ErrEventInvalid
func RulesError(failure protocol.WorldError) error {
	return &rulesError{failure: failure, matches: rulesMatches(failure)}
}

// rulesError is a refusal of the World rules.
type rulesError struct {
	failure protocol.WorldError
	matches []error
}

func (e *rulesError) Error() string { return "workflow: " + e.failure.Message }

func (e *rulesError) Unwrap() []error { return e.matches }

// rulesMatches returns the errors of the worlds package that failure
// matches.
func rulesMatches(failure protocol.WorldError) []error {
	message := failure.Message
	var matches []error
	switch failure.Sentinel {
	case "run_not_found":
		matches = append(matches, worlds.ErrRunNotFound)
	case "entity_conflict":
		if strings.HasPrefix(message, "Workflow run ") && strings.HasSuffix(message, " already exists") {
			matches = append(matches, worlds.ErrRunAlreadyExists)
			break
		}
		matches = append(matches, worlds.ErrEntityConflict)
		if status, ok := runTerminalStatus(message); ok {
			matches = append(matches, &worlds.RunExpiredError{RunStatus: status})
		}
	case "run_expired":
		status, _ := runTerminalStatus(message)
		matches = append(matches, &worlds.RunExpiredError{RunStatus: status})
	case "hook_not_found":
		matches = append(matches, &worlds.HookNotFoundError{})
	case "hook_conflict":
		conflict := &worlds.HookConflictError{Token: quoted(message, 0)}
		if failure.ConflictingRunID != nil {
			conflict.RunID = worlds.RunID(*failure.ConflictingRunID)
		}
		matches = append(matches, conflict)
	case "hook_force_claimed":
		claimed := &worlds.HookForceClaimedError{Token: quoted(message, 0), HookID: worlds.HookID(quoted(message, 2))}
		if failure.ConflictingRunID != nil {
			claimed.RunID = worlds.RunID(*failure.ConflictingRunID)
		}
		matches = append(matches, claimed)
	case "batch-earlier-item-failed", "batch-earlier-position-failed":
		// A batch item behind a refused item of its entity, or in band
		// behind a refused outcome.
		matches = append(matches, worlds.ErrStepNotStartable)
	case "in_band_superseded":
		superseded := &worlds.InBandSupersededError{}
		if found := supersededAt.FindStringSubmatch(message); found != nil {
			superseded.SeqInBand, _ = strconv.Atoi(found[1])
		}
		matches = append(matches, superseded)
	case "too_early":
		early := &worlds.TooEarlyError{RetryAt: optionalTime(failure.RetryAt), LockHandoffs: ToLockHandoffs(failure.LockHandoffs)}
		if failure.RetryAfter != nil {
			early.RetryAfter = time.Duration(*failure.RetryAfter) * time.Millisecond
		}
		if tick := failure.LockTick; tick != nil {
			early.LockTick = &worlds.LockTickRef{ID: tick.ID, At: timeOf(tick.At)}
		}
		matches = append(matches, early)
	case "run_already_started":
		matches = append(matches, errRunAlreadyStarted, worlds.ErrEntityConflict)
	case "START_HOOK_ADMISSION_REJECTED":
		matches = append(matches, worlds.ErrStartHookRejected)
	case "wait-completion-in-band-only":
		matches = append(matches, worlds.ErrWaitCompletionOutOfBand)
	case worlds.LockRequestMismatch, worlds.LockAcquiredWithoutCreated, worlds.LockNotHeld, worlds.LockCallUnknown:
		matches = append(matches, &worlds.LockRefusedError{Code: failure.Sentinel, Message: message})
	}
	name := ""
	if failure.Name != nil {
		name = *failure.Name
	}
	switch name {
	case "AttributeValidationError":
		matches = append(matches, worlds.ErrAttributeInvalid)
	case "RunNotSupportedError":
		unsupported := &worlds.RunNotSupportedError{}
		if found := notSupported.FindStringSubmatch(message); found != nil {
			unsupported.RunSpecVersion, _ = strconv.Atoi(found[1])
			unsupported.WorldSpecVersion, _ = strconv.Atoi(found[2])
		}
		matches = append(matches, unsupported)
	}
	switch {
	case len(matches) > 0:
	case strings.HasPrefix(message, "Step \"") && strings.HasSuffix(message, "\" not found"):
		matches = append(matches, worlds.ErrStepNotFound)
	case strings.HasPrefix(message, "Wait \"") && strings.HasSuffix(message, "\" not found"):
		matches = append(matches, worlds.ErrEventNotFound)
	case failure.Code == protocol.WorldErrorCodeInvalidArgument && strings.HasPrefix(message, "rate limit "):
		matches = append(matches, worlds.ErrRateLimitCallInvalid, worlds.ErrEventInvalid)
	case failure.Code == protocol.WorldErrorCodeInvalidArgument && strings.HasPrefix(message, "lock "):
		matches = append(matches, worlds.ErrLockCallInvalid, worlds.ErrEventInvalid)
	case strings.HasPrefix(message, "Invalid runId"):
		matches = append(matches, worlds.ErrEventInvalid)
	case failure.Code == protocol.WorldErrorCodeUnimplemented:
		matches = append(matches, errors.ErrUnsupported)
	case failure.Code == protocol.WorldErrorCodeInvalidArgument:
		matches = append(matches, worlds.ErrEventInvalid)
	}
	return matches
}

// statusUndecodable is the core's status for a message it cannot decode.
const statusUndecodable = 1

var (
	// runTerminal finds the run's status in a refusal on a run in a
	// terminal state.
	runTerminal = regexp.MustCompile(`run (?:from|in) terminal state "(\w+)"`)
	// supersededAt finds the run's in-band count in an in_band_superseded.
	supersededAt = regexp.MustCompile(`but the run is at (\d+)`)
	// notSupported finds the spec versions in a RunNotSupportedError.
	notSupported = regexp.MustCompile(`spec version (\d+), but world supports version (\d+)`)
)

// decide runs one decision on instance, and reports whether instance may
// decide again.
func decide(ctx context.Context, instance *pooled, store RulesStore, start []byte) (protocol.RulesDecision, bool, error) {
	session, output, err := instance.StartRules(ctx, start)
	instance.add(start, output)
	if status, ok := errors.AsType[*native.StatusError](err); ok && status.Status == statusUndecodable {
		// The core could not read the call: an event its schema refuses.
		return protocol.RulesDecision{}, true, fmt.Errorf("%w: %s", worlds.ErrEventInvalid, status.Message)
	}
	if err != nil {
		return protocol.RulesDecision{}, false, fmt.Errorf("workflow: start the World rules: %w", err)
	}
	for {
		var next protocol.RulesNext
		if err := protocol.Unmarshal(output, &next); err != nil {
			return protocol.RulesDecision{}, false, fmt.Errorf("workflow: decode the World rules' request: %w", err)
		}
		switch {
		case next.Done != nil:
			return next.Done.Decision, session.Free(ctx) == nil, nil
		case next.Read != nil:
			if prefetcher, ok := store.(RulesPrefetcher); ok {
				if err := prefetcher.Prefetch(ctx, next.Read.Reads); err != nil {
					return protocol.RulesDecision{}, session.Free(ctx) == nil, err
				}
			}
			answer := protocol.RulesAnswer{Answers: make([]protocol.RulesRecord, len(next.Read.Reads))}
			for i, read := range next.Read.Reads {
				if answer.Answers[i], err = store.Read(ctx, read); err != nil {
					return protocol.RulesDecision{}, session.Free(ctx) == nil, err
				}
			}
			message, err := protocol.Marshal(answer)
			if err != nil {
				return protocol.RulesDecision{}, session.Free(ctx) == nil, fmt.Errorf("workflow: encode the World rules' answer: %w", err)
			}
			if output, err = session.Send(ctx, message); err != nil {
				return protocol.RulesDecision{}, false, fmt.Errorf("workflow: the World rules: %w", err)
			}
			instance.add(message, output)
		default:
			return protocol.RulesDecision{}, false, errors.New("workflow: the World rules asked for something the runtime does not know")
		}
	}
}

// fromNewEvent returns the protocol's form of an event to append, at its
// spec version.
func fromNewEvent(event worlds.EventsCreateRequest) (protocol.NewEvent, error) {
	data, err := fromEventData("NewEvent", string(event.EventType), event.Data)
	if err != nil {
		return protocol.NewEvent{}, fmt.Errorf("%w: %s data: %w", worlds.ErrEventInvalid, event.EventType, err)
	}
	converted := protocol.NewEvent{EventType: string(event.EventType), CorrelationID: event.CorrelationID, Data: coreEventData(string(event.EventType), data), SpecVersion: uint32(worlds.EventSpecVersion(event.SpecVersion))}
	if event.ConsumedThrough != nil {
		converted.ConsumedThrough = new(*event.ConsumedThrough)
	}
	if !event.OccurredAt.IsZero() {
		converted.OccurredAt = new(timestamp(event.OccurredAt))
	}
	return converted, nil
}

// coreEventData returns an event's data as the native core takes it: data
// left out is empty unless the event may have none, the input a
// run_created or step_created leaves null is empty, and any other null
// member is left out.
func coreEventData(eventType string, data any) any {
	object, ok := data.(map[string]any)
	switch {
	case data == nil && (eventType == string(worlds.EventTypeRunStarted) || eventType == string(worlds.EventTypeRunCancelled) || eventType == string(worlds.EventTypeHookDisposed) || eventType == string(worlds.EventTypeWaitCompleted)):
		return nil
	case data == nil:
		object, ok = map[string]any{}, true
	case !ok:
		return data
	}
	for name, value := range object {
		if value == nil {
			delete(object, name)
		}
	}
	if _, set := object["input"]; !set && (eventType == string(worlds.EventTypeRunCreated) || eventType == string(worlds.EventTypeStepCreated)) {
		object["input"] = []byte{}
	}
	return object
}

// RunAlreadyStarted reports whether err is the World rules' refusal of a
// run_started of a run that started.
func RunAlreadyStarted(err error) bool {
	return errors.Is(err, errRunAlreadyStarted)
}

// runTerminalStatus returns the run's status a refusal on a run in a
// terminal state names.
func runTerminalStatus(message string) (worlds.Status, bool) {
	if found := runTerminal.FindStringSubmatch(message); found != nil {
		return worlds.Status(found[1]), true
	}
	if rest, ok := strings.CutPrefix(message, "Workflow run \""); ok && strings.Contains(rest, "is already in terminal state") {
		return worlds.Status(quoted(message, 1)), true
	}
	return "", false
}

// quoted returns the double-quoted string at index in message, or "".
func quoted(message string, index int) string {
	parts := strings.Split(message, "\"")
	if 2*index+1 >= len(parts) {
		return ""
	}
	return parts[2*index+1]
}

// retentionMs returns a retention in whole milliseconds, rounded up, so a
// retention under a millisecond keeps the data rather than purging it as
// the run ends.
func retentionMs(retention time.Duration) uint64 {
	return uint64((retention + time.Millisecond - 1) / time.Millisecond)
}

func optionalCount(count *int) *uint64 {
	if count == nil {
		return nil
	}
	return new(uint64(max(*count, 0)))
}

func optionalMs(t time.Time) *int64 {
	if t.IsZero() {
		return nil
	}
	return new(t.UnixMilli())
}

func msTime(ms *int64) time.Time {
	if ms == nil {
		return time.Time{}
	}
	return time.UnixMilli(*ms).UTC()
}

// detachEventData returns call with copies of its events' data, which
// protocol.ReferencePayloads changes in place: the maps and lists are
// copied, and the payloads they hold are shared.
func detachEventData(call protocol.RulesCall) protocol.RulesCall {
	if create := call.EventsCreate; create != nil {
		detached := *create
		detached.Input.Event.Data = copyData(create.Input.Event.Data)
		call.EventsCreate = &detached
	}
	if batch := call.EventsCreateBatch; batch != nil {
		detached := *batch
		detached.Input.Events = make([]protocol.NewEvent, len(batch.Input.Events))
		for i, event := range batch.Input.Events {
			event.Data = copyData(event.Data)
			detached.Input.Events[i] = event
		}
		call.EventsCreateBatch = &detached
	}
	return call
}

// copyData copies the maps and lists of event data.
func copyData(value any) any {
	switch value := value.(type) {
	case map[string]any:
		copied := make(map[string]any, len(value))
		for key, item := range value {
			copied[key] = copyData(item)
		}
		return copied
	case []any:
		copied := make([]any, len(value))
		for i, item := range value {
			copied[i] = copyData(item)
		}
		return copied
	}
	return value
}
