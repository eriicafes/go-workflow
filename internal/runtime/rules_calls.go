package runtime

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// The World rules calls a Store's writes are decided as, and the
// conversions between the World rules' records and results and the
// worlds package's.

// RulesCreateRun returns the World rules call that creates the run input
// describes with its run_created, at input's SpecVersion.
func RulesCreateRun(input worlds.EventsCreateRunInput) (protocol.RulesCall, error) {
	data, err := worlds.RunCreatedData(input)
	if err != nil {
		return protocol.RulesCall{}, fmt.Errorf("%w: run_created: %w", worlds.ErrEventInvalid, err)
	}
	return RulesCreate(worlds.EventsCreateInput{RunID: input.RunID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCreated, Data: data, SpecVersion: input.SpecVersion}})
}

// RulesCreate returns the World rules call that appends input's event. The
// events the writer skipped are those after EventCount; SinceCursor is the
// World's to turn into a count.
func RulesCreate(input worlds.EventsCreateInput) (protocol.RulesCall, error) {
	event, err := fromNewEvent(input.Event)
	if err != nil {
		return protocol.RulesCall{}, err
	}
	options := &protocol.EventsCreateOptions{InBand: input.InBand, AfterStepBody: input.AfterStepBody, EventCount: optionalCount(input.EventCount), SkipPreload: input.SkipPreload}
	if input.InBand {
		options.ExpectedSeqInBand = optionalCount(input.ExpectedSeqInBand)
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
func RulesCreateBatch(input worlds.EventsCreateBatchInput) (protocol.RulesCall, error) {
	batch := protocol.EventsCreateBatchInput{RunID: protocol.RunID(input.RunID), InBand: input.InBand, EventCount: optionalCount(input.EventCount), Events: make([]protocol.CreateEventRequest, len(input.Events))}
	if input.InBand {
		batch.ExpectedSeqInBand = optionalCount(input.ExpectedSeqInBand)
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
func RulesLocksTick(input worlds.LocksTickInput) protocol.RulesCall {
	return protocol.RulesCall{LocksTick: &protocol.RulesCallLocksTick{Input: protocol.LocksTickInput{ID: input.ID, DeploymentID: input.DeploymentID}}}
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

// LockHandoffWakes returns the deliveries that wake the runs handoffs gave
// slots to, one per run, for a World that hands slots on outside a call's
// answer, such as in its recovery. A run whose workflow the World did not
// name claims its slot at its backstop.
func LockHandoffWakes(handoffs []worlds.LockHandoff) []worlds.QueueInput {
	var wakes []worlds.QueueInput
	woken := map[worlds.RunID]bool{}
	for _, handoff := range handoffs {
		if handoff.WorkflowName == "" || woken[handoff.RunID] {
			continue
		}
		woken[handoff.RunID] = true
		wakes = append(wakes, worlds.QueueInput{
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
// is also set for a step_created that holds its step. A result without an
// event, as a client's run_started of a started run is answered with, has
// no EventID.
func ToEventResult(result protocol.EventResult) (worlds.EventResult, error) {
	converted := worlds.EventResult{HasMore: result.HasMore, StepCreated: result.StepCreated, LockHandoffs: ToLockHandoffs(result.LockHandoffs)}
	if result.Event != nil {
		event, err := ToEvent(*result.Event)
		if err != nil {
			return worlds.EventResult{}, err
		}
		converted.EventID, converted.EventType, converted.CreatedAt, converted.Data, converted.Event = event.EventID, event.EventType, event.CreatedAt, event.Data, &event
	}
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
		converted.StepCreated = converted.StepCreated || converted.EventType == worlds.EventTypeStepCreated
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
			WorkflowCoreVersion: hook.ResumeContext.WorkflowCoreVersion, NodeVersion: hook.ResumeContext.NodeVersion,
			TraceCarrier: hook.ResumeContext.TraceCarrier,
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

// ToEvent returns the World's form of an event.
func ToEvent(event protocol.Event) (worlds.Event, error) {
	converted := worlds.Event{
		RunID: worlds.RunID(event.RunID), EventID: worlds.EventID(event.EventID), EventType: worlds.EventType(event.EventType),
		CorrelationID: event.CorrelationID, Data: worldEventData(event.Data), CreatedAt: timeOf(event.CreatedAt),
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

// ErrorCode returns the Workflow SDK's code of a refusal that no error of the
// worlds package stands for alone, and an empty string for any other.
func (e *rulesError) ErrorCode() string {
	switch e.failure.Sentinel {
	case "batch-earlier-item-failed", "batch-earlier-position-failed":
		return e.failure.Sentinel
	}
	return ""
}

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
		conflict := &worlds.HookConflictError{Token: valueOf(failure.Token)}
		if failure.ConflictingRunID != nil {
			conflict.RunID = worlds.RunID(*failure.ConflictingRunID)
		}
		matches = append(matches, conflict)
	case "hook_force_claimed":
		claimed := &worlds.HookForceClaimedError{Token: valueOf(failure.Token), HookID: worlds.HookID(valueOf(failure.ClaimedByHookID))}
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
		if failure.Seq != nil {
			superseded.Seq = int(*failure.Seq)
		}
		if failure.SeqInBand != nil {
			superseded.SeqInBand = int(*failure.SeqInBand)
		} else if found := supersededAt.FindStringSubmatch(message); found != nil {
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
		matches = append(matches, worlds.ErrEntityConflict)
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
	notSupported = regexp.MustCompile(`spec version (\d+), but world supports versions? (?:\d+ to )?(\d+)`)
)

// fromNewEvent returns the protocol's form of an event to append, at its
// spec version.
func fromNewEvent(event worlds.EventsCreateRequest) (protocol.CreateEventRequest, error) {
	converted := protocol.CreateEventRequest{EventType: string(event.EventType), CorrelationID: event.CorrelationID, Data: coreEventData(event.EventType, event.Data), SpecVersion: uint32(worlds.EventSpecVersion(event.SpecVersion))}
	if event.ConsumedThrough != nil {
		converted.ConsumedThrough = new(*event.ConsumedThrough)
	}
	if !event.OccurredAt.IsZero() {
		converted.OccurredAt = new(timestamp(event.OccurredAt))
	}
	return converted, nil
}

// coreEventData returns an event's Data as the native core takes it: as it
// is, or an empty map for left-out data of an event that has some.
func coreEventData(eventType worlds.EventType, data []byte) protocol.RawValue {
	if len(data) > 0 {
		return data
	}
	switch eventType {
	case worlds.EventTypeRunStarted, worlds.EventTypeRunCancelled, worlds.EventTypeHookDisposed, worlds.EventTypeWaitCompleted:
		return nil
	}
	return emptyMap
}

// undecodableEvent describes the core's refusal to decode call, message,
// by the event it names: the call's one event, or the first event of a
// batch whose data is not CBOR.
func undecodableEvent(call protocol.RulesCall, message string) string {
	var events []protocol.CreateEventRequest
	switch {
	case call.EventsCreate != nil:
		events = []protocol.CreateEventRequest{call.EventsCreate.Input.Event}
	case call.EventsCreateBatch != nil:
		events = call.EventsCreateBatch.Input.Events
	}
	if len(events) == 1 {
		return fmt.Sprintf("%s data: %s", events[0].EventType, message)
	}
	for i, event := range events {
		var value any
		if len(event.Data) > 0 && protocol.Unmarshal(event.Data, &value) != nil {
			return fmt.Sprintf("%s data of the batch's event %d: %s", event.EventType, i, message)
		}
	}
	return message
}

// emptyMap is an empty CBOR map.
var emptyMap = protocol.RawValue{0xa0}

// worldEventData returns the core's event data as a World stores it:
// absent for null.
func worldEventData(data protocol.RawValue) []byte {
	if data.IsNull() {
		return nil
	}
	return data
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

// valueOf returns the text value points to, empty for nil.
func valueOf[T ~string](value *T) T {
	if value == nil {
		return ""
	}
	return *value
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
