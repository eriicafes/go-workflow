package runtime

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	native "github.com/eriicafes/workflow-sdk-native/go/core"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// A Store World's writes are decided by the native core's sessions: a
// delivery's own in the delivery (see Runtime), and a client's in a call
// session, which Call runs. The World's client methods are the functions
// below, each a call session on the World.

// StoreWorld is a World that is a Store.
type StoreWorld interface {
	worlds.World
	worlds.Store
}

// Call decides call on store in a call session, and returns its result and
// the slots its releases handed on that no result holds, those of
// runs.reclaim and runs.expire, whose runs the World wakes. A refusal is
// returned as RulesError describes it, and a Store's failure as the Store
// returned it.
func Call(ctx context.Context, store worlds.Store, call protocol.RulesCall) (protocol.WorldResult, []worlds.LockHandoff, error) {
	config := store.StoreConfig()
	now := time.Now
	if config.Now != nil {
		now = config.Now
	}
	instance, err := callInstances.acquire(ctx)
	if err != nil {
		return protocol.WorldResult{}, nil, err
	}
	defer callInstances.release(ctx, instance)
	start, err := instance.message(ctx, func() ([]byte, error) {
		return protocol.Marshal(protocol.CallStart{ProtocolVersion: protocol.Version, Call: call, Now: timestamp(now()), Store: fromStoreConfig(config)})
	})
	if err != nil {
		if ctx.Err() != nil {
			return protocol.WorldResult{}, nil, ctx.Err()
		}
		return protocol.WorldResult{}, nil, fmt.Errorf("%w: encode Store call: %w", worlds.ErrInternal, err)
	}
	return runCall(ctx, instance, store, start, call)
}

// runCall runs one call session on instance.
func runCall(ctx context.Context, instance *pooled, store worlds.Store, start []byte, call protocol.RulesCall) (protocol.WorldResult, []worlds.LockHandoff, error) {
	var session *native.CallSession
	output, err := instance.call(func() (output []byte, err error) {
		session, output, err = instance.StartCall(ctx, start)
		return output, err
	})
	if status, ok := errors.AsType[*native.StatusError](err); ok && status.Status == statusUndecodable {
		// The core could not read the call: an event its schema refuses.
		return protocol.WorldResult{}, nil, fmt.Errorf("%w: %s", worlds.ErrEventInvalid, undecodableEvent(call, status.Message))
	}
	if err != nil {
		return protocol.WorldResult{}, nil, fmt.Errorf("%w: start Store call: %w", worlds.ErrInternal, err)
	}
	defer instance.free(func() error { return session.Free(ctx) })
	var next protocol.CallNext
	send := func(answer protocol.StoreAnswer) error {
		message, err := protocol.Marshal(answer)
		if err != nil {
			return err
		}
		if output, err = instance.call(func() ([]byte, error) { return session.Send(ctx, message) }); err != nil {
			return err
		}
		next = protocol.CallNext{}
		return protocol.Unmarshal(output, &next)
	}
	if err := protocol.Unmarshal(output, &next); err != nil {
		return protocol.WorldResult{}, nil, fmt.Errorf("%w: decode Store call request: %w", worlds.ErrInternal, err)
	}
	// failed is the Store's last failure, which the call's refusal reports
	// as the Store returned it.
	var failed error
	for {
		if done := next.Done; done != nil {
			handoffs := ToLockHandoffs(done.LockHandoffs)
			if refusal := done.Result.Err; refusal != nil {
				if failed != nil && refusal.Code == protocol.WorldErrorCodeInternal {
					return protocol.WorldResult{}, handoffs, failed
				}
				return protocol.WorldResult{}, handoffs, RulesError(*refusal)
			}
			if done.Result.Ok == nil {
				return protocol.WorldResult{}, handoffs, fmt.Errorf("%w: Store call answered nothing", worlds.ErrInternal)
			}
			return *done.Result.Ok, handoffs, nil
		}
		request, sessionErr := callRequest(next)
		if sessionErr != nil {
			return protocol.WorldResult{}, nil, fmt.Errorf("%w: Store call: %w", worlds.ErrInternal, sessionErr)
		}
		_, err := transact(ctx, store, request, func(records []protocol.RulesRecord) (storeRequest, error) {
			if sessionErr = send(protocol.StoreAnswer{Records: &protocol.StoreAnswerRecords{Records: records}}); sessionErr != nil {
				return storeRequest{}, sessionErr
			}
			var request storeRequest
			request, sessionErr = callRequest(next)
			return request, sessionErr
		})
		if sessionErr != nil {
			return protocol.WorldResult{}, nil, fmt.Errorf("%w: Store call: %w", worlds.ErrInternal, sessionErr)
		}
		answer := storeAnswer(err)
		if answer.Failed != nil {
			failed = err
		}
		if err := send(answer); err != nil {
			return protocol.WorldResult{}, nil, fmt.Errorf("%w: Store call: %w", worlds.ErrInternal, err)
		}
	}
}

// storeRequest is what a session asks of its Store: the reads of a write's
// transaction, or the commit that closes it.
type storeRequest struct {
	reads  []protocol.RulesRead
	commit *protocol.StoreCommit
}

// callRequest returns the request next holds.
func callRequest(next protocol.CallNext) (storeRequest, error) {
	switch {
	case next.Read != nil:
		return storeRequest{reads: next.Read.Reads}, nil
	case next.Commit != nil:
		return storeRequest{commit: &next.Commit.Commit}, nil
	}
	return storeRequest{}, fmt.Errorf("%w: Store transaction ended without a commit", worlds.ErrInternal)
}

// transact runs the transaction request opens on store: it hands the session
// the records of each read with answer, which returns the session's next
// request, and returns the commit the session closed it with.
//
// A Store may run the transaction again, such as after a deadlock. The
// session keeps the records the earlier attempt read, which may have changed
// since, so an attempt after one the session took records from commits
// nothing and answers worlds.ErrStoreConflict, and the session decides the
// write again from fresh reads.
func transact(ctx context.Context, store worlds.Store, request storeRequest, answer func([]protocol.RulesRecord) (storeRequest, error)) (protocol.StoreCommit, error) {
	answered := false
	err := store.Transact(ctx, func(read worlds.StoreReader) (protocol.StoreCommit, error) {
		stale := answered
		for request.commit == nil {
			records, err := read(request.reads)
			if err != nil {
				return protocol.StoreCommit{}, err
			}
			answered = true
			if request, err = answer(records); err != nil {
				return protocol.StoreCommit{}, err
			}
		}
		if stale {
			return protocol.StoreCommit{}, worlds.ErrStoreConflict
		}
		return *request.commit, nil
	})
	if err != nil {
		return protocol.StoreCommit{}, err
	}
	return *request.commit, nil
}

// storeAnswer returns the answer to a commit that returned err.
func storeAnswer(err error) protocol.StoreAnswer {
	switch {
	case err == nil:
		return protocol.StoreAnswer{Committed: &protocol.StoreAnswerCommitted{}}
	case errors.Is(err, worlds.ErrStoreConflict):
		return protocol.StoreAnswer{Conflict: &protocol.StoreAnswerConflict{}}
	}
	return protocol.StoreAnswer{Failed: &protocol.StoreAnswerFailed{Error: *worldError(err)}}
}

// CreateRun creates the run input describes on w, with its run_created. A
// run without a SpecVersion is created at the newest one the World's
// capabilities allow, so its calls can use them.
func CreateRun(ctx context.Context, w StoreWorld, input worlds.EventsCreateRunInput) (worlds.EventResult, error) {
	if input.StartHook != nil && input.StartHook.Token == "" {
		return worlds.EventResult{}, fmt.Errorf("%w: a start hook needs a token", worlds.ErrEventInvalid)
	}
	input.SpecVersion = cmp.Or(input.SpecVersion, worlds.MintedSpecVersion(w.Capabilities()))
	call, err := RulesCreateRun(input)
	if err != nil {
		return worlds.EventResult{}, err
	}
	return callEvent(ctx, w, call, worlds.EventsResolveDataAll)
}

// CreateEvent appends input's event on w. The events after SinceCursor are
// those the writer skipped, unless it gives EventCount. A run_started that
// creates its run creates it at the newest spec version the World's
// capabilities allow.
func CreateEvent(ctx context.Context, w StoreWorld, input worlds.EventsCreateInput) (worlds.EventResult, error) {
	if input.Event.EventType == worlds.EventTypeRunStarted && len(input.Event.Data) > 0 && input.Event.SpecVersion == 0 {
		input.Event.SpecVersion = worlds.MintedSpecVersion(w.Capabilities())
	}
	if input.EventCount == nil && input.SinceCursor != "" {
		if slot, err := worlds.EventSlot(worlds.EventID(input.SinceCursor)); err == nil && slot > 0 {
			input.EventCount = new(int(min(slot, math.MaxInt32)))
		}
	}
	call, err := RulesCreate(input)
	if err != nil {
		return worlds.EventResult{}, err
	}
	return callEvent(ctx, w, call, input.ResolveData)
}

// callEvent decides an events.create call on store.
func callEvent(ctx context.Context, store worlds.Store, call protocol.RulesCall, resolve worlds.EventsResolveData) (worlds.EventResult, error) {
	result, _, err := Call(ctx, store, call)
	if err != nil {
		return worlds.EventResult{}, err
	}
	if result.Event == nil {
		return worlds.EventResult{}, fmt.Errorf("%w: Store call answered a write without its event", worlds.ErrInternal)
	}
	created, err := ToEventResult(*result.Event)
	if err != nil {
		return worlds.EventResult{}, err
	}
	created.Events = worlds.ResolveEvents(created.Events, resolve)
	return created, nil
}

// CreateEventBatch appends input's events on w, in one transaction. A lock
// event goes alone: its answer carries its handoffs and tick.
func CreateEventBatch(ctx context.Context, w StoreWorld, input worlds.EventsCreateBatchInput) (worlds.EventBatchResult, error) {
	for _, event := range input.Events {
		switch event.EventType {
		case worlds.EventTypeLockCreated, worlds.EventTypeLockAcquired, worlds.EventTypeLockReleased, worlds.EventTypeLockFailed:
			return worlds.EventBatchResult{}, fmt.Errorf("%w: %s cannot be written in a batch", worlds.ErrEventInvalid, event.EventType)
		}
	}
	call, err := RulesCreateBatch(input)
	if err != nil {
		return worlds.EventBatchResult{}, err
	}
	result, _, err := Call(ctx, w, call)
	if err != nil {
		return worlds.EventBatchResult{}, err
	}
	if result.EventBatch == nil {
		return worlds.EventBatchResult{}, fmt.Errorf("%w: Store call answered a batch without its results", worlds.ErrInternal)
	}
	return ToEventBatchResult(*result.EventBatch)
}

// TickLock runs the lock tick input names on store: it closes the calls of
// ended runs holding or handed a slot of the tick's key, closes leases that
// ran out, sends back grants nobody claimed, hands the free slots to the
// key's waiting calls, and names the next tick while the tick's deployment
// still has calls waiting on the key. A tick the World does not know is
// refused with worlds.ErrEventInvalid.
func TickLock(ctx context.Context, store worlds.Store, input worlds.LocksTickInput) (worlds.LocksTickResult, error) {
	result, _, err := Call(ctx, store, RulesLocksTick(input))
	if err != nil {
		return worlds.LocksTickResult{}, err
	}
	if result.LockTick == nil {
		return worlds.LocksTickResult{}, fmt.Errorf("%w: Store call answered a lock tick without its result", worlds.ErrInternal)
	}
	return ToLocksTickResult(*result.LockTick), nil
}

// ReclaimRun continues the release of the ended run runID on store, which
// a commit left to runs.reclaim, until it ends, and returns the slots it
// handed on, whose runs the World wakes. A run that has not ended, such as
// one whose end did not commit, has nothing to release.
func ReclaimRun(ctx context.Context, store worlds.Store, runID worlds.RunID) ([]worlds.LockHandoff, error) {
	_, handoffs, err := Call(ctx, store, RulesReclaim(runID))
	if refusal, ok := errors.AsType[*rulesError](err); ok && refusal.failure.Sentinel == "run-not-ended" {
		return handoffs, nil
	}
	return handoffs, err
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

// ExpireRun does what retention has made due for the run runID on store,
// with runs.expire.
func ExpireRun(ctx context.Context, store worlds.Store, runID worlds.RunID) (RunExpired, error) {
	result, handoffs, err := Call(ctx, store, RulesExpire(runID))
	expired := RunExpired{LockHandoffs: handoffs}
	if err != nil {
		return expired, err
	}
	if result.RunExpired == nil {
		return expired, fmt.Errorf("%w: Store call answered runs.expire without its result", worlds.ErrInternal)
	}
	expired.Purged, expired.HooksDeleted, expired.Deleted = result.RunExpired.Purged, int(result.RunExpired.HooksDeleted), result.RunExpired.Deleted
	expired.NextAt = optionalTime(result.RunExpired.NextAt)
	return expired, nil
}

// SetRunAttributes appends input's changes to the run as one attr_set event
// of world, as RunsSetAttributes does.
func SetRunAttributes(ctx context.Context, world worlds.World, input worlds.RunsSetAttributesInput) (worlds.RunsSetAttributesResult, error) {
	data, err := worlds.EncodeAttrSet(input)
	if err != nil {
		return worlds.RunsSetAttributesResult{}, err
	}
	created, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: input.RunID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeAttrSet, Data: data}})
	if err != nil {
		return worlds.RunsSetAttributesResult{}, err
	}
	if created.Run != nil {
		return worlds.RunsSetAttributesResult{Attributes: created.Run.Attributes}, nil
	}
	run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: input.RunID, ResolveData: worlds.ResolveDataNone})
	return worlds.RunsSetAttributesResult{Attributes: run.Attributes}, err
}

// DeleteRunsData deletes the data of the runs input names on store, as
// RunsDeleteDataMany does: it checks input, then decides runs.deleteData
// for each run in order, each in its own transaction, and counts the
// outcomes. A run whose call fails is failed with internal_error,
// retryable, and the others are deleted still. It returns ctx's error once
// ctx is done.
func DeleteRunsData(ctx context.Context, store worlds.Store, input worlds.RunsDeleteDataManyInput) (worlds.RunsDeleteDataManyResult, error) {
	if err := worlds.CheckDeleteDataInput(input); err != nil {
		return worlds.RunsDeleteDataManyResult{}, err
	}
	results := make([]worlds.RunsDeleteDataResult, len(input.RunIDs))
	for i, id := range input.RunIDs {
		result, _, err := Call(ctx, store, RulesDeleteData(id))
		if err == nil && result.RunDataDeleted == nil {
			err = fmt.Errorf("%w: Store call answered runs.deleteData without its outcome", worlds.ErrInternal)
		}
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return worlds.RunsDeleteDataManyResult{}, ctxErr
			}
			results[i] = worlds.RunsDeleteDataResult{RunID: id, Outcome: worlds.DeleteDataFailed, Code: "internal_error", Retryable: true}
			continue
		}
		results[i] = ToDeleteRunDataResult(*result.RunDataDeleted)
	}
	return worlds.NewDeleteDataResult(results), nil
}

// fromStoreConfig returns the protocol's form of a Store's configuration.
func fromStoreConfig(config worlds.StoreConfig) protocol.StoreConfig {
	limits := config.Limits
	converted := protocol.StoreConfig{Conditions: config.Conditions, Limits: protocol.RulesLimits{
		MaxEvents:         uint32(worlds.MaxEventsPerRun()),
		HookRetentionDays: limits.HookRetention.Hours() / 24,
	}}
	if config.Tag != "" {
		converted.Tag = &config.Tag
	}
	if limits.MaxLockWaiters > 0 {
		converted.Limits.MaxLockWaiters = new(uint64(limits.MaxLockWaiters))
	}
	if limits.MaxLockConcurrency > 0 {
		converted.Limits.MaxLockConcurrency = new(uint64(limits.MaxLockConcurrency))
	}
	if limits.MaxRunEndRecords > 0 {
		converted.Limits.MaxRunEndRecords = new(uint32(min(limits.MaxRunEndRecords, math.MaxUint32)))
	}
	if limits.DataRetention > 0 {
		converted.Limits.DataRetentionMs = new(retentionMs(limits.DataRetention))
	}
	if limits.MetadataRetention > 0 {
		converted.Limits.MetadataRetentionMs = new(retentionMs(limits.MetadataRetention))
	}
	return converted
}

// callInstances holds the native core instances call sessions run on.
var callInstances = newInstancePool(0)
