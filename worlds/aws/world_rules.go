package awsworld

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	awsv2 "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
)

// The native core's World rules decide every write of the event log. A
// write runs them against the table: rulesStore answers their reads with
// consistent reads, one BatchGetItem per round where it can, and keeps the
// version of every item it read. The decision commits in one
// TransactWriteItems whose items are conditioned on those versions, and on
// the absence of the items read as none, so it commits only while every
// record it was decided from is unchanged. When a condition fails, the call
// is decided again from fresh reads.
//
// Every item the rules write carries a version attribute, set to a fresh
// random value by each write. A run's events, hooks and lock calls are
// covered by its META item, read before them: every append, and every write
// of one of its hooks or lock calls, changes its version.

const (
	// maxAppendAttempts bounds the attempts of one write that loses a race.
	maxAppendAttempts = 64
	// hookRetentionDays is the longest a hook's token retention may reach
	// past now. The AWS World keeps a token as long as its hook asks.
	hookRetentionDays = 100 * 365
)

// decision is a call the World rules decided and the World committed.
type decision struct {
	protocol.RulesDecision
	// store answered the rules' reads.
	store *rulesStore
	// plan is what the commit wrote, or nil when the decision wrote
	// nothing.
	plan *commitPlan
	// tick is the lock tick the commit named for the call's run.
	tick *worlds.LockTickRef
	// handoffs are the slots the release of a run the call ended handed
	// on after the commit, through runs.reclaim.
	handoffs []worlds.LockHandoff
}

// decide runs the World rules on a call to run runID and commits what they
// decided, deciding again while another writer changed what they read. It
// returns their refusal, after committing what the refusal recorded. A batch
// with an event refused because its run does not exist is refused whole,
// committing nothing. locks names the tick of each lock key the call left
// calls waiting on, for the run's deployment. When the decision ended a run
// whose release Config.MaxRunEndRecords left unfinished, decide queues a
// delivery that releases the rest before it commits, then releases the rest
// itself once it committed, a transaction per runs.reclaim. A runs.expire
// leaves the release it names to ExpireRun, and its own delivery recovers
// it.
func (w *World) decide(ctx context.Context, runID worlds.RunID, call protocol.RulesCall, locks bool) (decision, error) {
	recovery := false
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return decision{}, err
		}
		store := newRulesStore(w)
		decided, err := runtime.Decide(ctx, store, runtime.NewRulesStart(call, w.now(), "", w.limits))
		if err != nil {
			return decision{}, err
		}
		if batch := decided.Result; batch != nil && batch.EventBatch != nil {
			for _, item := range batch.EventBatch.Results {
				if item.Err != nil && item.Err.Sentinel == "run_not_found" {
					return decision{}, runtime.RulesError(*item.Err)
				}
			}
		}
		result := decision{RulesDecision: decided, store: store}
		pending := decided.ReclaimPending
		releases := call.RunsReclaim == nil && call.RunsExpire == nil
		if pending != nil && releases && !recovery {
			// A process that stops before the release ends leaves it to
			// this delivery.
			workflowName := ""
			if view := store.runView(worlds.RunID(*pending)); view != nil {
				workflowName = view.WorkflowName
			}
			if err := w.queueReclaim(ctx, worlds.RunID(*pending), workflowName); err != nil {
				return decision{}, err
			}
			recovery = true
		}
		if len(decided.Events) > 0 || len(decided.Writes) > 0 {
			plan, err := store.plan(ctx, decided, runID, locks)
			if err != nil {
				return decision{}, err
			}
			err = w.transact(ctx, plan.items)
			if contended(err) {
				if attempt+1 >= maxAppendAttempts {
					return decision{}, fmt.Errorf("workflow/aws: write still contended after %d attempts: %w", maxAppendAttempts, err)
				}
				if err := sleep(ctx, backoff(attempt, 5*time.Millisecond, 250*time.Millisecond)); err != nil {
					return decision{}, err
				}
				continue
			}
			if errors.Is(err, errWriteTooLarge) {
				return decision{}, fmt.Errorf("%w: %w", worlds.ErrEventInvalid, err)
			}
			if err != nil {
				return decision{}, err
			}
			result.plan, result.tick = plan, plan.tick
			if err := plan.finish(ctx, w, store); err != nil {
				return decision{}, err
			}
		}
		if pending != nil && releases {
			if result.handoffs, err = w.reclaim(ctx, worlds.RunID(*pending)); err != nil {
				return decision{}, err
			}
		}
		if refusal := decided.Error; refusal != nil {
			if result.tick != nil && refusal.Sentinel == "too_early" {
				refusal.LockTick = &protocol.LockTickRef{ID: result.tick.ID, At: protocol.Timestamp(result.tick.At.UnixMilli())}
			}
			err := runtime.RulesError(*refusal)
			if superseded, ok := errors.AsType[*worlds.InBandSupersededError](err); ok {
				// The refusal carries the run's positions too.
				if view := store.runView(runID); view != nil {
					superseded.Seq = view.eventCount
				}
			}
			return result, err
		}
		if decided.Result == nil {
			return decision{}, errors.New("workflow/aws: the World rules answered nothing")
		}
		return result, nil
	}
}

// reclaim releases what the ended run runID still holds, a transaction per
// runs.reclaim, and returns the slots that handed on. Once the release
// ended, the delivery queueReclaim queued for it is dropped.
func (w *World) reclaim(ctx context.Context, runID worlds.RunID) ([]worlds.LockHandoff, error) {
	handoffs, err := runtime.ReclaimRun(ctx, runID, func(ctx context.Context, call protocol.RulesCall) (protocol.RulesDecision, error) {
		decided, err := w.decide(ctx, runID, call, false)
		if refusal := decided.Error; refusal != nil && refusal.Sentinel == "run-not-ended" {
			// The run's end did not commit: there is nothing to release.
			return protocol.RulesDecision{}, nil
		}
		if err != nil && decided.Error == nil {
			return protocol.RulesDecision{}, err
		}
		return decided.RulesDecision, nil
	})
	if err != nil {
		return handoffs, err
	}
	return handoffs, w.deleteQueueRecord(ctx, reclaimMessageID(runID))
}

// commitCall decides and commits call, and returns the World rules'
// decision, a refusal in its Error.
func (w *World) commitCall(ctx context.Context, call protocol.RulesCall) (protocol.RulesDecision, error) {
	decided, err := w.decide(ctx, "", call, false)
	if err != nil && decided.Error == nil {
		return protocol.RulesDecision{}, err
	}
	return decided.RulesDecision, nil
}

// appended returns the positions a decision allocated to the event of the
// run's log it answers with: one when it appended the event, zero when the
// event was there already.
func appended(decided protocol.RulesDecision, runID worlds.RunID, eventID worlds.EventID) int {
	for _, event := range decided.Events {
		if worlds.RunID(event.RunID) == runID && worlds.EventID(event.EventID) == eventID {
			return 1
		}
	}
	return 0
}

// rulesStore answers the World rules' reads with consistent reads of the
// table, and keeps every item it read for the commit's conditions. Its
// records hold no payloads, which the rules do not read.
type rulesStore struct {
	w *World
	// items holds every item read, by itemID, nil for an item read as none.
	items map[string]map[string]ddb.AttributeValue
	// conditioned lists the items whose versions the commit requires, in
	// the order they were read.
	conditioned []string
	// queries holds the answers of reads that query a run's partition.
	queries map[string]protocol.RulesRecord
}

func newRulesStore(w *World) *rulesStore {
	return &rulesStore{w: w, items: map[string]map[string]ddb.AttributeValue{}, queries: map[string]protocol.RulesRecord{}}
}

// Prefetch reads the records of a round of reads. Items are read with
// consistent BatchGetItem calls: first every item the reads name and the
// META item of each run whose events they read, then the events and lock
// ticks, and the queries of a run's partition, once its META item is read.
func (s *rulesStore) Prefetch(ctx context.Context, reads []protocol.RulesRead) error {
	var first []map[string]ddb.AttributeValue
	for _, read := range reads {
		if key := pointKey(read); key != nil && !unconditioned(read) {
			first = append(first, key)
		}
		if runID, ok := partitionRead(read); ok {
			first = append(first, runKey(runID))
		}
	}
	if err := s.load(ctx, first, true); err != nil {
		return err
	}
	var events []map[string]ddb.AttributeValue
	for _, read := range reads {
		if key := pointKey(read); key != nil && unconditioned(read) {
			events = append(events, key)
		}
	}
	if err := s.load(ctx, events, false); err != nil {
		return err
	}
	for _, read := range reads {
		if err := s.query(ctx, read); err != nil {
			return err
		}
	}
	return nil
}

func (s *rulesStore) Read(ctx context.Context, read protocol.RulesRead) (protocol.RulesRecord, error) {
	if !s.ready(read) {
		if err := s.Prefetch(ctx, []protocol.RulesRead{read}); err != nil {
			return protocol.RulesRecord{}, err
		}
	}
	none := protocol.RulesRecord{None: &protocol.RulesRecordNone{}}
	if key := queryKey(read); key != "" {
		return s.queries[key], nil
	}
	item := s.items[itemID(pointKey(read))]
	switch {
	case read.LockKey != nil:
		var state worlds.LockKeyState
		if item != nil {
			if err := json.Unmarshal([]byte(readString(item, "state")), &state); err != nil {
				return none, fmt.Errorf("workflow/aws: decode lock key state: %w", err)
			}
		}
		return protocol.RulesRecord{LockKey: &protocol.RulesRecordLockKey{State: runtime.FromLockKeyState(state)}}, nil
	case item == nil:
		return none, nil
	case read.Run != nil, read.RunAnyTag != nil:
		view := runFromItem(item)
		return protocol.RulesRecord{Run: &protocol.RulesRecordRun{Record: protocol.RunRecord{Run: runtime.FromRun(view.Run), EventCount: uint64(view.eventCount), SeqInBand: uint64(view.seqInBand), DataPurged: view.dataPurged}}}, nil
	case read.LastSlot != nil:
		count := readInt(item, "eventCount")
		if count == 0 {
			return none, nil
		}
		return protocol.RulesRecord{Slot: &protocol.RulesRecordSlot{Slot: uint64(count)}}, nil
	case read.Step != nil:
		return protocol.RulesRecord{Step: &protocol.RulesRecordStep{Step: runtime.FromStep(stepFromItem(item).Step)}}, nil
	case read.Wait != nil:
		var wait worlds.Wait
		if err := json.Unmarshal([]byte(readString(item, "wait")), &wait); err != nil {
			return none, fmt.Errorf("workflow/aws: decode wait: %w", err)
		}
		return protocol.RulesRecord{Wait: &protocol.RulesRecordWait{Wait: runtime.FromWait(wait)}}, nil
	case read.Hook != nil:
		hook, err := hookFromItem(item)
		if err != nil {
			return none, err
		}
		return protocol.RulesRecord{Hook: &protocol.RulesRecordHook{Hook: runtime.FromHook(hook)}}, nil
	case read.Token != nil:
		owner := protocol.TokenOwner{HookID: protocol.HookID(readString(item, "hookId")), RunID: protocol.RunID(readString(item, "runId"))}
		if until := readTimePtr(item, "tokenRetentionUntil"); until != nil {
			owner.RetentionUntil = new(protocol.Timestamp(until.UnixMilli()))
		}
		return protocol.RulesRecord{Token: &protocol.RulesRecordToken{Owner: owner}}, nil
	case read.Disposal != nil:
		disposal := protocol.HookDisposal{RunID: protocol.RunID(readString(item, "runId"))}
		if by := readString(item, "forceClaimedBy"); by != "" {
			var claim worlds.HookClaimedFrom
			if err := json.Unmarshal([]byte(by), &claim); err != nil {
				return none, fmt.Errorf("workflow/aws: decode hook disposal: %w", err)
			}
			disposal.ForceClaimedBy = runtime.FromHookClaim(claim)
		}
		return protocol.RulesRecord{Disposal: &protocol.RulesRecordDisposal{Disposal: disposal}}, nil
	case read.Resume != nil:
		resume := protocol.HookResume{HookID: protocol.HookID(readString(item, "hookId")), Slot: uint64(readInt(item, "slot"))}
		if digest := readString(item, "digest"); digest != "" {
			resume.PayloadDigest = &digest
		}
		return protocol.RulesRecord{Resume: &protocol.RulesRecordResume{Resume: resume}}, nil
	case read.StartHookRejection != nil:
		rejection := protocol.StartHookRejection{Token: readString(item, "token"), ConflictingRunID: protocol.RunID(readString(item, "conflictingRunId"))}
		return protocol.RulesRecord{StartHookRejection: &protocol.RulesRecordStartHookRejection{Rejection: rejection}}, nil
	case read.EventAt != nil:
		return eventRecord(eventFromItem(item))
	case read.LockCall != nil:
		return protocol.RulesRecord{LockCall: &protocol.RulesRecordLockCall{Call: lockCallFromItem(item)}}, nil
	case read.LockTick != nil:
		return runtime.LockTickRecord(readString(item, "key"), readString(item, "tag")), nil
	case read.RateKey != nil:
		return protocol.RulesRecord{RateKey: &protocol.RulesRecordRateKey{State: protocol.RateKeyState{TatUs: readInt(item, "tat")}}}, nil
	}
	return none, errors.New("workflow/aws: the World rules read a record the World does not know")
}

// ready reports whether the store holds what read asks for.
func (s *rulesStore) ready(read protocol.RulesRead) bool {
	if key := queryKey(read); key != "" {
		_, ok := s.queries[key]
		return ok
	}
	key := pointKey(read)
	if key == nil {
		return false
	}
	if runID, ok := partitionRead(read); ok && !s.has(runKey(runID)) {
		return false
	}
	return s.has(key)
}

func (s *rulesStore) has(key map[string]ddb.AttributeValue) bool {
	_, ok := s.items[itemID(key)]
	return ok
}

// load reads the keys the store does not hold yet with consistent
// BatchGetItem calls. conditioned says whether the commit requires their
// versions: an event's does not, as its run's META item covers it.
func (s *rulesStore) load(ctx context.Context, keys []map[string]ddb.AttributeValue, conditioned bool) error {
	var missing []map[string]ddb.AttributeValue
	for _, key := range keys {
		if !s.has(key) && !slices.ContainsFunc(missing, func(k map[string]ddb.AttributeValue) bool { return itemID(k) == itemID(key) }) {
			missing = append(missing, key)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	var items map[string]map[string]ddb.AttributeValue
	var err error
	if len(missing) == 1 {
		// One item is a GetItem, which reads no more than it needs.
		item, found, getErr := s.w.item(ctx, missing[0])
		items, err = map[string]map[string]ddb.AttributeValue{}, getErr
		if found {
			items[itemID(missing[0])] = item
		}
	} else {
		items, err = s.w.items(ctx, missing...)
	}
	if err != nil {
		return err
	}
	for _, key := range missing {
		id := itemID(key)
		s.items[id] = items[id]
		if conditioned {
			s.conditioned = append(s.conditioned, id)
		}
	}
	return nil
}

// query answers a read of a run's partition: the run's hooks, its lock
// calls, or its events, read up to the event count its META item holds.
func (s *rulesStore) query(ctx context.Context, read protocol.RulesRead) error {
	key := queryKey(read)
	if key == "" {
		return nil
	}
	if _, ok := s.queries[key]; ok {
		return nil
	}
	runID, _ := partitionRead(read)
	if err := s.load(ctx, []map[string]ddb.AttributeValue{runKey(runID)}, true); err != nil {
		return err
	}
	meta := s.items[itemID(runKey(runID))]
	count := uint64(readInt(meta, "eventCount"))
	switch {
	case read.RunHooks != nil:
		var keys []map[string]ddb.AttributeValue
		for _, id := range readStrings(meta, "hookIds") {
			keys = append(keys, hookKey(id))
		}
		// The run's META item covers its hooks: every write of one changes
		// it.
		if err := s.load(ctx, keys, false); err != nil {
			return err
		}
		hooks := []protocol.Hook{}
		for _, key := range keys {
			item := s.items[itemID(key)]
			if item == nil || readString(item, "runId") != runID {
				continue
			}
			hook, err := hookFromItem(item)
			if err != nil {
				return err
			}
			hooks = append(hooks, runtime.FromHook(hook))
		}
		slices.SortFunc(hooks, func(a, b protocol.Hook) int { return strings.Compare(string(a.HookID), string(b.HookID)) })
		s.queries[key] = protocol.RulesRecord{Hooks: &protocol.RulesRecordHooks{Hooks: hooks}}
	case read.RunLockCalls != nil:
		calls := []protocol.LockCallRecord{}
		if !readBool(meta, "hasLockCalls") {
			// The run never made a lock call.
			s.queries[key] = protocol.RulesRecord{LockCalls: &protocol.RulesRecordLockCalls{Calls: calls}}
			return nil
		}
		err := s.w.query(ctx, &dynamodb.QueryInput{
			KeyConditionExpression:    awsv2.String("pk = :pk AND begins_with(sk, :prefix)"),
			ExpressionAttributeValues: map[string]ddb.AttributeValue{":pk": avs(runPartitionKey(runID)), ":prefix": avs(lockCallPrefix)},
			ConsistentRead:            awsv2.Bool(true),
		}, func(item map[string]ddb.AttributeValue) bool {
			// The run's META item covers its lock calls: every write of
			// one changes it.
			id := itemID(item)
			if _, ok := s.items[id]; !ok {
				s.items[id] = item
			}
			calls = append(calls, lockCallFromItem(s.items[id]))
			return true
		})
		if err != nil {
			return err
		}
		s.queries[key] = protocol.RulesRecord{LockCalls: &protocol.RulesRecordLockCalls{Calls: calls}}
	default:
		var from, to uint64
		var correlationID string
		var eventType worlds.EventType
		first := true
		switch {
		case read.FindEvent != nil:
			from, to, correlationID, eventType = 1, count, read.FindEvent.CorrelationID, worlds.EventType(read.FindEvent.EventType)
		case read.CorrelationAfter != nil:
			from, to, correlationID = read.CorrelationAfter.After+1, count, read.CorrelationAfter.CorrelationID
		case read.Events != nil:
			from, to, first = read.Events.After+1, min(count, max(read.Events.Before, 1)-1), false
		}
		events, err := s.w.eventRange(ctx, runID, from, to, correlationID, eventType, first)
		if err != nil {
			return err
		}
		none := protocol.RulesRecord{None: &protocol.RulesRecordNone{}}
		switch {
		case read.Events != nil:
			converted := make([]protocol.Event, len(events))
			for i, event := range events {
				if converted[i], err = runtime.FromEvent(event); err != nil {
					return err
				}
			}
			s.queries[key] = protocol.RulesRecord{Events: &protocol.RulesRecordEvents{Events: converted}}
		case len(events) == 0:
			s.queries[key] = none
		case read.FindEvent != nil:
			if s.queries[key], err = eventRecord(events[0]); err != nil {
				return err
			}
		default:
			slot, _ := worlds.EventSlot(events[0].EventID)
			s.queries[key] = protocol.RulesRecord{Slot: &protocol.RulesRecordSlot{Slot: slot}}
		}
	}
	return nil
}

// runView returns the run as the store read it, or nil.
func (s *rulesStore) runView(runID worlds.RunID) *runView {
	item := s.items[itemID(runKey(string(runID)))]
	if item == nil {
		return nil
	}
	view := runFromItem(item)
	return &view
}

// condition returns the condition that requires the item read as id to be
// as it was read.
func (s *rulesStore) condition(id string) (string, map[string]ddb.AttributeValue) {
	item := s.items[id]
	switch {
	case item == nil:
		return "attribute_not_exists(pk)", nil
	case readString(item, "version") == "":
		return "attribute_exists(pk) AND attribute_not_exists(version)", nil
	}
	return "version = :readVersion", map[string]ddb.AttributeValue{":readVersion": item["version"]}
}

// pointKey returns the item a read of one record reads, or nil for a read
// that queries.
func pointKey(read protocol.RulesRead) map[string]ddb.AttributeValue {
	switch {
	case read.Run != nil:
		return runKey(string(read.Run.RunID))
	case read.RunAnyTag != nil:
		return runKey(string(read.RunAnyTag.RunID))
	case read.LastSlot != nil:
		return runKey(string(read.LastSlot.RunID))
	case read.Step != nil:
		return stepKey(string(read.Step.RunID), string(read.Step.StepID))
	case read.Wait != nil:
		return waitKey(string(read.Wait.RunID), read.Wait.CorrelationID)
	case read.Hook != nil:
		return hookKey(string(read.Hook.HookID))
	case read.Token != nil:
		return tokenKey(read.Token.Token)
	case read.Disposal != nil:
		return disposalKey(string(read.Disposal.HookID))
	case read.Resume != nil:
		return resumeKey(string(read.Resume.RunID), read.Resume.ResumeID)
	case read.StartHookRejection != nil:
		return startHookDecisionKey(string(read.StartHookRejection.RunID))
	case read.EventAt != nil:
		return eventKey(string(read.EventAt.RunID), read.EventAt.Slot)
	case read.LockKey != nil:
		return lockItemKey(read.LockKey.Key, read.LockKey.Tag)
	case read.LockCall != nil:
		return lockCallKey(worlds.RunID(read.LockCall.RunID), read.LockCall.CorrelationID)
	case read.RateKey != nil:
		return rateItemKey(read.RateKey.Key)
	case read.LockTick != nil:
		return lockTickKey(read.LockTick.ID)
	}
	return nil
}

// unconditioned reports whether read reads an item whose version the
// commit does not require: an event, which is read after its run's META
// item that covers it, or a lock tick, which names its key for good.
func unconditioned(read protocol.RulesRead) bool { return read.EventAt != nil || read.LockTick != nil }

// partitionRead returns the run whose META item must be read before read:
// a read of the run's events, hooks or lock calls.
func partitionRead(read protocol.RulesRead) (string, bool) {
	switch {
	case read.EventAt != nil:
		return string(read.EventAt.RunID), true
	case read.FindEvent != nil:
		return string(read.FindEvent.RunID), true
	case read.CorrelationAfter != nil:
		return string(read.CorrelationAfter.RunID), true
	case read.Events != nil:
		return string(read.Events.RunID), true
	case read.RunHooks != nil:
		return string(read.RunHooks.RunID), true
	case read.RunLockCalls != nil:
		return string(read.RunLockCalls.RunID), true
	}
	return "", false
}

// queryKey names a read that queries a run's partition, or is "" for a read
// of one item.
func queryKey(read protocol.RulesRead) string {
	switch {
	case read.FindEvent != nil:
		return fmt.Sprintf("find\x00%s\x00%s\x00%s", read.FindEvent.RunID, read.FindEvent.CorrelationID, read.FindEvent.EventType)
	case read.CorrelationAfter != nil:
		return fmt.Sprintf("after\x00%s\x00%s\x00%d", read.CorrelationAfter.RunID, read.CorrelationAfter.CorrelationID, read.CorrelationAfter.After)
	case read.Events != nil:
		return fmt.Sprintf("events\x00%s\x00%d\x00%d", read.Events.RunID, read.Events.After, read.Events.Before)
	case read.RunHooks != nil:
		return "hooks\x00" + string(read.RunHooks.RunID)
	case read.RunLockCalls != nil:
		return "locks\x00" + string(read.RunLockCalls.RunID)
	}
	return ""
}

// eventRange returns the run's events in slots from..to, in order: those of
// correlationID when it is set, of eventType too when that is set, and only
// the first when first is set.
func (w *World) eventRange(ctx context.Context, runID string, from, to uint64, correlationID string, eventType worlds.EventType, first bool) ([]worlds.Event, error) {
	var events []worlds.Event
	if from > to {
		return events, nil
	}
	input := &dynamodb.QueryInput{
		KeyConditionExpression:    awsv2.String("pk = :pk AND sk BETWEEN :from AND :to"),
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":pk": avs(runPartitionKey(runID)), ":from": avs(eventSortKey(from)), ":to": avs(eventSortKey(to))},
		ConsistentRead:            awsv2.Bool(true),
	}
	var filters []string
	if correlationID != "" {
		filters = append(filters, "correlationId = :correlation")
		input.ExpressionAttributeValues[":correlation"] = avs(correlationID)
	}
	if eventType != "" {
		filters = append(filters, "eventType = :type")
		input.ExpressionAttributeValues[":type"] = avs(string(eventType))
	}
	if len(filters) > 0 {
		input.FilterExpression = awsv2.String(strings.Join(filters, " AND "))
	}
	err := w.query(ctx, input, func(item map[string]ddb.AttributeValue) bool {
		events = append(events, eventFromItem(item))
		return !first
	})
	return events, err
}

// commitPlan is the transaction that commits a decision, and what the World
// does once it committed.
type commitPlan struct {
	items []ddb.TransactWriteItem
	// runs, steps and hooks are the items the commit wrote, as views.
	runs  map[worlds.RunID]runView
	steps map[string]stepView
	hooks map[worlds.HookID]hookRef
	// events are the events the commit appended, by run and event ID.
	events map[eventRef]worlds.Event
	// finished are the runs the commit ended, and expireAt when runs.expire
	// first has something to do for them, or nil when nothing ever is.
	finished []worlds.Run
	expireAt *time.Time
	// purged are the runs whose data the commit deleted, and deleted the
	// runs it deleted with every item of them. Their items go once it
	// committed.
	purged  []worlds.RunID
	deleted []worlds.RunID
	// clearWaits are the runs whose waits the rules deleted.
	clearWaits []worlds.RunID
	// tick is the lock tick named for the call's run.
	tick *worlds.LockTickRef
}

// hookRef is a hook the commit wrote, with the event holding its metadata.
type hookRef struct {
	hook           worlds.Hook
	createdEventID worlds.EventID
}

// pendingOp is the write a plan makes to one item.
type pendingOp struct {
	key    map[string]ddb.AttributeValue
	put    map[string]ddb.AttributeValue
	delete bool
	// update is a META item's update: its SET attributes, the attributes
	// it removes, and the hook IDs it adds.
	update   map[string]ddb.AttributeValue
	remove   []string
	addHooks []string
	// flags are boolean attributes the update sets: hasWaits and
	// hasLockCalls, which tell that the run may have waits or lock calls.
	flags []string
	// condition is the op's own condition, when the item was not read.
	condition string
	values    map[string]ddb.AttributeValue
}

// plan builds the transaction that commits decided: its events, each with a
// put that requires its slot to be free, then its writes in order, each
// item's last write conditioned on the item as the rules read it, and a
// ConditionCheck of every other item read.
func (s *rulesStore) plan(ctx context.Context, decided protocol.RulesDecision, callRun worlds.RunID, locks bool) (*commitPlan, error) {
	p := &commitPlan{runs: map[worlds.RunID]runView{}, steps: map[string]stepView{}, hooks: map[worlds.HookID]hookRef{}, events: map[eventRef]worlds.Event{}, expireAt: optionalTime(decided.ExpireAt)}
	ops := map[string]*pendingOp{}
	var order []string
	op := func(key map[string]ddb.AttributeValue) *pendingOp {
		id := itemID(key)
		if existing := ops[id]; existing != nil {
			return existing
		}
		created := &pendingOp{key: key}
		ops[id] = created
		order = append(order, id)
		return created
	}
	scrub := map[eventRef]bool{}
	for _, write := range decided.Writes {
		if purge := write.PurgeStepWrite; purge != nil {
			scrub[eventRef{worlds.RunID(purge.RunID), worlds.EventIDForSlot(purge.Slot)}] = true
		}
	}

	// The events, and the slots of those holding a run's, step's or hook's
	// payloads.
	var eventItems []ddb.TransactWriteItem
	lastSlot := map[worlds.RunID]uint64{}
	firstSlot := map[worlds.RunID]uint64{}
	slots := payloadSlots{}
	for _, value := range decided.Events {
		event, err := runtime.ToEvent(value)
		if err != nil {
			return nil, err
		}
		slot, err := worlds.EventSlot(event.EventID)
		if err != nil {
			return nil, err
		}
		ref := eventRef{event.RunID, event.EventID}
		if scrub[ref] {
			event.Data = worlds.ScrubEventData(event.EventType, event.Data)
			delete(scrub, ref)
		}
		p.events[ref] = event
		slots.record(event)
		if firstSlot[event.RunID] == 0 {
			firstSlot[event.RunID] = slot
		}
		lastSlot[event.RunID] = max(lastSlot[event.RunID], slot)
		eventItems = append(eventItems, put(s.w.config.TableName, eventItem(event, slot)))
	}

	// META items, as the commit leaves them.
	metas := map[worlds.RunID]*runView{}
	meta := func(runID worlds.RunID) *pendingOp {
		pending := op(runKey(string(runID)))
		if pending.update == nil && pending.put == nil {
			pending.update = map[string]ddb.AttributeValue{}
		}
		return pending
	}
	for _, write := range decided.Writes {
		switch {
		case write.PutRun != nil:
			record := write.PutRun.Record
			view := runView{Run: runtime.ToRun(record.Run), eventCount: int(record.EventCount), seqInBand: int(record.SeqInBand)}
			view.Input, view.Output, view.Error = nil, nil, nil
			if view.StartHook != nil {
				start := *view.StartHook
				start.Metadata = nil
				view.StartHook = &start
			}
			before := s.runView(view.RunID)
			if previous := metas[view.RunID]; previous != nil {
				before = previous
			}
			if before != nil {
				view.resultEventID = before.resultEventID
				view.eventCount = max(view.eventCount, before.eventCount)
			}
			metas[view.RunID] = &view
			meta(view.RunID)
		case write.PutStep != nil:
			step := runtime.ToStep(write.PutStep.Step)
			step.Input, step.Output, step.Error = nil, nil, nil
			key := stepKey(string(step.RunID), string(step.StepID))
			view := stepView{Step: step}
			if previous, ok := p.steps[itemID(key)]; ok {
				view.createdEventID, view.resultEventID, view.errorEventID = previous.createdEventID, previous.resultEventID, previous.errorEventID
			} else if item := s.items[itemID(key)]; item != nil {
				existing := stepFromItem(item)
				view.createdEventID, view.resultEventID, view.errorEventID = existing.createdEventID, existing.resultEventID, existing.errorEventID
			}
			if fromEvents := slots.steps[stepSlotKey{step.RunID, string(step.StepID)}]; fromEvents != nil {
				if view.createdEventID == "" {
					view.createdEventID = orEvent(fromEvents.created, fromEvents.started)
				}
				view.resultEventID = orEvent(fromEvents.output, view.resultEventID)
				view.errorEventID = orEvent(fromEvents.error, view.errorEventID)
			}
			p.steps[itemID(key)] = view
			pending := op(key)
			pending.put, pending.delete = versioned(stepItem(view)), false
		case write.PutWait != nil:
			wait := runtime.ToWait(write.PutWait.Wait)
			encoded, err := json.Marshal(wait)
			if err != nil {
				return nil, err
			}
			key := waitKey(string(wait.RunID), write.PutWait.CorrelationID)
			pending := op(key)
			pending.put, pending.delete = versioned(merge(key, map[string]ddb.AttributeValue{"wait": avs(string(encoded))})), false
			flag(meta(wait.RunID), "hasWaits")
		case write.DeleteRunWaits != nil:
			runID := worlds.RunID(write.DeleteRunWaits.RunID)
			if item, read := s.items[itemID(runKey(string(runID)))]; !read || readBool(item, "hasWaits") || slices.Contains(meta(runID).flags, "hasWaits") {
				p.clearWaits = append(p.clearWaits, runID)
			}
		case write.PutHook != nil:
			hook := runtime.ToHook(write.PutHook.Hook)
			hook.Metadata = nil
			run, err := s.hookRun(ctx, hook.RunID, metas)
			if err != nil {
				return nil, err
			}
			if run != nil {
				hook.ResumeContext = run.HookResumeContext()
			}
			ref := hookRef{hook: hook}
			if previous, ok := p.hooks[hook.HookID]; ok && previous.hook.RunID == hook.RunID {
				ref.createdEventID = previous.createdEventID
			} else if item := s.items[itemID(hookKey(string(hook.HookID)))]; item != nil && readString(item, "runId") == string(hook.RunID) {
				ref.createdEventID = worlds.EventID(readString(item, "createdEventId"))
			}
			switch {
			case hook.HookID == worlds.StartHookID(hook.RunID):
				// A start hook's metadata is in its run's run_created.
				ref.createdEventID = runInputEventID
			case slots.hooks[hook.HookID] != "":
				ref.createdEventID = slots.hooks[hook.HookID]
			}
			item, err := hookItem(hook)
			if err != nil {
				return nil, err
			}
			setString(item, "createdEventId", string(ref.createdEventID))
			p.hooks[hook.HookID] = ref
			pending := op(hookKey(string(hook.HookID)))
			pending.put, pending.delete = versioned(item), false
			runOp := meta(hook.RunID)
			if !slices.Contains(runOp.addHooks, string(hook.HookID)) {
				runOp.addHooks = append(runOp.addHooks, string(hook.HookID))
			}
		case write.DeleteHook != nil:
			id := worlds.HookID(write.DeleteHook.HookID)
			delete(p.hooks, id)
			pending := op(hookKey(string(id)))
			pending.put, pending.delete = nil, true
			if item := s.items[itemID(hookKey(string(id)))]; item != nil {
				// The META item of the hook's run covers its hooks.
				meta(worlds.RunID(readString(item, "runId")))
			}
		case write.PutToken != nil:
			owner := write.PutToken.Owner
			key := tokenKey(write.PutToken.Token)
			item := merge(key, map[string]ddb.AttributeValue{"hookId": avs(string(owner.HookID)), "runId": avs(string(owner.RunID))})
			setTime(item, "tokenRetentionUntil", optionalTime(owner.RetentionUntil))
			pending := op(key)
			pending.put, pending.delete = versioned(item), false
		case write.DeleteToken != nil:
			pending := op(tokenKey(write.DeleteToken.Token))
			pending.put, pending.delete = nil, true
		case write.PutDisposal != nil:
			disposal := write.PutDisposal.Disposal
			key := disposalKey(string(write.PutDisposal.HookID))
			item := merge(key, map[string]ddb.AttributeValue{"runId": avs(string(disposal.RunID))})
			if claim := disposal.ForceClaimedBy; claim != nil {
				encoded, err := json.Marshal(runtime.ToHookClaim(*claim))
				if err != nil {
					return nil, err
				}
				item["forceClaimedBy"] = avs(string(encoded))
			}
			pending := op(key)
			pending.put, pending.delete = versioned(item), false
		case write.PutResume != nil:
			resume := write.PutResume.Resume
			key := resumeKey(string(write.PutResume.RunID), write.PutResume.ResumeID)
			item := merge(key, map[string]ddb.AttributeValue{"hookId": avs(string(resume.HookID)), "slot": avn(int64(resume.Slot))})
			if resume.PayloadDigest != nil {
				setString(item, "digest", *resume.PayloadDigest)
			}
			pending := op(key)
			pending.put, pending.delete = versioned(item), false
		case write.PutStartHookRejection != nil:
			rejection := write.PutStartHookRejection.Rejection
			key := startHookDecisionKey(string(write.PutStartHookRejection.RunID))
			pending := op(key)
			pending.put, pending.delete = versioned(merge(key, map[string]ddb.AttributeValue{"token": avs(rejection.Token), "conflictingRunId": avs(string(rejection.ConflictingRunID))})), false
		case write.PutLockKey != nil:
			state, err := json.Marshal(runtime.ToLockKeyState(write.PutLockKey.State))
			if err != nil {
				return nil, err
			}
			key := lockItemKey(write.PutLockKey.Key, write.PutLockKey.Tag)
			pending := op(key)
			pending.put, pending.delete = versioned(merge(key, map[string]ddb.AttributeValue{"state": avs(string(state))})), false
		case write.PutLockCall != nil:
			item, err := lockCallItem(write.PutLockCall.Call)
			if err != nil {
				return nil, err
			}
			pending := op(lockCallKey(worlds.RunID(write.PutLockCall.Call.RunID), write.PutLockCall.Call.CorrelationID))
			pending.put, pending.delete = versioned(item), false
			flag(meta(worlds.RunID(write.PutLockCall.Call.RunID)), "hasLockCalls")
		case write.PutRateKey != nil:
			key := rateItemKey(write.PutRateKey.Key)
			pending := op(key)
			pending.put, pending.delete = versioned(merge(key, map[string]ddb.AttributeValue{"tat": avn(write.PutRateKey.State.TatUs)})), false
		case write.PurgeRun != nil:
			p.purged = append(p.purged, worlds.RunID(write.PurgeRun.RunID))
		case write.DeleteRun != nil:
			// The run's META item changes, so a decision read from it before
			// the deletion commits only after deciding again.
			runID := worlds.RunID(write.DeleteRun.RunID)
			meta(runID)
			p.deleted = append(p.deleted, runID)
		case write.PurgeStepWrite != nil:
			ref := eventRef{worlds.RunID(write.PurgeStepWrite.RunID), worlds.EventIDForSlot(write.PurgeStepWrite.Slot)}
			if !scrub[ref] {
				continue
			}
			// The step's write is in an earlier commit: its payload goes
			// with this one.
			item, found, err := s.w.item(ctx, eventKey(string(ref.runID), write.PurgeStepWrite.Slot))
			if err != nil {
				return nil, err
			}
			if found {
				event := eventFromItem(item)
				event.Data = worlds.ScrubEventData(event.EventType, event.Data)
				pending := op(eventKey(string(ref.runID), write.PurgeStepWrite.Slot))
				pending.put, pending.condition = eventItem(event, write.PurgeStepWrite.Slot), "attribute_exists(pk)"
			}
		default:
			return nil, errors.New("workflow/aws: the World rules wrote a record the World does not know")
		}
	}

	// Each run the events append to takes their slots.
	for runID, slot := range lastSlot {
		meta(runID)
		if view := metas[runID]; view != nil {
			view.eventCount = max(view.eventCount, int(slot))
		}
	}
	for runID, view := range metas {
		if result := slots.runs[runID]; result != "" {
			view.resultEventID = result
		}
		before := s.runView(runID)
		if view.Status.Terminal() && (before == nil || !before.Status.Terminal()) {
			p.finished = append(p.finished, view.Run)
		}
		p.runs[runID] = *view
	}
	for _, id := range order {
		pending := ops[id]
		if pending.update == nil || pending.put != nil {
			continue
		}
		runID := worlds.RunID(strings.TrimPrefix(readString(pending.key, "pk"), "RUN#"))
		view := metas[runID]
		item, read := s.items[id]
		switch {
		case view != nil && item == nil:
			// A new run.
			created := versioned(runItem(*view))
			if hooks := pending.addHooks; len(hooks) > 0 {
				created["hookIds"] = &ddb.AttributeValueMemberSS{Value: hooks}
			}
			for _, name := range pending.flags {
				created[name] = avbool(true)
			}
			pending.put, pending.update, pending.addHooks = created, nil, nil
			if !read {
				pending.condition = "attribute_not_exists(pk)"
			}
			continue
		case view != nil:
			pending.update, pending.remove = runUpdate(*view)
			if !read {
				pending.condition = "attribute_exists(pk)"
			}
		default:
			// The events of a run the rules did not write, such as a forced
			// claim's hook_disposed, raise its event count.
			pending.update = map[string]ddb.AttributeValue{}
			if slot := lastSlot[runID]; slot > 0 {
				pending.update["eventCount"] = avn(int64(slot))
				if !read {
					pending.condition, pending.values = "eventCount = :previous", map[string]ddb.AttributeValue{":previous": avn(int64(firstSlot[runID] - 1))}
				}
			} else if !read {
				pending.condition = "attribute_exists(pk)"
			}
		}
		for _, name := range pending.flags {
			if !readBool(item, name) {
				pending.update[name] = avbool(true)
			}
		}
		pending.update["version"] = avn(rand.Int64())
	}

	// Lock ticks: each lock key the call left calls of its run's deployment
	// waiting on names the tick that serves it.
	var tickItems []ddb.TransactWriteItem
	if locks {
		deploymentID := ""
		if view, ok := p.runs[callRun]; ok {
			deploymentID = view.DeploymentID
		} else if view := s.runView(callRun); view != nil {
			deploymentID = view.DeploymentID
		}
		now := s.w.now()
		for _, write := range decided.Writes {
			if write.PutLockKey == nil {
				continue
			}
			state := runtime.ToLockKeyState(write.PutLockKey.State)
			if !lockWaiters(state, deploymentID) {
				continue
			}
			id := lockTickID(write.PutLockKey.Key, write.PutLockKey.Tag, deploymentID)
			item := lockTickItem(id, write.PutLockKey.Key, write.PutLockKey.Tag, deploymentID, now)
			tickItems = append(tickItems, ddb.TransactWriteItem{Put: &ddb.Put{TableName: awsv2.String(s.w.config.TableName), Item: item}})
			if p.tick == nil {
				p.tick = &worlds.LockTickRef{ID: id, At: lockTickAt(state, now)}
			}
		}
	}

	table := awsv2.String(s.w.config.TableName)
	written := map[string]bool{}
	p.items = append(p.items, eventItems...)
	for _, id := range order {
		pending := ops[id]
		written[id] = true
		condition, values := pending.condition, pending.values
		if _, read := s.items[id]; read && slices.Contains(s.conditioned, id) {
			condition, values = s.condition(id)
		}
		var item ddb.TransactWriteItem
		switch {
		case pending.put != nil:
			item.Put = &ddb.Put{TableName: table, Item: pending.put}
		case pending.delete:
			item.Delete = &ddb.Delete{TableName: table, Key: pending.key}
		default:
			expression, names, setValues := updateExpression(pending.update, pending.remove)
			if len(pending.addHooks) > 0 {
				expression += " ADD #hookIds :hookIds"
				names["#hookIds"], setValues[":hookIds"] = "hookIds", &ddb.AttributeValueMemberSS{Value: pending.addHooks}
			}
			for name, value := range values {
				setValues[name] = value
			}
			item.Update = &ddb.Update{TableName: table, Key: pending.key, UpdateExpression: awsv2.String(expression), ExpressionAttributeNames: names, ExpressionAttributeValues: setValues}
			if condition != "" {
				item.Update.ConditionExpression = awsv2.String(condition)
			}
			p.items = append(p.items, item)
			continue
		}
		if condition != "" {
			setCondition(&item, condition, values)
		}
		p.items = append(p.items, item)
	}
	for _, id := range s.conditioned {
		if written[id] {
			continue
		}
		condition, values := s.condition(id)
		p.items = append(p.items, ddb.TransactWriteItem{ConditionCheck: &ddb.ConditionCheck{TableName: table, Key: keyOf(id), ConditionExpression: awsv2.String(condition), ExpressionAttributeValues: values}})
	}
	p.items = append(p.items, tickItems...)
	return p, nil
}

// finish does what follows a committed decision: the deletion of the
// waits of the runs it ended, the deletion of the items of the runs whose
// data it purged or that it deleted, and the expiry delivery of each run it
// ended, due at the decision's ExpireAt, when the run first has something
// to expire, and not queued when nothing of it ever does. Deleting waits is
// best effort: the rules treat an ended run's waits as deleted. A purge or
// deletion that fails is queued to run again through the run's expiry.
func (p *commitPlan) finish(ctx context.Context, w *World, store *rulesStore) error {
	for _, runID := range p.clearWaits {
		var keys []map[string]ddb.AttributeValue
		err := w.query(ctx, &dynamodb.QueryInput{
			KeyConditionExpression:    awsv2.String("pk = :pk AND begins_with(sk, :prefix)"),
			ExpressionAttributeValues: map[string]ddb.AttributeValue{":pk": avs(runPartitionKey(string(runID))), ":prefix": avs("WAIT#")},
			ProjectionExpression:      awsv2.String("pk, sk"),
			ConsistentRead:            awsv2.Bool(true),
		}, func(item map[string]ddb.AttributeValue) bool {
			keys = append(keys, key(readString(item, "pk"), readString(item, "sk")))
			return true
		})
		if err == nil {
			_ = w.deleteItems(ctx, keys)
		}
	}
	workflowName := func(runID worlds.RunID) string {
		if view, ok := p.runs[runID]; ok {
			return view.WorkflowName
		}
		if view := store.runView(runID); view != nil {
			return view.WorkflowName
		}
		return ""
	}
	for _, runID := range p.purged {
		if err := w.purgeRunItems(ctx, runID); err != nil {
			log.Printf("workflow/aws: delete the data of run %s: %v", runID, err)
			if err := w.queueExpiry(ctx, runID, workflowName(runID), w.now()); err != nil {
				return err
			}
		}
	}
	for _, runID := range p.deleted {
		if err := w.deleteRunItems(ctx, runID); err != nil {
			log.Printf("workflow/aws: delete run %s: %v", runID, err)
			if err := w.queueExpiry(ctx, runID, workflowName(runID), w.now()); err != nil {
				return err
			}
		}
	}
	if p.expireAt == nil {
		return nil
	}
	for _, run := range p.finished {
		if err := w.queueExpiry(ctx, run.RunID, run.WorkflowName, *p.expireAt); err != nil {
			return err
		}
	}
	return nil
}

// hookRun returns the run of a hook the rules wrote: as the commit writes
// it, as the rules read it, or else as the table holds it.
func (s *rulesStore) hookRun(ctx context.Context, runID worlds.RunID, written map[worlds.RunID]*runView) (*worlds.Run, error) {
	if view := written[runID]; view != nil {
		return &view.Run, nil
	}
	if view := s.runView(runID); view != nil {
		return &view.Run, nil
	}
	item, found, err := s.w.item(ctx, runKey(string(runID)))
	if err != nil || !found {
		return nil, err
	}
	run := runFromItem(item).Run
	return &run, nil
}

// payloadSlots holds the events of a decision that hold a run's, step's, or
// hook's payloads.
type payloadSlots struct {
	// runs holds each run's run_completed or run_failed.
	runs  map[worlds.RunID]worlds.EventID
	steps map[stepSlotKey]*stepSlots
	hooks map[worlds.HookID]worlds.EventID
}

type stepSlotKey struct {
	runID  worlds.RunID
	stepID string
}

// stepSlots are the events of a step's step_created, its first
// step_started, its step_completed, and its latest step_failed or
// step_retrying.
type stepSlots struct{ created, started, output, error worlds.EventID }

// record notes the payload event holds.
func (p *payloadSlots) record(event worlds.Event) {
	if p.runs == nil {
		p.runs, p.steps, p.hooks = map[worlds.RunID]worlds.EventID{}, map[stepSlotKey]*stepSlots{}, map[worlds.HookID]worlds.EventID{}
	}
	key := stepSlotKey{event.RunID, event.CorrelationID}
	step := p.steps[key]
	if step == nil {
		step = &stepSlots{}
		p.steps[key] = step
	}
	switch event.EventType {
	case worlds.EventTypeRunCompleted, worlds.EventTypeRunFailed:
		p.runs[event.RunID] = event.EventID
	case worlds.EventTypeStepCreated:
		step.created = event.EventID
	case worlds.EventTypeStepStarted:
		step.started = orEvent(step.started, event.EventID)
	case worlds.EventTypeStepCompleted:
		step.output = event.EventID
	case worlds.EventTypeStepFailed, worlds.EventTypeStepRetrying:
		step.error = event.EventID
	case worlds.EventTypeHookCreated:
		p.hooks[worlds.HookID(event.CorrelationID)] = event.EventID
	}
}

// withPayloads sets the payloads of the run, step, and hook of results that
// the rules left out, from the events that hold them: those the decision
// appended, and the others read with one BatchGetItem.
func (w *World) withPayloads(ctx context.Context, d decision, results ...*worlds.EventResult) error {
	type want struct {
		result *worlds.EventResult
		run    *runView
		step   *stepView
		hook   *hookRef
	}
	var wants []want
	var refs []eventRef
	now := w.now()
	for _, result := range results {
		entry := want{result: result}
		if run := result.Run; run != nil {
			if view := d.view(run.RunID); view != nil && !worlds.RunDataExpired(view.Run, now) {
				entry.run = view
				refs = append(refs, eventRef{run.RunID, runInputEventID}, eventRef{run.RunID, view.resultEventID})
			}
		}
		if step := result.Step; step != nil {
			key := itemID(stepKey(string(step.RunID), string(step.StepID)))
			view, ok := d.plan.stepView(key)
			if !ok {
				if item := d.store.items[key]; item != nil {
					view, ok = stepFromItem(item), true
				}
			}
			if ok {
				entry.step = &view
				refs = append(refs, eventRef{step.RunID, view.createdEventID}, eventRef{step.RunID, view.resultEventID}, eventRef{step.RunID, view.errorEventID})
			}
		}
		if hook := result.Hook; hook != nil {
			ref, ok := d.plan.hookRef(hook.HookID)
			if !ok {
				if item := d.store.items[itemID(hookKey(string(hook.HookID)))]; item != nil && readString(item, "runId") == string(hook.RunID) {
					stored, err := hookFromItem(item)
					if err != nil {
						return err
					}
					ref, ok = hookRef{hook: stored, createdEventID: worlds.EventID(readString(item, "createdEventId"))}, true
				}
			}
			if ok && ref.hook.RunID == hook.RunID {
				entry.hook = &ref
				refs = append(refs, eventRef{hook.RunID, ref.createdEventID})
			}
		}
		wants = append(wants, entry)
	}
	var missing []eventRef
	for _, ref := range refs {
		if _, ok := d.plan.event(ref); !ok && ref.eventID != "" {
			missing = append(missing, ref)
		}
	}
	fetched, err := w.payloadEvents(ctx, missing)
	if err != nil {
		return err
	}
	event := func(ref eventRef) worlds.Event {
		if found, ok := d.plan.event(ref); ok {
			return found
		}
		return fetched[ref]
	}
	for _, entry := range wants {
		if view := entry.run; view != nil {
			run := entry.result.Run
			if run.Input == nil {
				run.Input = worlds.EventPayload(event(eventRef{run.RunID, runInputEventID}))
			}
			output, failure := resultPayloads(event(eventRef{run.RunID, view.resultEventID}), worlds.ResolveDataAll)
			if run.Output == nil && run.Status == worlds.StatusCompleted {
				run.Output = output
			}
			if run.Error == nil && run.Status == worlds.StatusFailed {
				run.Error = failure
			}
		}
		if view := entry.step; view != nil {
			step := entry.result.Step
			if step.Input == nil {
				step.Input = worlds.EventPayload(event(eventRef{step.RunID, view.createdEventID}))
			}
			if output, _ := resultPayloads(event(eventRef{step.RunID, view.resultEventID}), worlds.ResolveDataAll); step.Output == nil && step.Status == worlds.StatusCompleted {
				step.Output = output
			}
			if _, failure := resultPayloads(event(eventRef{step.RunID, view.errorEventID}), worlds.ResolveDataAll); step.Error == nil {
				step.Error = failure
			}
		}
		if ref := entry.hook; ref != nil {
			hook := entry.result.Hook
			created := event(eventRef{hook.RunID, ref.createdEventID})
			if hook.Metadata == nil {
				if hook.HookID == worlds.StartHookID(hook.RunID) {
					if start := worlds.RunStartHook(created.Data); start != nil {
						hook.Metadata = start.Metadata
					}
				} else {
					hook.Metadata = worlds.EventPayload(created)
				}
			}
			hook.ResumeContext = ref.hook.ResumeContext
		}
	}
	return nil
}

// view returns a run as the decision left it.
func (d decision) view(runID worlds.RunID) *runView {
	if d.plan != nil {
		if view, ok := d.plan.runs[runID]; ok {
			return &view
		}
	}
	return d.store.runView(runID)
}

func (p *commitPlan) stepView(id string) (stepView, bool) {
	if p == nil {
		return stepView{}, false
	}
	view, ok := p.steps[id]
	return view, ok
}

func (p *commitPlan) hookRef(id worlds.HookID) (hookRef, bool) {
	if p == nil {
		return hookRef{}, false
	}
	ref, ok := p.hooks[id]
	return ref, ok
}

func (p *commitPlan) event(ref eventRef) (worlds.Event, bool) {
	if p == nil {
		return worlds.Event{}, false
	}
	event, ok := p.events[ref]
	return event, ok
}

// flag has a META item's update set the boolean attribute name.
func flag(pending *pendingOp, name string) {
	if !slices.Contains(pending.flags, name) {
		pending.flags = append(pending.flags, name)
	}
}

// versioned sets a fresh version on an item a write puts.
func versioned(item map[string]ddb.AttributeValue) map[string]ddb.AttributeValue {
	item["version"] = avn(rand.Int64())
	return item
}

func setCondition(item *ddb.TransactWriteItem, condition string, values map[string]ddb.AttributeValue) {
	switch {
	case item.Put != nil:
		item.Put.ConditionExpression, item.Put.ExpressionAttributeValues = awsv2.String(condition), values
	case item.Delete != nil:
		item.Delete.ConditionExpression, item.Delete.ExpressionAttributeValues = awsv2.String(condition), values
	}
}

// keyOf returns the key an itemID names.
func keyOf(id string) map[string]ddb.AttributeValue {
	pk, sk, _ := strings.Cut(id, "\x00")
	return key(pk, sk)
}

func orEvent(a, b worlds.EventID) worlds.EventID {
	if a != "" {
		return a
	}
	return b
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

// readString returns a string attribute's value.
func readString(item map[string]ddb.AttributeValue, name string) string { return read(item, name) }

// readStrings returns a string set attribute's values.
func readStrings(item map[string]ddb.AttributeValue, name string) []string {
	if value, ok := item[name].(*ddb.AttributeValueMemberSS); ok {
		values := slices.Clone(value.Value)
		slices.Sort(values)
		return values
	}
	return nil
}
