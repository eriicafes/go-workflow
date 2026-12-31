package awsworld

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	awsv2 "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// The World is a Store: the native core's sessions decide its writes.
// rulesStore answers a transaction's reads with consistent reads, one
// BatchGetItem per round where it can, and keeps the version of every item
// it read. The commit is one TransactWriteItems whose items are conditioned
// on those versions, and on the absence of the items read as none, so it
// commits only while every record it was decided from is unchanged. When a
// condition fails, the transaction answers worlds.ErrStoreConflict and the
// session decides the write again from fresh reads.
//
// Every item a commit writes carries a version attribute, set to a fresh
// random value by each write. A run's events, hooks and lock calls are
// covered by its META item, read before them: every append, and every write
// of one of its hooks or lock calls, changes its version.
//
// A commit whose items exceed a transaction's leaves steps and waits out of
// it, and lists them in the META item's pendingViews instead (see
// commitPlan.fit). They are written right after it, or by the next read or
// write of the run when the process stops first (see World.writeViews), so
// no reader decides from a step or wait that the log is ahead of.

const (
	// maxAppendAttempts bounds the attempts of a stream write that loses a
	// race.
	maxAppendAttempts = 64
	// hookRetentionDays is the longest a hook's token retention may reach
	// past now. The AWS World keeps a token as long as its hook asks.
	hookRetentionDays = 100 * 365
)

// Rate limit and lock state lives beside the runs, in the same table:
//
//   - RATE#<key> / META holds a rate limit key's tat, in microseconds since
//     the Unix epoch, and a version.
//   - LOCK#<key> / META, or TAG#<tag> for a key of a tag, holds a lock key's
//     worlds.LockKeyState as JSON, and a version.
//   - RUN#<runID> / LOCKCALL#<correlationID> records a lock call of the run:
//     its key and tag, concurrency, lease and, once the call ended, how it
//     ended (worlds.LockClosedCall as JSON).
//   - LOCKTICK#<tickID> / META names the key, tag and deployment of a lock
//     tick.
//
// The native core decides on a key's state as it read it, and the World
// commits the new state in the transaction that appends its events,
// conditioned on the version it read.

// lockTickRetention is how long a lock tick's item lives after the last
// write that named the tick.
const lockTickRetention = 30 * 24 * time.Hour

const lockCallPrefix = "LOCKCALL#"

// pendingViews is the attribute of a run's META item that lists the steps and
// waits its last commit left to write.
const pendingViews = "pendingViews"

// StoreConfig returns the World's limits. Its commits are conditioned on
// every item they were decided from, so it checks no conditions of the
// session's.
func (w *World) StoreConfig() worlds.StoreConfig {
	return worlds.StoreConfig{Limits: w.limits, Now: w.now}
}

// Transact runs write against the table and commits what it returns in one
// TransactWriteItems, then does what follows the commit (see
// commitPlan.finish). A commit that names a run whose release it leaves to
// runs.reclaim first queues a delivery that releases the rest, for a
// process that stops before the session's reclaims end. A commit that lost
// a race waits a moment and answers worlds.ErrStoreConflict.
func (w *World) Transact(ctx context.Context, write func(worlds.StoreReader) (protocol.StoreCommit, error)) error {
	store := newRulesStore(w)
	commit, err := write(func(reads []protocol.RulesRead) ([]protocol.RulesRecord, error) {
		return store.read(ctx, reads)
	})
	if err != nil {
		return err
	}
	if len(commit.Events) == 0 && len(commit.Writes) == 0 {
		return nil
	}
	if pending := commit.Reclaim; pending != nil {
		workflowName := ""
		if view := store.runView(worlds.RunID(*pending)); view != nil {
			workflowName = view.WorkflowName
		}
		if err := w.queueReclaim(ctx, worlds.RunID(*pending), workflowName); err != nil {
			return err
		}
	}
	plan, err := store.plan(ctx, commit)
	if err != nil {
		return err
	}
	if err := plan.fit(ctx, store); err != nil {
		return err
	}
	err = w.transact(ctx, plan.items)
	switch {
	case contended(err):
		if err := sleep(ctx, backoff(1, 5*time.Millisecond, 250*time.Millisecond)); err != nil {
			return err
		}
		return fmt.Errorf("%w: %w", worlds.ErrStoreConflict, err)
	case errors.Is(err, errWriteTooLarge):
		return fmt.Errorf("%w: %w", worlds.ErrEventInvalid, err)
	case err != nil:
		return err
	}
	return plan.finish(ctx, w, store)
}

// writeViews writes the steps and waits a commit left pending in the run's
// META item, in one transaction that removes them from it. It does nothing
// for a run without any.
func (w *World) writeViews(ctx context.Context, runID worlds.RunID) error {
	for attempt := 1; ; attempt++ {
		meta, found, err := w.item(ctx, runKey(string(runID)))
		if err != nil {
			return err
		}
		pending, ok := meta[pendingViews].(*ddb.AttributeValueMemberL)
		if !found || !ok {
			return nil
		}
		table := awsv2.String(w.config.TableName)
		// The version changes, so a write that read the steps and waits before
		// they were written commits nothing.
		items := []ddb.TransactWriteItem{{Update: &ddb.Update{
			TableName:                 table,
			Key:                       runKey(string(runID)),
			UpdateExpression:          awsv2.String("SET version = :version REMOVE pendingViews"),
			ConditionExpression:       awsv2.String("version = :readVersion"),
			ExpressionAttributeValues: map[string]ddb.AttributeValue{":version": avn(rand.Int64()), ":readVersion": meta["version"]},
		}}}
		for _, value := range pending.Value {
			if view, ok := value.(*ddb.AttributeValueMemberM); ok {
				items = append(items, ddb.TransactWriteItem{Put: &ddb.Put{TableName: table, Item: view.Value}})
			}
		}
		if err = w.transact(ctx, items); !contended(err) || attempt == maxAppendAttempts {
			return err
		}
		if err := sleep(ctx, backoff(attempt, 5*time.Millisecond, 250*time.Millisecond)); err != nil {
			return err
		}
	}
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

// rulesStore answers a transaction's reads with consistent reads of the
// table, and keeps every item it read for the commit's conditions. Its
// records hold no payloads, except those of the payload reads.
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

// read answers a round of reads. Items are read with consistent
// BatchGetItem calls: first every item the reads name and the
// META item of each run whose events they read, then the events and lock
// ticks, and the queries of a run's partition, once its META item is read.
func (s *rulesStore) read(ctx context.Context, reads []protocol.RulesRead) ([]protocol.RulesRecord, error) {
	if err := s.prefetch(ctx, reads); err != nil {
		return nil, err
	}
	records := make([]protocol.RulesRecord, len(reads))
	var payloads []int
	for i, read := range reads {
		if read.RunPayloads != nil || read.StepPayloads != nil || read.HookPayloads != nil {
			payloads = append(payloads, i)
			continue
		}
		record, err := s.record(read)
		if err != nil {
			return nil, err
		}
		records[i] = record
	}
	if len(payloads) > 0 {
		if err := s.payloads(ctx, reads, payloads, records); err != nil {
			return nil, err
		}
	}
	return records, nil
}

// prefetch reads the items and queries of a round of reads.
func (s *rulesStore) prefetch(ctx context.Context, reads []protocol.RulesRead) error {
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
	for _, key := range first {
		item := s.items[itemID(key)]
		if item[pendingViews] == nil {
			continue
		}
		// The steps and waits read beside the item may be out of date.
		if err := s.w.writeViews(ctx, worlds.RunID(readString(item, "runId"))); err != nil {
			return err
		}
		for _, stale := range first {
			delete(s.items, itemID(stale))
		}
		s.conditioned = slices.DeleteFunc(s.conditioned, func(id string) bool { return !s.has(keyOf(id)) })
		return s.prefetch(ctx, reads)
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

// record answers a read of the round prefetch read.
func (s *rulesStore) record(read protocol.RulesRead) (protocol.RulesRecord, error) {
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
	return none, errors.New("workflow/aws: a session read a record the World does not know")
}

// payloads answers the payload reads of a round, at indexes of reads, into
// records: the run, step or hook with the payloads its events hold, or none
// when the table does not hold it.
func (s *rulesStore) payloads(ctx context.Context, reads []protocol.RulesRead, indexes []int, records []protocol.RulesRecord) error {
	var keys []map[string]ddb.AttributeValue
	for _, i := range indexes {
		switch read := reads[i]; {
		case read.RunPayloads != nil:
			keys = append(keys, runKey(string(read.RunPayloads.RunID)))
		case read.StepPayloads != nil:
			keys = append(keys, stepKey(string(read.StepPayloads.RunID), string(read.StepPayloads.StepID)))
		case read.HookPayloads != nil:
			keys = append(keys, hookKey(string(read.HookPayloads.HookID)))
		}
	}
	// The commit's conditions cover what the rules read; the payload reads
	// only add what the answer carries.
	if err := s.load(ctx, keys, false); err != nil {
		return err
	}
	none := protocol.RulesRecord{None: &protocol.RulesRecordNone{}}
	for n, i := range indexes {
		item := s.items[itemID(keys[n])]
		if item == nil {
			records[i] = none
			continue
		}
		switch read := reads[i]; {
		case read.RunPayloads != nil:
			runs, err := s.w.resolveRuns(ctx, []runView{runFromItem(item)}, worlds.ResolveDataAll)
			if err != nil {
				return err
			}
			records[i] = protocol.RulesRecord{Run: &protocol.RulesRecordRun{Record: protocol.RunRecord{Run: runtime.FromRun(runs[0])}}}
		case read.StepPayloads != nil:
			steps, err := s.w.resolveSteps(ctx, []stepView{stepFromItem(item)}, worlds.ResolveDataAll)
			if err != nil {
				return err
			}
			records[i] = protocol.RulesRecord{Step: &protocol.RulesRecordStep{Step: runtime.FromStep(steps[0])}}
		case read.HookPayloads != nil:
			hooks, err := s.w.resolveHooks(ctx, []map[string]ddb.AttributeValue{item}, worlds.ResolveDataAll)
			if err != nil {
				return err
			}
			records[i] = protocol.RulesRecord{Hook: &protocol.RulesRecordHook{Hook: runtime.FromHook(hooks[0])}}
		}
	}
	return nil
}

// isView reports whether item is a step or wait of a run.
func isView(item map[string]ddb.AttributeValue) bool {
	sk := readString(item, "sk")
	return strings.HasPrefix(sk, "STEP#") || strings.HasPrefix(sk, "WAIT#")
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

// plan builds the transaction that commits commit: its events, each with a
// put that requires its slot to be free, then its writes in order, each
// item's last write conditioned on the item as the rules read it, and a
// ConditionCheck of every other item read.
func (s *rulesStore) plan(ctx context.Context, commit protocol.StoreCommit) (*commitPlan, error) {
	p := &commitPlan{runs: map[worlds.RunID]runView{}, steps: map[string]stepView{}, hooks: map[worlds.HookID]hookRef{}, expire: commit.Expire}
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
	for _, write := range commit.Writes {
		if purge := write.PurgeStepWrite; purge != nil {
			scrub[eventRef{worlds.RunID(purge.RunID), worlds.EventIDForSlot(purge.Slot)}] = true
		}
	}

	// The events, and the slots of those holding a run's, step's or hook's
	// payloads.
	var eventItems, tickItems []ddb.TransactWriteItem
	lastSlot := map[worlds.RunID]uint64{}
	firstSlot := map[worlds.RunID]uint64{}
	slots := payloadSlots{}
	for _, value := range commit.Events {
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
	for _, write := range commit.Writes {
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
		case write.PutLockTick != nil:
			// A tick names its key for good: a put keeps its item another
			// lockTickRetention.
			tick := write.PutLockTick
			tickItems = append(tickItems, ddb.TransactWriteItem{Put: &ddb.Put{TableName: awsv2.String(s.w.config.TableName), Item: lockTickItem(tick.ID, tick.Key, tick.Tag, tick.DeploymentID, s.w.now())}})
		default:
			return nil, errors.New("workflow/aws: a session wrote a record the World does not know")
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

// commitPlan is the transaction that commits a Store commit, and what the World
// does once it committed.
type commitPlan struct {
	items []ddb.TransactWriteItem
	// pendingRun is the run whose META item lists the commit's steps and
	// waits that are written after it, or empty.
	pendingRun worlds.RunID
	// runs are the runs the commit wrote, as views.
	runs map[worlds.RunID]runView
	// steps are the steps the commit wrote, as views.
	steps map[string]stepView
	// hooks are the hooks the commit wrote.
	hooks map[worlds.HookID]hookRef
	// expire is the run the commit ended and when runs.expire first has
	// something to do for it, or nil.
	expire *protocol.RunExpiry
	// purged are the runs whose data the commit deleted. Their items go once
	// it committed.
	purged []worlds.RunID
	// deleted are the runs the commit deleted. Their items go once it
	// committed.
	deleted []worlds.RunID
	// clearWaits are the runs whose waits the commit deleted.
	clearWaits []worlds.RunID
}

// fit makes a plan of more items than a transaction holds fit in one, when
// steps and waits are what exceeds it: it moves their puts to the run's META
// item, which the commit writes. The events, and everything else a reader
// can't tell from the run, stay in the transaction. A plan it can't make fit
// is left for transact to refuse.
//
// The commit then requires no version of a moved step or wait. The run's META
// item covers them, as each is written with an event of the run, but it may
// have been read after they were: fit reads them again, and answers
// worlds.ErrStoreConflict when one changed.
func (p *commitPlan) fit(ctx context.Context, store *rulesStore) error {
	excess := len(p.items) - maxTransactItems
	if excess <= 0 {
		return nil
	}
	var meta *ddb.TransactWriteItem
	var views []int
	for i := range p.items {
		item := &p.items[i]
		switch {
		case item.Put != nil && isView(item.Put.Item):
			views = append(views, i)
		case item.Update != nil && readString(item.Update.Key, "sk") == "META" && strings.HasPrefix(readString(item.Update.Key, "pk"), "RUN#"):
			if meta != nil {
				return nil
			}
			meta = item
		}
	}
	if meta == nil || !slices.Contains(store.conditioned, itemID(meta.Update.Key)) || len(views) < excess {
		return nil
	}
	views = views[len(views)-excess:]
	var keys []map[string]ddb.AttributeValue
	var moved []ddb.AttributeValue
	for _, i := range views {
		view := p.items[i].Put.Item
		if readString(view, "pk") != readString(meta.Update.Key, "pk") {
			return nil
		}
		keys = append(keys, keyOf(itemID(view)))
		moved = append(moved, &ddb.AttributeValueMemberM{Value: view})
	}
	current, err := store.w.items(ctx, keys...)
	if err != nil {
		return err
	}
	for _, key := range keys {
		id := itemID(key)
		if read, ok := store.items[id]; ok && readString(read, "version") != readString(current[id], "version") {
			return fmt.Errorf("%w: a step or wait changed", worlds.ErrStoreConflict)
		}
	}
	update := meta.Update
	update.UpdateExpression = awsv2.String(strings.Replace(awsv2.ToString(update.UpdateExpression), "SET ", "SET pendingViews = :pendingViews, ", 1))
	update.ExpressionAttributeValues[":pendingViews"] = &ddb.AttributeValueMemberL{Value: moved}
	p.pendingRun = worlds.RunID(strings.TrimPrefix(readString(update.Key, "pk"), "RUN#"))
	kept := p.items[:0]
	for i, item := range p.items {
		if !slices.Contains(views, i) {
			kept = append(kept, item)
		}
	}
	p.items = kept
	return nil
}

// finish does what follows a commit: the deletion of the waits of the runs
// it ended, the deletion of the items of the runs whose data it purged or
// that it deleted, and the expiry delivery of the run it ended, due when
// the run first has something to expire, and not queued when nothing of it
// ever does. Deleting waits is best effort: the rules treat an ended run's
// waits as deleted. A purge or
// deletion that fails is queued to run again through the run's expiry.
func (p *commitPlan) finish(ctx context.Context, w *World, store *rulesStore) error {
	if p.pendingRun != "" {
		if err := w.writeViews(ctx, p.pendingRun); err != nil {
			// The commit stands, and the run's next read or write does it.
			slog.Warn("workflow/aws: write pending steps and waits failed", "runId", p.pendingRun, "error", err)
		}
	}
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
			slog.Warn("workflow/aws: delete run data failed", "runId", runID, "error", err)
			if err := w.queueExpiry(ctx, runID, workflowName(runID), w.now()); err != nil {
				return err
			}
		}
	}
	for _, runID := range p.deleted {
		if err := w.deleteRunItems(ctx, runID); err != nil {
			slog.Warn("workflow/aws: delete run failed", "runId", runID, "error", err)
			if err := w.queueExpiry(ctx, runID, workflowName(runID), w.now()); err != nil {
				return err
			}
		}
	}
	if p.expire == nil {
		return nil
	}
	runID := worlds.RunID(p.expire.RunID)
	return w.queueExpiry(ctx, runID, workflowName(runID), time.UnixMilli(int64(p.expire.At)).UTC())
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

// payloadSlots holds the events of a decision that hold a run's, step's, or
// hook's payloads.
type payloadSlots struct {
	// runs holds each run's run_completed or run_failed.
	runs  map[worlds.RunID]worlds.EventID
	steps map[stepSlotKey]*stepSlots
	hooks map[worlds.HookID]worlds.EventID
}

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

type stepSlotKey struct {
	runID  worlds.RunID
	stepID string
}

// stepSlots are the events that hold a step's payloads and first start.
type stepSlots struct{ created, started, output, error worlds.EventID }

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
// a read of the run's events, hooks or lock calls, or of a step or wait, a
// newer one of which the META item may list.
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
	case read.Step != nil:
		return string(read.Step.RunID), true
	case read.Wait != nil:
		return string(read.Wait.RunID), true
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

func rateItemKey(rateKey string) map[string]ddb.AttributeValue { return key("RATE#"+rateKey, "META") }

func lockItemKey(lockKey, tag string) map[string]ddb.AttributeValue {
	if tag != "" {
		return key("LOCK#"+lockKey, "TAG#"+tag)
	}
	return key("LOCK#"+lockKey, "META")
}

func lockTickKey(id string) map[string]ddb.AttributeValue { return key("LOCKTICK#"+id, "META") }

func lockCallKey(runID worlds.RunID, correlationID string) map[string]ddb.AttributeValue {
	return key(runPartitionKey(string(runID)), lockCallPrefix+correlationID)
}

func lockCallItem(call protocol.LockCallRecord) (map[string]ddb.AttributeValue, error) {
	item := merge(lockCallKey(worlds.RunID(call.RunID), call.CorrelationID), map[string]ddb.AttributeValue{
		"key":         avs(call.Key),
		"concurrency": avn(int64(call.Concurrency)),
		"leaseTtlMs":  avn(int64(call.LeaseTtlMs)),
	})
	setString(item, "tag", call.Tag)
	if ended := call.Closed; ended != nil {
		closed := worlds.LockClosedCall{RunID: worlds.RunID(call.RunID), CorrelationID: call.CorrelationID, Reason: worlds.LockClosedReason(ended.Reason), ClosedAt: time.UnixMilli(ended.ClosedAtMs).UTC()}
		if ended.FencingToken != nil {
			closed.FencingToken = *ended.FencingToken
		}
		encoded, err := json.Marshal(closed)
		if err != nil {
			return nil, err
		}
		item["closed"] = avs(string(encoded))
	}
	return item, nil
}

func lockCallFromItem(item map[string]ddb.AttributeValue) protocol.LockCallRecord {
	call := protocol.LockCallRecord{
		RunID:         protocol.RunID(strings.TrimPrefix(read(item, "pk"), "RUN#")),
		CorrelationID: strings.TrimPrefix(read(item, "sk"), lockCallPrefix),
		Key:           read(item, "key"),
		Concurrency:   uint64(readInt(item, "concurrency")),
		LeaseTtlMs:    uint64(readInt(item, "leaseTtlMs")),
		Tag:           read(item, "tag"),
	}
	var closed worlds.LockClosedCall
	if encoded := read(item, "closed"); encoded != "" && json.Unmarshal([]byte(encoded), &closed) == nil {
		call.Closed = &protocol.LockCallClosed{Reason: protocol.LockClosedReason(closed.Reason), ClosedAtMs: closed.ClosedAt.UnixMilli()}
		if closed.FencingToken != 0 {
			call.Closed.FencingToken = new(closed.FencingToken)
		}
	}
	return call
}

// wholeMs returns t rounded down to the whole millisecond, in UTC.
func wholeMs(t time.Time) time.Time {
	return time.UnixMilli(t.UnixMilli()).UTC()
}
