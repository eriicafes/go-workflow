package testsupport

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/eriicafes/workflow-sdk-native/go/protocol"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
)

// The World is a Store: the native core's sessions decide its writes. A
// transaction holds the World's lock from its first read to its commit, so
// nothing it read changes before it commits, and it never conflicts.

var _ worlds.Store = (*AppendOnlyWorld)(nil)

// StoreConfig returns the World's clock. Its transactions read every record
// they decide from, so it checks no conditions.
func (w *AppendOnlyWorld) StoreConfig() worlds.StoreConfig {
	return worlds.StoreConfig{Limits: worlds.StoreLimits{HookRetention: hookRetention}, Now: w.options.now}
}

// Transact runs write under the World's lock and commits what it returns.
// A commit whose writes fail leaves the records as they were.
func (w *AppendOnlyWorld) Transact(ctx context.Context, write func(worlds.StoreReader) (protocol.StoreCommit, error)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	commit, err := write(func(reads []protocol.RulesRead) ([]protocol.RulesRecord, error) {
		answers := make([]protocol.RulesRecord, len(reads))
		for i, read := range reads {
			var err error
			if answers[i], err = w.records.read(read); err != nil {
				return nil, err
			}
		}
		return answers, nil
	})
	if err != nil {
		return err
	}
	next := w.records.clone()
	if err := next.commit(commit, w.streams); err != nil {
		return err
	}
	w.records = next
	w.signal()
	return nil
}

// records are the World's records. A run, step, or hook keeps its
// payloads in the events that hold them, and its record the slots of those
// events.
type records struct {
	runs       map[worlds.RunID]runRecord
	events     map[worlds.RunID][]worlds.Event
	steps      map[stepKey]stepRecord
	waits      map[worlds.RunID]map[string]protocol.Wait
	hooks      map[worlds.HookID]hookRecord
	tokens     map[string]protocol.TokenOwner
	disposals  map[worlds.HookID]protocol.HookDisposal
	resumes    map[resumeKey]protocol.HookResume
	rejections map[worlds.RunID]protocol.StartHookRejection
	lockKeys   map[lockKey]protocol.LockKeyState
	lockCalls  map[worlds.RunID]map[string]protocol.LockCallRecord
	rateKeys   map[string]protocol.RateKeyState
	lockTicks  map[string]lockKey
	purgedRuns map[worlds.RunID]bool
}

// runRecord is a run without its payloads: its input is in slot 1, its
// output in OutputSlot and its error in ErrorSlot.
type runRecord struct {
	worlds.Run
	EventCount int
	SeqInBand  int
	OutputSlot int
	ErrorSlot  int
}

// stepRecord is a step without its payloads. InputSlot is its
// step_created, or the step_started that created an inline step.
type stepRecord struct {
	worlds.Step
	InputSlot  int
	OutputSlot int
	ErrorSlot  int
}

// hookRecord is a hook without its metadata, which is in MetadataSlot.
type hookRecord struct {
	worlds.Hook
	MetadataSlot int
}

type stepKey struct {
	runID  worlds.RunID
	stepID worlds.StepID
}

type resumeKey struct {
	runID    worlds.RunID
	resumeID string
}

type lockKey struct{ tag, key string }

func newRecords() records {
	return records{
		runs:       map[worlds.RunID]runRecord{},
		events:     map[worlds.RunID][]worlds.Event{},
		steps:      map[stepKey]stepRecord{},
		waits:      map[worlds.RunID]map[string]protocol.Wait{},
		hooks:      map[worlds.HookID]hookRecord{},
		tokens:     map[string]protocol.TokenOwner{},
		disposals:  map[worlds.HookID]protocol.HookDisposal{},
		resumes:    map[resumeKey]protocol.HookResume{},
		rejections: map[worlds.RunID]protocol.StartHookRejection{},
		lockKeys:   map[lockKey]protocol.LockKeyState{},
		lockCalls:  map[worlds.RunID]map[string]protocol.LockCallRecord{},
		rateKeys:   map[string]protocol.RateKeyState{},
		lockTicks:  map[string]lockKey{},
		purgedRuns: map[worlds.RunID]bool{},
	}
}

// clone returns a copy of the records that a commit can change without
// changing r. Event logs are copied on write.
func (r records) clone() records {
	next := newRecords()
	maps.Copy(next.runs, r.runs)
	maps.Copy(next.events, r.events)
	maps.Copy(next.steps, r.steps)
	for runID, waits := range r.waits {
		next.waits[runID] = maps.Clone(waits)
	}
	maps.Copy(next.hooks, r.hooks)
	maps.Copy(next.tokens, r.tokens)
	maps.Copy(next.disposals, r.disposals)
	maps.Copy(next.resumes, r.resumes)
	maps.Copy(next.rejections, r.rejections)
	maps.Copy(next.lockKeys, r.lockKeys)
	for runID, calls := range r.lockCalls {
		next.lockCalls[runID] = maps.Clone(calls)
	}
	maps.Copy(next.rateKeys, r.rateKeys)
	maps.Copy(next.lockTicks, r.lockTicks)
	maps.Copy(next.purgedRuns, r.purgedRuns)
	return next
}

// read answers one read of a Store transaction. Its records hold no
// payloads, except those of the payload reads.
func (r records) read(read protocol.RulesRead) (protocol.RulesRecord, error) {
	none := protocol.RulesRecord{None: &protocol.RulesRecordNone{}}
	switch {
	case read.Run != nil, read.RunAnyTag != nil:
		runID := worlds.RunID(cmp.Or(optional(read.Run, func(v *protocol.RulesReadRun) protocol.RunID { return v.RunID }), optional(read.RunAnyTag, func(v *protocol.RulesReadRunAnyTag) protocol.RunID { return v.RunID })))
		record, ok := r.runs[runID]
		if !ok {
			return none, nil
		}
		return r.runRecord(record, worlds.ResolveDataNone), nil
	case read.LastSlot != nil:
		record, ok := r.runs[worlds.RunID(read.LastSlot.RunID)]
		if !ok || record.EventCount == 0 {
			return none, nil
		}
		return protocol.RulesRecord{Slot: &protocol.RulesRecordSlot{Slot: uint64(record.EventCount)}}, nil
	case read.Step != nil:
		record, ok := r.steps[stepKey{worlds.RunID(read.Step.RunID), worlds.StepID(read.Step.StepID)}]
		if !ok {
			return none, nil
		}
		return protocol.RulesRecord{Step: &protocol.RulesRecordStep{Step: runtime.FromStep(record.Step)}}, nil
	case read.Wait != nil:
		wait, ok := r.waits[worlds.RunID(read.Wait.RunID)][read.Wait.CorrelationID]
		if !ok {
			return none, nil
		}
		return protocol.RulesRecord{Wait: &protocol.RulesRecordWait{Wait: wait}}, nil
	case read.Hook != nil:
		record, ok := r.hooks[worlds.HookID(read.Hook.HookID)]
		if !ok {
			return none, nil
		}
		return protocol.RulesRecord{Hook: &protocol.RulesRecordHook{Hook: runtime.FromHook(record.Hook)}}, nil
	case read.RunHooks != nil:
		hooks := []protocol.Hook{}
		for _, record := range sortedHooks(r.hooks) {
			if record.RunID == worlds.RunID(read.RunHooks.RunID) {
				hooks = append(hooks, runtime.FromHook(record.Hook))
			}
		}
		return protocol.RulesRecord{Hooks: &protocol.RulesRecordHooks{Hooks: hooks}}, nil
	case read.Token != nil:
		owner, ok := r.tokens[read.Token.Token]
		if !ok {
			return none, nil
		}
		return protocol.RulesRecord{Token: &protocol.RulesRecordToken{Owner: owner}}, nil
	case read.Disposal != nil:
		disposal, ok := r.disposals[worlds.HookID(read.Disposal.HookID)]
		if !ok {
			return none, nil
		}
		return protocol.RulesRecord{Disposal: &protocol.RulesRecordDisposal{Disposal: disposal}}, nil
	case read.Resume != nil:
		resume, ok := r.resumes[resumeKey{worlds.RunID(read.Resume.RunID), read.Resume.ResumeID}]
		if !ok {
			return none, nil
		}
		return protocol.RulesRecord{Resume: &protocol.RulesRecordResume{Resume: resume}}, nil
	case read.StartHookRejection != nil:
		rejection, ok := r.rejections[worlds.RunID(read.StartHookRejection.RunID)]
		if !ok {
			return none, nil
		}
		return protocol.RulesRecord{StartHookRejection: &protocol.RulesRecordStartHookRejection{Rejection: rejection}}, nil
	case read.EventAt != nil:
		event, ok := r.event(worlds.RunID(read.EventAt.RunID), int(min(read.EventAt.Slot, maxSlot)))
		if !ok {
			return none, nil
		}
		return eventRecord(event)
	case read.FindEvent != nil:
		for _, event := range r.events[worlds.RunID(read.FindEvent.RunID)] {
			if event.CorrelationID == read.FindEvent.CorrelationID && event.EventType == worlds.EventType(read.FindEvent.EventType) {
				return eventRecord(event)
			}
		}
		return none, nil
	case read.CorrelationAfter != nil:
		for slot, event := range r.events[worlds.RunID(read.CorrelationAfter.RunID)] {
			if uint64(slot+1) > read.CorrelationAfter.After && event.CorrelationID == read.CorrelationAfter.CorrelationID {
				return protocol.RulesRecord{Slot: &protocol.RulesRecordSlot{Slot: uint64(slot + 1)}}, nil
			}
		}
		return none, nil
	case read.Events != nil:
		log := r.events[worlds.RunID(read.Events.RunID)]
		from, to := int(min(read.Events.After, maxSlot)), int(min(read.Events.Before, maxSlot))-1
		events := []protocol.Event{}
		for slot := from + 1; slot <= min(to, len(log)); slot++ {
			event, err := runtime.FromEvent(log[slot-1])
			if err != nil {
				return none, err
			}
			events = append(events, event)
		}
		return protocol.RulesRecord{Events: &protocol.RulesRecordEvents{Events: events}}, nil
	case read.LockKey != nil:
		return protocol.RulesRecord{LockKey: &protocol.RulesRecordLockKey{State: r.lockKeys[lockKey{read.LockKey.Tag, read.LockKey.Key}]}}, nil
	case read.LockCall != nil:
		call, ok := r.lockCalls[worlds.RunID(read.LockCall.RunID)][read.LockCall.CorrelationID]
		if !ok {
			return none, nil
		}
		return protocol.RulesRecord{LockCall: &protocol.RulesRecordLockCall{Call: call}}, nil
	case read.RunLockCalls != nil:
		calls := []protocol.LockCallRecord{}
		for _, call := range sortedValues(r.lockCalls[worlds.RunID(read.RunLockCalls.RunID)]) {
			calls = append(calls, call)
		}
		return protocol.RulesRecord{LockCalls: &protocol.RulesRecordLockCalls{Calls: calls}}, nil
	case read.LockTick != nil:
		tick, ok := r.lockTicks[read.LockTick.ID]
		if !ok {
			return none, nil
		}
		return runtime.LockTickRecord(tick.key, tick.tag), nil
	case read.RateKey != nil:
		state, ok := r.rateKeys[read.RateKey.Key]
		if !ok {
			return none, nil
		}
		return protocol.RulesRecord{RateKey: &protocol.RulesRecordRateKey{State: state}}, nil
	case read.RunPayloads != nil:
		record, ok := r.runs[worlds.RunID(read.RunPayloads.RunID)]
		if !ok {
			return none, nil
		}
		return r.runRecord(record, worlds.ResolveDataAll), nil
	case read.StepPayloads != nil:
		record, ok := r.steps[stepKey{worlds.RunID(read.StepPayloads.RunID), worlds.StepID(read.StepPayloads.StepID)}]
		if !ok {
			return none, nil
		}
		return protocol.RulesRecord{Step: &protocol.RulesRecordStep{Step: runtime.FromStep(r.stepView(record, worlds.ResolveDataAll))}}, nil
	case read.HookPayloads != nil:
		record, ok := r.hooks[worlds.HookID(read.HookPayloads.HookID)]
		if !ok {
			return none, nil
		}
		return protocol.RulesRecord{Hook: &protocol.RulesRecordHook{Hook: runtime.FromHook(r.hookView(record, worlds.ResolveDataAll))}}, nil
	}
	return none, errors.New("testsupport: a session read a record the World does not know")
}

// maxSlot is the highest slot a read names.
const maxSlot = 1<<53 - 1

// runRecord returns the rules' form of a run.
func (r records) runRecord(record runRecord, resolve worlds.ResolveData) protocol.RulesRecord {
	return protocol.RulesRecord{Run: &protocol.RulesRecordRun{Record: protocol.RunRecord{
		Run:        runtime.FromRun(r.runView(record, resolve)),
		EventCount: uint64(record.EventCount),
		SeqInBand:  uint64(record.SeqInBand),
		DataPurged: r.purgedRuns[record.RunID],
	}}}
}

// commit appends a commit's events, then applies its writes in order. A
// purge closes the run's streams in streams.
func (r records) commit(commit protocol.StoreCommit, streams map[string]*stream) error {
	slots := payloadSlots{}
	for _, value := range commit.Events {
		event, err := runtime.ToEvent(value)
		if err != nil {
			return err
		}
		slot, err := worlds.EventSlot(event.EventID)
		if err != nil {
			return err
		}
		log := r.events[event.RunID]
		if int(slot) != len(log)+1 {
			return errors.New("testsupport: a commit appended an event out of its run's order")
		}
		r.events[event.RunID] = append(log[:len(log):len(log)], event)
		slots.record(event, int(slot))
		if run, ok := r.runs[event.RunID]; ok {
			run.EventCount = max(run.EventCount, int(slot))
			r.runs[event.RunID] = run
		}
	}
	for _, write := range commit.Writes {
		switch {
		case write.PutRun != nil:
			r.applyRun(write.PutRun.Record, slots)
		case write.PutStep != nil:
			r.applyStep(write.PutStep.Step, slots)
		case write.PutWait != nil:
			runID := worlds.RunID(write.PutWait.Wait.RunID)
			if r.waits[runID] == nil {
				r.waits[runID] = map[string]protocol.Wait{}
			}
			r.waits[runID][write.PutWait.CorrelationID] = write.PutWait.Wait
		case write.DeleteRunWaits != nil:
			delete(r.waits, worlds.RunID(write.DeleteRunWaits.RunID))
		case write.PutHook != nil:
			r.applyHook(write.PutHook.Hook, slots)
		case write.DeleteHook != nil:
			delete(r.hooks, worlds.HookID(write.DeleteHook.HookID))
		case write.PutToken != nil:
			r.tokens[write.PutToken.Token] = write.PutToken.Owner
		case write.DeleteToken != nil:
			delete(r.tokens, write.DeleteToken.Token)
		case write.PutDisposal != nil:
			r.disposals[worlds.HookID(write.PutDisposal.HookID)] = write.PutDisposal.Disposal
		case write.PutResume != nil:
			key := resumeKey{worlds.RunID(write.PutResume.RunID), write.PutResume.ResumeID}
			if _, ok := r.resumes[key]; !ok {
				r.resumes[key] = write.PutResume.Resume
			}
		case write.PutStartHookRejection != nil:
			runID := worlds.RunID(write.PutStartHookRejection.RunID)
			if _, ok := r.rejections[runID]; !ok {
				r.rejections[runID] = write.PutStartHookRejection.Rejection
			}
		case write.PutLockKey != nil:
			r.lockKeys[lockKey{write.PutLockKey.Tag, write.PutLockKey.Key}] = write.PutLockKey.State
		case write.PutLockCall != nil:
			call := write.PutLockCall.Call
			runID := worlds.RunID(call.RunID)
			if r.lockCalls[runID] == nil {
				r.lockCalls[runID] = map[string]protocol.LockCallRecord{}
			}
			r.lockCalls[runID][call.CorrelationID] = call
		case write.PutRateKey != nil:
			r.rateKeys[write.PutRateKey.Key] = write.PutRateKey.State
		case write.PurgeRun != nil:
			r.purgeRun(worlds.RunID(write.PurgeRun.RunID), streams)
		case write.PurgeStepWrite != nil:
			r.scrubEvent(worlds.RunID(write.PurgeStepWrite.RunID), int(min(write.PurgeStepWrite.Slot, maxSlot)))
		case write.PutLockTick != nil:
			if _, ok := r.lockTicks[write.PutLockTick.ID]; !ok {
				r.lockTicks[write.PutLockTick.ID] = lockKey{write.PutLockTick.Tag, write.PutLockTick.Key}
			}
		default:
			return errors.New("testsupport: a session wrote a record the World does not know")
		}
	}
	return nil
}

// payloadSlots holds the slots of the events of a commit that hold a
// run's, step's, or hook's payloads.
type payloadSlots struct {
	runs  map[worlds.RunID]*[2]int
	steps map[stepKey]*[4]int
	hooks map[worlds.HookID]int
}

// record notes the payload event takes the slot of: a run's output and
// error, and a step's input, first start, output and error.
func (p *payloadSlots) record(event worlds.Event, slot int) {
	if p.runs == nil {
		p.runs, p.steps, p.hooks = map[worlds.RunID]*[2]int{}, map[stepKey]*[4]int{}, map[worlds.HookID]int{}
	}
	run := p.runs[event.RunID]
	if run == nil {
		run = &[2]int{}
		p.runs[event.RunID] = run
	}
	key := stepKey{event.RunID, worlds.StepID(event.CorrelationID)}
	step := p.steps[key]
	if step == nil {
		step = &[4]int{}
		p.steps[key] = step
	}
	switch event.EventType {
	case worlds.EventTypeRunCompleted:
		run[0] = slot
	case worlds.EventTypeRunFailed:
		run[1] = slot
	case worlds.EventTypeStepCreated:
		step[0] = slot
	case worlds.EventTypeStepStarted:
		step[1] = cmp.Or(step[1], slot)
	case worlds.EventTypeStepCompleted:
		step[2] = slot
	case worlds.EventTypeStepFailed, worlds.EventTypeStepRetrying:
		step[3] = slot
	case worlds.EventTypeHookCreated:
		p.hooks[worlds.HookID(event.CorrelationID)] = slot
	}
}

// applyRun stores a run the rules wrote, without its payloads.
func (r records) applyRun(value protocol.RunRecord, slots payloadSlots) {
	run := runtime.ToRun(value.Run)
	stored := runRecord{Run: run, EventCount: int(value.EventCount), SeqInBand: int(value.SeqInBand)}
	if existing, ok := r.runs[run.RunID]; ok {
		stored.OutputSlot, stored.ErrorSlot = existing.OutputSlot, existing.ErrorSlot
		stored.EventCount = max(stored.EventCount, existing.EventCount)
	}
	if decided := slots.runs[run.RunID]; decided != nil {
		stored.OutputSlot = cmp.Or(decided[0], stored.OutputSlot)
		stored.ErrorSlot = cmp.Or(decided[1], stored.ErrorSlot)
	}
	stored.EventCount = max(stored.EventCount, len(r.events[run.RunID]))
	stored.Input, stored.Output, stored.Error = nil, nil, nil
	if stored.StartHook != nil {
		hook := *stored.StartHook
		hook.Metadata = nil
		stored.StartHook = &hook
	}
	r.runs[run.RunID] = stored
}

// applyStep stores a step the rules wrote, without its payloads.
func (r records) applyStep(value protocol.Step, slots payloadSlots) {
	step := runtime.ToStep(value)
	key := stepKey{step.RunID, step.StepID}
	stored := stepRecord{Step: step}
	if existing, ok := r.steps[key]; ok {
		stored.InputSlot, stored.OutputSlot, stored.ErrorSlot = existing.InputSlot, existing.OutputSlot, existing.ErrorSlot
	}
	if decided := slots.steps[key]; decided != nil {
		stored.InputSlot = cmp.Or(stored.InputSlot, decided[0], decided[1])
		stored.OutputSlot = cmp.Or(decided[2], stored.OutputSlot)
		stored.ErrorSlot = cmp.Or(decided[3], stored.ErrorSlot)
	}
	stored.Input, stored.Output, stored.Error = nil, nil, nil
	r.steps[key] = stored
}

// applyHook stores a hook the rules wrote, without its metadata, with the
// resume context of its run.
func (r records) applyHook(value protocol.Hook, slots payloadSlots) {
	hook := runtime.ToHook(value)
	stored := hookRecord{Hook: hook}
	if existing, ok := r.hooks[hook.HookID]; ok && existing.RunID == hook.RunID {
		stored.MetadataSlot = existing.MetadataSlot
	}
	stored.MetadataSlot = cmp.Or(slots.hooks[hook.HookID], stored.MetadataSlot)
	if run, ok := r.runs[hook.RunID]; ok {
		stored.ResumeContext = run.HookResumeContext()
	}
	stored.Metadata = nil
	r.hooks[hook.HookID] = stored
}

// purgeRun deletes a run's data: the payloads of its events, and its
// streams' chunks, leaving each stream empty and closed.
func (r records) purgeRun(runID worlds.RunID, streams map[string]*stream) {
	for slot := range r.events[runID] {
		r.scrubEvent(runID, slot+1)
	}
	r.purgedRuns[runID] = true
	for _, value := range streams {
		if value.runID == runID {
			value.chunks, value.closed = nil, true
		}
	}
}

// scrubEvent deletes the payload of the run's event in slot.
func (r records) scrubEvent(runID worlds.RunID, slot int) {
	log := r.events[runID]
	if slot < 1 || slot > len(log) {
		return
	}
	scrubbed := append([]worlds.Event(nil), log...)
	scrubbed[slot-1].Data = worlds.ScrubEventData(scrubbed[slot-1].EventType, scrubbed[slot-1].Data)
	r.events[runID] = scrubbed
}

// event returns the run's event in slot.
func (r records) event(runID worlds.RunID, slot int) (worlds.Event, bool) {
	log := r.events[runID]
	if slot < 1 || slot > len(log) {
		return worlds.Event{}, false
	}
	return log[slot-1], true
}

// payload returns the payload of the run's event in slot, or nil for slot 0.
func (r records) payload(runID worlds.RunID, slot int) []byte {
	event, ok := r.event(runID, slot)
	if !ok {
		return nil
	}
	return worlds.EventPayload(event)
}

// listEvents returns the run's events of correlationID, every event when it
// is empty, in the page after the pagination's cursor, and whether more
// follow them.
func (r records) listEvents(runID worlds.RunID, correlationID string, pagination worlds.PaginationOptions) ([]worlds.Event, bool) {
	log := r.events[runID]
	after := eventCursor(pagination.Cursor)
	descending := pagination.SortOrder == worlds.SortOrderDescending
	events := []worlds.Event{}
	for index := range log {
		slot := index + 1
		if descending {
			slot = len(log) - index
		}
		event := log[slot-1]
		if after > 0 && (descending && slot >= after || !descending && slot <= after) || correlationID != "" && event.CorrelationID != correlationID {
			continue
		}
		if pagination.Limit > 0 && len(events) == pagination.Limit {
			return events, true
		}
		events = append(events, event)
	}
	return events, false
}

// runView returns the run with its payloads loaded from its events.
// ResolveDataNone leaves out the input and output.
func (r records) runView(record runRecord, resolve worlds.ResolveData) worlds.Run {
	value := record.Run
	value.Attributes = cloneAttributes(value.Attributes)
	value.Input, value.Output = nil, nil
	if resolve != worlds.ResolveDataNone {
		value.Input = r.payload(record.RunID, 1)
		value.Output = r.payload(record.RunID, record.OutputSlot)
	}
	value.Error = r.payload(record.RunID, record.ErrorSlot)
	return value
}

// stepView returns the step with its payloads loaded from its events.
// ResolveDataNone leaves out the input and output.
func (r records) stepView(record stepRecord, resolve worlds.ResolveData) worlds.Step {
	value := record.Step
	value.Input, value.Output = nil, nil
	if resolve != worlds.ResolveDataNone {
		value.Input = r.payload(record.RunID, record.InputSlot)
		value.Output = r.payload(record.RunID, record.OutputSlot)
	}
	value.Error = r.payload(record.RunID, record.ErrorSlot)
	return value
}

// hookView returns the hook with its metadata loaded from hook_created, or
// from its run's run_created for a start hook. ResolveDataNone leaves it
// out.
func (r records) hookView(record hookRecord, resolve worlds.ResolveData) worlds.Hook {
	value := record.Hook
	value.Metadata = nil
	if resolve == worlds.ResolveDataNone {
		return value
	}
	if value.HookID == worlds.StartHookID(value.RunID) {
		if event, ok := r.event(value.RunID, 1); ok {
			if start := worlds.RunStartHook(event.Data); start != nil {
				value.Metadata = start.Metadata
			}
		}
		return value
	}
	value.Metadata = r.payload(record.RunID, record.MetadataSlot)
	return value
}

// hookAvailable reports whether a hook is readable at now: one that is not
// disposed, while its run is unfinished or its token retention lasts.
func (r records) hookAvailable(record hookRecord, now time.Time) bool {
	if _, disposed := r.disposals[record.HookID]; disposed {
		return false
	}
	if record.TokenRetentionUntil != nil && record.TokenRetentionUntil.After(now) {
		return true
	}
	run, ok := r.runs[record.RunID]
	return ok && !run.Status.Terminal()
}

func eventRecord(event worlds.Event) (protocol.RulesRecord, error) {
	converted, err := runtime.FromEvent(event)
	if err != nil {
		return protocol.RulesRecord{}, err
	}
	return protocol.RulesRecord{Event: &protocol.RulesRecordEvent{Event: converted}}, nil
}

// sortedHooks returns hooks ordered by ID.
func sortedHooks(hooks map[worlds.HookID]hookRecord) []hookRecord {
	return sortedValues(hooks)
}

// sortedValues returns m's values ordered by key.
func sortedValues[K cmp.Ordered, V any](m map[K]V) []V {
	keys := slices.Sorted(maps.Keys(m))
	values := make([]V, len(keys))
	for i, key := range keys {
		values[i] = m[key]
	}
	return values
}

// optional returns get of value, or the zero value for nil.
func optional[T any, V any](value *T, get func(*T) V) V {
	if value == nil {
		var zero V
		return zero
	}
	return get(value)
}
