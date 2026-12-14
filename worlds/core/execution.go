package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"maps"
	"strings"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

type executionContextKey struct{}
type stepContextKey struct{}

// StepMetadata describes the step whose function is executing. Attempt
// starts at 1 and StartedAt is when the step's first attempt started, as the
// Workflow SDK reports it.
type StepMetadata struct {
	ID        worlds.StepID
	Name      string
	StartedAt time.Time
	Attempt   int
	// MaxAttempts is the step's MaxRetries plus one.
	MaxAttempts int
}

// StepMetadataFromContext returns the metadata of the step whose function is
// executing. It reports false outside step context.
func StepMetadataFromContext(ctx context.Context) (StepMetadata, bool) {
	metadata, ok := ctx.Value(stepContextKey{}).(StepMetadata)
	return metadata, ok
}

// ExecutionFromContext returns the Execution of the delivery ctx belongs to. It
// reports false outside a flow or step executed by the Runtime. Application
// code does not normally need it.
func ExecutionFromContext(ctx context.Context) (*Execution, bool) {
	execution, ok := ctx.Value(executionContextKey{}).(*Execution)
	return execution, ok && execution != nil
}

// Execution holds a delivery's run, event log, and target step. Durable operations
// draw their IDs from the run's seed, match declarations by ID, and read
// recorded outcomes. Results become
// visible as Wait walks the event log.
type Execution struct {
	world  worlds.World
	ctx    context.Context
	run    worlds.Run
	events []worlds.Event
	// target identifies the step this delivery executes; nil marks a flow delivery.
	target *worlds.StepID
	// delivery is the queue message being executed.
	delivery worlds.QueueInput
	// result holds the target step's outcome for the runtime to persist,
	// and targetAttempt the attempt it is the outcome of. targetRan says the
	// step's function was called in this delivery.
	targetRan     bool
	result        *worlds.DataStepResult
	targetAttempt int
	// keys encrypts and opens the run's payloads. It is nil when the run's
	// payloads are not encrypted.
	keys *worlds.RunKeys
	// seed draws the run's correlation IDs, hook tokens, and random values.
	seed *runSeed
	// index maps the ULID of each recorded declaration to its index in
	// events, and reached holds the ULIDs this replay has declared.
	index   map[string]int
	reached map[string]bool
	// clock is the replay clock workflow code reads: the run's creation time,
	// moved forward to the creation time of each outcome delivered to it.
	clock time.Time
	// rollbacks holds compensations in registration order.
	rollbacks []func(context.Context, *Execution) error
	// horizon is the number of events the walk has passed. A result at a
	// smaller index is visible to the runner.
	horizon int
	// settles maps operation IDs to their settlement event's index, and exact
	// event IDs to their own index for ordering and replay visibility.
	settles map[string]int
	// inBand is the run's InBandCount as of the last write this replay saw,
	// which fences a flow's writes.
	inBand int
	// superseded reports that the World refused one of this flow's in-band
	// writes, because another flow wrote first, so the flow writes nothing
	// more and starts no step.
	superseded bool
	// startHook is the run's start hook, decoded once by StartHook, and
	// startHookBound reports that a hook of this replay has opened it (see
	// OpenStartHook).
	startHook      *worlds.StartHook
	startHookRead  bool
	startHookBound bool
	// continuations holds callbacks that react as replay delivers events.
	continuations []func()
	// suspended marks a runtime exit before the workflow body finishes.
	suspended bool
	// exitCause is the cause of the first runtime exit, which the runtime
	// returns even when the workflow recovers its panic.
	exitCause error
	// pending holds the steps a flow declared or must attempt again, in
	// declaration order, and waits the timers it declared, which advance
	// creates once every recorded event is delivered.
	pending      []pendingStep
	pendingWaits []pendingWait
	// openWaits holds the recorded timers this replay reached before they
	// were due, which a flow waiting for an inline step completes when they
	// are.
	openWaits map[worlds.WaitID]pendingWait
	// completedChains holds the chains of the waits this delivery
	// completed, whose timers it arms.
	completedChains map[string]bool
	// armedWaits holds the waits whose timer the delivery queued, and
	// createdWaits the waits it created.
	armedWaits   map[string]bool
	createdWaits map[string]bool
	// aheadDepth is how many inline steps' results the flow may hand to the
	// runner ahead of their writes, ahead holds those writes in order, and
	// writer sends them. See runahead.go.
	aheadDepth int
	ahead      []*aheadWrite
	writer     *aheadWriter
	// speculativeStarts holds the inline steps whose start is in a write
	// ahead not yet confirmed.
	speculativeStarts map[worlds.StepID]*aheadWrite
	// stopped is set when run-ahead stopped: the flow then writes only the
	// results of steps whose start committed. repairDue is set when another
	// writer's event displaced a write ahead where the runner's view could
	// not take it in, and the flow replays again once its writes settle.
	stopped      bool
	stopReason   string
	repairDue    bool
	repairReason string
	// parked is set when the pass suspended with nothing left to run, and
	// lingered on a pass that ran after the delivery lingered.
	parked   bool
	lingered bool
	// finishing is set while finishSteps records the results of the steps
	// still running, which a stop or repair found meanwhile does not cut
	// short.
	finishing bool
	// feed feeds the run's events to a flow waiting for an inline step,
	// and feedHeld is set while it leaves them out for the writes ahead to
	// settle. See feed.go.
	feed     *liveFeed
	feedHeld bool
	// childRuns is the run's state of waiting for its children, created by
	// the first AwaitChildRun.
	childRuns *childRunCompletion
	// observedHooks holds the hooks the runner has looked for a payload of,
	// which may change its decisions when one arrives.
	observedHooks map[worlds.HookID]bool
	// outcomes receives the result of each step the flow runs inline.
	outcomes chan inlineOutcome
	// inline counts the steps the flow runs inline that have not recorded
	// their results.
	inline int
	// ranInline holds the steps whose attempt this delivery started inline,
	// until their result is recorded or their retry is handed to a step
	// delivery.
	ranInline map[worlds.StepID]bool
	// selfSteps holds the steps this delivery ran inline, whose events are
	// its own until a retry moves one to a step delivery.
	selfSteps map[worlds.StepID]bool
	// startedAt is when the delivery started. A flow stops running new steps
	// inline after each step's duration.
	startedAt time.Time
	// inlineUntil is halfway from startedAt to the deadline of the
	// delivery's ctx, after which a flow stops running new steps inline, so
	// they and the steps already running can finish before it. It is zero
	// when ctx has no deadline.
	inlineUntil time.Time
	// inlineDuration is the longest MaxInlineStepsDuration of the steps the
	// runner declared.
	inlineDuration time.Duration
	// budget is the replay time of the flow delivery the pass belongs to,
	// and maxEvents the most events the run may hold. Zero is no limit.
	budget    *replayBudget
	maxEvents int
	// unawaited and unawaitedWaits hold the steps and timers the runner
	// declared and returned without waiting for, which the flow records as
	// created before the run's end.
	unawaited      []pendingStep
	unawaitedWaits []pendingWait
	// stalled is set in a step delivery made past MaxDeliveries whose step
	// shows no activity for stepStallWindow, which fails the step instead
	// of starting it.
	stalled bool
	// startedClean reports that the log the pass started from held nothing
	// but the run's creation, start, and attribute writes. turbo is set on
	// a turbo pass, runStartedAt is when the pass's own run_started was
	// written, resumedAt when the runner last started or continued,
	// and hookBlocking the time spent creating hooks. They feed the
	// latency telemetry of the steps the flow runs inline.
	startedClean bool
	turbo        bool
	runStartedAt time.Time
	resumedAt    time.Time
	hookBlocking time.Duration
}

func newExecution(ctx context.Context, world worlds.World, run worlds.Run, events []worlds.Event, target *worlds.StepID) (*Execution, error) {
	traceRun(ctx, run)
	seed, err := newRunSeed(run)
	if err != nil {
		return nil, err
	}
	execution := &Execution{
		clock:     time.UnixMilli(int64(seed.time)).UTC(),
		world:     world,
		ctx:       ctx,
		run:       run,
		events:    events,
		target:    target,
		seed:      seed,
		index:     make(map[string]int),
		reached:   make(map[string]bool),
		settles:   make(map[string]int),
		ranInline: make(map[worlds.StepID]bool),
		selfSteps: make(map[worlds.StepID]bool),

		createdWaits: make(map[string]bool),

		speculativeStarts: make(map[worlds.StepID]*aheadWrite),
		openWaits:         make(map[worlds.WaitID]pendingWait),

		completedChains: make(map[string]bool),
		observedHooks:   make(map[worlds.HookID]bool),
		inBand:          run.InBandCount,
		startedAt:       time.Now(),
	}
	if deadline, ok := ctx.Deadline(); ok {
		execution.inlineUntil = execution.startedAt.Add(deadline.Sub(execution.startedAt) / 2)
	}
	execution.startedClean, execution.resumedAt = true, execution.startedAt
	for index, event := range events {
		execution.trackEvent(index, event)
		switch event.EventType {
		case worlds.EventTypeRunCreated, worlds.EventTypeRunStarted, worlds.EventTypeAttrSet, worlds.EventTypeNoop:
		default:
			execution.startedClean = false
		}
	}
	return execution, nil
}

func (e *Execution) trackEvent(index int, event worlds.Event) {
	// Indexing an event ID does not settle its correlated operation. The
	// cases below index operation IDs only when their outcome is recorded.
	e.settles[string(event.EventID)] = index
	switch event.EventType {
	case worlds.EventTypeStepCompleted, worlds.EventTypeStepFailed, worlds.EventTypeWaitCompleted, worlds.EventTypeHookReceived, worlds.EventTypeHookDisposed:
		if _, settled := e.settles[event.CorrelationID]; !settled && event.CorrelationID != "" {
			e.settles[event.CorrelationID] = index
		}
		return
	case worlds.EventTypeHookConflict:
		e.settles[event.CorrelationID] = index
		// A conflict also records the declaration, so index it below.
	case worlds.EventTypeStepStarted:
		// An inline step's first step_started declares it.
		if !worlds.StartCreatesStep(event.Data) {
			return
		}
	case worlds.EventTypeAttrSet:
		// Only the workflow's own attribute writes are declarations. A step
		// writes attributes outside the replay, and a World may correlate
		// that write with the run.
		var data worlds.DataAttrSet
		if json.Unmarshal(event.Data, &data) == nil && data.Writer.Type == worlds.AttributeWriterStep {
			return
		}
	case worlds.EventTypeStepCreated, worlds.EventTypeWaitCreated, worlds.EventTypeHookCreated:
	default:
		return
	}
	if _, key, ok := strings.Cut(event.CorrelationID, "_"); ok {
		if _, declared := e.index[key]; !declared {
			e.index[key] = index
		}
	}
}

// World returns the World the run is recorded in.
func (e *Execution) World() worlds.World {
	return e.world
}

// Encrypted reports whether the run's payloads are encrypted.
func (e *Execution) Encrypted() bool {
	return e.keys != nil
}

// Context returns the delivery context with execution metadata, without a
// workflow cancellation context. Internal control steps use it to record outcomes.
func (e *Execution) Context() context.Context {
	return context.WithValue(e.ctx, executionContextKey{}, e)
}

// Run returns the run as loaded at the start of the delivery.
func (e *Execution) Run() worlds.Run {
	return e.run
}

// OpenStartHook reports whether a hook declared with token opens the run's
// start hook, and returns its ID. The first hook declared with the start
// hook's token opens it, and nothing is recorded for it. Whether a hook opens
// it depends only on the hooks declared before it, so every replay decides it
// the same way. A later hook with the token is created as any hook is, and
// conflicts with the start hook.
func (e *Execution) OpenStartHook(token string) (worlds.HookID, bool) {
	if e.startHookBound || token == "" {
		return "", false
	}
	if hook := e.StartHook(); hook == nil || hook.Token != token {
		return "", false
	}
	e.startHookBound = true
	return worlds.StartHookID(e.run.RunID), true
}

// StartHook returns the start hook the run's run_created records, or nil.
// It decodes run_created once per execution.
func (e *Execution) StartHook() *worlds.StartHook {
	if !e.startHookRead && len(e.events) > 0 && e.events[0].EventType == worlds.EventTypeRunCreated {
		e.startHook, e.startHookRead = worlds.RunStartHook(e.events[0].Data), true
	}
	return e.startHook
}

// TargetStepID returns the step a step delivery executes. It reports false
// for a flow, which replays the runner without executing a step.
func (e *Execution) TargetStepID() (worlds.StepID, bool) {
	if e.target == nil {
		return "", false
	}
	return *e.target, true
}

// SetTargetResult records the result of the step a step delivery executes,
// for the Runtime to append once the replay ends. It is meaningful only during
// a step delivery.
func (e *Execution) SetTargetResult(result worlds.DataStepResult) {
	var retryAt *time.Time
	if result.RetryAfter != nil {
		value := *result.RetryAfter
		retryAt = &value
	}
	e.result = &worlds.DataStepResult{Result: bytes.Clone(result.Result), Error: bytes.Clone(result.Error), RetryAfter: retryAt}
}

// GetTargetResult returns the step result recorded by SetTargetResult. It
// reports false when none has been recorded.
func (e *Execution) GetTargetResult() (worlds.DataStepResult, bool) {
	if e.result == nil {
		return worlds.DataStepResult{}, false
	}
	result := *e.result
	result.Result = bytes.Clone(result.Result)
	result.Error = bytes.Clone(result.Error)
	if result.RetryAfter != nil {
		value := *result.RetryAfter
		result.RetryAfter = &value
	}
	return result, true
}

// NextStepID draws the ID of the next step the runner declares: step_ and the
// run's next correlation ULID.
func (e *Execution) NextStepID() worlds.StepID { return worlds.StepID("step_" + e.seed.ulid()) }

// NextWaitID draws the ID of the next timer the runner declares: wait_ and
// the run's next correlation ULID.
func (e *Execution) NextWaitID() worlds.WaitID { return worlds.WaitID("wait_" + e.seed.ulid()) }

// NextHookID draws the ID of the next hook the runner declares: hook_ and the
// run's next correlation ULID, drawing again on the ID of the run's start
// hook, which no other hook may take.
func (e *Execution) NextHookID() worlds.HookID {
	id := worlds.HookID("hook_" + e.seed.ulid())
	if e.StartHook() != nil {
		for id == worlds.StartHookID(e.run.RunID) {
			id = worlds.HookID("hook_" + e.seed.ulid())
		}
	}
	return id
}

// NextHookToken draws the token of the next hook the runner declares without
// one.
func (e *Execution) NextHookToken() string { return e.seed.hookToken() }

// Now returns the replay clock, in whole milliseconds: the run's creation
// time, read from its ID, moved forward to the creation time of each outcome
// delivered to workflow code, so every replay reads the same time at the same
// point.
func (e *Execution) Now() time.Time { return e.clock }

// AdvanceClock moves the replay clock forward to at, the creation time of an
// event delivered to workflow code, in whole milliseconds. It never moves the
// clock back.
func (e *Execution) AdvanceClock(at time.Time) {
	if at = at.Truncate(time.Millisecond).UTC(); at.After(e.clock) {
		e.clock = at
	}
}

// RandReader returns a reader of bytes drawn from the run's seed, each the
// floor of a drawn value times 256.
func (e *Execution) RandReader() io.Reader { return e.seed }

// declared marks the operation with id as reached and returns the index of
// its recorded declaration, matched by ULID so an operation of another kind
// recorded with it is reported too. Because IDs come from the run's seed, a
// runner must declare its operations in the same order on every replay.
func (e *Execution) declared(id string) (int, bool) {
	_, key, _ := strings.Cut(id, "_")
	e.reached[key] = true
	index, ok := e.index[key]
	return index, ok
}

// unreached reports the earliest recorded declaration that the replay has
// not reached. A runner that returns with such an operation left over has
// diverged from its event log.
func (e *Execution) unreached() (string, bool) {
	lowest := -1
	for key, index := range e.index {
		if !e.reached[key] && (lowest < 0 || index < lowest) {
			lowest = index
		}
	}
	if lowest < 0 {
		return "", false
	}
	return e.events[lowest].CorrelationID, true
}

// orphaned reports the earliest recorded declaration the replay has not
// reached, for a flow that suspended with every event of the log delivered
// and none of its own writes outstanding.
func (e *Execution) orphaned() (string, bool) {
	if e.target != nil || e.superseded || e.stopped || e.repairDue || len(e.ahead) > 0 || e.horizon < len(e.events) {
		return "", false
	}
	return e.unreached()
}

// InBandCount returns the count that fences a write made by this replay, for
// EventsCreateOptions.InBandCount. It is nil in a step delivery, whose writes
// are out-of-band, so only a flow, the run's orchestrator, fences its writes.
func (e *Execution) InBandCount() *int {
	if e.target != nil {
		return nil
	}
	count := e.inBand
	return &count
}

// Settled reports whether the step, timer, or hook with id has settled as far
// as the replay has walked the event log. It never advances the walk, so the
// answer is the same at the same point of every replay.
func (e *Execution) Settled(id string) bool {
	index, ok := e.settles[id]
	return ok && index < e.horizon
}

// SettledEvent returns the event that settled id, when Settled reports true.
func (e *Execution) SettledEvent(id string) (worlds.Event, bool) {
	if !e.Settled(id) {
		return worlds.Event{}, false
	}
	return e.events[e.settles[id]], true
}

// DeliveredEventID identifies the last event delivered to workflow code.
func (e *Execution) DeliveredEventID() worlds.EventID {
	if e.horizon == 0 {
		return ""
	}
	return e.events[e.horizon-1].EventID
}

// exit marks replay as suspended and returns cause for the caller to panic with.
func (e *Execution) exit(cause error) error {
	e.suspended = true
	if e.exitCause == nil {
		e.exitCause = cause
	}
	return cause
}

// Suspend marks replay as suspended and panics to return control to the runtime.
func (e *Execution) Suspend() {
	panic(e.exit(errReplaySuspended))
}

// IsSuspended reports whether the runtime stopped this replay before
// the workflow body finished. Deferred cleanup should be skipped.
func (e *Execution) IsSuspended() bool { return e.suspended }

// AddRollback registers fn for workflow failure. Callbacks run in registration
// order, and registrations are rebuilt on every replay.
func (e *Execution) AddRollback(fn func(context.Context, *Execution) error) {
	e.rollbacks = append(e.rollbacks, fn)
}

// queue queues input for this run, addressed to its deployment. A storage
// error ends the replay so the queue retries the delivery.
func (e *Execution) queue(input worlds.QueueInput) worlds.QueueResult {
	result, err := worlds.QueueMessage(e.ctx, e.world, e.addressed(input))
	if err != nil {
		panic(e.exit(deliveryError{cause: err}))
	}
	return result
}

// merge adds result.Events and latest, the event just appended, to the events
// the Execution holds, skipping latest when it is already among them. It does
// not read storage.
func (e *Execution) merge(result worlds.EventResult, latest worlds.Event) {
	e.noteActivity()
	e.mergeEvents(result.Events)
	for _, event := range e.events {
		if event.EventID == latest.EventID {
			return
		}
	}
	e.trackEvent(len(e.events), latest)
	e.events = append(e.events, latest)
}

// mergeEvents adds the events the Execution does not hold yet, which follow
// the ones it holds, to its log.
func (e *Execution) mergeEvents(events []worlds.Event) {
	held := len(e.events)
	for _, event := range events {
		if slot, err := worlds.EventSlot(event.EventID); err == nil && int(slot) <= held {
			continue
		}
		e.trackEvent(len(e.events), event)
		e.events = append(e.events, event)
	}
}

// reload reads the events after the ones the Execution holds, when a write's
// report of the events before it was incomplete.
func (e *Execution) reload() {
	page, err := e.world.EventsList(e.ctx, worlds.EventsListInput{RunID: e.run.RunID, Pagination: worlds.Pagination{Cursor: string(worlds.EventIDForSlot(uint64(len(e.events))))}})
	for err == nil {
		e.mergeEvents(page.Data)
		if !page.HasMore {
			return
		}
		page, err = e.world.EventsList(e.ctx, worlds.EventsListInput{RunID: e.run.RunID, Pagination: worlds.Pagination{Cursor: page.Cursor}})
	}
	panic(e.exit(deliveryError{cause: err}))
}

// supersede marks the flow superseded and ends the replay, because the World
// refused an in-band write of it.
func (e *Execution) supersede() {
	e.superseded = true
	panic(e.exit(errReplaySuperseded))
}

// CreateEvent appends event to the run as a write of this replay and adds it,
// with the events others appended since, to the events the Execution holds. A
// flow's write is in-band, fenced by the run's in-band count: when another
// flow wrote first, the World refuses it and CreateEvent ends the replay so
// the Runtime delivers the flow's message again. A step delivery's write is
// out-of-band. Any other World error ends the replay so the queue retries the
// delivery, instead of reaching runner code.
//
// mapError, when not nil, sees the World's error first. It may act on it and
// return it, return another error, or return nil to accept it, and CreateEvent
// then adds nothing.
func (e *Execution) CreateEvent(event worlds.EventsCreateEvent, mapError func(error) error) worlds.EventResult {
	return e.createEvent(event, worlds.EventsCreateOptions{}, mapError)
}

// createEvent is CreateEvent with options, whose EventCount and InBandCount
// it sets.
func (e *Execution) createEvent(event worlds.EventsCreateEvent, options worlds.EventsCreateOptions, mapError func(error) error) worlds.EventResult {
	if e.superseded {
		panic(e.exit(errReplaySuperseded))
	}
	e.drainAhead()
	eventCount := len(e.events)
	inBand := e.InBandCount()
	if inBand != nil {
		event.OccurredAt = time.Now().UTC().Truncate(time.Millisecond)
	}
	options.EventCount, options.InBandCount = &eventCount, inBand
	result, err := e.world.EventsCreate(e.ctx, worlds.EventsCreateInput{RunID: e.run.RunID, Event: event, Options: options})
	if err != nil {
		if mapError != nil {
			err = mapError(err)
		}
		switch {
		case err == nil:
			return worlds.EventResult{}
		case is[*worlds.InBandSupersededError](err):
			e.supersede()
		case errors.Is(err, worlds.ErrEntityConflict):
			// Another writer recorded it: the log holds it now.
			e.reload()
			return worlds.EventResult{}
		default:
			panic(e.exit(deliveryError{cause: err}))
		}
	}
	if inBand != nil {
		e.inBand = result.InBandCount
	}
	if result.EventID == "" {
		// The World appended nothing, such as for a run that started
		// before: the log holds what the event would record.
		e.mergeEvents(result.Events)
		e.reload()
		return result
	}
	data := event.Data
	if result.Data != nil {
		data = result.Data
	}
	e.merge(result, worlds.Event{RunID: e.run.RunID, EventID: result.EventID, EventType: result.EventType, CorrelationID: event.CorrelationID, Data: data, CreatedAt: result.CreatedAt})
	if result.MoreEvents {
		e.reload()
	}
	return result
}

// OnAdvance registers workflow work that becomes runnable as results arrive.
func (e *Execution) OnAdvance(fn func()) {
	e.continuations = append(e.continuations, fn)
	fn()
}

// advance delivers one recorded event and runs newly ready continuations.
// Once every recorded event is delivered, a flow creates the steps and
// timers the runner declared, and waits for a step it runs inline to record
// its result, which it then delivers, so the runner continues without
// replaying. advance reports false when no event can arrive in this
// delivery.
func (e *Execution) advance() bool {
	if e.horizon == len(e.events) {
		e.createDeclared()
	}
	for e.horizon == len(e.events) {
		if e.inline == 0 {
			// A flow suspends from a prefix of the run's log.
			e.drainAhead()
			if e.horizon < len(e.events) {
				break
			}
			return false
		}
		if err := e.awaitInline(); err != nil {
			if errors.Is(err, errReplaySuperseded) {
				panic(e.exit(errReplaySuperseded))
			}
			panic(e.exit(deliveryError{cause: err}))
		}
		// The runner continues from here, as a new pass would.
		e.checkLimits()
		e.resumedAt = time.Now()
	}
	e.horizon++
	switch event := e.events[e.horizon-1]; event.EventType {
	case worlds.EventTypeStepCompleted, worlds.EventTypeStepFailed, worlds.EventTypeWaitCompleted, worlds.EventTypeHookCreated, worlds.EventTypeHookConflict:
		// The walk delivers a step's result, a timer, and a hook's
		// registration outcome as it passes them, and a hook's payload when
		// a consumer takes it.
		e.AdvanceClock(event.CreatedAt)
	}
	for _, fn := range e.continuations {
		fn()
	}
	return true
}

// checkLimits ends a flow's pass when its delivery has replayed for its
// limit, or when the run's log holds the most events a run may. It is called
// where the runner is about to continue: as a pass starts, and when a step
// the flow waited for has recorded its result.
func (e *Execution) checkLimits() {
	if e.target != nil || e.superseded {
		return
	}
	if e.budget.exhausted() {
		panic(e.exit(errReplayBudgetExhausted))
	}
	if e.maxEvents <= 0 {
		return
	}
	count := countEvents(e.events)
	if count >= e.maxEvents {
		panic(e.exit(maxEventsExceededError{count: count, limit: e.maxEvents}))
	}
	warnApproachingEventLimit(e.run.RunID, count, e.maxEvents)
}

// Wait advances the walk by one event, waiting for a step the flow runs
// inline when every recorded event is delivered, and suspends the replay when
// no event can arrive in this delivery.
func (e *Execution) Wait() {
	if e.childRuns != nil {
		e.childRuns.beforeWait()
	}
	if !e.advance() {
		e.Suspend()
	}
}

// hold adds step to the steps advance creates or starts once every recorded
// event is delivered.
func (e *Execution) hold(step pendingStep) {
	e.pending = append(e.pending, step)
	e.inlineDuration = max(e.inlineDuration, step.duration)
}

// holdWait adds a timer to the ones advance creates once every recorded
// event is delivered.
func (e *Execution) holdWait(wait pendingWait) {
	e.pendingWaits = append(e.pendingWaits, wait)
}

// createDeclared records the steps and timers the runner declared, in one
// in-band write, and starts the steps it runs inline. Each new step's mode is
// fixed here: an inline step, and while fewer than its limit run inline, a
// new step, is created by its first step_started and runs in this flow. The
// rest are recorded with step_created and queued as step deliveries once the
// write commits, and never run inline later. The write holds the inline
// starts first, then the step_created events, then the timers'
// wait_created.
func (e *Execution) createDeclared() {
	if len(e.pending) == 0 && len(e.pendingWaits) == 0 {
		return
	}
	pending, waits := e.pending, e.pendingWaits
	e.pending, e.pendingWaits = nil, nil
	if e.superseded {
		return
	}
	var starts, created, failed, timers []worlds.EventsCreateEvent
	var inline, background []pendingStep
	running := e.inline
	for _, step := range pending {
		switch {
		case step.failure != nil:
			// A step whose input did not encode fails as it is created.
			// Its step_created records a placeholder for the input, which
			// readers show as unavailable rather than as no arguments.
			placeholder, _ := e.EncodePayload(unserializableStepInput())
			created = append(created, e.stepEvent(worlds.EventTypeStepCreated, step.stepID, worlds.DataStepCreated{StepName: step.name, WorkflowName: e.run.WorkflowName, Input: placeholder, Inline: true, CreatorMessageID: e.delivery.MessageID}))
			failed = append(failed, e.stepEvent(worlds.EventTypeStepFailed, step.stepID, worlds.DataStepResult{StepName: step.name, Attempt: 1, Error: e.encodeError(step.failure)}))
			continue
		case step.exhausted:
			// An inline step whose attempts all started fails without
			// another.
			failed = append(failed, e.stepEvent(worlds.EventTypeStepFailed, step.stepID, worlds.DataStepResult{StepName: step.name, Attempt: step.attempt, Error: e.encodeError(attemptsUsedError(step.name, step.maxRetries, step.attempt-1, lastStepStart(e.events, step.stepID)))}))
			continue
		case step.recovered:
			// An inline step whose attempt a delivery that stopped started
			// runs again here.
			starts = append(starts, e.stepEvent(worlds.EventTypeStepStarted, step.stepID, worlds.DataStepStarted{StepName: step.name, Attempt: step.attempt}))
			inline = append(inline, step)
			continue
		}
		runInline := step.explicit || running < step.limit && time.Since(e.startedAt) < step.duration &&
			(e.inlineUntil.IsZero() || time.Now().Before(e.inlineUntil))
		if runInline {
			running++
			starts = append(starts, e.stepEvent(worlds.EventTypeStepStarted, step.stepID, worlds.DataStepStarted{StepName: step.name, WorkflowName: e.run.WorkflowName, Attempt: 1, Input: step.input, Inline: true}))
			inline = append(inline, step)
			continue
		}
		created = append(created, e.stepEvent(worlds.EventTypeStepCreated, step.stepID, worlds.DataStepCreated{StepName: step.name, WorkflowName: e.run.WorkflowName, Input: step.input, CreatorMessageID: e.delivery.MessageID}))
		background = append(background, step)
	}
	for _, wait := range waits {
		timers = append(timers, e.stepEvent(worlds.EventTypeWaitCreated, worlds.StepID(wait.waitID), worlds.DataWaitCreated{ResumeAt: wait.dueAt, CreatorMessageID: e.delivery.MessageID}))
	}
	events := append(append(append(starts, created...), failed...), timers...)
	if len(events) == 0 {
		return
	}
	// The first new step of the batch carries the batch's latency
	// telemetry.
	var latency *stepLatency
	for index := range inline {
		if !inline[index].recovered {
			latency = e.stepLatency(len(waits) > 0)
			inline[index].latency = latency
			break
		}
	}
	var committed map[string]bool
	if len(e.ahead) > 0 && len(created)+len(failed)+len(timers) == 0 && e.canRunAhead() {
		// Behind writes ahead, a boundary that only starts inline steps
		// runs ahead too.
		latency.sent("optimisticStart")
		committed = e.writeBatchAhead(events)
	} else {
		e.armWaitsBeforeCreation(waits)
		latency.sent("preclaimedStart")
		committed = make(map[string]bool, len(events))
		for _, chunk := range batchChunks(events) {
			maps.Copy(committed, e.writeBatch(chunk))
		}
	}
	var messages []worlds.QueueInput
	for _, step := range background {
		if committed[string(step.stepID)] {
			message := stepMessage(step.stepID, step.name, 1, false, stepCreatedAt(e.events, step.stepID))
			if step.maxRetries == 0 {
				message.Retention = worlds.StepRetentionOnce
			}
			messages = append(messages, message)
		}
	}
	e.queueSteps(messages)
	for _, wait := range waits {
		if committed[string(wait.waitID)] {
			// The flow arms the timers of its chain when it ends.
			e.openWaits[wait.waitID] = wait
			e.createdWaits[string(wait.waitID)] = true
		}
	}
	if e.outcomes == nil {
		e.outcomes = make(chan inlineOutcome)
	}
	for _, step := range inline {
		if !committed[string(step.stepID)] {
			continue
		}
		e.inline++
		e.ranInline[step.stepID] = true
		e.selfSteps[step.stepID] = true
		go func() {
			result, err := step.run(step.attempt, step.latency)
			e.outcomes <- inlineOutcome{step: step, result: result, err: err}
		}()
	}
}

// Limits of one write of the steps and timers a flow declared. A batch holds
// at most maxCreationBatchEvents events and maxCreationBatchBytes bytes,
// counting creationEventAllowance for each event besides its payload.
const (
	maxCreationBatchEvents = 64
	maxCreationBatchBytes  = 512 * 1024
	creationEventAllowance = 1024
)

// batchChunks splits the events a flow creates at once into the batches it
// writes one after another, in order: each holds at most
// maxCreationBatchEvents events and maxCreationBatchBytes bytes, and an event
// over the byte limit goes alone. An event's bytes are taken from its Data,
// whose payload is base64.
func batchChunks(events []worlds.EventsCreateEvent) [][]worlds.EventsCreateEvent {
	var chunks [][]worlds.EventsCreateEvent
	start, size := 0, 0
	for index, event := range events {
		bytes := creationEventAllowance + len(event.Data)*3/4
		if index > start && (index-start+1 > maxCreationBatchEvents || size+bytes > maxCreationBatchBytes) {
			chunks = append(chunks, events[start:index])
			start, size = index, 0
		}
		size += bytes
	}
	if start < len(events) {
		chunks = append(chunks, events[start:])
	}
	return chunks
}

// recordUnawaited records, as the run ends, the steps and timers the runner
// declared and returned without waiting for: a step_created or a
// wait_created each, so the log shows them. Nothing runs them. A step whose
// input did not encode is left out. A write the World refuses is logged and
// does not change the run's outcome, except a fence refusal, which ends the
// replay.
func (e *Execution) recordUnawaited() {
	steps, waits := e.unawaited, e.unawaitedWaits
	e.unawaited, e.unawaitedWaits = nil, nil
	if e.superseded {
		return
	}
	var events []worlds.EventsCreateEvent
	for _, step := range steps {
		if step.failure != nil || step.recovered || step.exhausted {
			continue
		}
		events = append(events, e.stepEvent(worlds.EventTypeStepCreated, step.stepID, worlds.DataStepCreated{StepName: step.name, WorkflowName: e.run.WorkflowName, Input: step.input}))
	}
	for _, wait := range waits {
		events = append(events, e.stepEvent(worlds.EventTypeWaitCreated, worlds.StepID(wait.waitID), worlds.DataWaitCreated{ResumeAt: wait.dueAt}))
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			if e.superseded {
				panic(recovered)
			}
			e.suspended = false
			log.Printf("workflow: run %s could not record the steps and timers it never waited for: %v", e.run.RunID, recovered)
		}
	}()
	for _, chunk := range batchChunks(events) {
		e.writeBatch(chunk)
	}
}

// stepEvent returns the event of eventType for the step, wait, or hook id
// with data.
func (e *Execution) stepEvent(eventType worlds.EventType, id worlds.StepID, data any) worlds.EventsCreateEvent {
	encoded, err := json.Marshal(data)
	if err != nil {
		panic(e.exit(deliveryError{cause: err}))
	}
	return worlds.EventsCreateEvent{EventType: eventType, CorrelationID: string(id), Data: encoded}
}

// writeBatch appends events as one in-band write of the flow and adds them,
// with the events others appended before them, to the log. It returns the
// correlation IDs whose every event was appended. A refusal of the whole
// write ends the replay: a fence refusal so the Runtime delivers the flow's
// message again, and anything else so the queue retries it. A finished run's
// refusal of an event ends it too.
func (e *Execution) writeBatch(events []worlds.EventsCreateEvent) map[string]bool {
	e.drainAhead()
	now := time.Now().UTC().Truncate(time.Millisecond)
	for index := range events {
		events[index].OccurredAt = now
	}
	eventCount := len(e.events)
	result, err := e.world.EventsCreateBatch(e.ctx, worlds.EventsCreateBatchInput{RunID: e.run.RunID, InBandCount: e.InBandCount(), EventCount: &eventCount, Events: events})
	switch {
	case is[*worlds.InBandSupersededError](err):
		e.supersede()
	case err != nil:
		panic(e.exit(deliveryError{cause: err}))
	}
	e.inBand = result.InBandCount
	e.mergeEvents(result.Events)
	if result.MoreEvents {
		e.reload()
	}
	committed := make(map[string]bool, len(events))
	var refusal error
	for index, item := range result.Results {
		id := events[index].CorrelationID
		if item.Err != nil {
			committed[id] = false
			if refusal == nil {
				refusal = item.Err
			}
			continue
		}
		if _, seen := committed[id]; !seen {
			committed[id] = true
		}
		e.merge(worlds.EventResult{}, worlds.Event{RunID: e.run.RunID, EventID: item.EventID, EventType: item.EventType, CorrelationID: id, Data: events[index].Data, CreatedAt: item.CreatedAt})
	}
	if refusal != nil {
		// What committed is in the log for the next delivery, and what was
		// refused, such as a write to a finished run, is not retried here.
		panic(e.exit(deliveryError{cause: refusal}))
	}
	return committed
}

// awaitInline waits for a step running inline to finish and records its
// result. Meanwhile it completes the timers that fall due, and takes in what
// others append to the log from the live feed (see feed.go), returning as
// soon as either adds an event for the walk to deliver.
func (e *Execution) awaitInline() error {
	e.startFeed()
	held := len(e.events)
	e.takeFeed()
	for len(e.events) == held {
		var due *pendingWait
		var timeout <-chan time.Time
		for _, open := range e.openWaits {
			if due == nil || open.dueAt.Before(due.dueAt) {
				due = &open
			}
		}
		var timer *time.Timer
		if due != nil {
			timer = time.NewTimer(time.Until(due.dueAt))
			timeout = timer.C
		}
		// Waiting on a step's function is not replay.
		e.budget.pause()
		select {
		case outcome := <-e.outcomes:
			e.budget.resume()
			if timer != nil {
				timer.Stop()
			}
			e.inline--
			if outcome.err != nil {
				delete(e.ranInline, outcome.step.stepID)
				return outcome.err
			}
			e.confirmAhead(false)
			if outcome.result.RetryAfter == nil && e.canRunAhead() {
				// The runner reads the result now, and the write lands
				// behind the flow's other writes ahead.
				e.writeAhead(outcome.step, outcome.result)
				return nil
			}
			return e.completeInlineStep(outcome.step, outcome.result)
		case <-e.feedSignal():
			e.budget.resume()
			if timer != nil {
				timer.Stop()
			}
			if !e.superseded {
				e.takeFeed()
			}
		case <-timeout:
			e.budget.resume()
			if !e.superseded {
				e.completeWait(*due)
			}
		}
	}
	return nil
}

// recordNext waits for a step running inline to finish and records its
// result.
func (e *Execution) recordNext() error {
	e.budget.pause()
	outcome := <-e.outcomes
	e.budget.resume()
	e.inline--
	if outcome.err != nil {
		delete(e.ranInline, outcome.step.stepID)
		return outcome.err
	}
	return e.completeInlineStep(outcome.step, outcome.result)
}

// completeInlineStep records the result of a step that ran inline as an
// in-band write. A failed attempt that may retry is handed to a step
// delivery: its step_retrying names this flow's message as the one that
// moved it, and the step's message is queued once it commits.
func (e *Execution) completeInlineStep(step pendingStep, result worlds.DataStepResult) error {
	if e.superseded {
		return errReplaySuperseded
	}
	if e.stopped && e.speculativeStarts[step.stepID] != nil {
		// Its start was decided from the view ahead and never committed.
		delete(e.ranInline, step.stepID)
		return nil
	}
	// A step that ran inline records the outcome of a function that ran.
	event, err := e.recordStepResult(step.stepID, step.attempt, result, true, true)
	if err != nil {
		return err
	}
	if event.EventType == worlds.EventTypeStepRetrying {
		delete(e.ranInline, step.stepID)
		delete(e.selfSteps, step.stepID)
		message := stepMessage(step.stepID, step.name, step.attempt+1, false, time.Time{})
		message.NotBefore = result.RetryAfter
		if _, err := worlds.QueueMessage(e.ctx, e.world, e.addressed(message)); err != nil {
			return err
		}
	}
	return nil
}

// addressed returns input addressed to the run's workflow and deployment.
func (e *Execution) addressed(input worlds.QueueInput) worlds.QueueInput {
	input.RunID = e.run.RunID
	input.WorkflowName = e.run.WorkflowName
	input.DeploymentID = e.run.DeploymentID
	input.RunSpecVersion = worlds.SpecVersion
	return input
}

// recordStepResult appends the result of attempt of the started step stepID
// and adds it with the events others appended since to the log: in-band for
// a step the flow ran inline, and out-of-band for a step delivery's. It
// returns the recorded event, or the zero Event when the run ended before
// the result could be recorded, a retry included, or the step already has its
// result. afterBody says the step's function ran in this delivery, which a
// step_failed tells the World (EventsCreateOptions.AfterStepBody).
func (e *Execution) recordStepResult(stepID worlds.StepID, attempt int, result worlds.DataStepResult, inBand, afterBody bool) (worlds.Event, error) {
	eventType := worlds.EventTypeStepCompleted
	if len(result.Error) != 0 {
		eventType = worlds.EventTypeStepFailed
		if result.RetryAfter != nil {
			eventType = worlds.EventTypeStepRetrying
		}
	}
	result.StepName, result.Attempt, result.WorkflowName = e.stepName(stepID, nil), 0, ""
	if eventType == worlds.EventTypeStepCompleted {
		result.WorkflowName = e.run.WorkflowName
	} else {
		result.Attempt = attempt
	}
	if eventType == worlds.EventTypeStepRetrying {
		// Only a step's final event carries latency telemetry.
		clearStepLatency(&result)
		if inBand {
			result.CreatorMessageID = e.delivery.MessageID
		}
	}
	payload, err := json.Marshal(result)
	if err != nil {
		return worlds.Event{}, err
	}
	eventCount := len(e.events)
	input := worlds.EventsCreateInput{
		RunID:   e.run.RunID,
		Event:   worlds.EventsCreateEvent{EventType: eventType, CorrelationID: string(stepID), Data: payload},
		Options: worlds.EventsCreateOptions{EventCount: &eventCount, AfterStepBody: afterBody && eventType == worlds.EventTypeStepFailed},
	}
	if inBand {
		e.drainAhead()
		eventCount = len(e.events)
		input.Options.EventCount = &eventCount
		count := e.inBand
		input.Options.InBandCount = &count
		input.Event.OccurredAt = time.Now().UTC().Truncate(time.Millisecond)
	}
	created, err := e.world.EventsCreate(e.ctx, input)
	switch {
	case is[*worlds.InBandSupersededError](err):
		e.superseded = true
		return worlds.Event{}, errReplaySuperseded
	case is[*worlds.RunExpiredError](err) || errors.Is(err, worlds.ErrEntityConflict) || errors.Is(err, worlds.ErrStepNotStartable):
		// The first writer of a step's result wins.
		delete(e.ranInline, stepID)
		return worlds.Event{}, nil
	case err != nil:
		return worlds.Event{}, err
	}
	if inBand {
		e.inBand = created.InBandCount
		if input.Event.EventType != worlds.EventTypeStepRetrying {
			delete(e.ranInline, stepID)
		}
	}
	event := worlds.Event{RunID: e.run.RunID, EventID: created.EventID, EventType: input.Event.EventType, CorrelationID: string(stepID), Data: input.Event.Data, CreatedAt: created.CreatedAt}
	e.merge(created, event)
	if created.MoreEvents {
		e.reload()
	}
	return event, nil
}

// stepName returns the name of step stepID, from created when it is not yet
// recorded, or from the event that created it.
func (e *Execution) stepName(stepID worlds.StepID, created *worlds.DataStepCreated) string {
	if created != nil {
		return created.StepName
	}
	return stepNameIn(e.events, stepID)
}

// stepNameIn returns the name the step_created, or creating step_started, of
// step stepID among events records, or "" when none does.
func stepNameIn(events []worlds.Event, stepID worlds.StepID) string {
	creation, ok := stepCreation(events, stepID)
	if !ok {
		return ""
	}
	return creation.name
}

// stepCreationEvent is the event that created a step: its step_created, or
// an inline step's first step_started.
type stepCreationEvent struct {
	index  int
	name   string
	input  []byte
	inline bool
}

// stepCreation returns the event among events that created step stepID.
func stepCreation(events []worlds.Event, stepID worlds.StepID) (stepCreationEvent, bool) {
	for index, event := range events {
		if event.CorrelationID != string(stepID) {
			continue
		}
		switch event.EventType {
		case worlds.EventTypeStepCreated:
			var data worlds.DataStepCreated
			_ = json.Unmarshal(event.Data, &data)
			return stepCreationEvent{index: index, name: data.StepName, input: data.Input, inline: data.Inline}, true
		case worlds.EventTypeStepStarted:
			if worlds.StartCreatesStep(event.Data) {
				var data worlds.DataStepStarted
				_ = json.Unmarshal(event.Data, &data)
				return stepCreationEvent{index: index, name: data.StepName, input: data.Input, inline: true}, true
			}
		}
	}
	return stepCreationEvent{}, false
}

// finishSteps waits for every step the flow runs inline to finish and records
// their results, once the runner has returned or stopped. A superseded flow
// records none, and a flow whose run-ahead stopped only those of steps whose
// start committed. A run-ahead stop or repair found meanwhile is returned once
// every result is recorded.
func (e *Execution) finishSteps() (err error) {
	defer e.stopFeed()
	defer func() {
		if recovered := recover(); recovered != nil {
			err = replayExit(recovered)
		}
		if err == nil && e.stopReason != "" {
			err = errRunAheadStop{reason: e.stopReason}
		} else if err == nil && e.repairDue {
			err = errRunAheadRepair{reason: e.repairReason}
		}
	}()
	e.finishing = true
	var errs []error
	for e.inline > 0 {
		if err := e.recordNext(); err != nil && !errors.Is(err, errReplaySuperseded) {
			errs = append(errs, err)
		}
	}
	if !e.superseded {
		e.drainAhead()
	} else {
		e.abandonAhead()
	}
	return errors.Join(errs...)
}

// EncodePayload encodes value as a payload of the run, encrypted when the
// run's payloads are.
func (e *Execution) EncodePayload(value any) ([]byte, error) {
	return worlds.EncodePayload(value, worlds.PayloadOptions{Keys: e.keys})
}

// DecodePayload decodes a payload of the run into value, a pointer.
func (e *Execution) DecodePayload(data []byte, value any) error {
	return worlds.DecodePayload(data, e.keys, value)
}

// encodeError encodes err as an error payload of the run.
func (e *Execution) encodeError(err error) []byte {
	// An Error value always encodes.
	data, _ := worlds.EncodeErrorPayload(err, worlds.PayloadOptions{Keys: e.keys})
	return data
}

// decodeError decodes an error payload of the run.
func (e *Execution) decodeError(data []byte) *worlds.Error {
	return worlds.DecodeErrorPayload(data, e.keys)
}

// stepArgs is a step's input as it is recorded: its argument list.
type stepArgs[In any] struct {
	Args [1]In `json:"args"`
}

// unserializableStepInputMarker is the argument the input placeholder of a
// step whose input did not encode holds.
const unserializableStepInputMarker = "[input unavailable: step argument serialization failed]"

// unserializableStepInputPlaceholder is the input a step whose input did not
// encode is created with: the {args, closureVars} shape with its flag.
type unserializableStepInputPlaceholder struct {
	Args        []string `json:"args"`
	ClosureVars []any    `json:"closureVars"`
	Flag        bool     `json:"__workflowUnserializableStepInput"`
}

func unserializableStepInput() unserializableStepInputPlaceholder {
	return unserializableStepInputPlaceholder{Args: []string{unserializableStepInputMarker}, ClosureVars: []any{}, Flag: true}
}

// runFailedData returns the Data of a run_failed event for err.
func (e *Execution) runFailedData(err error) []byte {
	// An Error value always encodes.
	data, _ := worlds.EncodeRunFailed(err, worlds.PayloadOptions{Keys: e.keys})
	return data
}

// StreamFrame returns value as a frame of the run's stream, encrypted when
// the run's payloads are. A chunk of bytes is a []byte.
func (e *Execution) StreamFrame(value any) ([]byte, error) {
	return worlds.EncodeStreamFrame(value, e.keys, nil)
}

// WriteWebhookResponse writes response as the response to request, a manual
// webhook's request to the run, as WriteWebhookResponse does with the run's
// keys.
func (e *Execution) WriteWebhookResponse(ctx context.Context, request worlds.WebhookRequest, response worlds.WebhookResponse) error {
	return worlds.WriteWebhookResponse(ctx, e.world, e.run.RunID, request, response, e.keys)
}
