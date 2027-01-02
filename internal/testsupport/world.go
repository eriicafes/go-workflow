// Package testsupport holds the module's test World: AppendOnlyWorld, an
// in-memory Store World modelled on the Workflow SDK's append-only test
// World (packages/core/src/test-support/append-only-world.ts). Tests of the
// runtime and of code built on the World contract run on it; tests of a
// real World's behaviour run on that World.
package testsupport

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/worldkit"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// PublicURL is the public URL of the World's runs.
const PublicURL = "http://localhost:3000"

// DeploymentID is the deployment the World's runs are created on.
const DeploymentID = "dpl_test"

// hookRetention is the longest a hook token's retention may reach, the
// Local World's default.
const hookRetention = 30 * 24 * time.Hour

// AppendOnlyWorld is an in-memory World whose writes the native core
// decides: a Store whose records are maps and whose run logs only grow. Its
// queue executes each delivery in the test's process, or, with HoldQueue,
// holds it until the test executes and acknowledges it. It keeps its
// payloads only in its event logs, as every World does.
type AppendOnlyWorld struct {
	options  options
	executor worlds.Executor
	runtime  *worldkit.Runtime

	ctx    context.Context
	cancel context.CancelFunc
	group  sync.WaitGroup

	mu      sync.RWMutex
	records records
	streams map[string]*stream
	// changed is closed, and replaced, by every committed change.
	changed chan struct{}

	queue queue
}

// Option sets up an AppendOnlyWorld.
type Option func(*options)

type options struct {
	hold bool
	keys worlds.EncryptionKeyFunc
	feed bool
	now  func() time.Time
}

// HoldQueue makes the World hold its deliveries rather than execute them:
// Held returns them, and the test executes each and acknowledges it with
// Acknowledge or puts it back with Redeliver.
func HoldQueue() Option { return func(o *options) { o.hold = true } }

// WithRunKeys makes the World encrypt each run's payloads with the key key
// gives, as the Workflow SDK's tests give a World a getEncryptionKeyForRun.
func WithRunKeys(key worlds.EncryptionKeyFunc) Option {
	return func(o *options) { o.keys = key }
}

// WithEventsFeed makes the World push each run's events as they commit
// (worlds.EventsSubscriber), hook resumes included, as the Vercel World does.
func WithEventsFeed() Option { return func(o *options) { o.feed = true } }

// WithClock makes the World decide its writes by now, rather than
// time.Now. Its queue keeps to time.Now.
func WithClock(now func() time.Time) Option { return func(o *options) { o.now = now } }

// New returns an AppendOnlyWorld that executes deliveries with executor,
// nil failing each run as unregistered, and stops when the test ends.
func New(t testing.TB, executor worlds.Executor, options ...Option) *AppendOnlyWorld {
	t.Helper()
	w := &AppendOnlyWorld{executor: executor, records: newRecords(), streams: map[string]*stream{}, changed: make(chan struct{})}
	for _, option := range options {
		option(&w.options)
	}
	if w.executor == nil {
		w.executor = worlds.Functions{}
	}
	w.ctx, w.cancel = context.WithCancel(context.Background())
	w.runtime = worldkit.NewRuntime(w, worldkit.WithPublicURL(PublicURL))
	w.queue.inflight = map[string]string{}
	w.queue.gates = map[string]chan struct{}{}
	t.Cleanup(func() { _ = w.Close() })
	return w
}

// Close stops the World's deliveries and waits for them. The test's end
// closes the World too.
func (w *AppendOnlyWorld) Close() error {
	w.cancel()
	w.group.Wait()
	return nil
}

// Runtime returns the runtime the World executes its deliveries on.
func (w *AppendOnlyWorld) Runtime() *worldkit.Runtime { return w.runtime }

// DeploymentID returns DeploymentID: a run's first message creates the run
// from its run_started only with a deployment.
func (w *AppendOnlyWorld) DeploymentID() string { return DeploymentID }

// Analytics returns the World's analytics, read from its records.
func (w *AppendOnlyWorld) Analytics() worlds.Analytics {
	return analytics{LogAnalytics: worlds.LogAnalytics{World: w}, world: w}
}

// Capabilities declares what the World's Store supports: every capability
// of the World rules.
func (w *AppendOnlyWorld) Capabilities() worlds.Capabilities {
	return worlds.Capabilities{
		HookRetention:       &worlds.Active{Active: true},
		AtomicStartHook:     &worlds.Active{Active: true},
		MaxConcurrency:      true,
		InBandFence:         true,
		ConsumedThrough:     true,
		BatchOutcomeBarrier: true,
		RateLimits:          true,
		RateEventsInBatch:   true,
		Locks:               true,
		LockTicks:           true,
		HookResumeDedup:     true,
		HookForceClaim:      true,
	}
}

// Features reports the optional members the World serves, EventsFeed with
// WithEventsFeed.
func (w *AppendOnlyWorld) Features() worlds.Features {
	return worlds.Features{Analytics: true, SetAttributes: true, DeleteData: true, CreateBatch: true, GetMany: true, EventsFeed: w.options.feed}
}

// EncryptionKeyForRun returns the run's key from WithRunKeys, or nil.
func (w *AppendOnlyWorld) EncryptionKeyForRun(ctx context.Context, runID worlds.RunID, deploymentID string) ([]byte, error) {
	if w.options.keys == nil {
		return nil, nil
	}
	return w.options.keys(ctx, runID, deploymentID)
}

// EventsSubscribe pushes the run's events after afterSlot as they commit.
func (w *AppendOnlyWorld) EventsSubscribe(ctx context.Context, runID worlds.RunID, afterSlot uint64, onEvent func(worlds.Event), onError func(error)) func() {
	return worlds.FeedEvents(ctx, withoutResumeIDs{w}, runID, afterSlot, w.Changed, onEvent, onError)
}

// withoutResumeIDs hides which hook payloads were resumed from outside, where
// worlds.FeedEvents ends.
type withoutResumeIDs struct{ worlds.World }

func (w withoutResumeIDs) EventsList(ctx context.Context, input worlds.EventsListInput) (worlds.EventsListResponse, error) {
	page, err := w.World.EventsList(ctx, input)
	page.Data = slices.Clone(page.Data)
	for i := range page.Data {
		page.Data[i].ResumeID = ""
	}
	return page, err
}

// Changed returns a channel the World's next committed change closes, as
// worlds.FeedEvents reads a World's change notification.
func (w *AppendOnlyWorld) Changed() (<-chan struct{}, func()) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.changed, func() {}
}

// EventsCreateRun creates the run input describes, as the native core
// decides it.
func (w *AppendOnlyWorld) EventsCreateRun(ctx context.Context, input worlds.EventsCreateRunInput) (worlds.EventResult, error) {
	return runtime.CreateRun(ctx, w, input)
}

// EventsCreate appends input's event as the native core decides it.
func (w *AppendOnlyWorld) EventsCreate(ctx context.Context, input worlds.EventsCreateInput) (worlds.EventResult, error) {
	if err := checkRequest(input.Event); err != nil {
		return worlds.EventResult{}, err
	}
	if input.EventCount == nil {
		if slot := eventCursor(input.SinceCursor); slot > 0 {
			input.EventCount = &slot
		}
	}
	return runtime.CreateEvent(ctx, w, input)
}

// EventsCreateBatch appends input's events as the native core decides
// them, in one transaction.
func (w *AppendOnlyWorld) EventsCreateBatch(ctx context.Context, input worlds.EventsCreateBatchInput) (worlds.EventBatchResult, error) {
	for _, event := range input.Events {
		if err := checkRequest(event); err != nil {
			return worlds.EventBatchResult{}, err
		}
	}
	return runtime.CreateEventBatch(ctx, w, input)
}

// LocksTick runs a lock tick the World named, as the native core decides
// it.
func (w *AppendOnlyWorld) LocksTick(ctx context.Context, input worlds.LocksTickInput) (worlds.LocksTickResult, error) {
	return runtime.TickLock(ctx, w, input)
}

// RunsDeleteDataMany deletes the data of each run as the native core
// decides it.
func (w *AppendOnlyWorld) RunsDeleteDataMany(ctx context.Context, input worlds.RunsDeleteDataManyInput) (worlds.RunsDeleteDataManyResult, error) {
	return runtime.DeleteRunsData(ctx, w, input)
}

// RunsSetAttributes updates the run and appends no event.
func (w *AppendOnlyWorld) RunsSetAttributes(ctx context.Context, input worlds.RunsSetAttributesInput) (worlds.RunsSetAttributesResult, error) {
	if err := ctx.Err(); err != nil {
		return worlds.RunsSetAttributesResult{}, err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	record, ok := w.records.runs[input.RunID]
	if !ok {
		return worlds.RunsSetAttributesResult{}, &worlds.RunNotFoundError{RunID: input.RunID}
	}
	attributes, err := runtime.ChangeAttributes(record.Attributes, input)
	if err != nil {
		return worlds.RunsSetAttributesResult{}, err
	}
	record.Attributes, record.UpdatedAt = attributes, w.clock()
	w.records.runs[input.RunID] = record
	w.signal()
	return worlds.RunsSetAttributesResult{Attributes: cloneAttributes(attributes)}, nil
}

func (w *AppendOnlyWorld) RunsGet(ctx context.Context, input worlds.RunsGetInput) (worlds.Run, error) {
	if err := ctx.Err(); err != nil {
		return worlds.Run{}, err
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	record, ok := w.records.runs[input.RunID]
	if !ok {
		return worlds.Run{}, &worlds.RunNotFoundError{RunID: input.RunID}
	}
	return w.records.runView(record, input.ResolveData), nil
}

var _ worlds.RunReadBatches = (*AppendOnlyWorld)(nil)

func (w *AppendOnlyWorld) RunsGetMany(ctx context.Context, input worlds.RunsGetManyInput) ([]*worlds.Run, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	runs := make([]*worlds.Run, len(input.RunIDs))
	for index, id := range input.RunIDs {
		if record, ok := w.records.runs[id]; ok {
			runs[index] = new(w.records.runView(record, input.ResolveData))
		}
	}
	return runs, nil
}

func (w *AppendOnlyWorld) RunsList(ctx context.Context, input worlds.RunsListInput) (worlds.PaginatedResponse[worlds.Run], error) {
	if err := ctx.Err(); err != nil {
		return worlds.PaginatedResponse[worlds.Run]{}, err
	}
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderDescending, 200)
	w.mu.RLock()
	defer w.mu.RUnlock()
	runs := []worlds.Run{}
	for _, record := range w.records.runs {
		if input.WorkflowName != "" && record.WorkflowName != input.WorkflowName || input.Status != nil && !slices.Contains(input.Status, record.Status) {
			continue
		}
		runs = append(runs, w.records.runView(record, input.ResolveData))
	}
	return entityPage(runs, input.Pagination, func(run worlds.Run) (time.Time, string) { return run.CreatedAt, string(run.RunID) }), nil
}

func (w *AppendOnlyWorld) RunsWaitForTerminalStatus(ctx context.Context, input worlds.RunsWaitForTerminalStatusInput) (worlds.Run, error) {
	timer := time.NewTimer(input.Timeout)
	defer timer.Stop()
	for {
		changed, _ := w.Changed()
		run, err := w.RunsGet(ctx, worlds.RunsGetInput{RunID: input.RunID, ResolveData: input.ResolveData})
		if err != nil || run.Status.Terminal() {
			return run, err
		}
		select {
		case <-ctx.Done():
			return worlds.Run{}, ctx.Err()
		case <-timer.C:
			return run, nil
		case <-changed:
		}
	}
}

func (w *AppendOnlyWorld) StepsGet(ctx context.Context, input worlds.StepsGetInput) (worlds.Step, error) {
	if err := ctx.Err(); err != nil {
		return worlds.Step{}, err
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	record, ok := w.records.steps[stepKey{input.RunID, input.StepID}]
	if !ok {
		return worlds.Step{}, worlds.ErrStepNotFound
	}
	return w.records.stepView(record, input.ResolveData), nil
}

func (w *AppendOnlyWorld) StepsList(ctx context.Context, input worlds.StepsListInput) (worlds.PaginatedResponse[worlds.Step], error) {
	if err := ctx.Err(); err != nil {
		return worlds.PaginatedResponse[worlds.Step]{}, err
	}
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderDescending, 20)
	w.mu.RLock()
	defer w.mu.RUnlock()
	steps := []worlds.Step{}
	for key, record := range w.records.steps {
		if key.runID == input.RunID {
			steps = append(steps, w.records.stepView(record, input.ResolveData))
		}
	}
	return entityPage(steps, input.Pagination, func(step worlds.Step) (time.Time, string) { return step.CreatedAt, string(step.StepID) }), nil
}

func (w *AppendOnlyWorld) EventsGet(ctx context.Context, input worlds.EventsGetInput) (worlds.Event, error) {
	if err := ctx.Err(); err != nil {
		return worlds.Event{}, err
	}
	slot, err := worlds.EventSlot(input.EventID)
	if err != nil {
		return worlds.Event{}, worlds.ErrEventNotFound
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	if _, ok := w.records.runs[input.RunID]; !ok {
		return worlds.Event{}, &worlds.RunNotFoundError{RunID: input.RunID}
	}
	event, ok := w.records.event(input.RunID, int(slot))
	if !ok {
		return worlds.Event{}, worlds.ErrEventNotFound
	}
	return worlds.ResolveEvents([]worlds.Event{event}, input.ResolveData)[0], nil
}

func (w *AppendOnlyWorld) EventsList(ctx context.Context, input worlds.EventsListInput) (worlds.EventsListResponse, error) {
	if err := ctx.Err(); err != nil {
		return worlds.EventsListResponse{}, err
	}
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderAscending, worlds.DefaultMaxEventsPerRun)
	w.mu.RLock()
	defer w.mu.RUnlock()
	run, ok := w.records.runs[input.RunID]
	if !ok {
		return worlds.EventsListResponse{PaginatedResponse: worlds.PaginatedResponse[worlds.Event]{Data: []worlds.Event{}}, Snapshot: worlds.EventLogSnapshot{SeqInBand: 1}}, nil
	}
	events, hasMore := w.records.listEvents(input.RunID, "", input.Pagination)
	return worlds.EventsListResponse{
		PaginatedResponse: eventsPage(worlds.ResolveEvents(events, input.ResolveData), hasMore),
		Snapshot:          worlds.EventLogSnapshot{Seq: run.EventCount, SeqInBand: run.SeqInBand},
		MaxEvents:         new(worlds.MaxEventsPerRun()),
	}, nil
}

func (w *AppendOnlyWorld) EventsListByCorrelationID(ctx context.Context, input worlds.EventsListByCorrelationIDInput) (worlds.PaginatedResponse[worlds.Event], error) {
	if err := ctx.Err(); err != nil {
		return worlds.PaginatedResponse[worlds.Event]{}, err
	}
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderAscending, 20)
	w.mu.RLock()
	defer w.mu.RUnlock()
	events, hasMore := w.records.listEvents(input.RunID, input.CorrelationID, input.Pagination)
	return eventsPage(worlds.ResolveEvents(events, input.ResolveData), hasMore), nil
}

func (w *AppendOnlyWorld) HooksGet(ctx context.Context, input worlds.HooksGetInput) (worlds.Hook, error) {
	if err := ctx.Err(); err != nil {
		return worlds.Hook{}, err
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	record, ok := w.records.hooks[input.HookID]
	if !ok || !w.records.hookAvailable(record, w.clock()) {
		return worlds.Hook{}, &worlds.HookNotFoundError{Token: string(input.HookID)}
	}
	return w.records.hookView(record, input.ResolveData), nil
}

func (w *AppendOnlyWorld) HooksGetByToken(ctx context.Context, input worlds.HooksGetByTokenInput) (worlds.Hook, error) {
	if err := ctx.Err(); err != nil {
		return worlds.Hook{}, err
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	owner, ok := w.records.tokens[input.Token]
	if !ok {
		return worlds.Hook{}, &worlds.HookNotFoundError{Token: input.Token}
	}
	record, ok := w.records.hooks[worlds.HookID(owner.HookID)]
	if !ok || record.Token != input.Token || !w.records.hookAvailable(record, w.clock()) {
		return worlds.Hook{}, &worlds.HookNotFoundError{Token: input.Token}
	}
	return w.records.hookView(record, input.ResolveData), nil
}

func (w *AppendOnlyWorld) HooksList(ctx context.Context, input worlds.HooksListInput) (worlds.PaginatedResponse[worlds.Hook], error) {
	if err := ctx.Err(); err != nil {
		return worlds.PaginatedResponse[worlds.Hook]{}, err
	}
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderAscending, 20)
	w.mu.RLock()
	defer w.mu.RUnlock()
	now := w.clock()
	hooks := []worlds.Hook{}
	for _, record := range w.records.hooks {
		if input.RunID != "" && record.RunID != input.RunID || !w.records.hookAvailable(record, now) {
			continue
		}
		hooks = append(hooks, w.records.hookView(record, input.ResolveData))
	}
	return entityPage(hooks, input.Pagination, func(hook worlds.Hook) (time.Time, string) { return hook.CreatedAt, string(hook.HookID) }), nil
}

// clock is the World's time, at the millisecond its records keep.
func (w *AppendOnlyWorld) clock() time.Time {
	now := time.Now
	if w.options.now != nil {
		now = w.options.now
	}
	return now().UTC().Truncate(time.Millisecond)
}

// signal wakes everything waiting on a change. The caller holds w.mu.
func (w *AppendOnlyWorld) signal() {
	close(w.changed)
	w.changed = make(chan struct{})
}

// checkRequest refuses, before the native core decides it, an event the
// World never appends: one of a type a writer may not append, and a
// hook_created without a token.
func checkRequest(event worlds.EventsCreateRequest) error {
	if !event.EventType.Creatable() {
		return errors.Join(worlds.ErrEventInvalid, errors.New(string(event.EventType)+" is not appended by a writer"))
	}
	switch event.EventType {
	case worlds.EventTypeHookCreated:
		var created protocol.HookCreatedData
		if protocol.Unmarshal(event.Data, &created) != nil || created.Token == "" {
			return errors.Join(worlds.ErrEventInvalid, errors.New("a hook needs a token"))
		}
	case worlds.EventTypeRunStarted:
		if start := worlds.RunStartHook(event.Data); start != nil && start.Token == "" {
			return errors.Join(worlds.ErrEventInvalid, errors.New("a start hook needs a token"))
		}
	case worlds.EventTypeAttrSet:
		if worlds.AttrSetDataSize(event.Data) > worlds.MaxAttrSetDataBytes {
			return worlds.CheckAttrSet(nil, event.Data)
		}
	}
	return nil
}

// cursorTime is the time of an entity cursor: UTC with milliseconds.
const cursorTime = "2006-01-02T15:04:05.000Z"

// entityPage sorts values by creation time in milliseconds, then ID, in the
// requested order, and returns the page after the cursor, "<time>|<id>" of
// the last record of the page before.
func entityPage[T any](values []T, pagination worlds.PaginationOptions, key func(T) (time.Time, string)) worlds.PaginatedResponse[T] {
	descending := pagination.SortOrder == worlds.SortOrderDescending
	sortKey := func(value T) string {
		at, id := key(value)
		return at.UTC().Format(cursorTime) + "|" + id
	}
	slices.SortFunc(values, func(a, b T) int {
		if descending {
			return strings.Compare(sortKey(b), sortKey(a))
		}
		return strings.Compare(sortKey(a), sortKey(b))
	})
	start := 0
	if cursor := pagination.Cursor; cursor != "" {
		start = len(values)
		for index, value := range values {
			if compare := strings.Compare(sortKey(value), cursor); descending && compare < 0 || !descending && compare > 0 {
				start = index
				break
			}
		}
	}
	end := len(values)
	if pagination.Limit > 0 {
		end = min(start+pagination.Limit, len(values))
	}
	page := worlds.PaginatedResponse[T]{Data: slices.Clone(values[start:end]), HasMore: end < len(values)}
	if page.Data == nil {
		page.Data = []T{}
	}
	if end > start {
		page.Cursor = sortKey(values[end-1])
	}
	return page
}

// eventCursorPrefix starts the cursor of an events page, which names the
// page's last event.
const eventCursorPrefix = "key:"

// eventCursor returns the slot an event cursor names: "key:<event ID>" or
// a bare event ID. Any other cursor is 0, the start of the log.
func eventCursor(cursor string) int {
	slot, err := worlds.EventSlot(worlds.EventID(strings.TrimPrefix(cursor, eventCursorPrefix)))
	if err != nil {
		return 0
	}
	return int(slot)
}

func eventsPage(events []worlds.Event, hasMore bool) worlds.PaginatedResponse[worlds.Event] {
	page := worlds.PaginatedResponse[worlds.Event]{Data: events, HasMore: hasMore && len(events) > 0}
	if len(events) > 0 {
		page.Cursor = eventCursorPrefix + string(events[len(events)-1].EventID)
	}
	return page
}

// cloneAttributes returns a copy of attributes, never nil.
func cloneAttributes(attributes map[string]string) map[string]string {
	if attributes == nil {
		return map[string]string{}
	}
	return maps.Clone(attributes)
}
