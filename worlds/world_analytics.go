package worlds

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

const (
	AnalyticsHookCreated  AnalyticsHookStatus = "created"
	AnalyticsHookReceived AnalyticsHookStatus = "received"
	AnalyticsHookDisposed AnalyticsHookStatus = "disposed"
	AnalyticsHookConflict AnalyticsHookStatus = "conflict"
)

// analyticsKeyTime formats the time of a sort key at a fixed width, so keys
// order as their times do.
const analyticsKeyTime = "2006-01-02T15:04:05.000000000Z"

// Analytics answers reporting queries across runs. A World returns it from
// its Analytics method only when its Features report Analytics.
type Analytics interface {
	AnalyticsRuns
	AnalyticsAttributes
	AnalyticsSteps
	AnalyticsEvents
	AnalyticsHooks
	AnalyticsWaits
}

// AnalyticsRuns reads run summaries.
type AnalyticsRuns interface {
	// RunsGet returns the summary of the run identified by RunID. It returns
	// ErrRunNotFound when the run does not exist.
	RunsGet(context.Context, AnalyticsRunsGetParams) (AnalyticsRun, error)
	// RunsList returns the summaries of runs that match the input filters. It
	// applies Pagination to the result.
	RunsList(context.Context, AnalyticsRunsListParams) (PaginatedResponse[AnalyticsRun], error)
}

// AnalyticsAttributes aggregates run attributes.
type AnalyticsAttributes interface {
	// AttributesList returns one aggregate per attribute key across the runs
	// that match the input filters. It applies Pagination to the result.
	AttributesList(context.Context, AnalyticsAttributesListParams) (PaginatedResponse[AnalyticsAttribute], error)
}

type (
	// AnalyticsRunsGetParams holds the arguments to AnalyticsRuns.RunsGet.
	AnalyticsRunsGetParams struct {
		RunID RunID
	}
	// AnalyticsRunsListParams holds the arguments to AnalyticsRuns.RunsList.
	// Unset filters match every run.
	AnalyticsRunsListParams struct {
		WorkflowName string
		// Status selects runs in any of the listed statuses.
		Status []Status
		// StartTime is the earliest run creation time, inclusive.
		StartTime *time.Time
		// EndTime is the latest run creation time, inclusive.
		EndTime *time.Time
		// Attributes selects runs that have every listed key with the
		// listed value.
		Attributes map[string]string
		Pagination PaginationOptions
	}
	// AnalyticsAttributesListParams holds the arguments to AttributesList.
	// Unset filters match every run.
	AnalyticsAttributesListParams struct {
		WorkflowName string
		// StartTime is the earliest run creation time, inclusive.
		StartTime *time.Time
		// EndTime is the latest run creation time, inclusive.
		EndTime    *time.Time
		Pagination PaginationOptions
	}
	// AnalyticsWaitsGetParams holds the arguments to WaitsGet.
	AnalyticsWaitsGetParams struct {
		RunID  RunID
		WaitID WaitID
	}
	// AnalyticsWaitsListParams holds the arguments to WaitsList. An empty
	// Status matches every wait.
	AnalyticsWaitsListParams struct {
		RunID      RunID
		Status     WaitStatus
		Pagination PaginationOptions
	}
)

// AnalyticsRun is the summary of one run, without its payloads.
type AnalyticsRun struct {
	RunID        RunID
	Status       Status
	DeploymentID string
	WorkflowName string
	SpecVersion  int
	Attributes   map[string]string
	CreatedAt    time.Time
	UpdatedAt    time.Time
	StartedAt    *time.Time
	CompletedAt  *time.Time
	// ErrorCode is the category of a failed run's error.
	ErrorCode string
}

// AnalyticsAttribute aggregates one attribute key across runs.
type AnalyticsAttribute struct {
	Key string
	// RunCount is the number of matching runs that have the key.
	RunCount int
	// FirstSeenAt is the earliest creation time of those runs.
	FirstSeenAt time.Time
	// LastSeenAt is the latest update time of those runs.
	LastSeenAt time.Time
}

// AnalyticsWait describes one timer recorded by a wait_created event, read
// from its events, so a finished run's waits are still reported.
type AnalyticsWait struct {
	RunID  RunID
	WaitID WaitID
	Status WaitStatus
	// ResumeAt is when the timer fires.
	ResumeAt *time.Time
	// CreatedAt is the time of its wait_created.
	CreatedAt time.Time
	// UpdatedAt is the time of its latest event.
	UpdatedAt   time.Time
	CompletedAt *time.Time
}

// AnalyticsSteps reads the steps of a run without their payloads.
type AnalyticsSteps interface {
	// StepsGet returns the step identified by RunID and StepID. It returns
	// ErrStepNotFound when the step does not exist.
	StepsGet(context.Context, AnalyticsStepsGetParams) (AnalyticsStep, error)
	// StepsList returns the steps of a run. It applies Pagination to the
	// result.
	StepsList(context.Context, AnalyticsStepsListParams) (PaginatedResponse[AnalyticsStep], error)
}

// AnalyticsEvents reads the events of a run without their payloads.
type AnalyticsEvents interface {
	// EventsGet returns the event identified by RunID and EventID. It returns
	// ErrEventNotFound when the event does not exist.
	EventsGet(context.Context, AnalyticsEventsGetParams) (AnalyticsEvent, error)
	// EventsGetMany returns the events of a run named by EventIDs, leaving
	// out the IDs no event has.
	EventsGetMany(context.Context, AnalyticsEventsGetManyParams) ([]AnalyticsEvent, error)
	// EventsList returns the events of a run that match the input filters.
	// It applies Pagination to the result.
	EventsList(context.Context, AnalyticsEventsListParams) (PaginatedResponse[AnalyticsEvent], error)
	// EventsListByCorrelationID returns the events of a run's step, hook, or
	// wait. It applies Pagination to the result.
	EventsListByCorrelationID(context.Context, AnalyticsEventsListByCorrelationIDParams) (PaginatedResponse[AnalyticsEvent], error)
}

// AnalyticsHooks reads the hooks of a run, disposed ones included.
type AnalyticsHooks interface {
	// HooksGet returns the hook identified by HookID. It returns
	// a *HookNotFoundError when the run has no such hook.
	HooksGet(context.Context, AnalyticsHooksGetParams) (AnalyticsHook, error)
	// HooksList returns the hooks of a run. It applies Pagination to the
	// result.
	HooksList(context.Context, AnalyticsHooksListParams) (PaginatedResponse[AnalyticsHook], error)
}

// AnalyticsWaits reads the waits of a run.
type AnalyticsWaits interface {
	// WaitsGet returns the wait identified by RunID and WaitID. It returns
	// ErrEventNotFound when the wait does not exist.
	WaitsGet(context.Context, AnalyticsWaitsGetParams) (AnalyticsWait, error)
	// WaitsList returns the waits in a run. It applies Pagination to the result.
	WaitsList(context.Context, AnalyticsWaitsListParams) (PaginatedResponse[AnalyticsWait], error)
}

type (
	// AnalyticsStepsGetParams holds the arguments to AnalyticsSteps.StepsGet.
	AnalyticsStepsGetParams struct {
		RunID  RunID
		StepID StepID
	}
	// AnalyticsStepsListParams holds the arguments to AnalyticsSteps.StepsList.
	AnalyticsStepsListParams struct {
		RunID      RunID
		Pagination PaginationOptions
	}
	// AnalyticsEventsGetParams holds the arguments to AnalyticsEvents.EventsGet.
	AnalyticsEventsGetParams struct {
		RunID   RunID
		EventID EventID
	}
	// AnalyticsEventsGetManyParams holds the arguments to EventsGetMany.
	AnalyticsEventsGetManyParams struct {
		RunID    RunID
		EventIDs []EventID
	}
	// AnalyticsEventsListParams holds the arguments to
	// AnalyticsEvents.EventsList. Unset filters match every event.
	AnalyticsEventsListParams struct {
		RunID         RunID
		EventType     EventType
		CorrelationID string
		Pagination    PaginationOptions
	}
	// AnalyticsEventsListByCorrelationIDParams holds the arguments to
	// AnalyticsEvents.EventsListByCorrelationID.
	AnalyticsEventsListByCorrelationIDParams struct {
		RunID         RunID
		CorrelationID string
		Pagination    PaginationOptions
	}
	// AnalyticsHooksGetParams holds the arguments to AnalyticsHooks.HooksGet.
	// RunID is needed to find a disposed hook, whose view is gone.
	AnalyticsHooksGetParams struct {
		HookID HookID
		RunID  RunID
	}
	// AnalyticsHooksListParams holds the arguments to AnalyticsHooks.HooksList.
	AnalyticsHooksListParams struct {
		RunID      RunID
		Pagination PaginationOptions
	}
)

// AnalyticsStep is the summary of one step, without its payloads.
type AnalyticsStep struct {
	RunID       RunID
	StepID      StepID
	StepName    string
	Status      Status
	Attempt     int
	CreatedAt   time.Time
	UpdatedAt   time.Time
	StartedAt   *time.Time
	CompletedAt *time.Time
	RetryAfter  *time.Time
}

// AnalyticsEvent is the summary of one event, without its payloads, with
// the run it belongs to.
type AnalyticsEvent struct {
	RunID         RunID
	EventID       EventID
	EventType     EventType
	CorrelationID string
	// StepName is set on step events.
	StepName     string
	WorkflowName string
	DeploymentID string
	SpecVersion  int
	RunCreatedAt time.Time
	CreatedAt    time.Time
	// ResumeAt is set on wait_created and wait_completed.
	ResumeAt *time.Time
	// RetryAfter is set on step_retrying.
	RetryAfter *time.Time
	// ErrorCode is set on run_failed.
	ErrorCode string
	// IsWebhook is set on hook_created.
	IsWebhook *bool
	// IsSystem is set on hook_created.
	IsSystem *bool
}

// AnalyticsHookStatus is where a hook is in its life.
type AnalyticsHookStatus string

// AnalyticsHook is the summary of one hook, read from its events, so a
// disposed hook is still reported.
type AnalyticsHook struct {
	RunID  RunID
	HookID HookID
	Status AnalyticsHookStatus
	// CreatedAt is the time of its hook_created or hook_conflict.
	CreatedAt time.Time
	// UpdatedAt is the time of its latest event.
	UpdatedAt time.Time
	// ReceivedAt is the time of its latest hook_received.
	ReceivedAt *time.Time
	DisposedAt *time.Time
	IsWebhook  bool
	IsSystem   bool
}

// NewAnalyticsRun returns the summary of run.
func NewAnalyticsRun(run Run) AnalyticsRun {
	return AnalyticsRun{RunID: run.RunID, Status: run.Status, DeploymentID: run.DeploymentID, WorkflowName: run.WorkflowName, SpecVersion: run.SpecVersion, Attributes: maps.Clone(run.Attributes), CreatedAt: run.CreatedAt, UpdatedAt: run.UpdatedAt, StartedAt: run.StartedAt, CompletedAt: run.CompletedAt, ErrorCode: run.ErrorCode}
}

// LogAnalytics answers the analytics that a World's storage reads can. A
// World embeds it in its Analytics.
type LogAnalytics struct{ World World }

func (a LogAnalytics) StepsGet(ctx context.Context, input AnalyticsStepsGetParams) (AnalyticsStep, error) {
	step, err := a.World.StepsGet(ctx, StepsGetParams{RunID: input.RunID, StepID: input.StepID, ResolveData: ResolveDataNone})
	return analyticsStep(step), err
}

func (a LogAnalytics) StepsList(ctx context.Context, input AnalyticsStepsListParams) (PaginatedResponse[AnalyticsStep], error) {
	steps, err := a.World.StepsList(ctx, StepsListParams{RunID: input.RunID, Pagination: input.Pagination, ResolveData: ResolveDataNone})
	if err != nil {
		return PaginatedResponse[AnalyticsStep]{}, err
	}
	page := PaginatedResponse[AnalyticsStep]{Data: make([]AnalyticsStep, len(steps.Data)), Cursor: steps.Cursor, HasMore: steps.HasMore}
	for i, step := range steps.Data {
		page.Data[i] = analyticsStep(step)
	}
	return page, nil
}

func (a LogAnalytics) EventsGet(ctx context.Context, input AnalyticsEventsGetParams) (AnalyticsEvent, error) {
	event, err := a.World.EventsGet(ctx, EventsGetParams{RunID: input.RunID, EventID: input.EventID, ResolveData: EventsResolveDataNone})
	if err != nil {
		return AnalyticsEvent{}, err
	}
	run, err := a.run(ctx, input.RunID)
	if err != nil {
		return AnalyticsEvent{}, err
	}
	return analyticsEvent(run, event), nil
}

func (a LogAnalytics) EventsGetMany(ctx context.Context, input AnalyticsEventsGetManyParams) ([]AnalyticsEvent, error) {
	run, err := a.run(ctx, input.RunID)
	if err != nil {
		return nil, err
	}
	events := make([]AnalyticsEvent, 0, len(input.EventIDs))
	for _, id := range input.EventIDs {
		event, err := a.World.EventsGet(ctx, EventsGetParams{RunID: input.RunID, EventID: id, ResolveData: EventsResolveDataNone})
		if errors.Is(err, ErrEventNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		events = append(events, analyticsEvent(run, event))
	}
	return events, nil
}

func (a LogAnalytics) EventsList(ctx context.Context, input AnalyticsEventsListParams) (PaginatedResponse[AnalyticsEvent], error) {
	if input.CorrelationID != "" {
		events, err := a.World.EventsListByCorrelationID(ctx, EventsListByCorrelationIDParams{RunID: input.RunID, CorrelationID: input.CorrelationID, ResolveData: EventsResolveDataNone})
		if err != nil {
			return PaginatedResponse[AnalyticsEvent]{}, err
		}
		return a.eventPage(ctx, input.RunID, allEvents(ctx, a.World, input.RunID, input.CorrelationID, events), input.EventType, input.Pagination)
	}
	if input.EventType == "" {
		events, err := a.World.EventsList(ctx, EventsListParams{RunID: input.RunID, Pagination: input.Pagination, ResolveData: EventsResolveDataNone})
		if err != nil {
			return PaginatedResponse[AnalyticsEvent]{}, err
		}
		return a.mapPage(ctx, input.RunID, events.PaginatedResponse)
	}
	events, err := a.log(ctx, input.RunID)
	if err != nil {
		return PaginatedResponse[AnalyticsEvent]{}, err
	}
	return a.eventPage(ctx, input.RunID, func() ([]Event, error) { return events, nil }, input.EventType, input.Pagination)
}

func (a LogAnalytics) EventsListByCorrelationID(ctx context.Context, input AnalyticsEventsListByCorrelationIDParams) (PaginatedResponse[AnalyticsEvent], error) {
	events, err := a.World.EventsListByCorrelationID(ctx, EventsListByCorrelationIDParams{RunID: input.RunID, CorrelationID: input.CorrelationID, Pagination: input.Pagination, ResolveData: EventsResolveDataNone})
	if err != nil {
		return PaginatedResponse[AnalyticsEvent]{}, err
	}
	return a.mapPage(ctx, input.RunID, events)
}

func (a LogAnalytics) HooksGet(ctx context.Context, input AnalyticsHooksGetParams) (AnalyticsHook, error) {
	runID := input.RunID
	if runID == "" {
		hook, err := a.World.HooksGet(ctx, HooksGetParams{HookID: input.HookID, ResolveData: ResolveDataNone})
		if err != nil {
			return AnalyticsHook{}, err
		}
		runID = hook.RunID
	}
	first, err := a.World.EventsListByCorrelationID(ctx, EventsListByCorrelationIDParams{RunID: runID, CorrelationID: string(input.HookID), ResolveData: EventsResolveDataNone})
	if err != nil {
		return AnalyticsHook{}, err
	}
	events, err := allEvents(ctx, a.World, runID, string(input.HookID), first)()
	if err != nil {
		return AnalyticsHook{}, err
	}
	hooks := analyticsHooks(events)
	if len(hooks) == 0 {
		return AnalyticsHook{}, &HookNotFoundError{}
	}
	return hooks[0], nil
}

func (a LogAnalytics) HooksList(ctx context.Context, input AnalyticsHooksListParams) (PaginatedResponse[AnalyticsHook], error) {
	events, err := a.log(ctx, input.RunID)
	if err != nil {
		return PaginatedResponse[AnalyticsHook]{}, err
	}
	hooks := analyticsHooks(events)
	return keyPage(hooks, input.Pagination, func(hook AnalyticsHook) string {
		return hook.CreatedAt.UTC().Format(analyticsKeyTime) + "/" + string(hook.HookID)
	})
}

func (a LogAnalytics) WaitsGet(ctx context.Context, input AnalyticsWaitsGetParams) (AnalyticsWait, error) {
	waits, err := a.waits(ctx, input.RunID)
	if err != nil {
		return AnalyticsWait{}, err
	}
	for _, wait := range waits {
		if wait.WaitID == input.WaitID {
			return wait, nil
		}
	}
	return AnalyticsWait{}, ErrEventNotFound
}

func (a LogAnalytics) WaitsList(ctx context.Context, input AnalyticsWaitsListParams) (PaginatedResponse[AnalyticsWait], error) {
	waits, err := a.waits(ctx, input.RunID)
	if err != nil {
		return PaginatedResponse[AnalyticsWait]{}, err
	}
	if input.Status != "" {
		waits = slices.DeleteFunc(waits, func(wait AnalyticsWait) bool { return wait.Status != input.Status })
	}
	return keyPage(waits, input.Pagination, func(wait AnalyticsWait) string {
		return wait.CreatedAt.UTC().Format(analyticsKeyTime) + "/" + string(wait.WaitID)
	})
}

// eventPage pages the events read returns that have eventType, or every
// one when eventType is empty, in log order.
func (a LogAnalytics) eventPage(ctx context.Context, runID RunID, read func() ([]Event, error), eventType EventType, pagination PaginationOptions) (PaginatedResponse[AnalyticsEvent], error) {
	events, err := read()
	if err != nil {
		return PaginatedResponse[AnalyticsEvent]{}, err
	}
	run, err := a.run(ctx, runID)
	if err != nil {
		return PaginatedResponse[AnalyticsEvent]{}, err
	}
	matched := make([]AnalyticsEvent, 0, len(events))
	for _, event := range events {
		if eventType == "" || event.EventType == eventType {
			matched = append(matched, analyticsEvent(run, event))
		}
	}
	return keyPage(matched, pagination, func(event AnalyticsEvent) string { return string(event.EventID) })
}

func (a LogAnalytics) mapPage(ctx context.Context, runID RunID, events PaginatedResponse[Event]) (PaginatedResponse[AnalyticsEvent], error) {
	run, err := a.run(ctx, runID)
	if err != nil {
		return PaginatedResponse[AnalyticsEvent]{}, err
	}
	page := PaginatedResponse[AnalyticsEvent]{Data: make([]AnalyticsEvent, len(events.Data)), Cursor: events.Cursor, HasMore: events.HasMore}
	for i, event := range events.Data {
		page.Data[i] = analyticsEvent(run, event)
	}
	return page, nil
}

func (a LogAnalytics) run(ctx context.Context, runID RunID) (Run, error) {
	return a.World.RunsGet(ctx, RunsGetParams{RunID: runID, ResolveData: ResolveDataNone})
}

// log returns every event of a run, in order, without payloads.
func (a LogAnalytics) log(ctx context.Context, runID RunID) ([]Event, error) {
	// A missing run's events list is empty: the run is read for its error.
	if _, err := a.run(ctx, runID); err != nil {
		return nil, err
	}
	var events []Event
	pagination := PaginationOptions{}
	for {
		page, err := a.World.EventsList(ctx, EventsListParams{RunID: runID, Pagination: pagination, ResolveData: EventsResolveDataNone})
		if err != nil {
			return nil, err
		}
		events = append(events, page.Data...)
		if !page.HasMore {
			return events, nil
		}
		pagination.Cursor = page.Cursor
	}
}

// waits folds a run's wait events, in log order, into its waits.
func (a LogAnalytics) waits(ctx context.Context, runID RunID) ([]AnalyticsWait, error) {
	events, err := a.log(ctx, runID)
	if err != nil {
		return nil, err
	}
	var waits []AnalyticsWait
	index := map[string]int{}
	for _, event := range events {
		switch event.EventType {
		case EventTypeWaitCreated:
			wait := AnalyticsWait{RunID: runID, WaitID: WaitID(event.CorrelationID), Status: WaitStatusWaiting, CreatedAt: event.CreatedAt, UpdatedAt: event.CreatedAt}
			var created DataWaitCreated
			if UnmarshalEventData(event.EventType, event.Data, &created) == nil && !created.ResumeAt.IsZero() {
				wait.ResumeAt = &created.ResumeAt
			}
			index[event.CorrelationID] = len(waits)
			waits = append(waits, wait)
		case EventTypeWaitCompleted:
			if i, found := index[event.CorrelationID]; found && waits[i].CompletedAt == nil {
				at := event.CreatedAt
				waits[i].Status, waits[i].UpdatedAt, waits[i].CompletedAt = WaitStatusCompleted, at, &at
			}
		}
	}
	return waits, nil
}

func analyticsStep(step Step) AnalyticsStep {
	return AnalyticsStep{RunID: step.RunID, StepID: step.StepID, StepName: step.StepName, Status: step.Status, Attempt: step.Attempt, CreatedAt: step.CreatedAt, UpdatedAt: step.UpdatedAt, StartedAt: step.StartedAt, CompletedAt: step.CompletedAt, RetryAfter: step.RetryAfter}
}

// allEvents returns a reader of every event of a correlation, starting from
// first, its first page.
func allEvents(ctx context.Context, world World, runID RunID, correlationID string, first PaginatedResponse[Event]) func() ([]Event, error) {
	return func() ([]Event, error) {
		events := first.Data
		for page := first; page.HasMore; {
			var err error
			page, err = world.EventsListByCorrelationID(ctx, EventsListByCorrelationIDParams{RunID: runID, CorrelationID: correlationID, Pagination: PaginationOptions{Cursor: page.Cursor}, ResolveData: EventsResolveDataNone})
			if err != nil {
				return nil, err
			}
			events = append(events, page.Data...)
		}
		return events, nil
	}
}

func analyticsEvent(run Run, event Event) AnalyticsEvent {
	summary := AnalyticsEvent{RunID: event.RunID, EventID: event.EventID, EventType: event.EventType, CorrelationID: event.CorrelationID, WorkflowName: run.WorkflowName, DeploymentID: run.DeploymentID, SpecVersion: event.SpecVersion, RunCreatedAt: run.CreatedAt, CreatedAt: event.CreatedAt}
	if len(event.Data) == 0 {
		return summary
	}
	switch event.EventType {
	case EventTypeStepCreated:
		var created DataStepCreated
		_ = UnmarshalEventData(event.EventType, event.Data, &created)
		summary.StepName = created.StepName
	case EventTypeStepStarted:
		var started DataStepStarted
		_ = UnmarshalEventData(event.EventType, event.Data, &started)
		summary.StepName = started.StepName
	case EventTypeStepCompleted, EventTypeStepFailed, EventTypeStepRetrying:
		var result DataStepResult
		_ = UnmarshalEventData(event.EventType, event.Data, &result)
		summary.StepName, summary.RetryAfter = result.StepName, result.RetryAfter
	case EventTypeWaitCreated:
		var created DataWaitCreated
		if UnmarshalEventData(event.EventType, event.Data, &created) == nil && !created.ResumeAt.IsZero() {
			summary.ResumeAt = &created.ResumeAt
		}
	case EventTypeWaitCompleted:
		var completed DataWaitCompleted
		_ = UnmarshalEventData(event.EventType, event.Data, &completed)
		summary.ResumeAt = completed.ResumeAt
	case EventTypeHookCreated:
		var created DataHookCreated
		if UnmarshalEventData(event.EventType, event.Data, &created) == nil {
			summary.IsWebhook, summary.IsSystem = &created.IsWebhook, &created.IsSystem
		}
	case EventTypeRunFailed:
		var failed DataRunFailed
		_ = UnmarshalEventData(event.EventType, event.Data, &failed)
		summary.ErrorCode = failed.ErrorCode
	}
	return summary
}

// analyticsHooks folds hook events, in log order, into their hooks, in the
// order they were created.
func analyticsHooks(events []Event) []AnalyticsHook {
	var hooks []AnalyticsHook
	index := map[string]int{}
	for _, event := range events {
		switch event.EventType {
		case EventTypeHookCreated, EventTypeHookConflict:
			hook := AnalyticsHook{RunID: event.RunID, HookID: HookID(event.CorrelationID), Status: AnalyticsHookCreated, CreatedAt: event.CreatedAt, UpdatedAt: event.CreatedAt}
			if event.EventType == EventTypeHookConflict {
				hook.Status = AnalyticsHookConflict
			}
			var created DataHookCreated
			if UnmarshalEventData(event.EventType, event.Data, &created) == nil {
				hook.IsWebhook, hook.IsSystem = created.IsWebhook, created.IsSystem
			}
			index[event.CorrelationID] = len(hooks)
			hooks = append(hooks, hook)
		case EventTypeHookReceived, EventTypeHookDisposed:
			i, found := index[event.CorrelationID]
			if !found {
				continue
			}
			hook := &hooks[i]
			at := event.CreatedAt
			hook.UpdatedAt = at
			if event.EventType == EventTypeHookReceived {
				hook.ReceivedAt = &at
				if hook.Status == AnalyticsHookCreated {
					hook.Status = AnalyticsHookReceived
				}
			} else {
				hook.DisposedAt, hook.Status = &at, AnalyticsHookDisposed
			}
		}
	}
	return hooks
}

// keyPage pages values ordered by key, with a cursor that encodes the key
// of the page's last value.
func keyPage[T any](values []T, pagination PaginationOptions, key func(T) string) (PaginatedResponse[T], error) {
	descending := pagination.SortOrder == SortOrderDescending
	slices.SortStableFunc(values, func(a, b T) int {
		if descending {
			return strings.Compare(key(b), key(a))
		}
		return strings.Compare(key(a), key(b))
	})
	start := 0
	if pagination.Cursor != "" {
		raw, err := base64.RawURLEncoding.DecodeString(pagination.Cursor)
		if err != nil {
			return PaginatedResponse[T]{}, fmt.Errorf("%w: cursor %q", ErrInvalidArgument, pagination.Cursor)
		}
		after := string(raw)
		start = len(values)
		for i, value := range values {
			if compare := strings.Compare(key(value), after); descending && compare < 0 || !descending && compare > 0 {
				start = i
				break
			}
		}
	}
	end := len(values)
	if pagination.Limit > 0 {
		end = min(start+pagination.Limit, len(values))
	}
	page := PaginatedResponse[T]{Data: values[start:end], HasMore: end < len(values)}
	if page.Data == nil {
		page.Data = []T{}
	}
	// The last page has a cursor too, which resumes after it.
	if end > start {
		page.Cursor = base64.RawURLEncoding.EncodeToString([]byte(key(values[end-1])))
	}
	return page, nil
}
