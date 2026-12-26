package awsworld

import (
	"context"
	"fmt"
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

// EventsCreateRun creates the run input describes, as the native core
// decides it. A run without a SpecVersion is created at the newest one the
// World's capabilities allow, so its calls can use them.
func (w *World) EventsCreateRun(ctx context.Context, input worlds.EventRunCreatedRequest) (worlds.EventResult, error) {
	if input.StartHook != nil && input.StartHook.Token != "" {
		if err := w.checkRetention(input.StartHook.TokenRetentionUntil); err != nil {
			return worlds.EventResult{}, err
		}
	}
	return runtime.CreateRun(ctx, w, input)
}

// EventsCreate appends input's event as the native core decides it. The
// events after SinceCursor are those the writer skipped, unless it gives
// EventCount.
func (w *World) EventsCreate(ctx context.Context, input worlds.EventsCreateParams) (worlds.EventResult, error) {
	if err := w.checkRequest(input.RunID, input.Event); err != nil {
		return worlds.EventResult{}, err
	}
	return runtime.CreateEvent(ctx, w, input)
}

// EventsCreateBatch appends input's events as the native core decides
// them, in one transaction.
func (w *World) EventsCreateBatch(ctx context.Context, input worlds.EventsCreateBatchParams) (worlds.EventBatchResult, error) {
	for _, event := range input.Events {
		if err := w.checkRequest(input.RunID, event); err != nil {
			return worlds.EventBatchResult{}, err
		}
	}
	return runtime.CreateEventBatch(ctx, w, input)
}

func (w *World) EventsGet(ctx context.Context, input worlds.EventsGetParams) (worlds.Event, error) {
	if err := ctx.Err(); err != nil {
		return worlds.Event{}, err
	}
	if slot, err := worlds.EventSlot(input.EventID); err == nil {
		item, found, err := w.item(ctx, eventKey(string(input.RunID), slot))
		if err != nil {
			return worlds.Event{}, err
		}
		if found {
			event := eventFromItem(item)
			event.Data = worlds.ResolveEventData(event.EventType, event.Data, input.ResolveData)
			return event, nil
		}
	}
	if err := w.runExists(ctx, input.RunID); err != nil {
		return worlds.Event{}, err
	}
	return worlds.Event{}, worlds.ErrEventNotFound
}

// EventsList reads the run's META item with a consistent read before the
// page, so its snapshot counts no position the page's query cannot see.
func (w *World) EventsList(ctx context.Context, input worlds.EventsListParams) (worlds.EventsListResponse, error) {
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderAscending, worlds.DefaultMaxEventsPerRun)
	if err := ctx.Err(); err != nil {
		return worlds.EventsListResponse{}, err
	}
	item, found, err := w.item(ctx, runKey(string(input.RunID)))
	if err != nil {
		return worlds.EventsListResponse{}, err
	}
	if !found {
		// A missing run has no events.
		return worlds.EventsListResponse{PaginatedResponse: worlds.PaginatedResponse[worlds.Event]{Data: []worlds.Event{}}, Snapshot: worlds.EventLogSnapshot{SeqInBand: 1}}, nil
	}
	view := runFromItem(item)
	page, err := w.eventsPage(ctx, input.RunID, "", input.Pagination, input.ResolveData)
	if err != nil {
		return worlds.EventsListResponse{}, err
	}
	return worlds.EventsListResponse{PaginatedResponse: page, Snapshot: worlds.EventLogSnapshot{Seq: view.eventCount, SeqInBand: view.seqInBand}, MaxEvents: new(worlds.MaxEventsPerRun())}, nil
}

func (w *World) EventsListByCorrelationID(ctx context.Context, input worlds.EventsListByCorrelationIDParams) (worlds.PaginatedResponse[worlds.Event], error) {
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderAscending, 20)
	return w.eventsPage(ctx, input.RunID, input.CorrelationID, input.Pagination, input.ResolveData)
}

// eventsPage queries the run's events in slot order. The cursor is the
// EventID of the last returned event, in either direction.
func (w *World) eventsPage(ctx context.Context, runID worlds.RunID, correlationID string, pagination worlds.PaginationOptions, resolve worlds.EventsResolveData) (worlds.PaginatedResponse[worlds.Event], error) {
	if err := ctx.Err(); err != nil {
		return worlds.PaginatedResponse[worlds.Event]{}, err
	}
	descending := pagination.SortOrder == worlds.SortOrderDescending
	from, to := uint64(1), uint64(1<<63)
	if pagination.Cursor != "" {
		slot, err := worlds.EventSlot(worlds.EventID(pagination.Cursor))
		if err != nil {
			return worlds.PaginatedResponse[worlds.Event]{}, err
		}
		if descending {
			to = slot - 1
		} else {
			from = slot + 1
		}
	}
	var events []worlds.Event
	if from <= to {
		input := &dynamodb.QueryInput{
			KeyConditionExpression:    awsv2.String("pk = :pk AND sk BETWEEN :from AND :to"),
			ExpressionAttributeValues: map[string]ddb.AttributeValue{":pk": avs(runPartitionKey(string(runID))), ":from": avs(eventSortKey(from)), ":to": avs(eventSortKey(to))},
			ConsistentRead:            awsv2.Bool(true),
			ScanIndexForward:          awsv2.Bool(!descending),
		}
		if correlationID != "" {
			input.FilterExpression = awsv2.String("correlationId = :correlation")
			input.ExpressionAttributeValues[":correlation"] = avs(correlationID)
		} else if pagination.Limit > 0 {
			input.Limit = awsv2.Int32(int32(min(pagination.Limit+1, 1000)))
		}
		err := w.query(ctx, input, func(item map[string]ddb.AttributeValue) bool {
			events = append(events, eventFromItem(item))
			return pagination.Limit <= 0 || len(events) <= pagination.Limit
		})
		if err != nil {
			return worlds.PaginatedResponse[worlds.Event]{}, err
		}
	}
	// A missing run has no events. The last page's cursor resumes after its
	// last event.
	page := worlds.PaginatedResponse[worlds.Event]{Data: worlds.ResolveEvents(events, resolve)}
	if pagination.Limit > 0 && len(events) > pagination.Limit {
		page.Data, page.HasMore = page.Data[:pagination.Limit], true
	}
	if len(page.Data) > 0 {
		page.Cursor = string(page.Data[len(page.Data)-1].EventID)
	}
	return page, nil
}

func (w *World) runExists(ctx context.Context, runID worlds.RunID) error {
	_, found, err := w.item(ctx, runKey(string(runID)))
	if err != nil {
		return err
	}
	if !found {
		return &worlds.RunNotFoundError{RunID: runID}
	}
	return nil
}

// checkRequest refuses, before the native core decides it, an event the
// World never appends:
//   - one of a type a writer may not append;
//   - one whose run ID or correlation ID, when it has one, is empty;
//   - a hook_created, or a run_started's start hook, without a token;
//   - an attr_set whose data is over worlds.MaxAttrSetDataBytes;
//   - without Config.Scheduler, a hook whose token is retained past
//     maxSQSOnlyDelay (see checkRetention).
//
// A step, hook, wait, rate limit, or lock event names its entity by its
// correlation ID, so it must have one.
func (w *World) checkRequest(runID worlds.RunID, event worlds.EventsCreateRequest) error {
	if !event.EventType.Creatable() {
		return fmt.Errorf("%w: %s is not appended by a writer", worlds.ErrEventInvalid, event.EventType)
	}
	if runID == "" {
		return fmt.Errorf("%w: an event needs a run ID", worlds.ErrEventInvalid)
	}
	if correlated(event.EventType) && event.CorrelationID == "" {
		return fmt.Errorf("%w: %s needs a correlation ID", worlds.ErrEventInvalid, event.EventType)
	}
	switch event.EventType {
	case worlds.EventTypeHookCreated:
		var created protocol.HookCreatedData
		if protocol.Unmarshal(event.Data, &created) != nil || created.Token == "" {
			return fmt.Errorf("%w: a hook needs a token", worlds.ErrEventInvalid)
		}
		if until := created.TokenRetentionUntil; until != nil {
			return w.checkRetention(new(time.UnixMilli(int64(*until))))
		}
	case worlds.EventTypeRunStarted:
		if start := worlds.RunStartHook(event.Data); start != nil {
			if start.Token == "" {
				return fmt.Errorf("%w: a start hook needs a token", worlds.ErrEventInvalid)
			}
			return w.checkRetention(start.TokenRetentionUntil)
		}
	case worlds.EventTypeAttrSet:
		if worlds.AttrSetDataSize(event.Data) > worlds.MaxAttrSetDataBytes {
			return worlds.CheckAttrSet(nil, event.Data)
		}
	}
	return nil
}

// checkRetention refuses, without Config.Scheduler, a hook token retained
// until more than maxSQSOnlyDelay ahead: the run's expiry delivery, which
// deletes the token, would be due beyond what SQS reaches.
func (w *World) checkRetention(until *time.Time) error {
	if w.scheduler != nil || until == nil || until.Sub(w.now()) <= maxSQSOnlyDelay {
		return nil
	}
	return fmt.Errorf("%w: hook token retention: %w", worlds.ErrEventInvalid, errDueBeyondSQS)
}

// correlated reports whether an event of eventType belongs to the step,
// hook, wait, or rate limit or lock call its correlation ID names.
func correlated(eventType worlds.EventType) bool {
	switch eventType {
	case worlds.EventTypeStepCreated, worlds.EventTypeStepStarted, worlds.EventTypeStepCompleted, worlds.EventTypeStepFailed, worlds.EventTypeStepRetrying,
		worlds.EventTypeHookCreated, worlds.EventTypeHookReceived, worlds.EventTypeHookDisposed,
		worlds.EventTypeWaitCreated, worlds.EventTypeWaitCompleted,
		worlds.EventTypeRateCreated, worlds.EventTypeRateAcquired, worlds.EventTypeRateFailed,
		worlds.EventTypeLockCreated, worlds.EventTypeLockAcquired, worlds.EventTypeLockReleased, worlds.EventTypeLockFailed:
		return true
	}
	return false
}

// isLockEvent reports whether eventType is a lock call's.
func isLockEvent(eventType worlds.EventType) bool {
	switch eventType {
	case worlds.EventTypeLockCreated, worlds.EventTypeLockAcquired, worlds.EventTypeLockReleased, worlds.EventTypeLockFailed:
		return true
	}
	return false
}

// updateExpression builds "SET #a = :a, ... REMOVE #b" from attribute
// values. Values whose name starts with ':' are passed through as
// expression values only.
func updateExpression(set map[string]ddb.AttributeValue, remove []string) (string, map[string]string, map[string]ddb.AttributeValue) {
	names := map[string]string{}
	values := map[string]ddb.AttributeValue{}
	var assignments []string
	index := 0
	for _, name := range sortedKeys(set) {
		if strings.HasPrefix(name, ":") {
			values[name] = set[name]
			continue
		}
		placeholder := fmt.Sprintf("a%d", index)
		index++
		names["#"+placeholder] = name
		values[":"+placeholder] = set[name]
		assignments = append(assignments, "#"+placeholder+" = :"+placeholder)
	}
	expression := "SET " + strings.Join(assignments, ", ")
	if len(remove) > 0 {
		removals := make([]string, len(remove))
		for i, name := range remove {
			placeholder := fmt.Sprintf("r%d", i)
			names["#"+placeholder] = name
			removals[i] = "#" + placeholder
		}
		expression += " REMOVE " + strings.Join(removals, ", ")
	}
	return expression, names, values
}

func sortedKeys[V any](values map[string]V) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}
