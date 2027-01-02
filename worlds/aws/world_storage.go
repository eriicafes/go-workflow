package awsworld

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	awsv2 "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

const (
	terminalPollMin = 50 * time.Millisecond
	terminalPollMax = 500 * time.Millisecond
)

// The run, step, and hook items hold no payloads. The event log is their only
// copy: each item names the events that recorded its payloads, and reads take
// them from those events with worlds.EventPayload.
//
// A run's input is its run_created event, slot 1, and resultEventId names its
// run_completed or run_failed event. A step's createdEventId names its
// step_created event, or the step_started that created an inline step, and
// resultEventId its step_completed, and errorEventId its latest step_failed
// or step_retrying event. A hook's createdEventId names its
// hook_created event in the hook's run.

// runInputEventID is the run_created event, which holds a run's input.
var runInputEventID = worlds.EventIDForSlot(1)

func (w *World) RunsGet(ctx context.Context, input worlds.RunsGetInput) (worlds.Run, error) {
	if err := ctx.Err(); err != nil {
		return worlds.Run{}, err
	}
	item, found, err := w.item(ctx, runKey(string(input.RunID)))
	if err != nil {
		return worlds.Run{}, err
	}
	if !found {
		return worlds.Run{}, &worlds.RunNotFoundError{RunID: input.RunID}
	}
	runs, err := w.resolveRuns(ctx, []runView{runFromItem(item)}, input.ResolveData)
	if err != nil {
		return worlds.Run{}, err
	}
	return runs[0], nil
}

// RunsGetMany reads the runs, and then the events that hold their payloads, in
// batches of consistent reads. The batches are not one snapshot.
func (w *World) RunsGetMany(ctx context.Context, input worlds.RunsGetManyInput) ([]*worlds.Run, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	keys := make([]map[string]ddb.AttributeValue, len(input.RunIDs))
	for index, id := range input.RunIDs {
		keys[index] = runKey(string(id))
	}
	items, err := w.items(ctx, keys...)
	if err != nil {
		return nil, err
	}
	var views []runView
	var positions []int
	for index, key := range keys {
		if item, found := items[itemID(key)]; found {
			views = append(views, runFromItem(item))
			positions = append(positions, index)
		}
	}
	found, err := w.resolveRuns(ctx, views, input.ResolveData)
	if err != nil {
		return nil, err
	}
	runs := make([]*worlds.Run, len(input.RunIDs))
	for index, position := range positions {
		runs[position] = &found[index]
	}
	return runs, nil
}

// RunsList reads a global secondary index, which is eventually consistent. A
// run created a moment ago may be missing from the result. The runs it returns
// are read consistently.
func (w *World) RunsList(ctx context.Context, input worlds.RunsListInput) (worlds.PaginatedResponse[worlds.Run], error) {
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderDescending, 200)
	// An empty, non-nil status filter matches no runs. A nil one matches
	// every status.
	if input.Status != nil && len(input.Status) == 0 {
		return worlds.PaginatedResponse[worlds.Run]{Data: []worlds.Run{}}, nil
	}
	if err := ctx.Err(); err != nil {
		return worlds.PaginatedResponse[worlds.Run]{}, err
	}
	items, cursor, more, err := w.indexPage(ctx, runsIndex(input.WorkflowName, input.Status), input.Pagination, nil)
	if err != nil {
		return worlds.PaginatedResponse[worlds.Run]{}, err
	}
	views := make([]runView, len(items))
	for index, item := range items {
		views[index] = runFromItem(item)
	}
	runs, err := w.resolveRuns(ctx, views, input.ResolveData)
	if err != nil {
		return worlds.PaginatedResponse[worlds.Run]{}, err
	}
	return worlds.PaginatedResponse[worlds.Run]{Data: runs, Cursor: cursor, HasMore: more}, nil
}

func (w *World) RunsWaitForTerminalStatus(ctx context.Context, input worlds.RunsWaitForTerminalStatusInput) (worlds.Run, error) {
	// Poll the run with backoff from 50ms to 500ms.
	deadline := time.Now().Add(input.Timeout)
	delay := terminalPollMin
	for {
		run, err := w.RunsGet(ctx, worlds.RunsGetInput{RunID: input.RunID, ResolveData: input.ResolveData})
		if err != nil || run.Status.Terminal() || input.Timeout <= 0 {
			return run, err
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return run, nil
		}
		if err := sleep(ctx, min(delay, remaining)); err != nil {
			return worlds.Run{}, err
		}
		delay = min(delay*2, terminalPollMax)
	}
}

// RunsSetAttributes updates the run's META item, conditioned on the version
// it read, and appends no event, as the Workflow SDK's Worlds do. A write
// that loses a race is made again from a fresh read.
func (w *World) RunsSetAttributes(ctx context.Context, input worlds.RunsSetAttributesInput) (worlds.RunsSetAttributesResult, error) {
	for attempt := 1; ; attempt++ {
		item, found, err := w.item(ctx, runKey(string(input.RunID)))
		if err != nil {
			return worlds.RunsSetAttributesResult{}, err
		}
		if !found {
			return worlds.RunsSetAttributesResult{}, &worlds.RunNotFoundError{RunID: input.RunID}
		}
		attributes, err := runtime.ChangeAttributes(runFromItem(item).Attributes, input)
		if err != nil {
			return worlds.RunsSetAttributesResult{}, err
		}
		_, err = w.dynamo.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName:                awsv2.String(w.config.TableName),
			Key:                      runKey(string(input.RunID)),
			UpdateExpression:         awsv2.String("SET #attributes = :attributes, updatedAt = :updatedAt, version = :version"),
			ConditionExpression:      awsv2.String("version = :readVersion"),
			ExpressionAttributeNames: map[string]string{"#attributes": "attributes"},
			ExpressionAttributeValues: map[string]ddb.AttributeValue{
				":attributes":  attributesValue(attributes),
				":updatedAt":   avs(stamp(w.now())),
				":version":     avn(rand.Int64()),
				":readVersion": item["version"],
			},
		})
		if err == nil {
			return worlds.RunsSetAttributesResult{Attributes: attributes}, nil
		}
		if !conditional(err) || attempt == maxAppendAttempts {
			return worlds.RunsSetAttributesResult{}, err
		}
		if err := sleep(ctx, backoff(attempt, 5*time.Millisecond, 250*time.Millisecond)); err != nil {
			return worlds.RunsSetAttributesResult{}, err
		}
	}
}

// RunsDeleteDataMany deletes the data of each run as the native core decides
// it, in a transaction per run, so a failure leaves the other runs of the
// request deleted.
func (w *World) RunsDeleteDataMany(ctx context.Context, input worlds.RunsDeleteDataManyInput) (worlds.RunsDeleteDataManyResult, error) {
	return runtime.DeleteRunsData(ctx, w, input)
}

func (w *World) StepsGet(ctx context.Context, input worlds.StepsGetInput) (worlds.Step, error) {
	if err := ctx.Err(); err != nil {
		return worlds.Step{}, err
	}
	key, run := stepKey(string(input.RunID), string(input.StepID)), runKey(string(input.RunID))
	items, err := w.items(ctx, key, run)
	if err != nil {
		return worlds.Step{}, err
	}
	if items[itemID(run)][pendingViews] != nil {
		if err := w.writeViews(ctx, input.RunID); err != nil {
			return worlds.Step{}, err
		}
		if items, err = w.items(ctx, key); err != nil {
			return worlds.Step{}, err
		}
	}
	item := items[itemID(key)]
	if item == nil {
		return worlds.Step{}, worlds.ErrStepNotFound
	}
	steps, err := w.resolveSteps(ctx, []stepView{stepFromItem(item)}, input.ResolveData)
	if err != nil {
		return worlds.Step{}, err
	}
	return steps[0], nil
}

func (w *World) StepsList(ctx context.Context, input worlds.StepsListInput) (worlds.PaginatedResponse[worlds.Step], error) {
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderDescending, 20)
	// Read the run's STEP# items, order them by creation time, and read the
	// payloads of the requested page only.
	if err := ctx.Err(); err != nil {
		return worlds.PaginatedResponse[worlds.Step]{}, err
	}
	if err := w.writeViews(ctx, input.RunID); err != nil {
		return worlds.PaginatedResponse[worlds.Step]{}, err
	}
	var views []stepView
	err := w.query(ctx, &dynamodb.QueryInput{
		KeyConditionExpression:    awsv2.String("pk = :pk AND begins_with(sk, :prefix)"),
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":pk": avs(runPartitionKey(string(input.RunID))), ":prefix": avs("STEP#")},
		ConsistentRead:            awsv2.Bool(true),
	}, func(item map[string]ddb.AttributeValue) bool {
		views = append(views, stepFromItem(item))
		return true
	})
	if err != nil {
		return worlds.PaginatedResponse[worlds.Step]{}, err
	}
	sortKey := func(view stepView) string { return indexSortKey(view.CreatedAt, string(view.StepID)) }
	sort.Slice(views, func(i, j int) bool { return sortKey(views[i]) < sortKey(views[j]) })
	page, err := sortedPage(views, sortKey, input.Pagination)
	if err != nil {
		return worlds.PaginatedResponse[worlds.Step]{}, err
	}
	steps, err := w.resolveSteps(ctx, page.Data, input.ResolveData)
	if err != nil {
		return worlds.PaginatedResponse[worlds.Step]{}, err
	}
	return worlds.PaginatedResponse[worlds.Step]{Data: steps, Cursor: page.Cursor, HasMore: page.HasMore}, nil
}

// EventsCreateRun creates the run input describes, as the native core
// decides it. A run without a SpecVersion is created at the newest one the
// World's capabilities allow, so its calls can use them.
func (w *World) EventsCreateRun(ctx context.Context, input worlds.EventsCreateRunInput) (worlds.EventResult, error) {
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
func (w *World) EventsCreate(ctx context.Context, input worlds.EventsCreateInput) (worlds.EventResult, error) {
	if err := w.checkRequest(input.RunID, input.Event); err != nil {
		return worlds.EventResult{}, err
	}
	return runtime.CreateEvent(ctx, w, input)
}

// EventsCreateBatch appends input's events as the native core decides
// them, in one transaction.
func (w *World) EventsCreateBatch(ctx context.Context, input worlds.EventsCreateBatchInput) (worlds.EventBatchResult, error) {
	for _, event := range input.Events {
		if err := w.checkRequest(input.RunID, event); err != nil {
			return worlds.EventBatchResult{}, err
		}
	}
	return runtime.CreateEventBatch(ctx, w, input)
}

func (w *World) EventsGet(ctx context.Context, input worlds.EventsGetInput) (worlds.Event, error) {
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
func (w *World) EventsList(ctx context.Context, input worlds.EventsListInput) (worlds.EventsListResponse, error) {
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

func (w *World) EventsListByCorrelationID(ctx context.Context, input worlds.EventsListByCorrelationIDInput) (worlds.PaginatedResponse[worlds.Event], error) {
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderAscending, 20)
	return w.eventsPage(ctx, input.RunID, input.CorrelationID, input.Pagination, input.ResolveData)
}

func (w *World) HooksGet(ctx context.Context, input worlds.HooksGetInput) (worlds.Hook, error) {
	if err := ctx.Err(); err != nil {
		return worlds.Hook{}, err
	}
	item, found, err := w.item(ctx, hookKey(string(input.HookID)))
	if err != nil {
		return worlds.Hook{}, err
	}
	if !found {
		return worlds.Hook{}, &worlds.HookNotFoundError{Token: string(input.HookID)}
	}
	live, err := w.liveHooks(ctx, []map[string]ddb.AttributeValue{item})
	if err != nil {
		return worlds.Hook{}, err
	}
	if len(live) == 0 {
		return worlds.Hook{}, &worlds.HookNotFoundError{Token: string(input.HookID)}
	}
	hooks, err := w.resolveHooks(ctx, live, input.ResolveData)
	if err != nil {
		return worlds.Hook{}, err
	}
	return hooks[0], nil
}

func (w *World) HooksGetByToken(ctx context.Context, input worlds.HooksGetByTokenInput) (worlds.Hook, error) {
	// A token whose hook's retention lapsed after its run ended is
	// unclaimed, though the World may not have deleted its item yet.
	if err := ctx.Err(); err != nil {
		return worlds.Hook{}, err
	}
	item, found, err := w.item(ctx, tokenKey(input.Token))
	if err != nil {
		return worlds.Hook{}, err
	}
	if !found {
		return worlds.Hook{}, &worlds.HookNotFoundError{Token: input.Token}
	}
	item, found, err = w.item(ctx, hookKey(read(item, "hookId")))
	if err != nil {
		return worlds.Hook{}, err
	}
	if !found {
		return worlds.Hook{}, &worlds.HookNotFoundError{Token: input.Token}
	}
	live, err := w.liveHooks(ctx, []map[string]ddb.AttributeValue{item})
	if err != nil {
		return worlds.Hook{}, err
	}
	if len(live) == 0 {
		return worlds.Hook{}, &worlds.HookNotFoundError{Token: input.Token}
	}
	hooks, err := w.resolveHooks(ctx, live, input.ResolveData)
	if err != nil {
		return worlds.Hook{}, err
	}
	return hooks[0], nil
}

// HooksList reads a global secondary index, which is eventually consistent. A
// hook created a moment ago may be missing from the result. The hooks it
// returns are read consistently.
func (w *World) HooksList(ctx context.Context, input worlds.HooksListInput) (worlds.PaginatedResponse[worlds.Hook], error) {
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderAscending, 20)
	if err := ctx.Err(); err != nil {
		return worlds.PaginatedResponse[worlds.Hook]{}, err
	}
	query := indexQuery{index: listIndex, partition: "HOOKS"}
	if input.RunID != "" {
		query = indexQuery{index: listGroupIndex, partition: "HOOKS#" + string(input.RunID)}
	}
	items, cursor, more, err := w.indexPage(ctx, query, input.Pagination, nil)
	if err != nil {
		return worlds.PaginatedResponse[worlds.Hook]{}, err
	}
	if items, err = w.liveHooks(ctx, items); err != nil {
		return worlds.PaginatedResponse[worlds.Hook]{}, err
	}
	hooks, err := w.resolveHooks(ctx, items, input.ResolveData)
	if err != nil {
		return worlds.PaginatedResponse[worlds.Hook]{}, err
	}
	return worlds.PaginatedResponse[worlds.Hook]{Data: hooks, Cursor: cursor, HasMore: more}, nil
}

// indexPage lists base items through an index. The indexes project only
// keys and status, so matching keys are read back from the table with
// consistent reads, and status is checked again on the fresh item. Pages are
// filled across DynamoDB pages until Limit matches are found.
func (w *World) indexPage(ctx context.Context, query indexQuery, pagination worlds.PaginationOptions, match func(map[string]ddb.AttributeValue) bool) ([]map[string]ddb.AttributeValue, string, bool, error) {
	start, err := cursorKey(pagination.Cursor)
	if err != nil {
		return nil, "", false, err
	}
	pk, sk := query.index+"_pk", query.index+"_sk"
	names := map[string]string{"#pk": pk}
	values := map[string]ddb.AttributeValue{":pk": avs(query.partition)}
	condition := "#pk = :pk"
	switch {
	case query.from != "" && query.to != "":
		condition += " AND #sk BETWEEN :from AND :to"
		values[":from"], values[":to"] = avs(query.from), avs(query.to)
	case query.from != "":
		condition += " AND #sk >= :from"
		values[":from"] = avs(query.from)
	case query.to != "":
		condition += " AND #sk <= :to"
		values[":to"] = avs(query.to)
	}
	if strings.Contains(condition, "#sk") {
		names["#sk"] = sk
	}
	input := &dynamodb.QueryInput{
		TableName:                 awsv2.String(w.config.TableName),
		IndexName:                 awsv2.String(query.index),
		KeyConditionExpression:    awsv2.String(condition),
		ExpressionAttributeNames:  names,
		ExpressionAttributeValues: values,
		ScanIndexForward:          awsv2.Bool(pagination.SortOrder != worlds.SortOrderDescending),
		ExclusiveStartKey:         start,
	}
	if pagination.Limit > 0 {
		input.Limit = awsv2.Int32(int32(min(pagination.Limit+1, 1000)))
	}
	if len(query.status) > 0 {
		placeholders := make([]string, len(query.status))
		for index, status := range query.status {
			placeholders[index] = fmt.Sprintf(":status%d", index)
			values[placeholders[index]] = avs(string(status))
		}
		names["#status"] = "status"
		input.FilterExpression = awsv2.String("#status IN (" + strings.Join(placeholders, ", ") + ")")
	}
	limit := pagination.Limit
	var result []map[string]ddb.AttributeValue
	for {
		page, err := w.dynamo.Query(ctx, input)
		if err != nil {
			return nil, "", false, err
		}
		keys := make([]map[string]ddb.AttributeValue, len(page.Items))
		for index, item := range page.Items {
			keys[index] = key(read(item, "pk"), read(item, "sk"))
		}
		fresh, err := w.items(ctx, keys...)
		if err != nil {
			return nil, "", false, err
		}
		for _, key := range keys {
			item, ok := fresh[itemID(key)]
			if !ok || !statusMatches(item, query.status) || (match != nil && !match(item)) {
				continue
			}
			result = append(result, item)
		}
		if limit > 0 && len(result) > limit {
			cursor := keyCursor(result[limit-1], "pk", "sk", pk, sk)
			return result[:limit], cursor, true, nil
		}
		if len(page.LastEvaluatedKey) == 0 {
			return result, "", false, nil
		}
		input.ExclusiveStartKey = page.LastEvaluatedKey
	}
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
// World never appends.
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

// liveHooks returns the items of the hooks that still exist. A hook of a
// finished run whose token retention has lapsed is gone, though the World
// may not have deleted its item yet.
func (w *World) liveHooks(ctx context.Context, items []map[string]ddb.AttributeValue) ([]map[string]ddb.AttributeValue, error) {
	keys := make([]map[string]ddb.AttributeValue, 0, len(items))
	for _, item := range items {
		keys = append(keys, runKey(read(item, "runId")))
	}
	runs, err := w.items(ctx, keys...)
	if err != nil {
		return nil, err
	}
	now := w.now()
	live := make([]map[string]ddb.AttributeValue, 0, len(items))
	for _, item := range items {
		runItem, found := runs[itemID(runKey(read(item, "runId")))]
		if !found {
			continue
		}
		if runFromItem(runItem).Status.Terminal() {
			if until := readTimePtr(item, "tokenRetentionUntil"); until == nil || !until.After(now) {
				continue
			}
		}
		live = append(live, item)
	}
	return live, nil
}

// payloadEvents reads the events refs name with batched consistent reads.
// Refs without a valid event ID are skipped.
func (w *World) payloadEvents(ctx context.Context, refs []eventRef) (map[eventRef]worlds.Event, error) {
	keys := make([]map[string]ddb.AttributeValue, 0, len(refs))
	for _, ref := range refs {
		if slot, err := worlds.EventSlot(ref.eventID); err == nil {
			keys = append(keys, eventKey(string(ref.runID), slot))
		}
	}
	if len(keys) == 0 {
		return nil, nil
	}
	items, err := w.items(ctx, keys...)
	if err != nil {
		return nil, err
	}
	events := make(map[eventRef]worlds.Event, len(items))
	for _, item := range items {
		event := eventFromItem(item)
		events[eventRef{runID: event.RunID, eventID: event.EventID}] = event
	}
	return events, nil
}

// resolveRuns returns the runs of views with their input, output, and error
// read from their events. ResolveDataNone leaves out the input and output.
func (w *World) resolveRuns(ctx context.Context, views []runView, resolve worlds.ResolveData) ([]worlds.Run, error) {
	var refs []eventRef
	now := w.now()
	for _, view := range views {
		// A run's payloads are gone once its ExpiredAt has passed, even
		// before its expiry delivery deletes them.
		if worlds.RunDataExpired(view.Run, now) {
			continue
		}
		if resolve != worlds.ResolveDataNone {
			refs = append(refs, eventRef{view.RunID, runInputEventID})
		}
		if wantsResult(view.resultEventID, view.Status, resolve) {
			refs = append(refs, eventRef{view.RunID, view.resultEventID})
		}
	}
	events, err := w.payloadEvents(ctx, refs)
	if err != nil {
		return nil, err
	}
	runs := make([]worlds.Run, len(views))
	for index, view := range views {
		run := view.Run
		run.Input = nil
		if resolve != worlds.ResolveDataNone {
			run.Input = worlds.EventPayload(events[eventRef{run.RunID, runInputEventID}])
		}
		run.Output, run.Error = resultPayloads(events[eventRef{run.RunID, view.resultEventID}], resolve)
		runs[index] = run
	}
	return runs, nil
}

// resolveSteps returns the steps of views with their input, output, and error
// read from their events. ResolveDataNone leaves out the input and output.
func (w *World) resolveSteps(ctx context.Context, views []stepView, resolve worlds.ResolveData) ([]worlds.Step, error) {
	var refs []eventRef
	for _, view := range views {
		if resolve != worlds.ResolveDataNone {
			refs = append(refs, eventRef{view.RunID, view.createdEventID})
		}
		if view.resultEventID != "" && resolve != worlds.ResolveDataNone {
			refs = append(refs, eventRef{view.RunID, view.resultEventID})
		}
		if view.errorEventID != "" {
			refs = append(refs, eventRef{view.RunID, view.errorEventID})
		}
	}
	events, err := w.payloadEvents(ctx, refs)
	if err != nil {
		return nil, err
	}
	steps := make([]worlds.Step, len(views))
	for index, view := range views {
		step := view.Step
		step.Input = nil
		if resolve != worlds.ResolveDataNone {
			step.Input = worlds.EventPayload(events[eventRef{step.RunID, view.createdEventID}])
		}
		step.Output, _ = resultPayloads(events[eventRef{step.RunID, view.resultEventID}], resolve)
		_, step.Error = resultPayloads(events[eventRef{step.RunID, view.errorEventID}], resolve)
		steps[index] = step
	}
	return steps, nil
}

// resolveHooks decodes hook items and reads each hook's metadata from its
// hook_created event. ResolveDataNone leaves out the metadata.
func (w *World) resolveHooks(ctx context.Context, items []map[string]ddb.AttributeValue, resolve worlds.ResolveData) ([]worlds.Hook, error) {
	hooks := make([]worlds.Hook, len(items))
	created := make([]eventRef, len(items))
	for index, item := range items {
		hook, err := hookFromItem(item)
		if err != nil {
			return nil, err
		}
		hooks[index] = hook
		created[index] = eventRef{hook.RunID, worlds.EventID(read(item, "createdEventId"))}
	}
	if resolve == worlds.ResolveDataNone {
		return hooks, nil
	}
	events, err := w.payloadEvents(ctx, created)
	if err != nil {
		return nil, err
	}
	for index, hook := range hooks {
		event := events[created[index]]
		if hook.HookID == worlds.StartHookID(hook.RunID) {
			// A start hook's created event is its run's run_created.
			if start := worlds.RunStartHook(event.Data); start != nil {
				hooks[index].Metadata = start.Metadata
			}
			continue
		}
		hooks[index].Metadata = worlds.EventPayload(event)
	}
	return hooks, nil
}

// runView is the META item of a run partition. Its Run holds no payloads,
// which its events hold: the run's input is in run_created, and its output
// or error in the event resultEventID names. The item also holds the IDs of
// the run's hooks (hookIds), so the run's hooks are read without a query,
// and dataPurged, which only the deletion of the run's data sets, once its
// items are gone, so a write of the view leaves it.
type runView struct {
	worlds.Run
	eventCount    int
	seqInBand     int
	resultEventID worlds.EventID
	dataPurged    bool
}

// stepView is a STEP# item. Its Step holds no payloads, which the events
// named by createdEventID, resultEventID, and errorEventID hold.
type stepView struct {
	worlds.Step
	createdEventID worlds.EventID
	resultEventID  worlds.EventID
	errorEventID   worlds.EventID
}

// indexQuery selects one partition of the list or list_group index,
// optionally bounded by creation time.
type indexQuery struct {
	index     string
	partition string
	from, to  string
	status    []worlds.Status
}

// eventRef names one event of a run.
type eventRef struct {
	runID   worlds.RunID
	eventID worlds.EventID
}

func indexSortKey(createdAt time.Time, id string) string { return stamp(createdAt) + "#" + id }

func runItem(view runView) map[string]ddb.AttributeValue {
	run := view.Run
	item := merge(runKey(string(run.RunID)), map[string]ddb.AttributeValue{
		"runId":         avs(string(run.RunID)),
		"workflowName":  avs(run.WorkflowName),
		"status":        avs(string(run.Status)),
		"attributes":    attributesValue(run.Attributes),
		"createdAt":     avs(stamp(run.CreatedAt)),
		"updatedAt":     avs(stamp(run.UpdatedAt)),
		"eventCount":    avn(int64(view.eventCount)),
		"inBandCount":   avn(int64(view.seqInBand)),
		"specVersion":   avn(int64(run.SpecVersion)),
		"list_pk":       avs("RUNS"),
		"list_sk":       avs(indexSortKey(run.CreatedAt, string(run.RunID))),
		"list_group_pk": avs("RUNS#" + run.WorkflowName),
		"list_group_sk": avs(indexSortKey(run.CreatedAt, string(run.RunID))),
	})
	setTime(item, "startedAt", run.StartedAt)
	setTime(item, "completedAt", run.CompletedAt)
	setTime(item, "expiredAt", run.ExpiredAt)
	if len(run.ExecutionContext) > 0 {
		// It is valid JSON, decoded from or built for run_created.
		encoded, _ := json.Marshal(run.ExecutionContext)
		item["executionContext"] = avs(string(encoded))
	}
	setString(item, "deploymentId", run.DeploymentID)
	setString(item, "encryptionPublicKey", run.EncryptionPublicKey)
	setString(item, "errorCode", run.ErrorCode)
	setString(item, "resultEventId", string(view.resultEventID))
	if run.StartHook != nil {
		encoded, _ := json.Marshal(run.StartHook)
		item["startHook"] = avs(string(encoded))
	}
	return item
}

// attributesValue returns a run's attributes as its item holds them.
func attributesValue(attributes map[string]string) ddb.AttributeValue {
	values := make(map[string]ddb.AttributeValue, len(attributes))
	for name, value := range attributes {
		values[name] = avs(value)
	}
	return &ddb.AttributeValueMemberM{Value: values}
}

func runFromItem(item map[string]ddb.AttributeValue) runView {
	attributes := map[string]string{}
	if value, ok := item["attributes"].(*ddb.AttributeValueMemberM); ok {
		for name, value := range value.Value {
			attributes[name] = readAttr(value)
		}
	}
	var executionContext map[string]any
	if encoded := read(item, "executionContext"); encoded != "" {
		_ = json.Unmarshal([]byte(encoded), &executionContext)
	}
	var startHook *worlds.StartHook
	if encoded := read(item, "startHook"); encoded != "" {
		_ = json.Unmarshal([]byte(encoded), &startHook)
	}
	return runView{
		Run: worlds.Run{
			StartHook:           startHook,
			ExecutionContext:    executionContext,
			RunID:               worlds.RunID(read(item, "runId")),
			WorkflowName:        read(item, "workflowName"),
			Status:              worlds.Status(read(item, "status")),
			Attributes:          attributes,
			DeploymentID:        read(item, "deploymentId"),
			EncryptionPublicKey: read(item, "encryptionPublicKey"),
			ErrorCode:           read(item, "errorCode"),
			SpecVersion:         int(readInt(item, "specVersion")),
			CreatedAt:           readTime(item, "createdAt"),
			UpdatedAt:           readTime(item, "updatedAt"),
			StartedAt:           readTimePtr(item, "startedAt"),
			CompletedAt:         readTimePtr(item, "completedAt"),
			ExpiredAt:           readTimePtr(item, "expiredAt"),
		},
		eventCount:    int(readInt(item, "eventCount")),
		seqInBand:     int(readInt(item, "inBandCount")),
		resultEventID: worlds.EventID(read(item, "resultEventId")),
		dataPurged:    readBool(item, "dataPurged"),
	}
}

// runUpdate converts the new view into an update of the mutable META
// attributes. Keys and index keys never change after creation, so the update
// leaves them, and the indexes, untouched unless status changes.
func runUpdate(view runView) (set map[string]ddb.AttributeValue, remove []string) {
	item := runItem(view)
	for _, name := range []string{"pk", "sk", "runId", "workflowName", "deploymentId", "encryptionPublicKey", "executionContext", "specVersion", "createdAt", "list_pk", "list_sk", "list_group_pk", "list_group_sk"} {
		delete(item, name)
	}
	for _, name := range []string{"resultEventId", "startedAt", "completedAt", "errorCode"} {
		if _, ok := item[name]; !ok {
			remove = append(remove, name)
		}
	}
	return item, remove
}

func stepItem(view stepView) map[string]ddb.AttributeValue {
	step := view.Step
	item := merge(stepKey(string(step.RunID), string(step.StepID)), map[string]ddb.AttributeValue{
		"runId":       avs(string(step.RunID)),
		"stepId":      avs(string(step.StepID)),
		"stepName":    avs(step.StepName),
		"status":      avs(string(step.Status)),
		"attempt":     avn(int64(step.Attempt)),
		"createdAt":   avs(stamp(step.CreatedAt)),
		"updatedAt":   avs(stamp(step.UpdatedAt)),
		"specVersion": avn(int64(step.SpecVersion)),
	})
	setTime(item, "startedAt", step.StartedAt)
	setTime(item, "completedAt", step.CompletedAt)
	setTime(item, "retryAfter", step.RetryAfter)
	setString(item, "createdEventId", string(view.createdEventID))
	setString(item, "resultEventId", string(view.resultEventID))
	setString(item, "errorEventId", string(view.errorEventID))
	return item
}

func stepFromItem(item map[string]ddb.AttributeValue) stepView {
	return stepView{
		Step: worlds.Step{
			RunID:       worlds.RunID(read(item, "runId")),
			StepID:      worlds.StepID(read(item, "stepId")),
			StepName:    read(item, "stepName"),
			Status:      worlds.Status(read(item, "status")),
			Attempt:     int(readInt(item, "attempt")),
			CreatedAt:   readTime(item, "createdAt"),
			UpdatedAt:   readTime(item, "updatedAt"),
			StartedAt:   readTimePtr(item, "startedAt"),
			CompletedAt: readTimePtr(item, "completedAt"),
			RetryAfter:  readTimePtr(item, "retryAfter"),
			SpecVersion: int(readInt(item, "specVersion")),
		},
		createdEventID: worlds.EventID(read(item, "createdEventId")),
		resultEventID:  worlds.EventID(read(item, "resultEventId")),
		errorEventID:   worlds.EventID(read(item, "errorEventId")),
	}
}

// hookItem returns the HOOK# item of hook without its metadata, which its
// hook_created event holds. The writer adds createdEventId naming that event.
func hookItem(hook worlds.Hook) (map[string]ddb.AttributeValue, error) {
	item := merge(hookKey(string(hook.HookID)), map[string]ddb.AttributeValue{
		"runId":          avs(string(hook.RunID)),
		"hookId":         avs(string(hook.HookID)),
		"token":          avs(hook.Token),
		"workflowName":   avs(hook.ResumeContext.WorkflowName),
		"deploymentId":   avs(hook.ResumeContext.DeploymentID),
		"createdAt":      avs(stamp(hook.CreatedAt)),
		"specVersion":    avn(int64(hook.SpecVersion)),
		"runSpecVersion": avn(int64(hook.ResumeContext.RunSpecVersion)),
		"list_pk":        avs("HOOKS"),
		"list_sk":        avs(indexSortKey(hook.CreatedAt, string(hook.HookID))),
		"list_group_pk":  avs("HOOKS#" + string(hook.RunID)),
		"list_group_sk":  avs(indexSortKey(hook.CreatedAt, string(hook.HookID))),
	})
	setString(item, "encryptionPublicKey", hook.ResumeContext.EncryptionPublicKey)
	setString(item, "workflowCoreVersion", hook.ResumeContext.WorkflowCoreVersion)
	setString(item, "nodeVersion", hook.ResumeContext.NodeVersion)
	if len(hook.ResumeContext.TraceCarrier) > 0 {
		carrier, err := json.Marshal(hook.ResumeContext.TraceCarrier)
		if err != nil {
			return nil, err
		}
		item["traceCarrier"] = avs(string(carrier))
	}
	if hook.IsWebhook {
		item["isWebhook"] = &ddb.AttributeValueMemberBOOL{Value: true}
	}
	if hook.IsSystem {
		item["isSystem"] = &ddb.AttributeValueMemberBOOL{Value: true}
	}
	setTime(item, "tokenRetentionUntil", hook.TokenRetentionUntil)
	if hook.ClaimedFrom != nil {
		data, _ := json.Marshal(hook.ClaimedFrom)
		item["claimedFrom"] = avs(string(data))
	}
	return item, nil
}

func hookFromItem(item map[string]ddb.AttributeValue) (worlds.Hook, error) {
	hook := worlds.Hook{
		RunID:               worlds.RunID(read(item, "runId")),
		ResumeContext:       worlds.HookResumeContext{DeploymentID: read(item, "deploymentId"), WorkflowName: read(item, "workflowName"), EncryptionPublicKey: read(item, "encryptionPublicKey"), RunSpecVersion: int(readInt(item, "runSpecVersion")), WorkflowCoreVersion: read(item, "workflowCoreVersion"), NodeVersion: read(item, "nodeVersion")},
		SpecVersion:         int(readInt(item, "specVersion")),
		HookID:              worlds.HookID(read(item, "hookId")),
		Token:               read(item, "token"),
		CreatedAt:           readTime(item, "createdAt"),
		TokenRetentionUntil: readTimePtr(item, "tokenRetentionUntil"),
	}
	if data := read(item, "traceCarrier"); data != "" {
		if err := json.Unmarshal([]byte(data), &hook.ResumeContext.TraceCarrier); err != nil {
			return worlds.Hook{}, err
		}
	}
	if data := read(item, "claimedFrom"); data != "" {
		if err := json.Unmarshal([]byte(data), &hook.ClaimedFrom); err != nil {
			return worlds.Hook{}, err
		}
	}
	if value, ok := item["isWebhook"].(*ddb.AttributeValueMemberBOOL); ok {
		hook.IsWebhook = value.Value
	}
	if value, ok := item["isSystem"].(*ddb.AttributeValueMemberBOOL); ok {
		hook.IsSystem = value.Value
	}
	return hook, nil
}

func eventItem(event worlds.Event, slot uint64) map[string]ddb.AttributeValue {
	item := merge(eventKey(string(event.RunID), slot), map[string]ddb.AttributeValue{
		"runId":       avs(string(event.RunID)),
		"eventId":     avs(string(event.EventID)),
		"eventType":   avs(string(event.EventType)),
		"createdAt":   avs(stamp(event.CreatedAt)),
		"specVersion": avn(int64(event.SpecVersion)),
	})
	setString(item, "correlationId", event.CorrelationID)
	setString(item, "resumeId", event.ResumeID)
	setBytes(item, "data", event.Data)
	setTime(item, "occurredAt", event.OccurredAt)
	if event.ConsumedThrough != nil {
		item["consumedThrough"] = &ddb.AttributeValueMemberN{Value: strconv.FormatUint(*event.ConsumedThrough, 10)}
	}
	return item
}

func eventFromItem(item map[string]ddb.AttributeValue) worlds.Event {
	var consumedThrough *uint64
	if value, err := strconv.ParseUint(read(item, "consumedThrough"), 10, 64); err == nil {
		consumedThrough = &value
	}
	return worlds.Event{
		ConsumedThrough: consumedThrough,
		RunID:           worlds.RunID(read(item, "runId")),
		EventID:         worlds.EventID(read(item, "eventId")),
		EventType:       worlds.EventType(read(item, "eventType")),
		CorrelationID:   read(item, "correlationId"),
		Data:            readBytes(item, "data"),
		CreatedAt:       readTime(item, "createdAt"),
		SpecVersion:     int(readInt(item, "specVersion")),
		ResumeID:        read(item, "resumeId"),
		OccurredAt:      readTimePtr(item, "occurredAt"),
	}
}

// encodeCursor and decodeCursor carry a DynamoDB start key or a sort position
// as an opaque string.
func encodeCursor(values map[string]string) string {
	data, _ := json.Marshal(values)
	return base64.RawURLEncoding.EncodeToString(data)
}

func decodeCursor(cursor string) (map[string]string, error) {
	data, err := base64.RawURLEncoding.DecodeString(cursor)
	var values map[string]string
	if err == nil {
		err = json.Unmarshal(data, &values)
	}
	if err != nil {
		return nil, fmt.Errorf("%w: cursor %q", worlds.ErrInvalidArgument, cursor)
	}
	return values, nil
}

func keyCursor(item map[string]ddb.AttributeValue, names ...string) string {
	values := make(map[string]string, len(names))
	for _, name := range names {
		values[name] = read(item, name)
	}
	return encodeCursor(values)
}

func cursorKey(cursor string) (map[string]ddb.AttributeValue, error) {
	if cursor == "" {
		return nil, nil
	}
	values, err := decodeCursor(cursor)
	if err != nil {
		return nil, err
	}
	key := make(map[string]ddb.AttributeValue, len(values))
	for name, value := range values {
		key[name] = avs(value)
	}
	return key, nil
}

// sortedPage pages values already sorted ascending by sortKey. The cursor is
// the sort key of the last returned value, so pages stay stable while values
// are added.
func sortedPage[T any](values []T, sortKey func(T) string, pagination worlds.PaginationOptions) (worlds.PaginatedResponse[T], error) {
	if pagination.SortOrder == worlds.SortOrderDescending {
		slices.Reverse(values)
	}
	if pagination.Cursor != "" {
		position, err := decodeCursor(pagination.Cursor)
		if err != nil {
			return worlds.PaginatedResponse[T]{}, err
		}
		after := position["after"]
		start := len(values)
		for index, value := range values {
			key := sortKey(value)
			if (pagination.SortOrder == worlds.SortOrderDescending && key < after) || (pagination.SortOrder != worlds.SortOrderDescending && key > after) {
				start = index
				break
			}
		}
		values = values[start:]
	}
	result := worlds.PaginatedResponse[T]{Data: values}
	if pagination.Limit > 0 && len(values) > pagination.Limit {
		result.Data, result.HasMore = values[:pagination.Limit], true
	}
	// The last page's cursor resumes after it too.
	if len(result.Data) > 0 {
		result.Cursor = encodeCursor(map[string]string{"after": sortKey(result.Data[len(result.Data)-1])})
	}
	return result, nil
}

func statusMatches(item map[string]ddb.AttributeValue, statuses []worlds.Status) bool {
	if len(statuses) == 0 {
		return true
	}
	return slices.Contains(statuses, worlds.Status(read(item, "status")))
}

// backoff returns an exponentially growing delay with jitter.
func backoff(attempt int, base, limit time.Duration) time.Duration {
	delay := base << min(attempt, 16)
	if delay <= 0 || delay > limit {
		delay = limit
	}
	return delay/2 + rand.N(delay/2+1)
}

func sleep(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func runsIndex(workflowName string, status []worlds.Status) indexQuery {
	if workflowName != "" {
		return indexQuery{index: listGroupIndex, partition: "RUNS#" + workflowName, status: status}
	}
	return indexQuery{index: listIndex, partition: "RUNS", status: status}
}

// correlated reports whether an event of eventType belongs to the entity
// its correlation ID names.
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

// resultPayloads decodes a run or step result event into the output of a
// completion or the error of a failure or retry. ResolveDataNone leaves out
// the output.
func resultPayloads(event worlds.Event, resolve worlds.ResolveData) (output, failure []byte) {
	switch event.EventType {
	case worlds.EventTypeRunCompleted, worlds.EventTypeStepCompleted:
		if resolve != worlds.ResolveDataNone {
			return worlds.EventPayload(event), nil
		}
	case worlds.EventTypeRunFailed, worlds.EventTypeStepFailed, worlds.EventTypeStepRetrying:
		return nil, worlds.EventPayload(event)
	}
	return nil, nil
}

// wantsResult reports whether a read under resolve returns any payload of a
// result event. A completed run or step's result is only its output.
func wantsResult(resultEventID worlds.EventID, status worlds.Status, resolve worlds.ResolveData) bool {
	return resultEventID != "" && (resolve != worlds.ResolveDataNone || status != worlds.StatusCompleted)
}
