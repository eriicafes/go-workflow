package awsworld

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"time"

	awsv2 "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/eriicafes/go-workflow/worlds"
)

// runView is the META item of a run partition. Its Run holds no payloads,
// which its events hold.
type runView struct {
	worlds.Run
	eventCount       int
	seqInBand        int
	startedEventID   worlds.EventID
	cancelledEventID worlds.EventID
	resultEventID    worlds.EventID
}

// stepView is a STEP# item. Its Step holds no payloads, which the events
// named by createdEventID, resultEventID, and errorEventID hold.
type stepView struct {
	worlds.Step
	createdEventID worlds.EventID
	resultEventID  worlds.EventID
	errorEventID   worlds.EventID
}

// tokenView is a TOKEN# item. It holds the hook owning a token and, once the
// hook completed with retention, when ownership lapses.
type tokenView struct {
	hookID      worlds.HookID
	runID       worlds.RunID
	retainUntil *time.Time
}

func (t *tokenView) expired(now time.Time) bool {
	return t != nil && t.retainUntil != nil && !t.retainUntil.After(now)
}

// indexQuery selects one partition of the list or list_group index,
// optionally bounded by creation time.
type indexQuery struct {
	index     string
	partition string
	from, to  string
	status    []worlds.Status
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

func indexSortKey(createdAt time.Time, id string) string { return stamp(createdAt) + "#" + id }

func runItem(view runView) map[string]ddb.AttributeValue {
	run := view.Run
	attributes := make(map[string]ddb.AttributeValue, len(run.Attributes))
	for name, value := range run.Attributes {
		attributes[name] = avs(value)
	}
	item := merge(runKey(string(run.RunID)), map[string]ddb.AttributeValue{
		"runId":         avs(string(run.RunID)),
		"workflowName":  avs(run.WorkflowName),
		"status":        avs(string(run.Status)),
		"attributes":    &ddb.AttributeValueMemberM{Value: attributes},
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
	setString(item, "startedEventId", string(view.startedEventID))
	setString(item, "cancelledEventId", string(view.cancelledEventID))
	setString(item, "resultEventId", string(view.resultEventID))
	if run.StartHook != nil {
		encoded, _ := json.Marshal(run.StartHook)
		item["startHook"] = avs(string(encoded))
	}
	return item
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
		eventCount:       int(readInt(item, "eventCount")),
		seqInBand:        int(readInt(item, "inBandCount")),
		startedEventID:   worlds.EventID(read(item, "startedEventId")),
		cancelledEventID: worlds.EventID(read(item, "cancelledEventId")),
		resultEventID:    worlds.EventID(read(item, "resultEventId")),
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
	for _, name := range []string{"resultEventId", "startedAt", "completedAt", "startedEventId", "cancelledEventId"} {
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

// disposalItem replaces a disposed hook's HOOK# item. The item keeps only
// what refuses the hook's later deliveries and its disposal's event ID, and is
// in no index.
func disposalItem(id worlds.HookID, disposal hookDisposal) map[string]ddb.AttributeValue {
	item := merge(hookKey(string(id)), map[string]ddb.AttributeValue{
		"runId":           avs(string(disposal.runID)),
		"disposedEventId": avs(string(disposal.eventID)),
	})
	if by := disposal.forcedBy; by != nil {
		item["forceClaimed"] = &ddb.AttributeValueMemberBOOL{Value: true}
		item["forceClaimedByRunId"], item["forceClaimedByHookId"] = avs(string(by.RunID)), avs(string(by.HookID))
	}
	return item
}

// isDisposal reports that a HOOK# item records a disposed hook.
func isDisposal(item map[string]ddb.AttributeValue) bool {
	return read(item, "disposedEventId") != ""
}

func disposalFromItem(item map[string]ddb.AttributeValue) *hookDisposal {
	disposal := &hookDisposal{runID: worlds.RunID(read(item, "runId")), eventID: worlds.EventID(read(item, "disposedEventId"))}
	if value, ok := item["forceClaimed"].(*ddb.AttributeValueMemberBOOL); ok && value.Value {
		disposal.forcedBy = &worlds.HookClaimedFrom{RunID: worlds.RunID(read(item, "forceClaimedByRunId")), HookID: worlds.HookID(read(item, "forceClaimedByHookId"))}
	}
	return disposal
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

func tokenItem(token string, view tokenView) map[string]ddb.AttributeValue {
	item := merge(tokenKey(token), map[string]ddb.AttributeValue{
		"hookId": avs(string(view.hookID)),
		"runId":  avs(string(view.runID)),
	})
	setTime(item, "tokenRetentionUntil", view.retainUntil)
	return item
}

func tokenFromItem(item map[string]ddb.AttributeValue) *tokenView {
	return &tokenView{hookID: worlds.HookID(read(item, "hookId")), runID: worlds.RunID(read(item, "runId")), retainUntil: readTimePtr(item, "tokenRetentionUntil")}
}

// tokenCondition requires a token item to still be in the state seen when it
// was read, so concurrent claims of one token have exactly one winner.
func tokenCondition(seen *tokenView) (string, map[string]ddb.AttributeValue) {
	if seen == nil {
		return "attribute_not_exists(pk)", nil
	}
	values := map[string]ddb.AttributeValue{":seenHook": avs(string(seen.hookID))}
	if seen.retainUntil == nil {
		return "hookId = :seenHook AND attribute_not_exists(tokenRetentionUntil)", values
	}
	values[":seenRetain"] = avs(stamp(*seen.retainUntil))
	return "hookId = :seenHook AND tokenRetentionUntil = :seenRetain", values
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
		return nil, fmt.Errorf("workflow/aws: invalid cursor %q", cursor)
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
