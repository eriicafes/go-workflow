package vercelworld

import (
	"encoding/json"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/oklog/ulid/v2"

	"github.com/eriicafes/go-workflow/worlds"
)

// The backend keeps an event as metadata it reads, in a fixed set of fields
// per event type, plus one opaque payload in the event type's payload field.
// go-workflow's events have the shape the backend reads, so the codec maps
// each field to the backend's: metadata fields to frame meta, and the
// payload, already encoded, to the frame body.

// payloadFields names the payload field of each event type that has one.
var payloadFields = map[worlds.EventType]string{
	worlds.EventTypeRunCreated:    "input",
	worlds.EventTypeRunStarted:    "input",
	worlds.EventTypeRunCompleted:  "output",
	worlds.EventTypeRunFailed:     "error",
	worlds.EventTypeStepCreated:   "input",
	worlds.EventTypeStepStarted:   "input",
	worlds.EventTypeStepCompleted: "result",
	worlds.EventTypeStepFailed:    "error",
	worlds.EventTypeStepRetrying:  "error",
	worlds.EventTypeHookCreated:   "metadata",
	worlds.EventTypeHookReceived:  "payload",
}

// wireEvent is an event as the backend returns it. Data is its eventData,
// with the payload field holding the payload bytes when it has one.
type wireEvent struct {
	RunID         string
	EventID       string
	EventType     string
	CorrelationID string
	Data          map[string]any
	CreatedAt     time.Time
	OccurredAt    *time.Time
	SpecVersion   int
	ResumeID      string
	// ConsumedThrough is the event's consumedThrough, which the backend
	// keeps in its eventData and may also return beside it.
	ConsumedThrough *uint64
}

// decodeWireEvent reads an event frame: meta is the event and body is the
// payload of its payload field.
func decodeWireEvent(meta map[string]any, body []byte) (wireEvent, error) {
	event := wireEventFromMap(meta)
	if event.EventType == "" || event.EventID == "" {
		return wireEvent{}, fmt.Errorf("workflow/vercel: event frame without type or ID: %v", meta)
	}
	if len(body) > 0 {
		field, ok := payloadFields[worlds.EventType(event.EventType)]
		if !ok {
			return wireEvent{}, fmt.Errorf("workflow/vercel: %s event cannot carry a payload", event.EventType)
		}
		if event.Data == nil {
			event.Data = map[string]any{}
		}
		event.Data[field] = body
	}
	return event, nil
}

// wireEventFromMap reads an event from a decoded CBOR map.
func wireEventFromMap(value map[string]any) wireEvent {
	event := wireEvent{
		RunID:         str(value, "runId"),
		EventID:       str(value, "eventId"),
		EventType:     str(value, "eventType"),
		CorrelationID: str(value, "correlationId"),
	}
	event.Data, _ = value["eventData"].(map[string]any)
	event.CreatedAt, _ = asTime(value["createdAt"])
	if occurred, ok := asTime(value["occurredAt"]); ok {
		event.OccurredAt = &occurred
	}
	event.SpecVersion, _ = asInt(value["specVersion"])
	event.ResumeID = str(value, "resumeId")
	// The backend keeps consumedThrough in the event's eventData, and the
	// World's Event carries it at the top level.
	through, ok := value["consumedThrough"]
	if !ok {
		through = event.Data["consumedThrough"]
	}
	if slot, ok := asInt(through); ok && slot >= 0 {
		consumed := uint64(slot)
		event.ConsumedThrough = &consumed
	}
	return event
}

// encodeEvent returns the frame meta and payload of a go-workflow event.
func encodeEvent(event worlds.EventsCreateRequest) (map[string]any, []byte, error) {
	meta := map[string]any{"eventType": string(event.EventType), "specVersion": worlds.EventSpecVersion(event.SpecVersion)}
	if event.CorrelationID != "" {
		meta["correlationId"] = event.CorrelationID
	}
	// How far the workflow had consumed the log when it consumed the event
	// ahead of its commit, which the backend stores with the event.
	if event.ConsumedThrough != nil {
		meta["consumedThrough"] = *event.ConsumedThrough
	}
	invalid := func(err error) error {
		return fmt.Errorf("%w: %s data: %v", worlds.ErrEventInvalid, event.EventType, err)
	}
	// decode reads the event's Data into value, leaving it zero when the
	// event has none.
	decode := func(value any) error {
		if len(event.Data) == 0 {
			return nil
		}
		if err := worlds.UnmarshalEventData(event.EventType, event.Data, value); err != nil {
			return invalid(err)
		}
		return nil
	}
	switch event.EventType {
	case worlds.EventTypeRunStarted:
		meta["executorSpecVersion"] = specVersion
		return meta, nil, nil
	case worlds.EventTypeRunCompleted:
		return meta, worlds.DecodeRunCompleted(event.Data), nil
	case worlds.EventTypeRunFailed:
		var data worlds.DataRunFailed
		if err := decode(&data); err != nil {
			return nil, nil, err
		}
		if data.ErrorCode != "" {
			meta["errorCode"] = data.ErrorCode
		}
		return meta, data.Error, nil
	case worlds.EventTypeWaitCompleted:
		var data worlds.DataWaitCompleted
		if err := decode(&data); err != nil {
			return nil, nil, err
		}
		if data.ResumeAt != nil {
			meta["resumeAt"] = data.ResumeAt.UTC()
		}
		return meta, nil, nil
	case worlds.EventTypeRunCancelled:
		var data worlds.DataRunCancelled
		if err := decode(&data); err != nil {
			return nil, nil, err
		}
		setString(meta, "cancelReason", data.CancelReason)
		return meta, nil, nil
	case worlds.EventTypeHookDisposed:
		var data worlds.DataHookDisposed
		if err := decode(&data); err != nil {
			return nil, nil, err
		}
		// The token the hook releases, when the writer names it.
		setString(meta, "hookToken", data.Token)
		return meta, nil, nil
	case worlds.EventTypeStepStarted:
		var data worlds.DataStepStarted
		if err := decode(&data); err != nil {
			return nil, nil, err
		}
		// The process that runs the attempt.
		meta["computeInstanceId"] = computeInstanceID()
		setString(meta, "stepName", data.StepName)
		setString(meta, "workflowName", data.WorkflowName)
		if data.Attempt > 0 {
			meta["attempt"] = data.Attempt
		}
		if data.Inline {
			meta["inline"] = true
		}
		return meta, data.Input, nil
	case worlds.EventTypeAttrSet:
		var data worlds.DataAttrSet
		if err := decode(&data); err != nil {
			return nil, nil, err
		}
		changes := make([]map[string]any, len(data.Changes))
		for index, change := range data.Changes {
			var value any
			if change.Value != nil {
				value = *change.Value
			}
			changes[index] = map[string]any{"key": change.Key, "value": value}
		}
		writer := map[string]any{"type": data.Writer.Type}
		if data.Writer.Type == worlds.AttributeWriterStep {
			writer["stepId"], writer["attempt"] = string(data.Writer.StepID), data.Writer.Attempt
		}
		meta["changes"], meta["writer"] = changes, writer
		if data.AllowReservedAttributes {
			meta["allowReservedAttributes"] = true
		}
		return meta, nil, nil
	case worlds.EventTypeStepCreated:
		var data worlds.DataStepCreated
		if err := decode(&data); err != nil {
			return nil, nil, err
		}
		meta["stepName"], meta["inline"] = data.StepName, data.Inline
		setString(meta, "workflowName", data.WorkflowName)
		setString(meta, "creatorMessageId", data.CreatorMessageID)
		return meta, data.Input, nil
	case worlds.EventTypeStepCompleted, worlds.EventTypeStepFailed, worlds.EventTypeStepRetrying:
		var data worlds.DataStepResult
		if err := decode(&data); err != nil {
			return nil, nil, err
		}
		setString(meta, "stepName", data.StepName)
		setString(meta, "workflowName", data.WorkflowName)
		setString(meta, "creatorMessageId", data.CreatorMessageID)
		if data.Attempt > 0 {
			meta["attempt"] = data.Attempt
		}
		if data.RetryAfter != nil {
			meta["retryAfter"] = data.RetryAfter.UTC()
		}
		// Latency telemetry the backend takes for its metrics and does not
		// return.
		for key, value := range map[string]*int64{"ttfs": data.TTFS, "stso": data.STSO, "rsfs": data.RSFS, "finalSchedulingReplay": data.FinalSchedulingReplay} {
			if value != nil {
				meta[key] = *value
			}
		}
		if data.StepCount > 0 {
			meta["stepCount"] = data.StepCount
		}
		if data.EventCount > 0 {
			meta["eventCount"] = data.EventCount
		}
		if data.Optimizations != nil {
			meta["optimizations"] = data.Optimizations
		}
		if event.EventType == worlds.EventTypeStepCompleted {
			return meta, data.Result, nil
		}
		return meta, data.Error, nil
	case worlds.EventTypeHookCreated:
		var data worlds.DataHookCreated
		if err := decode(&data); err != nil {
			return nil, nil, err
		}
		meta["hookToken"] = data.Token
		// Sent whether true or false.
		meta["hookIsWebhook"] = data.IsWebhook
		if data.IsSystem {
			meta["hookIsSystem"] = true
		}
		if data.TokenRetentionUntil != nil {
			meta["hookTokenRetentionUntil"] = data.TokenRetentionUntil.UTC()
		}
		if data.Force {
			meta["hookForce"] = true
		}
		return meta, data.Metadata, nil
	case worlds.EventTypeHookReceived:
		var data worlds.DataHookReceived
		if err := decode(&data); err != nil {
			return nil, nil, err
		}
		setString(meta, "workflowName", data.WorkflowName)
		// The token the payload was sent to, when the writer names it.
		setString(meta, "hookToken", data.Token)
		return meta, data.Payload, nil
	case worlds.EventTypeWaitCreated:
		var data worlds.DataWaitCreated
		if err := decode(&data); err != nil {
			return nil, nil, err
		}
		if !data.ResumeAt.IsZero() {
			meta["resumeAt"] = data.ResumeAt.UTC()
		}
		setString(meta, "creatorMessageId", data.CreatorMessageID)
		return meta, nil, nil
	case worlds.EventTypeRateCreated:
		// A rate limit call rides under the rate names, since key, limit
		// and the rest are generic.
		var data worlds.DataRateCreated
		if err := decode(&data); err != nil {
			return nil, nil, err
		}
		meta["rateKey"], meta["rateLimit"], meta["ratePeriodMs"] = data.Key, data.Limit, data.PeriodMs
		if data.Burst != nil {
			meta["rateBurst"] = *data.Burst
		}
		if data.AllowReservedKey {
			meta["rateAllowReservedKey"] = true
		}
		if !data.ExpiresAt.IsZero() {
			meta["rateExpiresAt"] = data.ExpiresAt.UTC()
		}
		setString(meta, "creatorMessageId", data.CreatorMessageID)
		return meta, nil, nil
	case worlds.EventTypeRateAcquired:
		var data worlds.DataRateAcquired
		if err := decode(&data); err != nil {
			return nil, nil, err
		}
		if data.CreatedSlot != nil {
			meta["rateCreatedSlot"] = *data.CreatedSlot
		}
		return meta, nil, nil
	case worlds.EventTypeLockCreated:
		var data worlds.DataLockCreated
		if err := decode(&data); err != nil {
			return nil, nil, err
		}
		meta["lockKey"], meta["lockConcurrency"], meta["lockLeaseTtlMs"] = data.Key, data.Concurrency, data.LeaseTTLMs
		if data.LockTicks {
			meta["lockTicks"] = true
		}
		if data.AllowReservedKey {
			meta["lockAllowReservedKey"] = true
		}
		setString(meta, "creatorMessageId", data.CreatorMessageID)
		return meta, nil, nil
	case worlds.EventTypeLockAcquired:
		var data worlds.DataLockAcquired
		if err := decode(&data); err != nil {
			return nil, nil, err
		}
		// A claim names its lock_created, and marks lock ticks too: the
		// backend ORs them with the call's.
		if data.CreatedSlot != nil {
			meta["lockCreatedSlot"] = *data.CreatedSlot
			if data.LockTicks {
				meta["lockTicks"] = true
			}
		}
		return meta, nil, nil
	case worlds.EventTypeLockReleased:
		var data worlds.DataLockReleased
		if err := decode(&data); err != nil {
			return nil, nil, err
		}
		meta["lockFencingToken"] = data.FencingToken
		if data.AcquiredSlot != nil {
			meta["lockAcquiredSlot"] = *data.AcquiredSlot
		}
		return meta, nil, nil
	case worlds.EventTypeRateFailed, worlds.EventTypeLockFailed:
		// The backend decides these, so a write carries nothing of its own.
		return meta, nil, nil
	}
	return nil, nil, fmt.Errorf("%w: %s cannot be written", worlds.ErrEventInvalid, event.EventType)
}

// computeInstanceID identifies this process to the backend, which records
// on a step_started the instance that ran the attempt: cinst_ and a ULID made
// on first use, the same for every invocation the process handles.
var computeInstanceID = sync.OnceValue(func() string { return "cinst_" + ulid.Make().String() })

// setString sets meta[key] to value when value is not empty.
func setString(meta map[string]any, key, value string) {
	if value != "" {
		meta[key] = value
	}
}

// toEvent returns the go-workflow event of a backend event.
func toEvent(runID worlds.RunID, wire wireEvent, resolve worlds.EventsResolveData) (worlds.Event, error) {
	data, err := eventData(wire)
	if err != nil {
		return worlds.Event{}, fmt.Errorf("workflow/vercel: decode %s event %s: %w", wire.EventType, wire.EventID, err)
	}
	if wire.RunID != "" {
		runID = worlds.RunID(wire.RunID)
	}
	eventType := worlds.EventType(wire.EventType)
	return worlds.Event{
		RunID:           runID,
		EventID:         worlds.EventID(wire.EventID),
		EventType:       eventType,
		CorrelationID:   wire.CorrelationID,
		Data:            worlds.ResolveEventData(eventType, data, resolve),
		CreatedAt:       wire.CreatedAt,
		OccurredAt:      wire.OccurredAt,
		SpecVersion:     wire.SpecVersion,
		ResumeID:        wire.ResumeID,
		ConsumedThrough: wire.ConsumedThrough,
	}, nil
}

// eventData rebuilds the Data of a backend event, in the CBOR a World
// returns.
func eventData(wire wireEvent) ([]byte, error) {
	d := wire.Data
	// A payload that is not bytes is kept in payloadErr, which eventData
	// returns in place of the Data.
	var payloadErr error
	payload := func(field string) json.RawMessage {
		value, err := payloadBytes(d[field])
		if err != nil && payloadErr == nil {
			payloadErr = fmt.Errorf("%w: %s", err, field)
		}
		return value
	}
	data, err := eventDataFields(wire, payload)
	if payloadErr != nil {
		return nil, payloadErr
	}
	if err != nil {
		return nil, err
	}
	return worlds.EventDataFromJSON(worlds.EventType(wire.EventType), data)
}

// eventDataFields rebuilds the Data of a backend event, reading its payload
// fields with payload.
func eventDataFields(wire wireEvent, payload func(field string) json.RawMessage) ([]byte, error) {
	d := wire.Data
	switch worlds.EventType(wire.EventType) {
	case worlds.EventTypeRunCreated:
		executionContext, _ := d["executionContext"].(map[string]any)
		hook, err := startHook(d["startHook"])
		if err != nil {
			return nil, err
		}
		return json.Marshal(worlds.DataRunCreated{WorkflowName: str(d, "workflowName"), Input: payload("input"), Attributes: stringMap(d["attributes"]), DeploymentID: str(d, "deploymentId"), EncryptionPublicKey: str(d, "encryptionPublicKey"), ExecutionContext: executionContext, StartHook: hook, AllowReservedAttributes: d["allowReservedAttributes"] == true})
	case worlds.EventTypeRunCompleted:
		return json.Marshal(worlds.DataRunCompleted{Output: payload("output")})
	case worlds.EventTypeRunFailed:
		return json.Marshal(worlds.DataRunFailed{Error: payload("error"), ErrorCode: str(d, "errorCode")})
	case worlds.EventTypeAttrSet:
		allowReserved, _ := d["allowReservedAttributes"].(bool)
		return json.Marshal(worlds.DataAttrSet{Changes: attributeChanges(d["changes"]), Writer: attributeWriter(d["writer"]), AllowReservedAttributes: allowReserved})
	case worlds.EventTypeStepCreated:
		inline, _ := d["inline"].(bool)
		return json.Marshal(worlds.DataStepCreated{StepName: str(d, "stepName"), WorkflowName: str(d, "workflowName"), Input: payload("input"), Inline: inline, CreatorMessageID: str(d, "creatorMessageId")})
	case worlds.EventTypeStepStarted:
		attempt, _ := asInt(d["attempt"])
		inline, _ := d["inline"].(bool)
		return json.Marshal(worlds.DataStepStarted{StepName: str(d, "stepName"), Attempt: attempt, WorkflowName: str(d, "workflowName"), Input: payload("input"), Inline: inline})
	case worlds.EventTypeStepCompleted, worlds.EventTypeStepFailed, worlds.EventTypeStepRetrying:
		attempt, _ := asInt(d["attempt"])
		result := worlds.DataStepResult{StepName: str(d, "stepName"), WorkflowName: str(d, "workflowName"), Attempt: attempt, CreatorMessageID: str(d, "creatorMessageId")}
		if wire.EventType == string(worlds.EventTypeStepCompleted) {
			result.Result = payload("result")
		} else {
			result.Error = payload("error")
		}
		if value, ok := asTime(d["retryAfter"]); ok && wire.EventType == string(worlds.EventTypeStepRetrying) {
			result.RetryAfter = &value
		}
		// Latency telemetry, when the backend returns what it was sent.
		for key, field := range map[string]**int64{"ttfs": &result.TTFS, "stso": &result.STSO, "rsfs": &result.RSFS, "finalSchedulingReplay": &result.FinalSchedulingReplay} {
			if value, ok := asFloat(d[key]); ok {
				millis := int64(math.Round(value))
				*field = &millis
			}
		}
		result.StepCount, _ = asInt(d["stepCount"])
		result.EventCount, _ = asInt(d["eventCount"])
		if items, ok := d["optimizations"].([]any); ok {
			result.Optimizations = make([]string, 0, len(items))
			for _, item := range items {
				if name, ok := item.(string); ok {
					result.Optimizations = append(result.Optimizations, name)
				}
			}
		}
		return json.Marshal(result)
	case worlds.EventTypeHookCreated, worlds.EventTypeHookConflict:
		data := worlds.DataHookCreated{Token: str(d, "token"), Metadata: payload("metadata")}
		// Data without isWebhook is a webhook's.
		data.IsWebhook = true
		if value, ok := d["isWebhook"].(bool); ok {
			data.IsWebhook = value
		}
		data.IsSystem, _ = d["isSystem"].(bool)
		data.Force, _ = d["force"].(bool)
		if until, ok := asTime(d["tokenRetentionUntil"]); ok {
			data.TokenRetentionUntil = &until
		}
		if claim := hookClaim(d["forceClaimedFrom"]); claim != nil {
			data.ForceClaimedFrom = claim
		}
		if wire.EventType == string(worlds.EventTypeHookConflict) {
			data.ConflictingRunID = worlds.RunID(str(d, "conflictingRunId"))
			if token := str(d, "token"); token != "" {
				data.Token = token
			}
		}
		return json.Marshal(data)
	case worlds.EventTypeHookReceived:
		return json.Marshal(worlds.DataHookReceived{Payload: payload("payload"), WorkflowName: str(d, "workflowName"), Token: str(d, "token")})
	case worlds.EventTypeHookDisposed:
		claim, token := hookClaim(d["forceClaimedBy"]), str(d, "token")
		if claim == nil && token == "" {
			return nil, nil
		}
		return json.Marshal(worlds.DataHookDisposed{Token: token, ForceClaimedBy: claim})
	case worlds.EventTypeWaitCreated:
		resumeAt, ok := asTime(d["resumeAt"])
		if !ok {
			// Written without Data.
			return nil, nil
		}
		return json.Marshal(worlds.DataWaitCreated{ResumeAt: resumeAt, CreatorMessageID: str(d, "creatorMessageId")})
	case worlds.EventTypeWaitCompleted:
		resumeAt, ok := asTime(d["resumeAt"])
		if !ok {
			return nil, nil
		}
		return json.Marshal(worlds.DataWaitCompleted{ResumeAt: &resumeAt})
	case worlds.EventTypeRunCancelled:
		if reason := str(d, "cancelReason"); reason != "" {
			return json.Marshal(worlds.DataRunCancelled{CancelReason: reason})
		}
	case worlds.EventTypeRateCreated:
		return decidedData(d, &worlds.DataRateCreated{})
	case worlds.EventTypeRateAcquired:
		return decidedData(d, &worlds.DataRateAcquired{})
	case worlds.EventTypeRateFailed:
		return decidedData(d, &worlds.DataRateFailed{})
	case worlds.EventTypeLockCreated:
		return decidedData(d, &worlds.DataLockCreated{})
	case worlds.EventTypeLockAcquired:
		return decidedData(d, &worlds.DataLockAcquired{})
	case worlds.EventTypeLockReleased:
		return decidedData(d, &worlds.DataLockReleased{})
	case worlds.EventTypeLockFailed:
		return decidedData(d, &worlds.DataLockFailed{})
	}
	// run_started, a run_cancelled without a reason, and the backend's noop
	// slot fillers carry no Data.
	return nil, nil
}

// decidedTimeKeys are the times of rate limit and lock event data, which
// the backend may send as dates, ISO text or epoch milliseconds.
var decidedTimeKeys = map[string]bool{"expiresAt": true, "acquireAt": true, "retryAt": true, "heldAt": true, "leaseExpiresAt": true}

// decidedData returns the Data of a rate limit or lock event, whose eventData
// the backend returns under the names of the World's event data: the fields
// of data, a pointer to the event type's Data, read from d and written as
// JSON. Fields data does not have, consumedThrough among them, are dropped.
func decidedData(d map[string]any, data any) ([]byte, error) {
	if d == nil {
		return nil, nil
	}
	fields := make(map[string]any, len(d))
	for key, value := range d {
		if decidedTimeKeys[key] {
			if at, ok := asTime(value); ok {
				value = at
			}
		}
		fields[key] = value
	}
	encoded, err := json.Marshal(fields)
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(encoded, data); err != nil {
		return nil, err
	}
	return json.Marshal(data)
}

// asFloat reads a decoded CBOR or JSON number as a float.
func asFloat(value any) (float64, bool) {
	switch value := value.(type) {
	case float64:
		return value, true
	case float32:
		return float64(value), true
	case uint64:
		return float64(value), true
	case int64:
		return float64(value), true
	}
	return 0, false
}

func str(values map[string]any, key string) string {
	value, _ := values[key].(string)
	return value
}

func stringMap(value any) map[string]string {
	values, ok := value.(map[string]any)
	if !ok {
		return map[string]string{}
	}
	result := make(map[string]string, len(values))
	for key, value := range values {
		if text, ok := value.(string); ok {
			result[key] = text
		}
	}
	return result
}

func attributeChanges(value any) []worlds.AttributeChange {
	items, _ := value.([]any)
	changes := make([]worlds.AttributeChange, 0, len(items))
	for _, item := range items {
		values, ok := item.(map[string]any)
		if !ok {
			continue
		}
		change := worlds.AttributeChange{Key: str(values, "key")}
		if text, ok := values["value"].(string); ok {
			change.Value = &text
		}
		changes = append(changes, change)
	}
	return changes
}

func attributeWriter(value any) worlds.AttributeWriter {
	values, _ := value.(map[string]any)
	writer := worlds.AttributeWriter{Type: str(values, "type")}
	if writer.Type == "" {
		writer.Type = worlds.AttributeWriterWorkflow
	}
	writer.StepID = worlds.StepID(str(values, "stepId"))
	writer.Attempt, _ = asInt(values["attempt"])
	return writer
}

func hookClaim(value any) *worlds.HookClaimedFrom {
	values, ok := value.(map[string]any)
	if !ok || str(values, "runId") == "" {
		return nil
	}
	claim := &worlds.HookClaimedFrom{RunID: worlds.RunID(str(values, "runId")), HookID: worlds.HookID(str(values, "hookId")), WorkflowName: str(values, "workflowName"), DeploymentID: str(values, "deploymentId")}
	claim.RunSpecVersion, _ = asInt(values["runSpecVersion"])
	return claim
}

// startHook reads a run_created's startHook, or nil.
func startHook(value any) (*worlds.StartHook, error) {
	fields, ok := value.(map[string]any)
	if !ok || str(fields, "token") == "" {
		return nil, nil
	}
	hook := &worlds.StartHook{Token: str(fields, "token"), HookID: worlds.HookID(str(fields, "hookId"))}
	if until, ok := asTime(fields["tokenRetentionUntil"]); ok {
		hook.TokenRetentionUntil = &until
	}
	metadata, err := payloadBytes(fields["metadata"])
	if err != nil {
		return nil, fmt.Errorf("%w: startHook.metadata", err)
	}
	hook.Metadata = metadata
	return hook, nil
}
