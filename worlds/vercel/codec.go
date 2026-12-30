package vercelworld

import (
	"cmp"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	"github.com/oklog/ulid/v2"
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

// computeInstanceID identifies this process to the backend, which records
// on a step_started the instance that ran the attempt: cinst_ and a ULID made
// on first use, the same for every invocation the process handles.
var computeInstanceID = sync.OnceValue(func() string { return "cinst_" + ulid.Make().String() })

// decidedTimeKeys are the times of rate limit and lock event data, which
// the backend may send as dates, ISO text or epoch milliseconds.
var decidedTimeKeys = map[string]bool{"expiresAt": true, "acquireAt": true, "retryAt": true, "heldAt": true, "leaseExpiresAt": true}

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
		if err := protocol.Unmarshal(event.Data, value); err != nil {
			return invalid(err)
		}
		return nil
	}
	switch event.EventType {
	case worlds.EventTypeRunStarted:
		meta["executorSpecVersion"] = worlds.SpecVersionMaxSupported
		return meta, nil, nil
	case worlds.EventTypeRunCompleted:
		return meta, worlds.DecodeRunCompleted(event.Data), nil
	case worlds.EventTypeRunFailed:
		var data protocol.RunFailedData
		if err := decode(&data); err != nil {
			return nil, nil, err
		}
		if data.ErrorCode != "" {
			meta["errorCode"] = data.ErrorCode
		}
		return meta, data.Error, nil
	case worlds.EventTypeWaitCompleted:
		var data protocol.WaitCompletedData
		if err := decode(&data); err != nil {
			return nil, nil, err
		}
		if data.ResumeAt != nil {
			meta["resumeAt"] = utcTime(*data.ResumeAt)
		}
		return meta, nil, nil
	case worlds.EventTypeRunCancelled:
		var data protocol.RunCancelledData
		if err := decode(&data); err != nil {
			return nil, nil, err
		}
		setString(meta, "cancelReason", data.CancelReason)
		return meta, nil, nil
	case worlds.EventTypeHookDisposed:
		var data protocol.HookDisposedData
		if err := decode(&data); err != nil {
			return nil, nil, err
		}
		// The token the hook releases, when the writer names it.
		setString(meta, "hookToken", data.Token)
		return meta, nil, nil
	case worlds.EventTypeStepStarted:
		var data protocol.StepStartedData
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
		var data protocol.AttrSetData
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
			if data.Writer.StepID != nil {
				writer["stepId"] = string(*data.Writer.StepID)
			}
			if data.Writer.Attempt != nil {
				writer["attempt"] = *data.Writer.Attempt
			}
		}
		meta["changes"], meta["writer"] = changes, writer
		if data.AllowReservedAttributes {
			meta["allowReservedAttributes"] = true
		}
		return meta, nil, nil
	case worlds.EventTypeStepCreated:
		var data protocol.StepCreatedData
		if err := decode(&data); err != nil {
			return nil, nil, err
		}
		meta["stepName"], meta["inline"] = data.StepName, data.Inline
		setString(meta, "workflowName", data.WorkflowName)
		setString(meta, "creatorMessageId", data.CreatorMessageID)
		return meta, data.Input, nil
	case worlds.EventTypeStepCompleted, worlds.EventTypeStepFailed, worlds.EventTypeStepRetrying:
		var data protocol.StepResultData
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
			meta["retryAfter"] = utcTime(*data.RetryAfter)
		}
		// Latency telemetry the backend takes for its metrics and does not
		// return.
		for key, value := range map[string]*uint64{"ttfs": data.Ttfs, "stso": data.Stso, "rsfs": data.Rsfs, "finalSchedulingReplay": data.FinalSchedulingReplay} {
			if value != nil {
				meta[key] = *value
			}
		}
		if data.StepCount != nil {
			meta["stepCount"] = *data.StepCount
		}
		if data.EventCount != nil {
			meta["eventCount"] = *data.EventCount
		}
		if data.Optimizations != nil {
			meta["optimizations"] = data.Optimizations
		}
		if event.EventType == worlds.EventTypeStepCompleted {
			return meta, data.Result, nil
		}
		return meta, data.Error, nil
	case worlds.EventTypeHookCreated:
		var data protocol.HookCreatedData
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
			meta["hookTokenRetentionUntil"] = utcTime(*data.TokenRetentionUntil)
		}
		if data.Force {
			meta["hookForce"] = true
		}
		return meta, data.Metadata, nil
	case worlds.EventTypeHookReceived:
		var data protocol.HookReceivedData
		if err := decode(&data); err != nil {
			return nil, nil, err
		}
		setString(meta, "workflowName", data.WorkflowName)
		// The token the payload was sent to, when the writer names it.
		setString(meta, "hookToken", data.Token)
		return meta, data.Payload, nil
	case worlds.EventTypeWaitCreated:
		var data protocol.WaitCreatedData
		if err := decode(&data); err != nil {
			return nil, nil, err
		}
		if len(event.Data) > 0 {
			meta["resumeAt"] = utcTime(data.ResumeAt)
		}
		setString(meta, "creatorMessageId", data.CreatorMessageID)
		return meta, nil, nil
	case worlds.EventTypeRateCreated:
		// A rate limit call rides under the rate names, since key, limit
		// and the rest are generic.
		var data protocol.RateCreatedData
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
		if data.ExpiresAt != 0 {
			meta["rateExpiresAt"] = utcTime(data.ExpiresAt)
		}
		setString(meta, "creatorMessageId", data.CreatorMessageID)
		return meta, nil, nil
	case worlds.EventTypeRateAcquired:
		var data protocol.RateAcquiredData
		if err := decode(&data); err != nil {
			return nil, nil, err
		}
		if data.CreatedSlot != nil {
			meta["rateCreatedSlot"] = *data.CreatedSlot
		}
		return meta, nil, nil
	case worlds.EventTypeLockCreated:
		var data protocol.LockCreatedData
		if err := decode(&data); err != nil {
			return nil, nil, err
		}
		meta["lockKey"], meta["lockConcurrency"], meta["lockLeaseTtlMs"] = data.Key, data.Concurrency, data.LeaseTtlMs
		if data.LockTicks {
			meta["lockTicks"] = true
		}
		if data.AllowReservedKey {
			meta["lockAllowReservedKey"] = true
		}
		setString(meta, "creatorMessageId", data.CreatorMessageID)
		return meta, nil, nil
	case worlds.EventTypeLockAcquired:
		var data protocol.LockAcquiredData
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
		var data protocol.LockReleasedData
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
	payload := func(field string) []byte {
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
	return data, nil
}

// eventDataFields rebuilds the Data of a backend event, reading its payload
// fields with payload.
func eventDataFields(wire wireEvent, payload func(field string) []byte) ([]byte, error) {
	d := wire.Data
	switch worlds.EventType(wire.EventType) {
	case worlds.EventTypeRunCreated:
		executionContext, _ := d["executionContext"].(map[string]any)
		hook, err := startHook(d["startHook"])
		if err != nil {
			return nil, err
		}
		return protocol.Marshal(protocol.RunCreatedData{WorkflowName: str(d, "workflowName"), Input: payload("input"), Attributes: stringMap(d["attributes"]), DeploymentID: str(d, "deploymentId"), EncryptionPublicKey: str(d, "encryptionPublicKey"), ExecutionContext: executionContext, StartHook: hook, AllowReservedAttributes: d["allowReservedAttributes"] == true})
	case worlds.EventTypeRunCompleted:
		return protocol.Marshal(protocol.RunCompletedData{Output: payload("output")})
	case worlds.EventTypeRunFailed:
		return protocol.Marshal(protocol.RunFailedData{Error: payload("error"), ErrorCode: str(d, "errorCode")})
	case worlds.EventTypeAttrSet:
		allowReserved, _ := d["allowReservedAttributes"].(bool)
		return protocol.Marshal(protocol.AttrSetData{Changes: attributeChanges(d["changes"]), Writer: attributeWriter(d["writer"]), AllowReservedAttributes: allowReserved})
	case worlds.EventTypeStepCreated:
		inline, _ := d["inline"].(bool)
		return protocol.Marshal(protocol.StepCreatedData{StepName: str(d, "stepName"), WorkflowName: str(d, "workflowName"), Input: payload("input"), Inline: inline, CreatorMessageID: str(d, "creatorMessageId")})
	case worlds.EventTypeStepStarted:
		attempt, _ := asInt(d["attempt"])
		inline, _ := d["inline"].(bool)
		return protocol.Marshal(protocol.StepStartedData{StepName: str(d, "stepName"), Attempt: uint32(attempt), WorkflowName: str(d, "workflowName"), Input: payload("input"), Inline: inline})
	case worlds.EventTypeStepCompleted, worlds.EventTypeStepFailed, worlds.EventTypeStepRetrying:
		attempt, _ := asInt(d["attempt"])
		result := protocol.StepResultData{StepName: str(d, "stepName"), WorkflowName: str(d, "workflowName"), Attempt: uint32(attempt), CreatorMessageID: str(d, "creatorMessageId")}
		if wire.EventType == string(worlds.EventTypeStepCompleted) {
			result.Result = payload("result")
		} else {
			result.Error = payload("error")
		}
		if value, ok := asTimestamp(d["retryAfter"]); ok && wire.EventType == string(worlds.EventTypeStepRetrying) {
			result.RetryAfter = &value
		}
		// Latency telemetry, when the backend returns what it was sent.
		for key, field := range map[string]**uint64{"ttfs": &result.Ttfs, "stso": &result.Stso, "rsfs": &result.Rsfs, "finalSchedulingReplay": &result.FinalSchedulingReplay} {
			if value, ok := asFloat(d[key]); ok && value >= 0 {
				*field = new(uint64(math.Round(value)))
			}
		}
		for key, field := range map[string]**uint32{"stepCount": &result.StepCount, "eventCount": &result.EventCount} {
			if value, ok := asInt(d[key]); ok {
				*field = new(uint32(value))
			}
		}
		if items, ok := d["optimizations"].([]any); ok {
			result.Optimizations = make([]string, 0, len(items))
			for _, item := range items {
				if name, ok := item.(string); ok {
					result.Optimizations = append(result.Optimizations, name)
				}
			}
		}
		return protocol.Marshal(result)
	case worlds.EventTypeHookConflict:
		return protocol.Marshal(protocol.HookConflictData{Token: str(d, "token"), ConflictingRunID: protocol.RunID(str(d, "conflictingRunId"))})
	case worlds.EventTypeHookCreated:
		data := protocol.HookCreatedData{Token: str(d, "token"), Metadata: payload("metadata"), ForceClaimedFrom: hookClaim(d["forceClaimedFrom"])}
		// Data without isWebhook is a webhook's.
		data.IsWebhook = d["isWebhook"] != false
		data.IsSystem, _ = d["isSystem"].(bool)
		data.Force, _ = d["force"].(bool)
		if until, ok := asTimestamp(d["tokenRetentionUntil"]); ok {
			data.TokenRetentionUntil = &until
		}
		return protocol.Marshal(data)
	case worlds.EventTypeHookReceived:
		return protocol.Marshal(protocol.HookReceivedData{Payload: payload("payload"), WorkflowName: str(d, "workflowName"), Token: str(d, "token")})
	case worlds.EventTypeHookDisposed:
		claim, token := hookClaim(d["forceClaimedBy"]), str(d, "token")
		if claim == nil && token == "" {
			return nil, nil
		}
		return protocol.Marshal(protocol.HookDisposedData{Token: token, ForceClaimedBy: claim})
	case worlds.EventTypeWaitCreated:
		resumeAt, ok := asTimestamp(d["resumeAt"])
		if !ok {
			// Written without Data.
			return nil, nil
		}
		return protocol.Marshal(protocol.WaitCreatedData{ResumeAt: resumeAt, CreatorMessageID: str(d, "creatorMessageId")})
	case worlds.EventTypeWaitCompleted:
		resumeAt, ok := asTimestamp(d["resumeAt"])
		if !ok {
			return nil, nil
		}
		return protocol.Marshal(protocol.WaitCompletedData{ResumeAt: &resumeAt})
	case worlds.EventTypeRunCancelled:
		if reason := str(d, "cancelReason"); reason != "" {
			return protocol.Marshal(protocol.RunCancelledData{CancelReason: reason})
		}
	case worlds.EventTypeRateCreated:
		return decidedData(d, &protocol.RateCreatedData{})
	case worlds.EventTypeRateAcquired:
		return decidedData(d, &protocol.RateAcquiredData{})
	case worlds.EventTypeRateFailed:
		return decidedData(d, &protocol.RateFailedData{})
	case worlds.EventTypeLockCreated:
		return decidedData(d, &protocol.LockCreatedData{})
	case worlds.EventTypeLockAcquired:
		return decidedData(d, &protocol.LockAcquiredData{})
	case worlds.EventTypeLockReleased:
		return decidedData(d, &protocol.LockReleasedData{})
	case worlds.EventTypeLockFailed:
		return decidedData(d, &protocol.LockFailedData{})
	}
	// run_started, a run_cancelled without a reason, and the backend's noop
	// slot fillers carry no Data.
	return nil, nil
}

// decidedData returns the Data of a rate limit or lock event, whose eventData
// the backend returns under the names of the World's event data, read into
// data, a pointer to the event type's Data. Fields data does not have,
// consumedThrough among them, are dropped.
func decidedData(d map[string]any, data any) ([]byte, error) {
	if d == nil {
		return nil, nil
	}
	fields := make(map[string]any, len(d))
	for key, value := range d {
		if at, ok := asTimestamp(value); ok && decidedTimeKeys[key] {
			value = at
		} else if number, ok := value.(float64); ok && number == math.Trunc(number) {
			value = int64(number)
		}
		fields[key] = value
	}
	encoded, err := protocol.Marshal(fields)
	if err != nil {
		return nil, err
	}
	if err := protocol.Unmarshal(encoded, data); err != nil {
		return nil, err
	}
	return protocol.Marshal(data)
}

// asTimestamp is asTime in the protocol's form.
func asTimestamp(value any) (protocol.Timestamp, bool) {
	at, ok := asTime(value)
	return protocol.Timestamp(at.UnixMilli()), ok
}

func utcTime(at protocol.Timestamp) time.Time { return time.UnixMilli(int64(at)).UTC() }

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

func attributeChanges(value any) []protocol.AttributeChange {
	items, _ := value.([]any)
	changes := make([]protocol.AttributeChange, 0, len(items))
	for _, item := range items {
		values, ok := item.(map[string]any)
		if !ok {
			continue
		}
		change := protocol.AttributeChange{Key: str(values, "key")}
		if text, ok := values["value"].(string); ok {
			change.Value = &text
		}
		changes = append(changes, change)
	}
	return changes
}

func attributeWriter(value any) protocol.AttributeWriter {
	values, _ := value.(map[string]any)
	writer := protocol.AttributeWriter{Type: cmp.Or(str(values, "type"), worlds.AttributeWriterWorkflow)}
	if stepID := str(values, "stepId"); stepID != "" {
		writer.StepID = new(protocol.StepID(stepID))
	}
	if attempt, ok := asInt(values["attempt"]); ok {
		writer.Attempt = new(uint32(attempt))
	}
	return writer
}

func hookClaim(value any) *protocol.HookForceClaim {
	values, ok := value.(map[string]any)
	if !ok || str(values, "runId") == "" {
		return nil
	}
	claim := &protocol.HookForceClaim{RunID: protocol.RunID(str(values, "runId")), HookID: protocol.HookID(str(values, "hookId")), WorkflowName: str(values, "workflowName"), DeploymentID: str(values, "deploymentId")}
	if spec, ok := asInt(values["runSpecVersion"]); ok {
		claim.RunSpecVersion = new(uint32(spec))
	}
	return claim
}

// startHook reads a run_created's startHook, or nil.
func startHook(value any) (*protocol.StartHook, error) {
	fields, ok := value.(map[string]any)
	if !ok || str(fields, "token") == "" {
		return nil, nil
	}
	hook := &protocol.StartHook{Token: str(fields, "token")}
	if hookID := str(fields, "hookId"); hookID != "" {
		hook.HookID = new(protocol.HookID(hookID))
	}
	if until, ok := asTimestamp(fields["tokenRetentionUntil"]); ok {
		hook.TokenRetentionUntil = &until
	}
	metadata, err := payloadBytes(fields["metadata"])
	if err != nil {
		return nil, fmt.Errorf("%w: startHook.metadata", err)
	}
	hook.Metadata = metadata
	return hook, nil
}
