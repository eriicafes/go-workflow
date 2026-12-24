package worlds

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"slices"
	"strings"
)

// RunUsageAggregates are the counts a run's usage is built from, in the
// Workflow SDK's RunUsageAggregates shape: its events by type, its steps'
// events by step name, its hooks' events by hook and its streams' bytes.
type RunUsageAggregates struct {
	RunID        RunID                `cbor:"runId"`
	Status       Status               `cbor:"status"`
	WorkflowName string               `cbor:"workflowName"`
	EventGroups  []RunUsageEventGroup `cbor:"eventGroups"`
	StepGroups   []RunUsageStepGroup  `cbor:"stepGroups"`
	HookGroups   []RunUsageHookGroup  `cbor:"hookGroups"`
	StreamBytes  int64                `cbor:"streamBytes"`
	Calls        RunUsageCalls        `cbor:"calls"`
	// DataPurged reports that the run's data was deleted, so the bytes
	// counted are what is left.
	DataPurged bool `cbor:"dataPurged"`
}

// RunUsageEventGroup counts a run's events of one type other than a step's,
// with their payload bytes.
type RunUsageEventGroup struct {
	EventType EventType `cbor:"eventType"`
	Events    int       `cbor:"events"`
	Bytes     int64     `cbor:"bytes"`
}

// RunUsageStepGroup counts the events of a run's steps with one name, with
// their payload bytes. StepName is nil when no step_created names the step.
type RunUsageStepGroup struct {
	StepName  *string `cbor:"stepName"`
	Steps     int     `cbor:"steps"`
	Events    int     `cbor:"events"`
	Created   int     `cbor:"created"`
	Started   int     `cbor:"started"`
	Completed int     `cbor:"completed"`
	Failed    int     `cbor:"failed"`
	Retries   int     `cbor:"retries"`
	// Restarts counts the starts a retry caused: per step, its starts after
	// the first, up to its retries.
	Restarts int   `cbor:"restarts"`
	Bytes    int64 `cbor:"bytes"`
}

// RunUsageHookGroup counts the events of one of a run's hooks. Token is nil
// when no event names it.
type RunUsageHookGroup struct {
	HookID HookID  `cbor:"hookId"`
	Token  *string `cbor:"token"`
	Events int     `cbor:"events"`
}

// RunUsageCalls counts a run's calls that are not steps.
type RunUsageCalls struct {
	// Wait is the number of distinct sleeps.
	Wait int `cbor:"wait"`
}

// RunUsage counts run runID's events and stream bytes in world, reading its
// whole event log and its streams.
func RunUsage(ctx context.Context, world World, runID RunID) (RunUsageAggregates, error) {
	run, err := world.RunsGet(ctx, RunsGetParams{RunID: runID, ResolveData: ResolveDataNone})
	if err != nil {
		return RunUsageAggregates{}, err
	}
	counts := newUsageCounts()
	var cursor PaginationOptions
	for {
		page, err := world.EventsList(ctx, EventsListParams{RunID: runID, Pagination: cursor})
		if err != nil {
			return RunUsageAggregates{}, err
		}
		for _, event := range page.Data {
			counts.add(event)
		}
		if !page.HasMore {
			break
		}
		cursor = PaginationOptions{Cursor: page.Cursor}
	}
	streamBytes, err := usageStreamBytes(ctx, world, runID)
	if err != nil {
		return RunUsageAggregates{}, err
	}
	usage := RunUsageAggregates{
		RunID:        runID,
		Status:       run.Status,
		WorkflowName: run.WorkflowName,
		EventGroups:  counts.eventGroups(),
		StepGroups:   counts.stepGroups(),
		HookGroups:   counts.hookGroups(runID),
		StreamBytes:  streamBytes,
		Calls:        RunUsageCalls{Wait: len(counts.waits)},
		DataPurged:   run.ExpiredAt != nil,
	}
	return usage, nil
}

// usagePayloadPaths names the payloads counted for each event type, as
// paths into its Data.
var usagePayloadPaths = map[EventType][][]string{
	EventTypeRunCreated:    {{"input"}, {"startHook", "metadata"}},
	EventTypeRunStarted:    {{"input"}, {"startHook", "metadata"}},
	EventTypeRunCompleted:  {{"output"}},
	EventTypeRunFailed:     {{"error"}},
	EventTypeStepCreated:   {{"input"}},
	EventTypeStepStarted:   {{"input"}},
	EventTypeStepCompleted: {{"result"}},
	EventTypeStepFailed:    {{"error"}},
	EventTypeStepRetrying:  {{"error"}},
	EventTypeHookCreated:   {{"metadata"}},
	EventTypeHookReceived:  {{"payload"}},
}

type usageCounts struct {
	types      map[EventType]*RunUsageEventGroup
	typeOrder  []EventType
	steps      map[string]*usageStep
	stepOrder  []string
	hooks      map[HookID]*RunUsageHookGroup
	hookOrder  []HookID
	waits      map[string]struct{}
	startToken *string
}

type usageStep struct {
	name                                                 *string
	events, created, started, completed, failed, retries int
	bytes                                                int64
}

func newUsageCounts() *usageCounts {
	return &usageCounts{
		types: map[EventType]*RunUsageEventGroup{},
		steps: map[string]*usageStep{},
		hooks: map[HookID]*RunUsageHookGroup{},
		waits: map[string]struct{}{},
	}
}

func (c *usageCounts) add(event Event) {
	data := usageData(event.EventType, event.Data)
	bytes := usagePayloadBytes(data, usagePayloadPaths[event.EventType])
	kind := string(event.EventType)
	switch {
	case strings.HasPrefix(kind, "step_"):
		step := c.steps[event.CorrelationID]
		if step == nil {
			step = &usageStep{}
			c.steps[event.CorrelationID] = step
			c.stepOrder = append(c.stepOrder, event.CorrelationID)
		}
		if name, ok := usageString(data, "stepName"); ok && step.name == nil {
			step.name = &name
		}
		step.events++
		step.bytes += bytes
		switch event.EventType {
		case EventTypeStepCreated:
			step.created++
		case EventTypeStepStarted:
			step.started++
		case EventTypeStepCompleted:
			step.completed++
		case EventTypeStepFailed:
			step.failed++
		case EventTypeStepRetrying:
			step.retries++
		}
		return
	case strings.HasPrefix(kind, "hook_") && event.CorrelationID != "":
		id := HookID(event.CorrelationID)
		hook := c.hooks[id]
		if hook == nil {
			hook = &RunUsageHookGroup{HookID: id}
			c.hooks[id] = hook
			c.hookOrder = append(c.hookOrder, id)
		}
		if token, ok := usageString(data, "token"); ok && token != "" && hook.Token == nil &&
			(event.EventType == EventTypeHookCreated || event.EventType == EventTypeHookConflict) {
			hook.Token = &token
		}
		hook.Events++
	case strings.HasPrefix(kind, "wait_") && event.CorrelationID != "":
		c.waits[event.CorrelationID] = struct{}{}
	case event.EventType == EventTypeRunCreated && c.startToken == nil:
		if hook, ok := data["startHook"]; ok {
			var fields map[string]json.RawMessage
			if json.Unmarshal(hook, &fields) == nil {
				if token, ok := usageString(fields, "token"); ok && token != "" {
					c.startToken = &token
				}
			}
		}
	}
	group := c.types[event.EventType]
	if group == nil {
		group = &RunUsageEventGroup{EventType: event.EventType}
		c.types[event.EventType] = group
		c.typeOrder = append(c.typeOrder, event.EventType)
	}
	group.Events++
	group.Bytes += bytes
}

func (c *usageCounts) eventGroups() []RunUsageEventGroup {
	groups := make([]RunUsageEventGroup, 0, len(c.typeOrder))
	for _, eventType := range c.typeOrder {
		groups = append(groups, *c.types[eventType])
	}
	return groups
}

func (c *usageCounts) stepGroups() []RunUsageStepGroup {
	var groups []RunUsageStepGroup
	for _, id := range c.stepOrder {
		step := c.steps[id]
		index := slices.IndexFunc(groups, func(group RunUsageStepGroup) bool {
			return (group.StepName == nil) == (step.name == nil) && (step.name == nil || *group.StepName == *step.name)
		})
		if index < 0 {
			groups = append(groups, RunUsageStepGroup{StepName: step.name})
			index = len(groups) - 1
		}
		group := &groups[index]
		group.Steps++
		group.Events += step.events
		group.Created += step.created
		group.Started += step.started
		group.Completed += step.completed
		group.Failed += step.failed
		group.Retries += step.retries
		group.Restarts += min(step.retries, max(0, step.started-1))
		group.Bytes += step.bytes
	}
	if groups == nil {
		groups = []RunUsageStepGroup{}
	}
	return groups
}

func (c *usageCounts) hookGroups(runID RunID) []RunUsageHookGroup {
	groups := make([]RunUsageHookGroup, 0, len(c.hookOrder))
	for _, id := range c.hookOrder {
		hook := *c.hooks[id]
		if hook.Token == nil && id == StartHookID(runID) {
			hook.Token = c.startToken
		}
		groups = append(groups, hook)
	}
	return groups
}

func usageStreamBytes(ctx context.Context, world World, runID RunID) (int64, error) {
	names, err := world.StreamsList(ctx, StreamsListParams{RunID: runID})
	if err != nil {
		return 0, err
	}
	var total int64
	for _, name := range names {
		input := StreamsGetChunksOptions{RunID: runID, Name: name}
		for {
			page, err := world.StreamsGetChunks(ctx, input)
			if err != nil {
				return 0, err
			}
			for _, chunk := range page.Data {
				total += int64(len(chunk.Data))
			}
			if !page.HasMore || page.Cursor == "" {
				break
			}
			input.Cursor = page.Cursor
		}
	}
	return total, nil
}

// usageData returns an event's Data in its JSON view, by member.
func usageData(eventType EventType, data []byte) map[string]json.RawMessage {
	var object map[string]json.RawMessage
	if text, err := EventDataJSON(eventType, data); err == nil && len(text) > 0 {
		_ = json.Unmarshal(text, &object)
	}
	return object
}

func usageString(object map[string]json.RawMessage, key string) (string, bool) {
	var value string
	raw, ok := object[key]
	if !ok || json.Unmarshal(raw, &value) != nil {
		return "", false
	}
	return value, true
}

// usagePayloadBytes adds up the bytes of the payloads at paths in data. A
// payload is bytes in base64, as a string or a Uint8Array, and any other
// value counts as its JSON.
func usagePayloadBytes(data map[string]json.RawMessage, paths [][]string) int64 {
	var total int64
	for _, path := range paths {
		object := data
		var raw json.RawMessage
		for i, key := range path {
			value, ok := object[key]
			if !ok {
				raw = nil
				break
			}
			if i == len(path)-1 {
				raw = value
				break
			}
			object = nil
			if json.Unmarshal(value, &object) != nil {
				break
			}
		}
		total += usageValueBytes(raw)
	}
	return total
}

func usageValueBytes(raw json.RawMessage) int64 {
	if len(raw) == 0 || string(raw) == "null" {
		return 0
	}
	var text string
	if json.Unmarshal(raw, &text) == nil {
		if decoded, err := base64.StdEncoding.DecodeString(text); err == nil {
			return int64(len(decoded))
		}
		return int64(len(raw))
	}
	var typed struct {
		Type string `json:"__type"`
		Data string `json:"data"`
	}
	if json.Unmarshal(raw, &typed) == nil && typed.Type == "Uint8Array" {
		if decoded, err := base64.StdEncoding.DecodeString(typed.Data); err == nil {
			return int64(len(decoded))
		}
	}
	return int64(len(raw))
}
