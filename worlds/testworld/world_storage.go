package testworld

import (
	"bytes"
	"fmt"
	"maps"
	"strconv"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// The run, step, and hook views hold no payloads. The event log is their only
// copy, and reads take them from it.

// runPayloadsLocked returns run with its input, output, and error from its
// events. ResolveDataNone leaves out the input and output.
func (m *World) runPayloadsLocked(run worlds.Run, resolve worlds.ResolveData) worlds.Run {
	for _, event := range m.events[run.RunID] {
		switch event.EventType {
		case worlds.EventTypeRunCreated:
			if resolve != worlds.ResolveDataNone {
				run.Input = worlds.EventPayload(event)
			}
		case worlds.EventTypeRunCompleted:
			if resolve != worlds.ResolveDataNone {
				run.Output = worlds.EventPayload(event)
			}
		case worlds.EventTypeRunFailed:
			run.Error = worlds.EventPayload(event)
		}
	}
	return run
}

// stepPayloadsLocked returns step with its input from step_created and its
// output or error from its latest result. ResolveDataNone leaves out the input
// and output.
func (m *World) stepPayloadsLocked(step worlds.Step, resolve worlds.ResolveData) worlds.Step {
	for _, event := range m.events[step.RunID] {
		if event.CorrelationID != string(step.StepID) {
			continue
		}
		switch event.EventType {
		case worlds.EventTypeStepCreated:
			if resolve != worlds.ResolveDataNone {
				step.Input = worlds.EventPayload(event)
			}
		case worlds.EventTypeStepStarted:
			if resolve != worlds.ResolveDataNone && worlds.StartCreatesStep(event.Data) {
				step.Input = worlds.EventPayload(event)
			}
		case worlds.EventTypeStepCompleted:
			// A completed step keeps its last retry's error.
			if resolve != worlds.ResolveDataNone {
				step.Output = worlds.EventPayload(event)
			}
		case worlds.EventTypeStepFailed, worlds.EventTypeStepRetrying:
			step.Error = worlds.EventPayload(event)
		}
	}
	return step
}

// hookPayloadLocked returns hook with its metadata from hook_created, unless
// resolve is ResolveDataNone.
func (m *World) hookPayloadLocked(hook worlds.Hook, resolve worlds.ResolveData) worlds.Hook {
	if resolve == worlds.ResolveDataNone {
		return hook
	}
	for _, event := range m.events[hook.RunID] {
		if event.EventType == worlds.EventTypeHookCreated && event.CorrelationID == string(hook.HookID) {
			hook.Metadata = worlds.EventPayload(event)
		}
		if event.EventType == worlds.EventTypeRunCreated && hook.HookID == worlds.StartHookID(hook.RunID) {
			if start := worlds.RunStartHook(event.Data); start != nil {
				hook.Metadata = start.Metadata
			}
		}
	}
	return hook
}

func cloneRun(value worlds.Run) worlds.Run {
	value.Input, value.Output, value.Error = bytes.Clone(value.Input), bytes.Clone(value.Output), bytes.Clone(value.Error)
	value.Attributes = maps.Clone(value.Attributes)
	value.ExecutionContext = maps.Clone(value.ExecutionContext)
	return value
}

func cloneEvent(value worlds.Event) worlds.Event {
	value.Data = bytes.Clone(value.Data)
	if value.ConsumedThrough != nil {
		through := *value.ConsumedThrough
		value.ConsumedThrough = &through
	}
	return value
}

func cloneHook(value worlds.Hook) worlds.Hook {
	value.Metadata = bytes.Clone(value.Metadata)
	if value.TokenRetentionUntil != nil {
		until := *value.TokenRetentionUntil
		value.TokenRetentionUntil = &until
	}
	return value
}

// keysetPage pages values, which are sorted in pagination's order by key, a
// string that sorts as the values do ascending. Its cursor is the last
// value's key, so a page after it starts after that value however many
// values were added since.
func keysetPage[T any](values []T, pagination worlds.PaginationOptions, key func(T) string) worlds.PaginatedResponse[T] {
	limit := pagination.Limit
	if limit <= 0 {
		limit = len(values)
	}
	start := 0
	if pagination.Cursor != "" {
		descending := pagination.SortOrder == worlds.SortOrderDescending
		start = len(values)
		for index, value := range values {
			if k := key(value); descending && k < pagination.Cursor || !descending && k > pagination.Cursor {
				start = index
				break
			}
		}
	}
	end := min(start+limit, len(values))
	result := worlds.PaginatedResponse[T]{Data: values[start:end], HasMore: end < len(values)}
	// The last page's cursor resumes after it.
	if end > start {
		result.Cursor = key(values[end-1])
	} else {
		result.Cursor = pagination.Cursor
	}
	return result
}

// entityKey returns the keysetPage key of an entity created at createdAt
// with id.
func entityKey(createdAt time.Time, id string) string {
	return fmt.Sprintf("%020d|%s", createdAt.UnixNano(), id)
}

func page[T any](values []T, pagination worlds.PaginationOptions) worlds.PaginatedResponse[T] {
	limit := pagination.Limit
	if limit <= 0 {
		limit = len(values)
	}
	start := 0
	if pagination.Cursor != "" {
		if value, err := strconv.Atoi(pagination.Cursor); err == nil && value >= 0 {
			start = value
		}
	}
	if start > len(values) {
		start = len(values)
	}
	end := min(start+limit, len(values))
	result := worlds.PaginatedResponse[T]{Data: values[start:end], HasMore: end < len(values)}
	// The last page's cursor resumes after it.
	if end > start {
		result.Cursor = strconv.Itoa(end)
	}
	return result
}
