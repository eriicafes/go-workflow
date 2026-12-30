package worlds_test

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// Removing a run's data leaves its metadata.
func TestScrubEventData(t *testing.T) {
	data, err := worlds.RunCreatedData(worlds.EventsCreateRunInput{RunID: "wrun_a", WorkflowName: "wf", Input: []byte("in"), DeploymentID: "dpl", StartHook: &worlds.StartHook{Token: "tok", Metadata: []byte("meta")}})
	if err != nil {
		t.Fatal(err)
	}
	if input := worlds.EventPayload(worlds.Event{EventType: worlds.EventTypeRunCreated, Data: data}); string(input) != "in" {
		t.Fatalf("input = %q", input)
	}
	scrubbed := worlds.ScrubEventData(worlds.EventTypeRunCreated, data)
	if input := worlds.EventPayload(worlds.Event{EventType: worlds.EventTypeRunCreated, Data: scrubbed}); input != nil {
		t.Fatalf("scrubbed input = %q", input)
	}
	if got, want := fieldsOf(t, scrubbed), (map[string]any{"deploymentId": "dpl", "startHook": map[string]any{"hookId": "hook_a", "token": "tok"}, "workflowName": "wf"}); !reflect.DeepEqual(got, want) {
		t.Fatalf("scrubbed = %v, want %v", got, want)
	}
	request, err := worlds.NewEventsCreateRunInput("wrun_a", worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCreated, Data: data})
	if err != nil || request.WorkflowName != "wf" || string(request.Input) != "in" || request.StartHook == nil || request.StartHook.HookID != "hook_a" || string(request.StartHook.Metadata) != "meta" {
		t.Fatalf("request = %+v, %v", request, err)
	}
	if same := worlds.ScrubEventData(worlds.EventTypeWaitCreated, marshalData(protocol.WaitCreatedData{ResumeAt: 1_893_456_000_000})); same == nil {
		t.Fatal("a wait_created lost its data")
	}
}

func TestRunCreatedRecordsItsDeploymentAndOmitsAbsentAttributes(t *testing.T) {
	recorded := fieldsOf(t, marshalData(protocol.RunCreatedData{WorkflowName: "wf", Input: []byte("in")}))
	if deployment, ok := recorded["deploymentId"]; !ok || deployment != "" {
		t.Fatalf("deploymentId = %#v, recorded %v", deployment, ok)
	}
	if _, ok := recorded["attributes"]; ok {
		t.Fatalf("run_created without attributes = %v", recorded)
	}
}

// fieldsOf returns event Data by field.
func fieldsOf(t *testing.T, data []byte) map[string]any {
	t.Helper()
	var fields map[string]any
	if err := protocol.Unmarshal(data, &fields); err != nil {
		t.Fatal(err)
	}
	return fields
}

// SDK: packages/world/src/events.test.ts > hook_created token retention > coerces tokenRetentionUntil to a Date
func TestSDKHookCreatedReadsTokenRetentionUntilAsATime(t *testing.T) {
	want := protocol.Timestamp(time.Date(2026, time.August, 1, 0, 0, 0, 0, time.UTC).UnixMilli())
	var created protocol.HookCreatedData
	if err := protocol.Unmarshal(marshalData(map[string]any{"token": "order:123", "tokenRetentionUntil": want}), &created); err != nil {
		t.Fatal(err)
	}
	if created.TokenRetentionUntil == nil || *created.TokenRetentionUntil != want {
		t.Fatalf("tokenRetentionUntil = %v, want %v", created.TokenRetentionUntil, want)
	}
}

// SDK: packages/world/src/events.test.ts > run_cancelled cancelReason > accepts a run_cancelled create request with no eventData
func TestSDKRunCancelledWithoutAReasonHasNoData(t *testing.T) {
	if data, err := worlds.EncodeRunCancelled(""); err != nil || data != nil {
		t.Fatalf("EncodeRunCancelled(\"\") = %s, %v", data, err)
	}
}

// SDK: packages/world/src/events.test.ts > run_cancelled cancelReason > accepts an optional cancelReason on the create request
func TestSDKRunCancelledRecordsItsReason(t *testing.T) {
	data, err := worlds.EncodeRunCancelled("superseded by newer run")
	if err != nil || worlds.RunCancelReason(data) != "superseded by newer run" {
		t.Fatalf("EncodeRunCancelled = %s, %v", data, err)
	}
}

// SDK: packages/world/src/events.test.ts > run_cancelled cancelReason > rejects a cancelReason longer than 512 chars
func TestSDKRunCancelledRefusesAReasonOver512Characters(t *testing.T) {
	if _, err := worlds.EncodeRunCancelled(strings.Repeat("x", 513)); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("EncodeRunCancelled of 513 characters = %v, want ErrEventInvalid", err)
	}
	if _, err := worlds.EncodeRunCancelled(strings.Repeat("x", 512)); err != nil {
		t.Fatalf("EncodeRunCancelled of 512 characters = %v", err)
	}
}

// SDK: packages/world/src/event-metadata.test.ts > event metadata > uses one payload-field mapping for singular and plural lookups
func TestSDKEventPayloadReadsTheMappedField(t *testing.T) {
	fields := worlds.EventPayloadFields()
	if fields[worlds.EventTypeRunCreated] != "input" || fields[worlds.EventTypeStepCompleted] != "result" {
		t.Fatalf("payload fields = %v", fields)
	}
	created := worlds.Event{EventType: worlds.EventTypeRunCreated, Data: marshalData(protocol.RunCreatedData{WorkflowName: "w", Input: []byte("in")})}
	completed := worlds.Event{EventType: worlds.EventTypeStepCompleted, Data: marshalData(protocol.StepResultData{StepName: "s", Result: []byte("out")})}
	if string(worlds.EventPayload(created)) != "in" || string(worlds.EventPayload(completed)) != "out" {
		t.Fatalf("payloads = %q, %q", worlds.EventPayload(created), worlds.EventPayload(completed))
	}
}

// SDK: packages/world/src/event-metadata.test.ts > event metadata > returns no metadata for unknown and inherited property names
func TestSDKUnknownEventTypesHaveNoPayloadField(t *testing.T) {
	fields := worlds.EventPayloadFields()
	for _, eventType := range []worlds.EventType{"unknown", "constructor", "toString"} {
		if field, ok := fields[eventType]; ok {
			t.Errorf("payload field of %s = %q", eventType, field)
		}
		if payload := worlds.EventPayload(worlds.Event{EventType: eventType, Data: marshalData(map[string]any{"input": []byte("in")})}); payload != nil {
			t.Errorf("payload of %s = %q", eventType, payload)
		}
	}
}

// SDK: packages/world/src/events.test.ts > lock_created lockTicks > is optional, and kept when set
func TestSDKLockCreatedLockTicksIsOptionalAndKept(t *testing.T) {
	call := map[string]any{"key": "k", "concurrency": 1, "leaseTtlMs": 60_000}
	for _, want := range []bool{false, true} {
		if want {
			call["lockTicks"] = true
		}
		var created protocol.LockCreatedData
		if err := protocol.Unmarshal(marshalData(call), &created); err != nil || created.LockTicks != want {
			t.Errorf("lock_created %v = %+v, %v, want lockTicks %v", call, created, err, want)
		}
	}
	call["lockTicks"] = "yes"
	var created protocol.LockCreatedData
	if err := protocol.Unmarshal(marshalData(call), &created); err == nil {
		t.Fatalf("lock_created with lockTicks \"yes\" = %+v, want an error", created)
	}
}

// SDK: packages/world/src/events.test.ts > lock_failed reason > accepts waitlist_full
// SDK: packages/world/src/events.test.ts > lock_failed reason > accepts a reason this SDK does not know, so the log stays readable
func TestSDKLockFailedKeepsItsReason(t *testing.T) {
	for _, reason := range []string{"waitlist_full", "some_future_reason"} {
		var failed protocol.LockFailedData
		data := marshalData(map[string]any{"key": "k", "concurrency": 300, "leaseTtlMs": 3_600_000, "reason": reason})
		if err := protocol.Unmarshal(data, &failed); err != nil || failed.Reason != reason {
			t.Errorf("lock_failed = %+v, %v, want reason %s", failed, err, reason)
		}
	}
}

// SDK: packages/world-local/src/storage.test.ts > stripEventDataRefs > should strip input ref from step_created, keep stepName
// SDK: packages/world-local/src/storage.test.ts > stripEventDataRefs > should strip input ref from run_created, keep workflowName and deploymentId
// SDK: packages/world-local/src/storage.test.ts > stripEventDataRefs > should strip result ref from step_completed entirely
// SDK: packages/world-local/src/storage.test.ts > stripEventDataRefs > should strip error from run_failed, keep errorCode
// SDK: packages/world-local/src/storage.test.ts > stripEventDataRefs > should strip error from step_failed, leaving no eventData when it was the only field
// SDK: packages/world-local/src/storage.test.ts > stripEventDataRefs > should not strip anything when resolveData is "all"
// SDK: packages/world-local/src/storage.test.ts > stripEventDataRefs > should pass through events with no ref fields (e.g. run_started)
// SDK: packages/world-local/src/storage.test.ts > stripEventDataRefs > should strip metadata from hook_created, keep token
func TestSDKResolveEventDataStripsPayloads(t *testing.T) {
	payload := []byte{1, 2, 3}
	tests := []struct {
		name      string
		eventType worlds.EventType
		data      map[string]any
		resolve   worlds.EventsResolveData
		want      map[string]any
	}{
		{"step_created", worlds.EventTypeStepCreated, map[string]any{"stepName": "my-step", "input": payload}, worlds.EventsResolveDataNone, map[string]any{"stepName": "my-step"}},
		{"run_created", worlds.EventTypeRunCreated, map[string]any{"deploymentId": "dpl_123", "workflowName": "my-workflow", "input": payload}, worlds.EventsResolveDataNone, map[string]any{"deploymentId": "dpl_123", "workflowName": "my-workflow"}},
		{"step_completed", worlds.EventTypeStepCompleted, map[string]any{"result": payload}, worlds.EventsResolveDataNone, nil},
		{"run_failed", worlds.EventTypeRunFailed, map[string]any{"error": payload, "errorCode": "TIMEOUT"}, worlds.EventsResolveDataNone, map[string]any{"errorCode": "TIMEOUT"}},
		{"step_failed", worlds.EventTypeStepFailed, map[string]any{"error": payload}, worlds.EventsResolveDataNone, nil},
		{"all", worlds.EventTypeStepCreated, map[string]any{"stepName": "my-step", "input": payload}, worlds.EventsResolveDataAll, map[string]any{"stepName": "my-step", "input": payload}},
		{"run_started", worlds.EventTypeRunStarted, nil, worlds.EventsResolveDataNone, nil},
		{"hook_created", worlds.EventTypeHookCreated, map[string]any{"token": "tok_abc", "metadata": payload}, worlds.EventsResolveDataNone, map[string]any{"token": "tok_abc"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var data []byte
			if test.data != nil {
				data = marshalData(test.data)
			}
			resolved := worlds.ResolveEventData(test.eventType, data, test.resolve)
			if test.want == nil {
				if resolved != nil {
					t.Fatalf("data = %x, want none", resolved)
				}
				return
			}
			if got := fieldsOf(t, resolved); !reflect.DeepEqual(got, test.want) {
				t.Fatalf("data = %v, want %v", got, test.want)
			}
		})
	}
}
