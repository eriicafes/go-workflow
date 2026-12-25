package worlds_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

func TestEventDataRoundTrips(t *testing.T) {
	at := time.Date(2026, 11, 21, 10, 0, 0, 123000000, time.UTC)
	payload := []byte{0, 1, 2, 0xff, 'd', 'e', 'v', 'l'}
	typed := func(value any) []byte {
		data, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	for _, test := range []struct {
		name      string
		eventType worlds.EventType
		data      []byte
		// raw is a payload the CBOR holds as a byte string.
		raw []byte
	}{
		{"run created", worlds.EventTypeRunCreated, typed(worlds.DataRunCreated{WorkflowName: "wf", Input: payload, Attributes: map[string]string{"a": "b"}, ExecutionContext: map[string]any{"n": 1.5, "nested": map[string]any{"x": "y"}}, StartHook: &worlds.StartHook{Token: "tok", TokenRetentionUntil: &at, Metadata: payload}}), payload},
		{"step result", worlds.EventTypeStepRetrying, typed(worlds.DataStepResult{StepName: "s", Attempt: 2, Error: payload, RetryAfter: &at}), payload},
		{"wait", worlds.EventTypeWaitCreated, typed(worlds.DataWaitCreated{ResumeAt: at}), nil},
		{"hook disposed", worlds.EventTypeHookDisposed, typed(worlds.DataHookDisposed{ForceClaimedBy: &worlds.HookClaimedFrom{RunID: "wrun_a", HookID: "hook_b"}}), nil},
		{"attributes", worlds.EventTypeAttrSet, typed(worlds.DataAttrSet{Changes: []worlds.AttributeChange{{Key: "k"}}, Writer: worlds.AttributeWriter{Type: "run"}}), nil},
		{"unknown field", worlds.EventTypeStepCompleted, []byte(`{"result":"AAE=","extra":{"big":9007199254740993,"f":0.5,"list":[true,null,"s"]}}`), []byte{0, 1}},
		{"no struct", worlds.EventTypeNoop, []byte(`{"reason":"stop","n":9007199254740993}`), nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			encoded, err := worlds.EventDataFromJSON(test.eventType, test.data)
			if err != nil {
				t.Fatal(err)
			}
			if test.raw != nil && !bytes.Contains(encoded, test.raw) {
				t.Fatalf("CBOR %x does not hold the payload bytes", encoded)
			}
			decoded, err := worlds.EventDataJSON(test.eventType, encoded)
			if err != nil {
				t.Fatal(err)
			}
			if a, b := canonicalJSON(t, test.data), canonicalJSON(t, decoded); a != b {
				t.Fatalf("decoded %s, want %s", b, a)
			}
		})
	}
}

func TestEventDataEmpty(t *testing.T) {
	if encoded, err := worlds.EventDataFromJSON(worlds.EventTypeRunStarted, nil); encoded != nil || err != nil {
		t.Fatalf("encoded %x err=%v", encoded, err)
	}
	if decoded, err := worlds.EventDataJSON(worlds.EventTypeRunStarted, nil); decoded != nil || err != nil {
		t.Fatalf("decoded %s err=%v", decoded, err)
	}
	if _, err := worlds.EventDataFromJSON(worlds.EventTypeNoop, []byte("{")); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("malformed data: %v", err)
	}
}

// Removing a run's data leaves its metadata, and the empty input the core
// reads, which the JSON view leaves out.
func TestScrubEventData(t *testing.T) {
	data, err := worlds.RunCreatedData(worlds.EventRunCreatedRequest{RunID: "wrun_a", WorkflowName: "wf", Input: []byte("in"), DeploymentID: "dpl", StartHook: &worlds.StartHook{Token: "tok", Metadata: []byte("meta")}})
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
	text, err := worlds.EventDataJSON(worlds.EventTypeRunCreated, scrubbed)
	if err != nil || string(text) != `{"deploymentId":"dpl","startHook":{"hookId":"hook_a","token":"tok"},"workflowName":"wf"}` {
		t.Fatalf("scrubbed = %s, %v", text, err)
	}
	request, err := worlds.NewEventRunCreatedRequest("wrun_a", worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCreated, Data: data})
	if err != nil || request.WorkflowName != "wf" || string(request.Input) != "in" || request.StartHook == nil || request.StartHook.HookID != "hook_a" || string(request.StartHook.Metadata) != "meta" {
		t.Fatalf("request = %+v, %v", request, err)
	}
	if same := worlds.ScrubEventData(worlds.EventTypeWaitCreated, jsonData(worlds.EventTypeWaitCreated, `{"resumeAt":"2030-01-01T00:00:00.000Z"}`)); same == nil {
		t.Fatal("a wait_created lost its data")
	}
}

func TestRunCreatedRecordsItsDeploymentAndOmitsAbsentAttributes(t *testing.T) {
	data, err := json.Marshal(worlds.DataRunCreated{WorkflowName: "wf", Input: []byte("in")})
	if err != nil {
		t.Fatal(err)
	}
	var recorded map[string]any
	if err := json.Unmarshal(data, &recorded); err != nil {
		t.Fatal(err)
	}
	if deployment, ok := recorded["deploymentId"]; !ok || deployment != "" {
		t.Fatalf("deploymentId = %#v, recorded %v", deployment, ok)
	}
	if _, ok := recorded["attributes"]; ok {
		t.Fatalf("run_created without attributes = %s", data)
	}
}

func TestHookConflictRecordsOnlyItsTokenAndHolder(t *testing.T) {
	data, err := json.Marshal(worlds.DataHookCreated{Token: "tok", Metadata: []byte("meta"), IsWebhook: true, IsSystem: true, ConflictingRunID: "wrun_holder"})
	if err != nil || string(data) != `{"token":"tok","conflictingRunId":"wrun_holder"}` {
		t.Fatalf("hook_conflict data = %s, %v", data, err)
	}
	// A hook_created keeps every field.
	data, err = json.Marshal(worlds.DataHookCreated{Token: "tok", IsSystem: true})
	if err != nil || string(data) != `{"token":"tok","isWebhook":false,"isSystem":true}` {
		t.Fatalf("hook_created data = %s, %v", data, err)
	}
}

// canonicalJSON returns JSON text with its objects' keys sorted and its
// numbers as written.
func canonicalJSON(t *testing.T, data []byte) string {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		t.Fatal(err)
	}
	text, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(text)
}

// SDK: packages/world/src/events.test.ts > hook_created token retention > coerces tokenRetentionUntil to a Date
func TestSDKHookCreatedReadsTokenRetentionUntilAsATime(t *testing.T) {
	var created worlds.DataHookCreated
	if err := json.Unmarshal([]byte(`{"token":"order:123","tokenRetentionUntil":"2026-08-01T00:00:00.000Z"}`), &created); err != nil {
		t.Fatal(err)
	}
	if want := time.Date(2026, time.August, 1, 0, 0, 0, 0, time.UTC); created.TokenRetentionUntil == nil || !created.TokenRetentionUntil.Equal(want) {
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
	created := worlds.Event{EventType: worlds.EventTypeRunCreated, Data: jsonData(worlds.EventTypeRunCreated, `{"workflowName":"w","input":"aW4="}`)}
	completed := worlds.Event{EventType: worlds.EventTypeStepCompleted, Data: jsonData(worlds.EventTypeStepCompleted, `{"stepName":"s","result":"b3V0"}`)}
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
		if payload := worlds.EventPayload(worlds.Event{EventType: eventType, Data: []byte(`{"input":"aW4="}`)}); payload != nil {
			t.Errorf("payload of %s = %q", eventType, payload)
		}
	}
}

// SDK: packages/world/src/events.test.ts > lock_created lockTicks > is optional, and kept when set
func TestSDKLockCreatedLockTicksIsOptionalAndKept(t *testing.T) {
	for _, test := range []struct {
		data string
		want bool
	}{
		{`{"key":"k","concurrency":1,"leaseTtlMs":60000}`, false},
		{`{"key":"k","concurrency":1,"leaseTtlMs":60000,"lockTicks":true}`, true},
	} {
		var created worlds.DataLockCreated
		if err := json.Unmarshal([]byte(test.data), &created); err != nil || created.LockTicks != test.want {
			t.Errorf("lock_created %s = %+v, %v, want lockTicks %v", test.data, created, err, test.want)
		}
	}
	var created worlds.DataLockCreated
	if err := json.Unmarshal([]byte(`{"key":"k","concurrency":1,"leaseTtlMs":60000,"lockTicks":"yes"}`), &created); err == nil {
		t.Fatalf("lock_created with lockTicks \"yes\" = %+v, want an error", created)
	}
}

// SDK: packages/world/src/events.test.ts > lock_failed reason > accepts waitlist_full
// SDK: packages/world/src/events.test.ts > lock_failed reason > accepts a reason this SDK does not know, so the log stays readable
func TestSDKLockFailedKeepsItsReason(t *testing.T) {
	for _, reason := range []string{"waitlist_full", "some_future_reason"} {
		var failed worlds.DataLockFailed
		data := `{"key":"k","concurrency":300,"leaseTtlMs":3600000,"reason":"` + reason + `"}`
		if err := json.Unmarshal([]byte(data), &failed); err != nil || failed.Reason != reason {
			t.Errorf("lock_failed %s = %+v, %v, want reason %s", data, failed, err, reason)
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
	tests := []struct {
		name      string
		eventType worlds.EventType
		data      string
		resolve   worlds.EventsResolveData
		want      string
	}{
		{"step_created", worlds.EventTypeStepCreated, `{"stepName":"my-step","input":"AQID"}`, worlds.EventsResolveDataNone, `{"stepName":"my-step"}`},
		{"run_created", worlds.EventTypeRunCreated, `{"deploymentId":"dpl_123","workflowName":"my-workflow","input":"AQID"}`, worlds.EventsResolveDataNone, `{"deploymentId":"dpl_123","workflowName":"my-workflow"}`},
		{"step_completed", worlds.EventTypeStepCompleted, `{"result":"BAU="}`, worlds.EventsResolveDataNone, ``},
		{"run_failed", worlds.EventTypeRunFailed, `{"error":"AQID","errorCode":"TIMEOUT"}`, worlds.EventsResolveDataNone, `{"errorCode":"TIMEOUT"}`},
		{"step_failed", worlds.EventTypeStepFailed, `{"error":"AQID"}`, worlds.EventsResolveDataNone, ``},
		{"all", worlds.EventTypeStepCreated, `{"stepName":"my-step","input":"AQID"}`, worlds.EventsResolveDataAll, `{"stepName":"my-step","input":"AQID"}`},
		{"run_started", worlds.EventTypeRunStarted, ``, worlds.EventsResolveDataNone, ``},
		{"hook_created", worlds.EventTypeHookCreated, `{"token":"tok_abc","metadata":"AQID"}`, worlds.EventsResolveDataNone, `{"token":"tok_abc"}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			data, err := worlds.EventDataFromJSON(test.eventType, []byte(test.data))
			if err != nil {
				t.Fatal(err)
			}
			got, err := worlds.EventDataJSON(test.eventType, worlds.ResolveEventData(test.eventType, data, test.resolve))
			if err != nil {
				t.Fatal(err)
			}
			if test.want == "" {
				if got != nil {
					t.Fatalf("data = %s, want none", got)
				}
				return
			}
			var gotValue, wantValue any
			if err := json.Unmarshal(got, &gotValue); err != nil {
				t.Fatalf("data = %q: %v", got, err)
			}
			_ = json.Unmarshal([]byte(test.want), &wantValue)
			gotJSON, _ := json.Marshal(gotValue)
			wantJSON, _ := json.Marshal(wantValue)
			if string(gotJSON) != string(wantJSON) {
				t.Fatalf("data = %s, want %s", gotJSON, wantJSON)
			}
		})
	}
}
