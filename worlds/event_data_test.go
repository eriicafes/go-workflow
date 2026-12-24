package worlds_test

import (
	"bytes"
	"encoding/json"
	"errors"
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
