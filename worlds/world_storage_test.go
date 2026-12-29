package worlds_test

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	"github.com/oklog/ulid/v2"
)

func TestResolveEventDataKeepsMetadataWithoutPayloads(t *testing.T) {
	payload, at := []byte{1}, protocol.Timestamp(1_893_456_000_000)
	for _, test := range []struct {
		name      string
		eventType worlds.EventType
		data      map[string]any
		resolve   worlds.EventsResolveData
		want      map[string]any
	}{
		{"all keeps payloads", worlds.EventTypeStepCreated, map[string]any{"stepName": "pkg.step", "input": payload}, worlds.EventsResolveDataAll, map[string]any{"input": payload, "stepName": "pkg.step"}},
		{"step input", worlds.EventTypeStepCreated, map[string]any{"position": uint64(2), "stepName": "pkg.step", "input": payload}, worlds.EventsResolveDataNone, map[string]any{"position": uint64(2), "stepName": "pkg.step"}},
		{"step error", worlds.EventTypeStepRetrying, map[string]any{"error": payload, "retryAfter": at}, worlds.EventsResolveDataNone, map[string]any{"retryAfter": at}},
		{"step result only", worlds.EventTypeStepCompleted, map[string]any{"result": payload}, worlds.EventsResolveDataNone, nil},
		{"run input", worlds.EventTypeRunCreated, map[string]any{"workflowName": "pkg.Flow", "input": payload}, worlds.EventsResolveDataNone, map[string]any{"workflowName": "pkg.Flow"}},
		{"run output", worlds.EventTypeRunCompleted, map[string]any{"output": payload}, worlds.EventsResolveDataNone, nil},
		{"run error", worlds.EventTypeRunFailed, map[string]any{"error": payload}, worlds.EventsResolveDataNone, nil},
		{"hook metadata", worlds.EventTypeHookCreated, map[string]any{"token": "t", "metadata": payload}, worlds.EventsResolveDataNone, map[string]any{"token": "t"}},
		{"hook payload", worlds.EventTypeHookReceived, map[string]any{"payload": payload}, worlds.EventsResolveDataNone, nil},
		{"metadata only", worlds.EventTypeWaitCreated, map[string]any{"dueAt": at}, worlds.EventsResolveDataNone, map[string]any{"dueAt": at}},
	} {
		t.Run(test.name, func(t *testing.T) {
			got := worlds.ResolveEventData(test.eventType, marshalData(test.data), test.resolve)
			if test.want == nil {
				if got != nil {
					t.Fatalf("ResolveEventData = %x, want none", got)
				}
				return
			}
			if fields := fieldsOf(t, got); !reflect.DeepEqual(fields, test.want) {
				t.Fatalf("ResolveEventData = %v, want %v", fields, test.want)
			}
		})
	}
	// Data that is not a map is removed.
	if got := worlds.ResolveEventData(worlds.EventTypeStepCreated, []byte{0xa1}, worlds.EventsResolveDataNone); got != nil {
		t.Fatalf("ResolveEventData of malformed data = %x", got)
	}
}

func TestAttrSetDataUsesWorkflowSDKShape(t *testing.T) {
	value := "eu"
	data, err := worlds.EncodeAttrSet(worlds.RunsSetAttributesInput{RunID: "wrun_a", Changes: []worlds.AttributeChange{{Key: "zone", Value: &value}, {Key: "tier"}}})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"changes": []any{map[string]any{"key": "zone", "value": "eu"}, map[string]any{"key": "tier", "value": nil}}, "writer": map[string]any{"type": "workflow"}}
	if got := fieldsOf(t, data); !reflect.DeepEqual(got, want) {
		t.Fatalf("AttrSetData = %v, want %v", got, want)
	}
	data, err = worlds.EncodeAttrSet(worlds.RunsSetAttributesInput{Writer: &worlds.AttributeWriter{Type: worlds.AttributeWriterStep, StepID: "step_a", Attempt: 2}})
	if err != nil {
		t.Fatal(err)
	}
	want = map[string]any{"changes": []any{}, "writer": map[string]any{"attempt": uint64(2), "stepId": "step_a", "type": "step"}}
	if got := fieldsOf(t, data); !reflect.DeepEqual(got, want) {
		t.Fatalf("AttrSetData with step writer = %v, want %v", got, want)
	}
}

// A hook's resume context carries the versions of the runtime that started
// its run and the trace it was started in, from the run's execution context.
func TestHookResumeContextCopiesTheRunsExecutionContext(t *testing.T) {
	execution := map[string]any{
		worlds.ExecutionContextWorkflowCoreVersion: "5.7.1",
		worlds.ExecutionContextNodeVersion:         "24.12.0",
		worlds.ExecutionContextTraceCarrier:        map[string]any{"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"},
	}
	run := worlds.Run{DeploymentID: "dpl_1", WorkflowName: "flow", EncryptionPublicKey: "key", SpecVersion: 9, ExecutionContext: execution}
	want := worlds.HookResumeContext{DeploymentID: "dpl_1", WorkflowName: "flow", EncryptionPublicKey: "key", RunSpecVersion: 9, WorkflowCoreVersion: "5.7.1", NodeVersion: "24.12.0", TraceCarrier: map[string]string{"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}}
	if got := run.HookResumeContext(); !reflect.DeepEqual(got, want) {
		t.Fatalf("run's resume context = %+v, want %+v", got, want)
	}
	input := worlds.EventsCreateRunInput{DeploymentID: "dpl_1", WorkflowName: "flow", EncryptionPublicKey: "key", ExecutionContext: execution}
	if got := input.HookResumeContext(); !reflect.DeepEqual(got, want) {
		t.Fatalf("start hook's resume context = %+v, want %+v", got, want)
	}
	if got := (worlds.Run{}).HookResumeContext(); got.WorkflowCoreVersion != "" || got.NodeVersion != "" || got.TraceCarrier != nil {
		t.Fatalf("resume context of a run without versions or trace = %+v", got)
	}
	empty := worlds.Run{ExecutionContext: map[string]any{worlds.ExecutionContextTraceCarrier: map[string]any{}}}
	if got := empty.HookResumeContext(); got.TraceCarrier != nil {
		t.Fatalf("resume context of a run started outside a trace = %+v", got)
	}
}

// SDK: packages/world/src/slot-identity.test.ts > slotToEventId > mints a fixed-width id whose string order is slot order
func TestSDKEventIDsAreFixedWidthAndSortInSlotOrder(t *testing.T) {
	var ids []string
	for _, slot := range []uint64{1, 2, 9, 10, 99, 100, 1000} {
		id := string(worlds.EventIDForSlot(slot))
		if len(id) != len("evnt_")+26 {
			t.Fatalf("EventIDForSlot(%d) = %q, %d characters", slot, id, len(id))
		}
		ids = append(ids, id)
	}
	if sorted := slices.Sorted(slices.Values(ids)); !slices.Equal(sorted, ids) {
		t.Fatalf("sorted ids = %v, want %v", sorted, ids)
	}
}

// SDK: packages/world/src/slot-identity.test.ts > slotToEventId > round-trips through eventIdToSlot
func TestSDKEventSlotRoundTripsThroughEventIDForSlot(t *testing.T) {
	// 9007199254740991 is the largest slot the SDK represents.
	for _, slot := range []uint64{1, 7, 12345, 9007199254740991} {
		if got, err := worlds.EventSlot(worlds.EventIDForSlot(slot)); err != nil || got != slot {
			t.Errorf("EventSlot(EventIDForSlot(%d)) = %d, %v", slot, got, err)
		}
	}
}

// SDK: packages/world/src/slot-identity.test.ts > isSlotEventId > never mistakes a ULID for a slot
func TestSDKEventSlotNeverReadsAULIDAsASlot(t *testing.T) {
	for range 100 {
		id := worlds.EventID("evnt_" + ulid.Make().String())
		if slot, err := worlds.EventSlot(id); !errors.Is(err, worlds.ErrEventInvalid) {
			t.Fatalf("EventSlot(%s) = %d, %v, want ErrEventInvalid", id, slot, err)
		}
	}
}

// SDK: packages/world/src/slot-identity.test.ts > isSlotEventId > rejects bodies of the wrong shape
func TestSDKEventSlotRefusesBodiesOfTheWrongShape(t *testing.T) {
	for _, body := range []string{
		// Right length, but the timestamp region is not all zeros.
		"0000000001" + strings.Repeat("0", 16),
		// A non-digit in the counter region.
		strings.Repeat("0", 25) + "A",
		// Wrong length.
		strings.Repeat("0", 25) + "11",
		"",
	} {
		if slot, err := worlds.EventSlot(worlds.EventID("evnt_" + body)); !errors.Is(err, worlds.ErrEventInvalid) {
			t.Errorf("EventSlot(evnt_%s) = %d, %v, want ErrEventInvalid", body, slot, err)
		}
	}
}
