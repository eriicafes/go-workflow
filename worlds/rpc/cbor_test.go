package rpc

import (
	"context"
	"encoding/hex"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/fxamacker/cbor/v2"
)

func TestLowerCamelSplitsWordsAsJavaScriptDoes(t *testing.T) {
	for name, want := range map[string]string{
		"RunID":        "runId",
		"ID":           "id",
		"CreatedAt":    "createdAt",
		"SDKMessage":   "sdkMessage",
		"BaseURL":      "baseUrl",
		"SeqInBand":    "seqInBand",
		"Base64Data":   "base64Data",
		"RetryAfterMs": "retryAfterMs",
	} {
		if got := lowerCamel(name); got != want {
			t.Errorf("lowerCamel(%q) = %q, want %q", name, got, want)
		}
	}
}

func TestMarshalRPCRenamesFieldsAndKeepsMapKeys(t *testing.T) {
	type inner struct{ StepID string }
	type value struct {
		RunID      worlds.RunID
		Tagged     string `cbor:"custom,omitempty"`
		Skipped    string `cbor:"-"`
		Attributes map[string]string
		Steps      []inner
		ByName     map[string]inner
		CreatedAt  time.Time
	}
	encoded, err := marshalRPC(value{
		RunID:      "wrun_1",
		Attributes: map[string]string{"Order_ID": "1"},
		Steps:      []inner{{StepID: "step_1"}},
		ByName:     map[string]inner{"Fetch": {StepID: "step_2"}},
		CreatedAt:  time.Unix(0, 0).UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := cbor.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if _, ok := decoded["custom"]; ok {
		t.Errorf("empty omitempty field is encoded: %v", decoded)
	}
	if _, ok := decoded["skipped"]; ok {
		t.Errorf("skipped field is encoded: %v", decoded)
	}
	if decoded["runId"] != "wrun_1" {
		t.Errorf("runId = %v", decoded["runId"])
	}
	if attributes := decoded["attributes"].(map[any]any); attributes["Order_ID"] != "1" {
		t.Errorf("attributes = %v", attributes)
	}
	if steps := decoded["steps"].([]any); steps[0].(map[any]any)["stepId"] != "step_1" {
		t.Errorf("steps = %v", steps)
	}
	if byName := decoded["byName"].(map[any]any); byName["Fetch"].(map[any]any)["stepId"] != "step_2" {
		t.Errorf("byName = %v", byName)
	}
	if _, ok := decoded["createdAt"].(time.Time); !ok {
		t.Errorf("createdAt = %#v", decoded["createdAt"])
	}

	var back value
	if err := cbor.Unmarshal(encoded, &back); err != nil || back.RunID != "wrun_1" || back.Steps[0].StepID != "step_1" {
		t.Fatalf("decoded = %#v, %v", back, err)
	}
}

func TestRPCEncodesTimesAsTaggedRFC3339(t *testing.T) {
	ctx := context.Background()
	world := testsupport.New(t, nil)
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runTime, WorkflowName: "time"}); err != nil {
		t.Fatal(err)
	}
	want, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: runTime})
	if err != nil {
		t.Fatal(err)
	}

	encoded := rpcOutput(t, NewServer(world), "runs.get", worlds.RunsGetParams{RunID: runTime})

	// The SDK's clients decode tag 0 as a Date, unlike untagged unix seconds.
	var fields map[string]cbor.RawMessage
	if err := cbor.Unmarshal(encoded, &fields); err != nil {
		t.Fatal(err)
	}
	if createdAt := fields["createdAt"]; len(createdAt) == 0 || createdAt[0] != 0xc0 {
		t.Fatalf("createdAt = %x, want tag 0", createdAt)
	}
	var got worlds.Run
	if err := cbor.Unmarshal(encoded, &got); err != nil {
		t.Fatal(err)
	}
	if !got.CreatedAt.Equal(want.CreatedAt) {
		t.Fatalf("CreatedAt = %v, want %v", got.CreatedAt, want.CreatedAt)
	}
}

func TestRemoteVectorWireDecodes(t *testing.T) {
	for file, vector := range remoteVectors(t, "remoteWire") {
		t.Run(file, func(t *testing.T) {
			encoded, err := hex.DecodeString(vector["cbor"].(string))
			if err != nil {
				t.Fatal(err)
			}
			var decoded any
			if err := cbor.Unmarshal(encoded, &decoded); err != nil {
				t.Fatal(err)
			}
			matchVector(t, "value", vector["value"], decoded, map[string]any{})
		})
	}
}

var runTime = worlds.NewRunID()
