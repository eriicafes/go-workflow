package worlds_test

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

func TestSDKMessagesRoundTrip(t *testing.T) {
	stepID := worlds.StepID("step_1")
	resumeAt := time.UnixMilli(1_700_000_001_000).UTC()
	until := time.UnixMilli(1_700_000_002_000).UTC()
	input := worlds.QueueInput{
		RunID:                        "wrun_1",
		WorkflowName:                 "order",
		StepID:                       &stepID,
		StepName:                     "charge",
		StepAttempt:                  2,
		StepResent:                   true,
		StepCreatedAt:                time.UnixMilli(1_700_000_000_123).UTC(),
		DeploymentMismatchRetryCount: 1,
		ReplayDivergenceCount:        3,
		RunSpecVersion:               9,
		CompleteWaits:                []string{"wait_1"},
		Recovery:                     true,
		WaitContinuation:             &worlds.WaitContinuation{CorrelationID: "wait_2", Attempt: 1, ResumeAt: &resumeAt},
		RunInput: &worlds.EventsCreateRunInput{
			RunID:        "wrun_1",
			WorkflowName: "order",
			Input:        []byte("input"),
			DeploymentID: "dpl_1",
			Attributes:   map[string]string{"tier": "gold"},
			StartHook:    &worlds.StartHook{Token: "token_1", HookID: "hook_1", TokenRetentionUntil: &until, Metadata: []byte("meta")},
		},
		RunEnvironment: "production",
		TraceCarrier:   map[string]string{"traceparent": "00-1"},
	}
	message, err := worlds.SDKMessage(input)
	if err != nil {
		t.Fatal(err)
	}
	read, err := worlds.ReadSDKMessage("order", message)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(read, input) {
		t.Fatalf("read %+v\nwant %+v", read, input)
	}
}

func TestRemoteVectorSDKMessages(t *testing.T) {
	for file, vector := range remoteVectors(t, "sdkMessage") {
		t.Run(file, func(t *testing.T) {
			want, err := json.Marshal(vector["message"])
			if err != nil {
				t.Fatal(err)
			}
			queue := vector["queueName"].(string)
			input, err := worlds.ReadSDKMessage(queue[len("__wkf_workflow_"):], want)
			if err != nil {
				t.Fatal(err)
			}
			got, err := worlds.SDKMessage(input)
			if err != nil {
				t.Fatal(err)
			}
			var wantValue, gotValue any
			_ = json.Unmarshal(want, &wantValue)
			_ = json.Unmarshal(got, &gotValue)
			if !reflect.DeepEqual(gotValue, wantValue) {
				t.Fatalf("wrote %s\nwant %s", got, want)
			}
		})
	}
}
