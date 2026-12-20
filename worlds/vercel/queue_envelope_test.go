package vercelworld

import (
	"encoding/hex"
	"reflect"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// The hex below is cbor-x's encode of the same objects, as the native
// crates/world-vercel tests check it.

const envelopeRunID = "wrun_41ARZ3NDEK0GV4RRFFQ69G5FAV"

var envelopeNow = time.UnixMilli(1_742_984_105_076).UTC()

func TestQueueEnvelopeOfAStepMessageEncodesAsCBORX(t *testing.T) {
	message := queueEnvelope{
		Payload: worlds.QueuePayload{WorkflowInvoke: &worlds.WorkflowInvokePayload{
			RunID:      envelopeRunID,
			StepID:     "step_1",
			StepName:   "add",
			StepInput:  &worlds.StepDispatchInput{Input: []byte{1, 2, 3}},
			RunContext: &worlds.RunDispatchContext{DeploymentID: "dpl_1", SpecVersion: 9, StartedAt: envelopeNow, RootRunID: envelopeRunID},
		}},
		QueueName:    "__wkf_workflow_sum",
		DeploymentID: "dpl_1",
	}
	checkEnvelope(t, message, "b90003677061796c6f6164b900056572756e4964781f7772756e5f343141525a334e44454b304756345252464651363947354641566673746570496466737465705f3168737465704e616d65636164646973746570496e707574b9000165696e707574d840430102036a72756e436f6e74657874b900046c6465706c6f796d656e7449646564706c5f316b7370656356657273696f6e0969737461727465644174fb42795d1f2cc7400069726f6f7452756e4964781f7772756e5f343141525a334e44454b304756345252464651363947354641566971756575654e616d65725f5f776b665f776f726b666c6f775f73756d6c6465706c6f796d656e7449646564706c5f31")
}

func TestQueueEnvelopeOfAFirstMessageEncodesAsCBORX(t *testing.T) {
	resumeAt, hopAt := envelopeNow, time.UnixMilli(1_742_980_000_000).UTC()
	until := time.UnixMilli(1_742_984_105_000).UTC()
	message := queueEnvelope{
		Payload: worlds.QueuePayload{WorkflowInvoke: &worlds.WorkflowInvokePayload{
			RunID:            envelopeRunID,
			RunSpecVersion:   9,
			CompleteWaits:    []string{"wait_1"},
			WaitContinuation: &worlds.WaitContinuation{CorrelationID: "wait_1", Attempt: 2, ResumeAt: &resumeAt, HopAt: &hopAt},
			RunInput: &worlds.RunInput{
				Input:        []byte{100, 101},
				DeploymentID: "dpl_1",
				WorkflowName: "sum",
				SpecVersion:  9,
				StartHook:    &worlds.StartHook{Token: "tok", TokenRetentionUntil: &until, Metadata: []byte{9}},
			},
			TraceCarrier:     map[string]string{"traceparent": "00-1-2-01"},
			ReplayDivergence: &worlds.ReplayDivergence{Count: 2},
		}},
		QueueName: "__wkf_workflow_sum",
	}
	checkEnvelope(t, message, "b90002677061796c6f6164b900076572756e4964781f7772756e5f343141525a334e44454b304756345252464651363947354641566e72756e5370656356657273696f6e096c747261636543617272696572b900016b7472616365706172656e746930302d312d322d3031707265706c6179446976657267656e6365b90002676576656e7449646065636f756e74027077616974436f6e74696e756174696f6eb900046d636f7272656c6174696f6e496466776169745f3167617474656d7074026a726573756d6541744d73fb42795d1f2cc7400067686f7041744d73fb42795d1b429000006d636f6d706c65746557616974738166776169745f316872756e496e707574b9000565696e707574d8404264656c6465706c6f796d656e7449646564706c5f316c776f726b666c6f774e616d656373756d6b7370656356657273696f6e09697374617274486f6f6bb9000365746f6b656e63746f6b73746f6b656e526574656e74696f6e556e74696cc11a67e3d3a9686d65746164617461d84041096971756575654e616d65725f5f776b665f776f726b666c6f775f73756d")
}

func TestQueueEnvelopeOfALockTickAndAHealthCheckEncodesAsCBORX(t *testing.T) {
	checkEnvelope(t, queueEnvelope{
		Payload:      worlds.QueuePayload{LockTick: &worlds.LockTickPayload{ID: "lock:a", DeploymentID: "dpl_1"}},
		QueueName:    "__wkf_workflow_$lock-ticks",
		DeploymentID: "dpl_1",
	}, "b90003677061796c6f6164b900036a5f5f6c6f636b5469636bf5626964666c6f636b3a616c6465706c6f796d656e7449646564706c5f316971756575654e616d65781a5f5f776b665f776f726b666c6f775f246c6f636b2d7469636b736c6465706c6f796d656e7449646564706c5f31")
	checkEnvelope(t, queueEnvelope{
		Payload:   worlds.QueuePayload{HealthCheck: &worlds.HealthCheckPayload{CorrelationID: "c1", ProbeRunID: "wrun_1"}},
		QueueName: "__wkf_workflow_health_check",
	}, "b90002677061796c6f6164b900036d5f5f6865616c7468436865636bf56d636f7272656c6174696f6e49646263316a70726f626552756e4964667772756e5f316971756575654e616d65781b5f5f776b665f776f726b666c6f775f6865616c74685f636865636b")
}

func TestQueueEnvelopeDecodesJSONMessages(t *testing.T) {
	// The SDK's JSON transport, of runs before spec 3.
	message, err := decodeQueueEnvelope([]byte(`{"payload":{"runId":"wrun_1","requestedAt":"2025-03-26T10:15:05.076Z","runSpecVersion":2},"queueName":"__wkf_workflow_sum"}`))
	if err != nil {
		t.Fatal(err)
	}
	if invoke := message.Payload.WorkflowInvoke; message.QueueName != "__wkf_workflow_sum" || invoke == nil || invoke.RunID != "wrun_1" || invoke.RunSpecVersion != 2 {
		t.Fatalf("message = %+v", message)
	}
}

func TestQueueEnvelopeDecodesWhatTheSDKLeavesOut(t *testing.T) {
	// A health check's legacy runId names its probe run, and a run context
	// without a root run is its own run's.
	check, err := decodeQueueEnvelope([]byte(`{"payload":{"__healthCheck":true,"correlationId":"c1","runId":"wrun_1"},"queueName":"__wkf_workflow_health_check"}`))
	if err != nil || check.Payload.HealthCheck == nil || check.Payload.HealthCheck.ProbeRunID != "wrun_1" {
		t.Fatalf("health check = %+v err=%v", check.Payload.HealthCheck, err)
	}
	flow, err := decodeQueueEnvelope([]byte(`{"payload":{"runId":"wrun_1","runContext":{"deploymentId":"dpl_1","specVersion":9,"startedAt":"2025-03-26T10:15:05.076Z"},"stepCreatedAt":1742984105076.4},"queueName":"__wkf_workflow_sum","deploymentId":""}`))
	if err != nil {
		t.Fatal(err)
	}
	invoke := flow.Payload.WorkflowInvoke
	if flow.DeploymentID != "" || invoke.RunContext.RootRunID != "wrun_1" || !invoke.RunContext.StartedAt.Equal(envelopeNow) || !invoke.StepCreatedAt.Equal(envelopeNow) {
		t.Fatalf("flow = %+v %+v", flow, invoke.RunContext)
	}
	// Only a workflow's queue carries runs.
	if _, err := decodeQueueEnvelope([]byte(`{"payload":{"runId":"wrun_1"},"queueName":"__wkf_step_sum"}`)); err == nil {
		t.Fatal("a run's message on a step queue decoded")
	}
}

// checkEnvelope checks that message encodes as want and decodes back to
// itself.
func checkEnvelope(t *testing.T, message queueEnvelope, want string) {
	t.Helper()
	encoded, err := message.encode()
	if err != nil {
		t.Fatal(err)
	}
	if got := hex.EncodeToString(encoded); got != want {
		t.Fatalf("encoded\n%s\nwant\n%s", got, want)
	}
	decoded, err := decodeQueueEnvelope(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(decoded, message) {
		t.Fatalf("decoded %+v\nwant %+v", decoded.Payload.WorkflowInvoke, message.Payload.WorkflowInvoke)
	}
}
