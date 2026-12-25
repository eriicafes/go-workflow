package workflowai_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/digitallysavvy/go-ai/pkg/ai"
	"github.com/digitallysavvy/go-ai/pkg/provider"
	"github.com/digitallysavvy/go-ai/pkg/provider/types"
	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/workflowai"
	"github.com/eriicafes/go-workflow/workflowtest"
)

func TestUIMessageChunksResume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		setup(text("Hello!"))
		_, all, err := chat(t, []workflowai.ModelMessage{user("hi")})
		if err != nil {
			t.Fatal(err)
		}

		testModel = &fakeModel{responses: []func() ([]provider.StreamChunk, error){text("Hello!")}}
		world := workflowtest.New(t, workflowtest.WithExecutor(testRegistry(ChatWorkflow)))
		defer world.Close()
		ctx := workflow.NewContext(t.Context(), workflow.NewClient(world))
		run, err := workflow.Start(ctx, Chat{Messages: []workflowai.ModelMessage{user("hi")}})
		if err != nil {
			t.Fatal(err)
		}
		reader, err := run.Reader(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var resumed []ai.UIMessageChunk
		for chunk := range workflowai.UIMessageChunks(ctx, reader, 4) {
			resumed = append(resumed, chunk)
		}
		if got, want := chunkTypes(resumed), chunkTypes(all[4:]); !slices.Equal(got, want) {
			t.Fatalf("resumed = %v, want %v", got, want)
		}
	})
}

// approvalTurn runs a turn that stops for approval of a bookFlight call.
func approvalTurn(t *testing.T) workflowai.Result {
	t.Helper()
	result, chunks, err := chat(t, []workflowai.ModelMessage{user("book LH123")})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"start", "start-step", "reset-step", "tool-input-available", "tool-approval-request", "finish-step", "finish"}
	if got := chunkTypes(chunks); !slices.Equal(got, want) {
		t.Fatalf("chunks = %v, want %v", got, want)
	}
	if chunks[4]["approvalId"] != "approval-c1" || chunks[4]["toolCallId"] != "c1" {
		t.Fatalf("approval chunk = %v", chunks[4])
	}
	if len(result.ToolCalls) != 1 || len(result.ToolResults) != 0 {
		t.Fatalf("result = %+v", result)
	}
	return result
}

// respond returns the UI messages a useChat client sends after the user
// responds to the approval request of the first turn.
func respond(t *testing.T, signature string, approved bool, input string) []workflowai.ModelMessage {
	t.Helper()
	approval := map[string]any{"id": "approval-c1", "approved": approved, "reason": "changed my mind"}
	if signature != "" {
		approval["signature"] = signature
	}
	data, _ := json.Marshal([]map[string]any{
		{"id": "u1", "role": "user", "parts": []any{map[string]any{"type": "text", "text": "book LH123"}}},
		{"id": "a1", "role": "assistant", "parts": []any{
			map[string]any{"type": "step-start"},
			map[string]any{"type": "tool-bookFlight", "toolCallId": "c1", "state": "approval-responded", "input": json.RawMessage(input), "approval": approval},
		}},
	})
	var messages []ai.UIMessage
	if err := json.Unmarshal(data, &messages); err != nil {
		t.Fatal(err)
	}
	converted, err := workflowai.ConvertToModelMessages(t.Context(), messages)
	if err != nil {
		t.Fatal(err)
	}
	return converted
}

func TestStreamApprovedToolCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		setup(toolCalls(call("c1", "bookFlight", `{"flightId":"LH123"}`)), text("Booked!"))
		t.Setenv("TOOL_APPROVAL_SECRET", "0123456789abcdef0123456789abcdef")
		testOptions.ToolApprovalSecret = &workflowai.ToolApprovalSecret{EnvironmentVariable: "TOOL_APPROVAL_SECRET"}
		first := approvalTurn(t)
		var signature string
		for _, part := range first.Messages[len(first.Messages)-1].Content {
			if part.Type == workflowai.PartToolApprovalRequest {
				signature = part.Signature
			}
		}
		if signature == "" {
			t.Fatal("approval request is not signed")
		}

		result, chunks, err := chat(t, respond(t, signature, true, `{"flightId":"LH123"}`))
		if err != nil {
			t.Fatal(err)
		}
		want := []string{"start", "start-step", "tool-output-available", "finish-step", "start-step", "reset-step", "text-start", "text-delta", "text-end", "finish-step", "finish"}
		if got := chunkTypes(chunks); !slices.Equal(got, want) {
			t.Fatalf("chunks = %v, want %v", got, want)
		}
		if chunks[2]["output"] == nil || string(chunks[2]["output"].(json.RawMessage)) != `"booked LH123"` {
			t.Fatalf("output chunk = %v", chunks[2])
		}
		if result.Text != "Booked!" {
			t.Fatalf("text = %q", result.Text)
		}
		// The model sees the executed result and no approval parts.
		prompt := testModel.prompts()[1]
		last := prompt[len(prompt)-1]
		if last.Role != types.RoleTool || len(last.Content) != 1 {
			t.Fatalf("prompt = %+v", prompt)
		}
	})
}

func TestStreamDeniedToolCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		setup(toolCalls(call("c1", "bookFlight", `{"flightId":"LH123"}`)), text("Okay, not booked."))
		approvalTurn(t)
		_, chunks, err := chat(t, respond(t, "", false, `{"flightId":"LH123"}`))
		if err != nil {
			t.Fatal(err)
		}
		if got := chunkTypes(chunks)[2]; got != "tool-output-denied" {
			t.Fatalf("chunks = %v", chunkTypes(chunks))
		}
		prompt := testModel.prompts()[1]
		result := prompt[len(prompt)-1].Content[0].(types.ToolResultContent)
		if result.Output.Type != types.ToolResultOutputExecutionDenied || result.Output.Reason != "changed my mind" {
			t.Fatalf("result = %+v", result.Output)
		}
	})
}

func TestStreamRejectsTamperedApproval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		setup(toolCalls(call("c1", "bookFlight", `{"flightId":"LH123"}`)), text("Something went wrong."))
		t.Setenv("TOOL_APPROVAL_SECRET", "0123456789abcdef0123456789abcdef")
		testOptions.ToolApprovalSecret = &workflowai.ToolApprovalSecret{EnvironmentVariable: "TOOL_APPROVAL_SECRET"}
		first := approvalTurn(t)
		signature := first.Messages[len(first.Messages)-1].Content[1].Signature

		// The client changes the approved input.
		_, chunks, err := chat(t, respond(t, signature, true, `{"flightId":"XX999"}`))
		if err != nil {
			t.Fatal(err)
		}
		// Like in the Workflow SDK, the model gets the rejected call's error
		// and the stream gets no output for it.
		for _, chunk := range chunks {
			if chunk["toolCallId"] == "c1" {
				t.Fatalf("chunk = %v", chunk)
			}
		}
		var sent string
		for _, message := range testModel.prompts()[1] {
			for _, part := range message.Content {
				if part, ok := part.(types.ToolResultContent); ok && part.ToolCallID == "c1" {
					data, _ := json.Marshal(part.Output)
					sent = string(data)
				}
			}
		}
		if !strings.Contains(sent, "invalid signature") {
			t.Fatalf("tool result = %s", sent)
		}
	})
}

func TestStreamForwardsProviderApprovals(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		providerCall := types.ToolCall{ID: "p1", ToolName: "mcpSearch", RawArguments: `{"query":"flights"}`, ProviderExecuted: true}
		setup(func() ([]provider.StreamChunk, error) {
			return []provider.StreamChunk{
				{Type: provider.ChunkTypeToolCall, ToolCall: &providerCall},
				{Type: provider.ChunkTypeToolApprovalRequest, ToolApprovalRequest: &types.ToolApprovalRequestContent{ApprovalID: "mcp-1", ToolCallID: "p1"}},
				{Type: provider.ChunkTypeFinish, FinishReason: types.FinishReasonToolCalls},
			}, nil
		}, text("Found flights."))

		// The provider's approval request reaches the client and ends the
		// turn.
		_, chunks, err := chat(t, []workflowai.ModelMessage{user("search flights")})
		if err != nil {
			t.Fatal(err)
		}
		want := []string{"start", "start-step", "reset-step", "tool-input-available", "tool-approval-request", "finish-step", "finish"}
		if got := chunkTypes(chunks); !slices.Equal(got, want) {
			t.Fatalf("chunks = %v, want %v", got, want)
		}
		if chunks[4]["approvalId"] != "mcp-1" || chunks[4]["toolCallId"] != "p1" {
			t.Fatalf("approval chunk = %v", chunks[4])
		}

		// The user's response is sent to the provider with its request.
		data, _ := json.Marshal([]map[string]any{
			{"id": "u1", "role": "user", "parts": []any{map[string]any{"type": "text", "text": "search flights"}}},
			{"id": "a1", "role": "assistant", "parts": []any{
				map[string]any{"type": "step-start"},
				map[string]any{"type": "tool-mcpSearch", "toolCallId": "p1", "state": "approval-responded", "providerExecuted": true, "input": map[string]any{"query": "flights"}, "approval": map[string]any{"id": "mcp-1", "approved": true}},
			}},
		})
		var messages []ai.UIMessage
		if err := json.Unmarshal(data, &messages); err != nil {
			t.Fatal(err)
		}
		converted, err := workflowai.ConvertToModelMessages(t.Context(), messages)
		if err != nil {
			t.Fatal(err)
		}
		result, chunks, err := chat(t, converted)
		if err != nil {
			t.Fatal(err)
		}
		if result.Text != "Found flights." || slices.Contains(chunkTypes(chunks), "tool-output-denied") {
			t.Fatalf("result = %+v, chunks = %v", result, chunkTypes(chunks))
		}
		var request *types.ToolApprovalRequestContent
		var response *types.ToolApprovalResponseContent
		for _, message := range testModel.prompts()[1] {
			for _, part := range message.Content {
				switch part := part.(type) {
				case types.ToolApprovalRequestContent:
					request = &part
				case types.ToolApprovalResponseContent:
					response = &part
				}
			}
		}
		if request == nil || request.ApprovalID != "mcp-1" {
			t.Fatalf("approval request = %+v", request)
		}
		if response == nil || response.ApprovalID != "mcp-1" || !response.Approved || !response.ProviderExecuted {
			t.Fatalf("approval response = %+v", response)
		}
	})
}

func TestStreamProviderApprovalPausesAfterLocalCalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		providerCall := types.ToolCall{ID: "p1", ToolName: "mcpSearch", RawArguments: `{}`, ProviderExecuted: true}
		localCall := call("c1", "getWeather", `{"city":"Lagos"}`)
		setup(func() ([]provider.StreamChunk, error) {
			return []provider.StreamChunk{
				{Type: provider.ChunkTypeToolCall, ToolCall: &localCall},
				{Type: provider.ChunkTypeToolCall, ToolCall: &providerCall},
				{Type: provider.ChunkTypeToolApprovalRequest, ToolApprovalRequest: &types.ToolApprovalRequestContent{ApprovalID: "mcp-1", ToolCallID: "p1"}},
				{Type: provider.ChunkTypeFinish, FinishReason: types.FinishReasonToolCalls},
			}, nil
		}, text("unused"))
		_, chunks, err := chat(t, []workflowai.ModelMessage{user("weather and search")})
		if err != nil {
			t.Fatal(err)
		}
		// The local call executes, then the turn waits for the user instead
		// of calling the model again.
		want := []string{"start", "start-step", "reset-step", "tool-input-available", "tool-input-available", "tool-approval-request", "tool-output-available", "finish-step", "finish"}
		if got := chunkTypes(chunks); !slices.Equal(got, want) {
			t.Fatalf("chunks = %v, want %v", got, want)
		}
		if weatherRuns != 1 || len(testModel.calls) != 1 {
			t.Fatalf("weather ran %d times, %d model calls", weatherRuns, len(testModel.calls))
		}
	})
}

// AI SDK: packages/workflow/src/to-ui-message-chunk.test.ts > createModelCallToUIChunkTransform > preserves the existing output when options are omitted
func TestSDKStreamUIChunks(t *testing.T) {
	chunks := sdkStreamTransform(t, sdkStreamText, 0)
	sdkStreamExpect(t, chunks, `[
		{"type":"start"},
		{"type":"start-step"},
		{"type":"text-start","id":"text-1"},
		{"type":"text-delta","id":"text-1","delta":"Hello"},
		{"type":"text-end","id":"text-1"},
		{"type":"finish-step"},
		{"type":"finish"}
	]`)
}

// AI SDK: packages/workflow/src/to-ui-message-chunk.test.ts > createModelCallToUIChunkTransform > resumes in UI chunk index space
func TestSDKStreamUIChunksResumeIndex(t *testing.T) {
	canonical := sdkStreamTransform(t, sdkStreamToolTurn, 0)
	if len(canonical) != 14 {
		t.Fatalf("%d chunks: %v", len(canonical), chunkTypes(canonical))
	}
	if got := chunkTypes(canonical[4:7]); !reflect.DeepEqual(got, []string{"text-end", "tool-input-start", "tool-input-delta"}) {
		t.Fatalf("chunks 4 to 7 = %v", got)
	}
	resumed := sdkStreamTransform(t, sdkStreamToolTurn, 4)
	if got, want := sdkStreamJSON(t, resumed), sdkStreamJSON(t, canonical[4:]); got != want {
		t.Fatalf("resumed = %s, want %s", got, want)
	}
}

// AI SDK: packages/workflow/src/to-ui-message-chunk.test.ts > createModelCallToUIChunkTransform > reconstructs the canonical $name stream at every cursor
func TestSDKStreamUIChunksEveryCursor(t *testing.T) {
	fixtures := []struct {
		name  string
		parts []workflowai.ModelCallStreamPart
	}{
		{"text", sdkStreamText},
		{"tool call", sdkStreamToolTurn},
		{"tool error", []workflowai.ModelCallStreamPart{
			{Type: "tool-input-start", ID: "call-1", ToolName: "weather"},
			{Type: "tool-input-delta", ID: "call-1", Delta: "{}"},
			{Type: "tool-input-end", ID: "call-1"},
			{Type: "tool-call", ToolCallID: "call-1", ToolName: "weather", Input: json.RawMessage(`{}`)},
			{Type: "tool-error", ToolCallID: "call-1", ToolName: "weather", Input: json.RawMessage(`{}`), Error: "Weather lookup failed"},
		}},
		{"ignored raw parts", []workflowai.ModelCallStreamPart{
			{Type: "text-start", ID: "text-1"},
			{Type: "model-call-start"},
			{Type: "model-call-response-metadata"},
			{Type: "raw", RawValue: json.RawMessage(`{"ignored":true}`)},
			{Type: "text-end", ID: "text-1"},
		}},
		{"step boundaries", []workflowai.ModelCallStreamPart{
			{Type: "text-start", ID: "text-1"},
			{Type: "text-end", ID: "text-1"},
			{Type: "finish-step"},
			{Type: "start-step"},
			{Type: "text-start", ID: "text-2"},
			{Type: "text-end", ID: "text-2"},
		}},
		{"signed tool approval", []workflowai.ModelCallStreamPart{
			{Type: "tool-call", ToolCallID: "call-1", ToolName: "weather", Input: json.RawMessage(`{"city":"London"}`)},
			{Type: "tool-approval-request", ApprovalID: "approval-call-1", ToolCallID: "call-1", Signature: "signed-approval"},
		}},
	}
	for _, fixture := range fixtures {
		t.Run(fixture.name, func(t *testing.T) {
			canonical := sdkStreamTransform(t, fixture.parts, 0)
			for cursor := 0; cursor <= len(canonical); cursor++ {
				resumed := sdkStreamTransform(t, fixture.parts, cursor)
				joined := append(append([]ai.UIMessageChunk{}, canonical[:cursor]...), resumed...)
				if got, want := sdkStreamJSON(t, joined), sdkStreamJSON(t, canonical); got != want {
					t.Fatalf("cursor %d: %s, want %s", cursor, got, want)
				}
			}
		})
	}
}

// AI SDK: packages/workflow/src/to-ui-message-chunk.test.ts > createModelCallToUIChunkTransform > omits the full stream when the UI cursor is past the end
func TestSDKStreamUIChunksCursorPastEnd(t *testing.T) {
	if chunks := sdkStreamTransform(t, sdkStreamToolTurn, 100); len(chunks) != 0 {
		t.Fatalf("chunks = %v", chunkTypes(chunks))
	}
}

// AI SDK: packages/workflow/src/to-ui-message-chunk.test.ts > createModelCallToUIChunkTransform > rejects invalid UI start index %s
func TestSDKStreamUIChunksRejectsNegativeIndex(t *testing.T) {
	// A Go int cannot be fractional, NaN, or infinite, so a negative index is
	// the invalid start index left.
	if chunks := sdkStreamTransform(t, sdkStreamText, -1); len(chunks) != 0 {
		t.Fatalf("chunks = %v", chunkTypes(chunks))
	}
}

// AI SDK: packages/workflow/src/to-ui-message-chunk.test.ts > workflow UI stream reset-step > converts reset-step model-call parts to UI message chunks
func TestSDKStreamResetStepChunk(t *testing.T) {
	chunk, ok := workflowai.ToUIMessageChunk(workflowai.ModelCallStreamPart{Type: "reset-step"})
	if !ok {
		t.Fatal("reset-step has no UI chunk")
	}
	sdkStreamExpect(t, []ai.UIMessageChunk{chunk}, `[{"type":"reset-step"}]`)
}

// AI SDK: packages/workflow/src/to-ui-message-chunk.test.ts > workflow UI stream reset-step > starts a new normalization frame after reset-step
func TestSDKStreamResetStepFrame(t *testing.T) {
	chunks := sdkStreamTransform(t, []workflowai.ModelCallStreamPart{
		{Type: "text-start", ID: "text-1"},
		{Type: "reset-step"},
		{Type: "text-start", ID: "text-1"},
		{Type: "text-delta", ID: "text-1", Text: "retry"},
		{Type: "text-end", ID: "text-1"},
	}, 0)
	sdkStreamExpect(t, chunks[2:len(chunks)-2], `[
		{"type":"text-start","id":"text-1"},
		{"type":"reset-step"},
		{"type":"text-start","id":"text-1"},
		{"type":"text-delta","id":"text-1","delta":"retry"},
		{"type":"text-end","id":"text-1"}
	]`)
}

// AI SDK: packages/workflow/src/to-ui-message-chunk.test.ts > workflow signed tool approvals > preserves the approval signature in the UI message chunk
func TestSDKStreamApprovalSignatureChunk(t *testing.T) {
	chunk, ok := workflowai.ToUIMessageChunk(workflowai.ModelCallStreamPart{
		Type:       "tool-approval-request",
		ApprovalID: "approval-call-1",
		ToolCallID: "call-1",
		Signature:  "signed-approval",
	})
	if !ok {
		t.Fatal("tool-approval-request has no UI chunk")
	}
	sdkStreamExpect(t, []ai.UIMessageChunk{chunk}, `[{"type":"tool-approval-request","approvalId":"approval-call-1","toolCallId":"call-1","signature":"signed-approval"}]`)
}

// AI SDK: packages/workflow/src/workflow-execution-result.test.ts > stream interpretation of execution outcomes > returns data for a %s outcome without an exception
func TestSDKStreamCompletedOutcome(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		setup(text("Hello!"))
		run := sdkApprovalRun(t, "stream", []workflowai.ModelMessage{user("hi")})
		if run.err != nil || run.result.Text != "Hello!" || run.result.Error != "" {
			t.Fatalf("result = %+v, err = %v", run.result, run.err)
		}
	})
}

// AI SDK: packages/workflow/src/workflow-execution-result.test.ts > stream interpretation of execution outcomes > returns data for a %s outcome without an exception
func TestSDKStreamAbortedOutcome(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		setup(toolCalls(call("c1", "getWeather", `{"city":"Lagos"}`)), hang)
		testOptions.Timeout = 30 * time.Second
		run := sdkApprovalRun(t, "stream", []workflowai.ModelMessage{user("weather in Lagos?")})
		if run.err != nil || len(run.result.Steps) != 1 {
			t.Fatalf("result = %+v, err = %v", run.result, run.err)
		}
	})
}

// AI SDK: packages/workflow/src/workflow-execution-result.test.ts > stream interpretation of execution outcomes > preserves a model stream failure as an own error property: %s
func TestSDKStreamModelStreamFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		setup(func() ([]provider.StreamChunk, error) {
			return []provider.StreamChunk{
				{Type: provider.ChunkTypeError, Text: "model failure"},
				{Type: provider.ChunkTypeFinish, FinishReason: types.FinishReasonError},
			}, nil
		})
		run := sdkApprovalRun(t, "stream", []workflowai.ModelMessage{user("hi")})
		if run.err != nil || run.result.Error != "model failure" {
			t.Fatalf("result = %+v, err = %v", run.result, run.err)
		}
	})
}

// AI SDK: packages/workflow/src/workflow-execution-result.test.ts > stream interpretation of execution outcomes > rejects an execution failure even when its value is undefined: %s
func TestSDKStreamExecutionFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		setup(text("unused"))
		testOptions.PrepareStep = func(context.Context, workflowai.PrepareStepInfo) (workflowai.PrepareStepResult, error) {
			return workflowai.PrepareStepResult{}, errors.New("execution failure")
		}
		run := sdkApprovalRun(t, "stream", []workflowai.ModelMessage{user("hi")})
		if run.err == nil || !strings.Contains(run.err.Error(), "execution failure") {
			t.Fatalf("err = %v", run.err)
		}
	})
}

// AI SDK: packages/workflow/src/workflow-execution-result.test.ts > stream interpretation of execution outcomes > preserves a thrown abort separately from an abort returned as data
func TestSDKStreamThrownAbort(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		setup(text("unused"))
		testOptions.PrepareStep = func(context.Context, workflowai.PrepareStepInfo) (workflowai.PrepareStepResult, error) {
			return workflowai.PrepareStepResult{}, context.Canceled
		}
		run := sdkApprovalRun(t, "stream", []workflowai.ModelMessage{user("hi")})
		if run.err == nil || !strings.Contains(run.err.Error(), context.Canceled.Error()) {
			t.Fatalf("err = %v", run.err)
		}
	})
}

var sdkStreamText = []workflowai.ModelCallStreamPart{
	{Type: "text-start", ID: "text-1"},
	{Type: "text-delta", ID: "text-1", Text: "Hello"},
	{Type: "text-end", ID: "text-1"},
}

var sdkStreamToolTurn = []workflowai.ModelCallStreamPart{
	{Type: "text-start", ID: "text-1"},
	{Type: "text-delta", ID: "text-1", Text: "Checking"},
	{Type: "text-end", ID: "text-1"},
	{Type: "tool-input-start", ID: "call-1", ToolName: "weather"},
	{Type: "tool-input-delta", ID: "call-1", Delta: `{"city":"London"}`},
	{Type: "tool-input-end", ID: "call-1"},
	{Type: "tool-call", ToolCallID: "call-1", ToolName: "weather", Input: json.RawMessage(`{"city":"London"}`)},
	{Type: "tool-result", ToolCallID: "call-1", ToolName: "weather", Input: json.RawMessage(`{"city":"London"}`), Output: json.RawMessage(`{"temperature":18}`)},
	{Type: "text-start", ID: "text-2"},
	{Type: "text-delta", ID: "text-2", Text: "It is 18°C."},
	{Type: "text-end", ID: "text-2"},
}

// sdkStreamTransform reads parts as a run stream with UIMessageChunks from
// uiStartIndex.
func sdkStreamTransform(t *testing.T, parts []workflowai.ModelCallStreamPart, uiStartIndex int) []ai.UIMessageChunk {
	t.Helper()
	reader := &sdkStreamReader{}
	for _, part := range parts {
		data, err := json.Marshal(part)
		if err != nil {
			t.Fatal(err)
		}
		reader.chunks = append(reader.chunks, data)
	}
	var chunks []ai.UIMessageChunk
	for chunk := range workflowai.UIMessageChunks(t.Context(), reader, uiStartIndex) {
		chunks = append(chunks, chunk)
	}
	return chunks
}

// sdkStreamReader is a closed run stream holding chunks.
type sdkStreamReader struct {
	chunks [][]byte
	next   int
}

func (r *sdkStreamReader) Next() (workflow.StreamChunk, error) {
	if r.next == len(r.chunks) {
		return workflow.StreamChunk{}, io.EOF
	}
	r.next++
	return workflow.StreamChunk{Index: r.next - 1, Data: r.chunks[r.next-1]}, nil
}

func (r *sdkStreamReader) Read(data []byte) (int, error) {
	chunk, err := r.Next()
	return copy(data, chunk.Data), err
}

func (r *sdkStreamReader) TailIndex() (int, error) { return len(r.chunks) - 1, nil }

// sdkStreamJSON returns chunks as normalized JSON.
func sdkStreamJSON(t *testing.T, chunks []ai.UIMessageChunk) string {
	t.Helper()
	if chunks == nil {
		chunks = []ai.UIMessageChunk{}
	}
	data, err := json.Marshal(chunks)
	if err != nil {
		t.Fatal(err)
	}
	var value any
	if err := json.Unmarshal(data, &value); err != nil {
		t.Fatal(err)
	}
	data, _ = json.Marshal(value)
	return string(data)
}

// sdkStreamExpect checks that chunks encode to the JSON want.
func sdkStreamExpect(t *testing.T, chunks []ai.UIMessageChunk, want string) {
	t.Helper()
	var value any
	if err := json.Unmarshal([]byte(want), &value); err != nil {
		t.Fatal(err)
	}
	normalized, _ := json.Marshal(value)
	if got := sdkStreamJSON(t, chunks); got != string(normalized) {
		t.Fatalf("chunks = %s, want %s", got, normalized)
	}
}
