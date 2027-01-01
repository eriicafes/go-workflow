package vercelworld

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	"github.com/fxamacker/cbor/v2"
)

func TestStepsListReturnsANotFound(t *testing.T) {
	world := newBackendWorld(t, func(writer http.ResponseWriter, request *http.Request) {
		writeError(writer, http.StatusNotFound, "run-not-found", "run not found")
	})
	if _, err := world.StepsList(context.Background(), worlds.StepsListInput{RunID: "wrun_1"}); statusOf(err) != http.StatusNotFound {
		t.Fatalf("steps of a missing run = %v, want the backend's 404", err)
	}
}

func TestRunsGetManyReadsEachRunOnce(t *testing.T) {
	var reads atomic.Int32
	world := newBackendWorld(t, func(writer http.ResponseWriter, request *http.Request) {
		reads.Add(1)
		switch id := request.URL.Path[strings.LastIndex(request.URL.Path, "/")+1:]; id {
		case "wrun_missing":
			writeError(writer, http.StatusNotFound, "run-not-found", "run not found")
		case "wrun_refused":
			writeError(writer, http.StatusForbidden, "forbidden", "forbidden")
		default:
			writeCBOR(writer, map[string]any{"runId": id, "status": "completed"})
		}
	})
	runs, err := worlds.GetRuns(context.Background(), world, worlds.RunsGetManyInput{RunIDs: []worlds.RunID{"wrun_b", "wrun_missing", "wrun_a", "wrun_b"}})
	if err != nil || len(runs) != 4 || runs[0].RunID != "wrun_b" || runs[1] != nil || runs[2].RunID != "wrun_a" || runs[3].RunID != "wrun_b" || runs[3] == runs[0] {
		t.Fatalf("runs = %+v err=%v", runs, err)
	}
	if reads.Load() != 3 {
		t.Fatalf("reads = %d, want 3", reads.Load())
	}
	if _, err := world.RunsGetMany(context.Background(), worlds.RunsGetManyInput{RunIDs: []worlds.RunID{"wrun_a", "wrun_refused"}}); statusOf(err) != http.StatusForbidden {
		t.Fatalf("a refused read = %v, want the backend's 403", err)
	}
}

func TestListsKeepTheCursorOnTheLastPage(t *testing.T) {
	world := newBackendWorld(t, func(writer http.ResponseWriter, request *http.Request) {
		writeCBOR(writer, map[string]any{"data": []map[string]any{}, "cursor": "resume", "hasMore": false})
	})
	page, err := world.StepsList(context.Background(), worlds.StepsListInput{RunID: "wrun_1"})
	if err != nil {
		t.Fatal(err)
	}
	if page.Cursor != "resume" || page.HasMore {
		t.Fatalf("last page = %+v, want the backend's cursor", page)
	}

	all, _, _ := newWorlds(t, 1)
	ctx := context.Background()
	runID := worlds.NewRunID()
	if _, err := all[0].EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "cursor", Input: []byte(`"x"`)}); err != nil {
		t.Fatal(err)
	}
	events, err := all[0].EventsList(ctx, worlds.EventsListInput{RunID: runID})
	if err != nil {
		t.Fatal(err)
	}
	if events.HasMore || len(events.Data) == 0 || events.Cursor == "" {
		t.Fatalf("last events page = %+v, want the backend's cursor", events.PaginatedResponse)
	}
}

// TestHooksListReadsAPageWithOneRequest checks that listing a run's hooks takes
// one request however many there are, and returns each as HooksGet does.
func TestHooksListReadsAPageWithOneRequest(t *testing.T) {
	all, _, backend := newWorlds(t, 1)
	world, ctx := all[0], context.Background()
	owner, run := newCallRun(t, world), newCallRun(t, world)
	create := func(run *callRun, hookID string, data protocol.HookCreatedData) {
		t.Helper()
		encoded, err := protocol.Marshal(data)
		if err != nil {
			t.Fatal(err)
		}
		run.commit(t, worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: hookID, Data: encoded})
	}
	create(owner, "hook_owner", protocol.HookCreatedData{Token: "taken"})
	create(run, "hook_forced", protocol.HookCreatedData{Token: "taken", Force: true})
	create(run, "hook_plain", protocol.HookCreatedData{Token: "plain"})
	create(run, "hook_web", protocol.HookCreatedData{Token: "web", IsWebhook: true, Metadata: []byte("meta")})
	create(run, "hook_system", protocol.HookCreatedData{Token: "system", IsSystem: true})
	for index := range 20 {
		create(run, fmt.Sprintf("hook_%02d", index), protocol.HookCreatedData{Token: fmt.Sprint("token-", index)})
	}

	requests := func() int {
		backend.mu.Lock()
		defer backend.mu.Unlock()
		total := 0
		for _, count := range backend.requests {
			total += count
		}
		return total
	}
	for _, resolve := range []worlds.ResolveData{worlds.ResolveDataAll, worlds.ResolveDataNone} {
		before := requests()
		page, err := world.HooksList(ctx, worlds.HooksListInput{RunID: run.id, Pagination: worlds.PaginationOptions{Limit: 100}, ResolveData: resolve})
		if err != nil || len(page.Data) != 24 {
			t.Fatalf("%d hooks, %v, want 24", len(page.Data), err)
		}
		if made := requests() - before; made != 1 {
			t.Fatalf("listing 24 hooks made %d requests, want 1", made)
		}
		for _, hook := range page.Data {
			got, err := world.HooksGet(ctx, worlds.HooksGetInput{HookID: hook.HookID, ResolveData: resolve})
			if err != nil || !reflect.DeepEqual(hook, got) {
				t.Fatalf("listed hook = %+v, want %+v, %v", hook, got, err)
			}
		}
		if hook := page.Data[0]; hook.HookID != "hook_forced" || hook.ClaimedFrom == nil || hook.ClaimedFrom.RunID != owner.id {
			t.Fatalf("forced hook = %+v, want the claim's owner", hook)
		}
	}
}

func TestRunsWaitFallsBackToPlainReads(t *testing.T) {
	t.Setenv("WORKFLOW_REQUEST_TIMEOUT_MS", "")
	shorten(t, &readRetryBase, time.Millisecond)
	synctest.Test(t, func(t *testing.T) {
		for _, test := range []struct {
			name   string
			status int
			held   int32
		}{
			// The route is missing, an intermediary gave up on the hold, as it
			// did on each retry of it, or the hold outlived the request's own
			// deadline.
			{"a missing route", http.StatusNotFound, 1},
			{"a gateway timeout", http.StatusGatewayTimeout, maxReadRetries + 1},
			{"a hold past the request's deadline", 0, 1},
		} {
			var held, plain atomic.Int32
			world := newPipedBackendWorld(t, func(writer http.ResponseWriter, request *http.Request) {
				if !strings.HasSuffix(request.URL.Path, "/status") {
					plain.Add(1)
					writeCBOR(writer, map[string]any{"runId": "wrun_1", "status": "completed"})
					return
				}
				held.Add(1)
				if test.status == 0 {
					<-request.Context().Done()
					return
				}
				writeError(writer, test.status, "", "no")
			})
			if test.status == 0 {
				// The hold asked for is the timeout less its headroom, which the
				// backend here ignores.
				shorten(t, &runWaitHeadroom, 10*time.Millisecond)
				shorten(t, &defaultRequestTimeout, time.Second)
			}
			run, err := world.RunsWaitForTerminalStatus(context.Background(), worlds.RunsWaitForTerminalStatusInput{RunID: "wrun_1", Timeout: time.Minute})
			if err != nil || run.Status != worlds.StatusCompleted || held.Load() != test.held || plain.Load() != 1 {
				t.Errorf("%s: %+v, %v after %d held and %d plain reads, want the run from one plain read", test.name, run.Status, err, held.Load(), plain.Load())
			}
		}
		// A backend that is unwell is reported, not read around.
		world := newPipedBackendWorld(t, func(writer http.ResponseWriter, request *http.Request) {
			writeError(writer, http.StatusBadRequest, "validation-error", "no")
		})
		if _, err := world.RunsWaitForTerminalStatus(context.Background(), worlds.RunsWaitForTerminalStatusInput{RunID: "wrun_1", Timeout: time.Minute}); statusOf(err) != http.StatusBadRequest {
			t.Fatalf("refused wait = %v, want the backend's 400", err)
		}
	})
}

func TestRunsWaitAsksForTheHoldItsDeadlineAllows(t *testing.T) {
	t.Setenv("WORKFLOW_REQUEST_TIMEOUT_MS", "")
	var waits []string
	world := newBackendWorld(t, func(writer http.ResponseWriter, request *http.Request) {
		waits = append(waits, request.URL.Query().Get("waitMs"))
		writeCBOR(writer, map[string]any{"runId": "wrun_1", "status": "completed"})
	})
	ctx := context.Background()
	if _, err := world.RunsWaitForTerminalStatus(ctx, worlds.RunsWaitForTerminalStatusInput{RunID: "wrun_1", Timeout: time.Hour}); err != nil {
		t.Fatal(err)
	}
	// With a deadline no longer than the headroom, there is no hold to ask for.
	t.Setenv("WORKFLOW_REQUEST_TIMEOUT_MS", "10000")
	if _, err := world.RunsWaitForTerminalStatus(ctx, worlds.RunsWaitForTerminalStatusInput{RunID: "wrun_1", Timeout: time.Hour}); err != nil {
		t.Fatal(err)
	}
	if want := []string{"50000", ""}; !reflect.DeepEqual(waits, want) {
		t.Fatalf("waits asked for = %q, want %q", waits, want)
	}
}

func TestEntityViewsReturnPayloadsUncompressed(t *testing.T) {
	text := bytes.Repeat([]byte(`["a long value"]`), 200)
	plain := append([]byte(worlds.PayloadPrefixDevalue), text...)
	encrypted := append([]byte(worlds.PayloadPrefixEncrypted), "sealed"...)
	for _, codec := range []string{"gzip", "zstd"} {
		t.Setenv("WORKFLOW_COMPRESSION_CODEC", codec)
		stored, err := worlds.EncodeDevaluePayload(text, worlds.PayloadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Equal(stored, plain) {
			t.Fatalf("%s did not compress the payload", codec)
		}
		world := newBackendWorld(t, func(writer http.ResponseWriter, request *http.Request) {
			switch {
			case strings.Contains(request.URL.Path, "/steps/"):
				writeCBOR(writer, map[string]any{"runId": "wrun_1", "stepId": "step_1", "status": "completed", "input": stored, "output": stored})
			case strings.HasSuffix(request.URL.Path, "/events"):
				writer.Header().Set("Content-Type", frameContentType)
				_, _ = writer.Write(eventFrames(t, true))
			default:
				writeCBOR(writer, map[string]any{"runId": "wrun_1", "status": "completed", "input": stored, "output": encrypted})
			}
		})
		ctx := context.Background()
		run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: "wrun_1"})
		if err != nil || !bytes.Equal(run.Input, plain) || !bytes.Equal(run.Output, encrypted) {
			t.Fatalf("%s run = input %d bytes, output %q, %v, want the payload inside the compression and the encrypted one as stored", codec, len(run.Input), run.Output, err)
		}
		step, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: "wrun_1", StepID: "step_1"})
		if err != nil || !bytes.Equal(step.Input, plain) || !bytes.Equal(step.Output, plain) {
			t.Fatalf("%s step = %d and %d bytes, %v", codec, len(step.Input), len(step.Output), err)
		}
	}
	// A payload that only looks compressed is returned as stored.
	if broken := append([]byte("gzip"), "not gzip"...); !bytes.Equal(decompressPayload(broken), broken) {
		t.Fatal("a payload that does not decompress was changed")
	}
}

// The backend's encoder writes a Uint8Array payload under CBOR tag 64.
func TestEntityViewsReadTaggedPayloads(t *testing.T) {
	input := []byte(`devl[{"ChatID":1},948721655]`)
	world := newBackendWorld(t, func(writer http.ResponseWriter, request *http.Request) {
		if strings.HasSuffix(request.URL.Path, "/events") {
			writer.Header().Set("Content-Type", frameContentType)
			_, _ = writer.Write(eventFrames(t, true))
			return
		}
		writeCBOR(writer, map[string]any{"runId": "wrun_1", "status": "running", "input": uint8Array(input), "createdAt": time.Now(), "updatedAt": time.Now()})
	})
	run, err := world.RunsGet(context.Background(), worlds.RunsGetInput{RunID: "wrun_1"})
	if err != nil || !bytes.Equal(run.Input, input) {
		t.Fatalf("run input = %q err=%v, want %q", run.Input, err, input)
	}
}

func TestPayloadBytesRefusesWhatIsNotBytes(t *testing.T) {
	for _, value := range []any{nil, []byte{}, cbor.Tag{Number: tagUint8Array, Content: []byte{}}} {
		if data, err := payloadBytes(value); data != nil || err != nil {
			t.Errorf("payloadBytes(%#v) = %q, %v, want no payload", value, data, err)
		}
	}
	for _, value := range []any{"devl[1]", map[string]any{"_type": "RemoteRef", "key": "k"}, cbor.Tag{Number: 24, Content: []byte("x")}, cbor.Tag{Number: tagUint8Array, Content: "x"}} {
		if data, err := payloadBytes(value); err == nil {
			t.Errorf("payloadBytes(%#v) = %q, want an error", value, data)
		}
	}
}

func TestInBandWriteReadsAnIncompleteReportAsMore(t *testing.T) {
	event := map[string]any{"runId": "wrun_1", "eventId": string(worlds.EventIDForSlot(3)), "eventType": "wait_created", "correlationId": "wait_a", "createdAt": time.Now(), "specVersion": worlds.SpecVersionMaxSupported, "eventData": map[string]any{"resumeAt": time.Now()}}
	world := newBackendWorld(t, func(writer http.ResponseWriter, request *http.Request) {
		if strings.HasSuffix(request.URL.Path, "/events/batch") {
			writeCBOR(writer, map[string]any{"results": []map[string]any{{"status": http.StatusOK, "event": event}}, "allocated": 1, "reportIncomplete": true})
			return
		}
		writeCBOR(writer, map[string]any{"event": event, "allocated": 1, "reportIncomplete": true})
	})
	ctx := context.Background()
	held, inBand := 2, 2
	data, _ := protocol.Marshal(protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(time.Now().Add(time.Hour).UnixMilli())})
	create := worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_a", Data: data}
	result, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: "wrun_1", Event: create, EventCount: &held, InBand: true, ExpectedSeqInBand: new(inBand)})
	if err != nil {
		t.Fatal(err)
	}
	if !result.HasMore || result.Events == nil {
		t.Fatalf("write with an incomplete report = %+v, want HasMore", result)
	}
	batch, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: "wrun_1", Events: []worlds.EventsCreateRequest{create}, EventCount: &held, InBand: true, ExpectedSeqInBand: new(inBand)})
	if err != nil {
		t.Fatal(err)
	}
	if !batch.HasMore || batch.Events == nil {
		t.Fatalf("batch with an incomplete report = %+v, want HasMore", batch)
	}
}

// eventFrames returns the list frames of the events at slots, and an end
// frame naming the last as the cursor when end is set.
func eventFrames(t *testing.T, end bool, slots ...uint64) []byte {
	t.Helper()
	var out []byte
	var err error
	for _, slot := range slots {
		if out, err = encodeFrame(out, map[string]any{"runId": "wrun_1", "eventId": string(worlds.EventIDForSlot(slot)), "eventType": "run_cancelled", "createdAt": time.Now(), "specVersion": worlds.SpecVersionMaxSupported}, nil); err != nil {
			t.Fatal(err)
		}
	}
	if end {
		meta := map[string]any{"_end": 1, "hasMore": false}
		if len(slots) > 0 {
			meta["next"] = "eid:" + string(worlds.EventIDForSlot(slots[len(slots)-1]))
		}
		if out, err = encodeFrame(out, meta, nil); err != nil {
			t.Fatal(err)
		}
	}
	return out
}

func TestWholeLogReadWaitsOutARateLimit(t *testing.T) {
	shorten(t, &throttleMinWait, time.Millisecond)
	var mu sync.Mutex
	var queries []string
	world := newBackendWorld(t, func(writer http.ResponseWriter, request *http.Request) {
		mu.Lock()
		queries = append(queries, request.URL.RawQuery)
		first := len(queries) == 1
		mu.Unlock()
		if first {
			writer.WriteHeader(http.StatusTooManyRequests)
			return
		}
		writer.Header().Set("Content-Type", frameContentType)
		_, _ = writer.Write(eventFrames(t, true, 1, 2))
	})
	ctx := context.Background()
	page, err := world.EventsList(ctx, worlds.EventsListInput{RunID: "wrun_1"})
	if err != nil || len(page.Data) != 2 || len(queries) != 2 || queries[0] != queries[1] {
		t.Fatalf("whole log behind a rate limit = %d events, %v after %q, want the same page asked for again", len(page.Data), err, queries)
	}
	// A page with a limit, and a correlation listing, return the rate limit.
	var throttled *worlds.ThrottleError
	queries = nil
	if _, err := world.EventsList(ctx, worlds.EventsListInput{RunID: "wrun_1", Pagination: worlds.PaginationOptions{Limit: 10}}); !errors.As(err, &throttled) {
		t.Fatalf("limited page behind a rate limit = %v, want the ThrottleError", err)
	}
	queries = nil
	if _, err := world.EventsListByCorrelationID(ctx, worlds.EventsListByCorrelationIDInput{RunID: "wrun_1", CorrelationID: "step_1"}); !errors.As(err, &throttled) {
		t.Fatalf("correlation listing behind a rate limit = %v, want the ThrottleError", err)
	}
}

func TestWholeLogReadContinuesAnAnswerCutOff(t *testing.T) {
	var mu sync.Mutex
	var cursors []string
	cut := 1
	world := newBackendWorld(t, func(writer http.ResponseWriter, request *http.Request) {
		mu.Lock()
		cursors = append(cursors, request.URL.Query().Get("cursor"))
		count := len(cursors)
		mu.Unlock()
		writer.Header().Set("Content-Type", frameContentType)
		if count <= cut {
			// Whole events, then the body ends without its end frame.
			_, _ = writer.Write(eventFrames(t, false, uint64(2*count-1), uint64(2*count)))
			return
		}
		_, _ = writer.Write(eventFrames(t, true, uint64(2*count-1)))
	})
	ctx := context.Background()
	page, err := world.EventsList(ctx, worlds.EventsListInput{RunID: "wrun_1"})
	if err != nil || len(page.Data) != 3 || page.Cursor != "eid:"+string(worlds.EventIDForSlot(3)) {
		t.Fatalf("log cut off once = %d events, cursor %q, %v, want all three", len(page.Data), page.Cursor, err)
	}
	if want := "eid:" + string(worlds.EventIDForSlot(2)); len(cursors) != 2 || cursors[0] != "" || cursors[1] != want {
		t.Fatalf("cursors asked for = %q, want the read continued after %s", cursors, want)
	}
	// It is continued twice and no more.
	cursors, cut = nil, maxPartialReads+1
	var truncated *truncatedError
	if _, err := world.EventsList(ctx, worlds.EventsListInput{RunID: "wrun_1"}); !errors.As(err, &truncated) || len(cursors) != maxPartialReads+1 {
		t.Fatalf("log cut off every time = %v after %d requests, want its failure after %d", err, len(cursors), maxPartialReads+1)
	}
	// A page with a limit is one answer, returned cut off.
	cursors, cut = nil, 1
	if _, err := world.EventsList(ctx, worlds.EventsListInput{RunID: "wrun_1", Pagination: worlds.PaginationOptions{Limit: 2}}); !errors.As(err, &truncated) || len(cursors) != 1 {
		t.Fatalf("limited page cut off = %v after %d requests, want its failure", err, len(cursors))
	}
}

func TestEventListMustAdvanceItsCursor(t *testing.T) {
	world := newBackendWorld(t, func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", frameContentType)
		out := eventFrames(t, false, 1)
		out, _ = encodeFrame(out, map[string]any{"_end": 1, "hasMore": true}, nil)
		_, _ = writer.Write(out)
	})
	if _, err := world.EventsList(context.Background(), worlds.EventsListInput{RunID: "wrun_1"}); err == nil || !strings.Contains(err.Error(), "advance") {
		t.Fatalf("answer with events and no cursor = %v, want a refusal to loop on it", err)
	}
}

func TestEventListParameters(t *testing.T) {
	var mu sync.Mutex
	queries := map[string]map[string][]string{}
	world := newBackendWorld(t, func(writer http.ResponseWriter, request *http.Request) {
		mu.Lock()
		queries[request.URL.Path] = request.URL.Query()
		mu.Unlock()
		writer.Header().Set("Content-Type", frameContentType)
		_, _ = writer.Write(eventFrames(t, true))
	})
	ctx := context.Background()
	if _, err := world.EventsList(ctx, worlds.EventsListInput{RunID: "wrun_1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := world.EventsListByCorrelationID(ctx, worlds.EventsListByCorrelationIDInput{RunID: "wrun_1", CorrelationID: "step_1"}); err != nil {
		t.Fatal(err)
	}
	// A run's whole log is asked for with returnAll, which the correlation
	// route does not take.
	if run := queries["/v5/runs/wrun_1/events"]; run["returnAll"] == nil || run["limit"] != nil {
		t.Fatalf("run listing = %v, want returnAll", run)
	}
	if correlated := queries["/v4/events"]; correlated["returnAll"] != nil || correlated["correlationId"][0] != "step_1" || correlated["runId"][0] != "wrun_1" {
		t.Fatalf("correlation listing = %v, want no returnAll", correlated)
	}
}

func TestReplayReadsLeaveStepInputsOut(t *testing.T) {
	var mu sync.Mutex
	var asked []string
	known := true
	world := newBackendWorld(t, func(writer http.ResponseWriter, request *http.Request) {
		mu.Lock()
		refs := request.URL.Query().Get("remoteRefBehavior")
		asked = append(asked, refs)
		refuse := !known && refs == skipStepInputs
		mu.Unlock()
		if refuse {
			writeError(writer, http.StatusBadRequest, "validation-error", "Invalid query")
			return
		}
		writer.Header().Set("Content-Type", frameContentType)
		_, _ = writer.Write(eventFrames(t, true, 1))
	})
	read := func() {
		t.Helper()
		page, err := world.EventsList(context.Background(), worlds.EventsListInput{RunID: "wrun_1", ResolveData: worlds.EventsResolveDataSkipStepInputs})
		if err != nil || len(page.Data) != 1 {
			t.Fatalf("replay read = %d events, %v, want one", len(page.Data), err)
		}
	}
	read()
	// A backend that doesn't know the value refuses it, and is asked for the
	// inputs until it may have been upgraded.
	known = false
	read()
	read()
	if want := []string{skipStepInputs, skipStepInputs, "resolve", "resolve"}; !slices.Equal(asked, want) {
		t.Fatalf("remoteRefBehavior asked for = %q, want %q", asked, want)
	}
	world.stepInputsUntil.Store(0)
	known = true
	asked = nil
	read()
	if !slices.Equal(asked, []string{skipStepInputs}) {
		t.Fatalf("remoteRefBehavior after the reprobe time = %q, want %q", asked, skipStepInputs)
	}
}

func TestEventsListReportsTheRunsEventLimit(t *testing.T) {
	limit := "25000"
	world := newBackendWorld(t, func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", frameContentType)
		if limit != "" {
			writer.Header().Set("X-Wf-Max-Events", limit)
		}
		_, _ = writer.Write(eventFrames(t, true, 1))
	})
	for _, test := range []struct {
		header string
		want   int
	}{{"25000", 25000}, {"", 0}, {"many", 0}, {"-1", 0}, {"0", 0}} {
		limit = test.header
		page, err := world.EventsList(context.Background(), worlds.EventsListInput{RunID: "wrun_1"})
		if got := maxEventsOf(page.MaxEvents); err != nil || got != test.want {
			t.Errorf("x-wf-max-events %q: MaxEvents %d, %v, want %d", test.header, got, err, test.want)
		}
	}
}

func TestRunStartedReportsTheRunsEventLimit(t *testing.T) {
	limit := "25000"
	world := newBackendWorld(t, func(writer http.ResponseWriter, request *http.Request) {
		if limit != "" {
			writer.Header().Set("X-Wf-Max-Events", limit)
		}
		if request.Method == http.MethodGet {
			// run_started reads the run's in-band count from the log.
			writer.Header().Set("Content-Type", frameContentType)
			_, _ = writer.Write(eventFrames(t, true, 1))
			return
		}
		writeCBOR(writer, map[string]any{"event": map[string]any{"runId": "wrun_1", "eventId": string(worlds.EventIDForSlot(2)), "eventType": "run_started", "correlationId": "", "createdAt": time.Now(), "specVersion": worlds.SpecVersionMaxSupported}, "allocated": 1})
	})
	for _, test := range []struct {
		header string
		want   int
	}{{"25000", 25000}, {"", 0}, {"many", 0}} {
		limit = test.header
		result, err := world.EventsCreate(context.Background(), worlds.EventsCreateInput{RunID: "wrun_1", Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}})
		if got := maxEventsOf(result.MaxEvents); err != nil || got != test.want {
			t.Errorf("x-wf-max-events %q: MaxEvents %d, %v, want %d", test.header, got, err, test.want)
		}
	}
}

func TestStepStartedCarriesItsStepsCreationTime(t *testing.T) {
	var metas []map[string]any
	world := newBackendWorld(t, func(writer http.ResponseWriter, request *http.Request) {
		sent, err := newFrameReader(request.Body).next()
		if err != nil {
			t.Error(err)
		}
		metas = append(metas, sent.Meta)
		writeCBOR(writer, map[string]any{"event": map[string]any{"runId": "wrun_1", "eventId": string(worlds.EventIDForSlot(uint64(2 + len(metas)))), "eventType": "step_started", "correlationId": "step_a", "createdAt": time.Now(), "specVersion": worlds.SpecVersionMaxSupported}, "allocated": 1})
	})
	ctx := context.Background()
	created := time.UnixMilli(1_700_000_000_123).UTC()
	start := func(data protocol.StepStartedData, params worlds.EventsCreateInput) map[string]any {
		t.Helper()
		encoded, _ := protocol.Marshal(data)
		before := len(metas)
		params.RunID, params.Event = "wrun_1", worlds.EventsCreateRequest{EventType: worlds.EventTypeStepStarted, CorrelationID: "step_a", Data: encoded}
		if _, err := world.EventsCreate(ctx, params); err != nil {
			t.Fatal(err)
		}
		if len(metas) != before+1 {
			t.Fatalf("%d writes were sent, want one", len(metas)-before)
		}
		return metas[before]
	}
	// The first attempt's start of a step created before it carries the
	// time, in milliseconds.
	if meta := start(protocol.StepStartedData{StepName: "step", Attempt: 1}, worlds.EventsCreateInput{StepCreatedAt: created}); fmt.Sprint(meta["stepCreatedAt"]) != "1700000000123" {
		t.Fatalf("meta = %v, want stepCreatedAt 1700000000123", meta)
	}
	// Nothing else does: a start without the time, a retry's, and the start
	// that creates an inline step, which carries the step's input.
	for name, meta := range map[string]map[string]any{
		"a start without a creation time": start(protocol.StepStartedData{StepName: "step", Attempt: 1}, worlds.EventsCreateInput{}),
		"a retry's start":                 start(protocol.StepStartedData{StepName: "step", Attempt: 2}, worlds.EventsCreateInput{StepCreatedAt: created}),
		"a start that creates its step":   start(protocol.StepStartedData{StepName: "step", WorkflowName: "flow", Attempt: 1, Inline: true, Input: []byte("input")}, worlds.EventsCreateInput{StepCreatedAt: created}),
	} {
		if _, sent := meta["stepCreatedAt"]; sent {
			t.Errorf("%s carries stepCreatedAt: %v", name, meta)
		}
	}
}

func TestInBandWriteKeepsItsConsumedThrough(t *testing.T) {
	all, _, _ := newWorlds(t, 1)
	run := newCallRun(t, all[0])
	through := uint64(2)
	data, _ := protocol.Marshal(protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(time.Now().Add(time.Hour).UnixMilli())})
	run.commit(t, worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: "wait_a", Data: data, ConsumedThrough: &through})
	page, err := run.world.EventsList(context.Background(), worlds.EventsListInput{RunID: run.id})
	if err != nil {
		t.Fatal(err)
	}
	last := page.Data[len(page.Data)-1]
	if last.EventType != worlds.EventTypeWaitCreated || last.ConsumedThrough == nil || *last.ConsumedThrough != through {
		t.Fatalf("stored %s with consumedThrough %v, want %d", last.EventType, last.ConsumedThrough, through)
	}
}

func TestInBandLockCallsCarryTheirHandoffsAndTicks(t *testing.T) {
	all, _, _ := newWorlds(t, 1)
	a, b := newCallRun(t, all[0]), newCallRun(t, all[0])
	holding := lockCreated("db", time.Minute)
	held := a.commit(t, holding)
	if held.EventType != worlds.EventTypeLockAcquired || tokenOf(t, held) != 1 {
		t.Fatalf("free key committed %s %s, want lock_acquired with token 1", held.EventType, held.Data)
	}
	waitingCall := lockCreated("db", time.Minute)
	waiting := b.commit(t, waitingCall)
	var created protocol.LockCreatedData
	if err := protocol.Unmarshal(waiting.Data, &created); err != nil || waiting.EventType != worlds.EventTypeLockCreated || created.RetryAt == nil {
		t.Fatalf("busy key committed %s %s, %v, want lock_created with retryAt", waiting.EventType, waiting.Data, err)
	}
	if waiting.LockTick == nil || !worlds.IsLockTickID(waiting.LockTick.ID) {
		t.Fatalf("waiting call tick = %+v", waiting.LockTick)
	}

	// A claim before the slot is free is too early, with when to ask again.
	_, err := b.write(lockAcquired(t, waitingCall.CorrelationID, waiting))
	early, ok := errors.AsType[*worlds.TooEarlyError](err)
	if !ok || early.RetryAt == nil || early.LockTick == nil || early.LockTick.ID != waiting.LockTick.ID {
		t.Fatalf("early claim = %v, want a TooEarlyError naming the retry and the tick", err)
	}

	released := a.commit(t, lockReleased(holding.CorrelationID, 1))
	want := []worlds.LockHandoff{{RunID: b.id, CorrelationID: waitingCall.CorrelationID, FencingToken: 2, WorkflowName: "lockWorkflow", DeploymentID: "dpl_lock"}}
	if !reflect.DeepEqual(released.LockHandoffs, want) {
		t.Fatalf("handoffs = %+v, want %+v", released.LockHandoffs, want)
	}
	claimed := b.commit(t, lockAcquired(t, waitingCall.CorrelationID, waiting))
	if claimed.EventType != worlds.EventTypeLockAcquired || tokenOf(t, claimed) != 2 {
		t.Fatalf("claim committed %s %s, want token 2", claimed.EventType, claimed.Data)
	}

	// A token the call does not hold is refused for good.
	_, err = b.write(lockReleased(waitingCall.CorrelationID, 9))
	refused, ok := errors.AsType[*worlds.LockRefusedError](err)
	if !ok || refused.Code != worlds.LockNotHeld || !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("release of another token = %v, want a LockRefusedError %s", err, worlds.LockNotHeld)
	}
}

func TestBatchDecidesRateEventsAndRefusesLockEvents(t *testing.T) {
	all, _, _ := newWorlds(t, 1)
	run := newCallRun(t, all[0])
	ctx := context.Background()
	first, second := rateCreated(), rateCreated()
	count := run.count
	batch, err := run.world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: run.id, Events: []worlds.EventsCreateRequest{first, second}, InBand: true, ExpectedSeqInBand: new(count)})
	if err != nil {
		t.Fatal(err)
	}
	if batch.Results[0].Err != nil || batch.Results[0].EventType != worlds.EventTypeRateAcquired {
		t.Fatalf("first = %+v, want rate_acquired", batch.Results[0])
	}
	var waiting protocol.RateCreatedData
	if err := protocol.Unmarshal(batch.Results[1].Data, &waiting); batch.Results[1].Err != nil || batch.Results[1].EventType != worlds.EventTypeRateCreated || err != nil || waiting.AcquireAt == nil || !utcTime(*waiting.AcquireAt).After(time.Now()) {
		t.Fatalf("second = %+v, %v, want rate_created with a later acquireAt", batch.Results[1], err)
	}
	count += batch.Allocated
	_, err = run.world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: run.id, Events: []worlds.EventsCreateRequest{lockCreated("db", time.Minute)}, InBand: true, ExpectedSeqInBand: new(count)})
	if !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("batched lock_created = %v, want ErrEventInvalid", err)
	}
}

// callRun is a running run whose events a test writes in band.
type callRun struct {
	world *World
	id    worlds.RunID
	count int
}

// newCallRun creates a running run that may make rate limit and lock calls.
func newCallRun(t *testing.T, world *World) *callRun {
	t.Helper()
	run := &callRun{world: world, id: worlds.NewRunID()}
	if _, err := world.EventsCreateRun(context.Background(), worlds.EventsCreateRunInput{RunID: run.id, WorkflowName: "lockWorkflow", DeploymentID: "dpl_lock", Input: []byte(`[]`)}); err != nil {
		t.Fatal(err)
	}
	// The run's run_created holds its first in-band position.
	run.count = 1
	run.commit(t, worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted})
	return run
}

// write appends event to the run in band, at the run's current count.
func (r *callRun) write(event worlds.EventsCreateRequest) (worlds.EventResult, error) {
	count := r.count
	result, err := r.world.EventsCreate(context.Background(), worlds.EventsCreateInput{RunID: r.id, Event: event, InBand: true, ExpectedSeqInBand: new(count)})
	if err == nil {
		r.count += result.Allocated
	}
	return result, err
}

// commit writes event in band and fails the test unless it commits.
func (r *callRun) commit(t *testing.T, event worlds.EventsCreateRequest) worlds.EventResult {
	t.Helper()
	result, err := r.write(event)
	if err != nil {
		t.Fatalf("%s %s: %v", event.EventType, event.CorrelationID, err)
	}
	return result
}

// lockCalls numbers the lock and rate limit calls the tests make.
var lockCalls atomic.Int64

// nextCall returns a new call's correlation ID with prefix.
func nextCall(prefix string) string {
	return fmt.Sprintf("%s_%026d", prefix, lockCalls.Add(1))
}

// rateCreated returns a new rate limit call's rate_created request, one call
// a minute.
func rateCreated() worlds.EventsCreateRequest {
	data, _ := protocol.Marshal(protocol.RateCreatedData{Key: "api", Limit: 1, PeriodMs: 60_000, ExpiresAt: protocol.Timestamp(time.Now().Add(10 * time.Minute).UnixMilli()), CreatorMessageID: "msg_1"})
	return worlds.EventsCreateRequest{EventType: worlds.EventTypeRateCreated, CorrelationID: nextCall("rate"), Data: data, SpecVersion: worlds.SpecVersionRateLimits}
}

// lockCreated returns a new lock call's lock_created request for one slot
// of key.
func lockCreated(key string, lease time.Duration) worlds.EventsCreateRequest {
	data, _ := protocol.Marshal(protocol.LockCreatedData{Key: key, Concurrency: 1, LeaseTtlMs: uint64(lease.Milliseconds()), CreatorMessageID: "msg_1", LockTicks: true})
	return worlds.EventsCreateRequest{EventType: worlds.EventTypeLockCreated, CorrelationID: nextCall("lock"), Data: data, SpecVersion: worlds.SpecVersionLocks}
}

// lockAcquired returns the lock_acquired a waiting call writes once woken.
func lockAcquired(t *testing.T, correlationID string, waiting worlds.EventResult) worlds.EventsCreateRequest {
	t.Helper()
	slot, err := worlds.EventSlot(waiting.EventID)
	if err != nil {
		t.Fatal(err)
	}
	data, _ := protocol.Marshal(protocol.LockAcquiredData{CreatedSlot: &slot, LockTicks: true})
	return worlds.EventsCreateRequest{EventType: worlds.EventTypeLockAcquired, CorrelationID: correlationID, Data: data, SpecVersion: worlds.SpecVersionLocks}
}

// lockReleased returns a lock call's lock_released of token.
func lockReleased(correlationID string, token uint64) worlds.EventsCreateRequest {
	data, _ := protocol.Marshal(protocol.LockReleasedData{FencingToken: token})
	return worlds.EventsCreateRequest{EventType: worlds.EventTypeLockReleased, CorrelationID: correlationID, Data: data, SpecVersion: worlds.SpecVersionLocks}
}

// tokenOf returns the fencing token a committed lock_acquired holds.
func tokenOf(t *testing.T, result worlds.EventResult) uint64 {
	t.Helper()
	var data protocol.LockAcquiredData
	if err := protocol.Unmarshal(result.Data, &data); err != nil || data.FencingToken == nil {
		t.Fatalf("%s %s holds no fencing token: %v", result.EventType, result.Data, err)
	}
	return *data.FencingToken
}

// maxEventsOf returns the ceiling maxEvents holds, or zero when it holds none.
func maxEventsOf(maxEvents *int) int {
	if maxEvents == nil {
		return 0
	}
	return *maxEvents
}

// A delivery to a hook whose token another run took by force names the token
// it was sent to, as the Workflow SDK's World does, and the hook that took it.
func TestForceClaimedDeliveryNamesItsToken(t *testing.T) {
	world := newBackendWorld(t, func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		writer.WriteHeader(http.StatusConflict)
		_, _ = writer.Write([]byte(`{"error":"hook-force-claimed","message":"taken","claimedBy":{"runId":"wrun_new","hookId":"hook_new"}}`))
	})
	data, err := protocol.Marshal(protocol.HookReceivedData{Payload: []byte("late"), Token: "tok"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = world.EventsCreate(context.Background(), worlds.EventsCreateInput{RunID: "wrun_1", Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookReceived, CorrelationID: "hook_a", Data: data}})
	claimed, ok := errors.AsType[*worlds.HookForceClaimedError](err)
	if !ok || *claimed != (worlds.HookForceClaimedError{Token: "tok", RunID: "wrun_new", HookID: "hook_new"}) {
		t.Fatalf("refusal = %#v, want the token and the hook that took it", err)
	}
}
