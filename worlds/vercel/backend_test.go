package vercelworld

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/rpc"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	"github.com/fxamacker/cbor/v2"
)

func TestFramesRoundTrip(t *testing.T) {
	var data []byte
	data, err := encodeFrame(data, map[string]any{"eventType": "step_completed", "eventId": "evnt_1", "correlationId": "step_1", "eventData": map[string]any{}, "createdAt": time.Unix(1700000000, 123000000)}, []byte(`{"ok":true}`))
	if err != nil {
		t.Fatal(err)
	}
	data, _ = encodeFrame(data, map[string]any{"_end": 1, "next": "eid:evnt_1", "hasMore": true, "snapshot": map[string]any{"seq": 3, "seqInBand": 2}}, nil)
	page, err := readEventPage(bytes.NewReader(data), http.Header{})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Events) != 1 || page.Cursor != "eid:evnt_1" || !page.HasMore || page.SeqInBand == nil || *page.SeqInBand != 2 {
		t.Fatalf("page = %+v", page)
	}
	event := page.Events[0]
	if event.EventType != "step_completed" || string(event.Data["result"].([]byte)) != `{"ok":true}` || !event.CreatedAt.Equal(time.Unix(1700000000, 123000000)) {
		t.Fatalf("event = %+v", event)
	}

	// A body cut short, or one without its end frame, is an error, and so is
	// a terminal error frame.
	if _, err := readEventPage(bytes.NewReader(data[:len(data)-3]), nil); err == nil {
		t.Fatal("truncated page accepted")
	}
	single, _ := encodeFrame(nil, map[string]any{"eventType": "run_started", "eventId": "evnt_2"}, nil)
	if _, err := readEventPage(bytes.NewReader(single), nil); err == nil {
		t.Fatal("page without end frame accepted")
	}
	failed, _ := encodeFrame(nil, map[string]any{"_error": 1, "code": "payload-missing", "message": "gone"}, nil)
	if _, err := readEventPage(bytes.NewReader(failed), nil); codeOf(err) != "payload-missing" {
		t.Fatalf("error frame = %v", err)
	}

	// The snapshot may come in headers instead.
	end, _ := encodeFrame(nil, map[string]any{"_end": 1, "hasMore": false}, nil)
	header := http.Header{}
	header.Set("X-Wf-Snapshot-Seq-In-Band", "7")
	if page, err := readEventPage(bytes.NewReader(end), header); err != nil || page.SeqInBand == nil || *page.SeqInBand != 7 {
		t.Fatalf("header snapshot = %+v err=%v", page, err)
	}
}

func TestClassify(t *testing.T) {
	for _, test := range []struct {
		status    int
		code      string
		eventType worlds.EventType
		want      error
	}{
		{http.StatusPreconditionFailed, "in-band-superseded", worlds.EventTypeStepCreated, &worlds.InBandSupersededError{}},
		{http.StatusNotFound, "run-not-found", worlds.EventTypeRunStarted, worlds.ErrRunNotFound},
		{http.StatusNotFound, "hook-not-found", worlds.EventTypeHookReceived, &worlds.HookNotFoundError{}},
		{http.StatusConflict, "hook-force-claimed", worlds.EventTypeHookReceived, &worlds.HookForceClaimedError{}},
		{http.StatusConflict, "", worlds.EventTypeRunCreated, worlds.ErrRunAlreadyExists},
		{http.StatusConflict, "", worlds.EventTypeStepCompleted, worlds.ErrEntityConflict},
		{http.StatusConflict, "run-terminal", worlds.EventTypeStepStarted, worlds.ErrEntityConflict},
		{http.StatusGone, "run-expired", worlds.EventTypeStepStarted, &worlds.RunExpiredError{}},
		{http.StatusConflict, "", worlds.EventTypeRunCompleted, worlds.ErrEntityConflict},
		{http.StatusConflict, "run-terminal", worlds.EventTypeWaitCreated, worlds.ErrEntityConflict},
		{http.StatusGone, "", worlds.EventTypeRunFailed, &worlds.RunExpiredError{}},
		{http.StatusConflict, "", worlds.EventTypeHookCreated, worlds.ErrEntityConflict},
		{http.StatusConflict, "run-already-started", worlds.EventTypeRunStarted, worlds.ErrEntityConflict},
		{http.StatusConflict, "entity-conflict", worlds.EventTypeWaitCompleted, worlds.ErrEntityConflict},
		{http.StatusBadRequest, "validation-error", worlds.EventTypeAttrSet, worlds.ErrEventInvalid},
		{http.StatusUnprocessableEntity, worlds.LockNotHeld, worlds.EventTypeLockReleased, &worlds.LockRefusedError{}},
		{http.StatusUnprocessableEntity, worlds.LockRequestMismatch, worlds.EventTypeLockCreated, &worlds.LockRefusedError{}},
		{http.StatusUnprocessableEntity, worlds.LockAcquiredWithoutCreated, worlds.EventTypeLockAcquired, &worlds.LockRefusedError{}},
		{http.StatusUnprocessableEntity, worlds.LockCallUnknown, worlds.EventTypeLockReleased, &worlds.LockRefusedError{}},
		{http.StatusUnprocessableEntity, "lock-other", worlds.EventTypeLockReleased, worlds.ErrEventInvalid},
		{http.StatusTooEarly, "too-early", worlds.EventTypeRateAcquired, &worlds.TooEarlyError{}},
	} {
		err := classify(&apiError{Status: test.status, Code: test.code}, test.eventType)
		if !matchesError(err, test.want) {
			t.Errorf("%d %s on %s = %v, want %v", test.status, test.code, test.eventType, err, test.want)
		}
	}
	// A 404 without a code is a route the backend does not serve.
	if err := classify(&apiError{Status: http.StatusNotFound}, worlds.EventTypeRunStarted); errors.Is(err, worlds.ErrRunNotFound) {
		t.Fatal("uncoded 404 read as a missing run")
	}
}

func TestDecodeAPIError(t *testing.T) {
	err := decodeAPIError(http.StatusPreconditionFailed, "application/json", []byte(`{"error":"in-band-superseded","message":"stale","seqInBand":4}`))
	if err.Code != "in-band-superseded" || err.Message != "stale" || err.Fields["seqInBand"] == nil {
		t.Fatalf("json error = %+v", err)
	}
	encoded, _ := cborEncode.Marshal(map[string]any{"code": "hook-force-claimed", "message": "taken"})
	if err := decodeAPIError(http.StatusConflict, "application/cbor", encoded); err.Code != "hook-force-claimed" || err.Message != "taken" {
		t.Fatalf("cbor error = %+v", err)
	}
	if err := decodeAPIError(http.StatusBadGateway, "text/plain", []byte("upstream down\n")); err.Message != "upstream down" {
		t.Fatalf("text error = %+v", err)
	}
}

func TestTimesSurviveTheWire(t *testing.T) {
	at := time.Date(2026, time.March, 4, 5, 6, 7, 891234000, time.UTC)
	encoded, err := cborEncode.Marshal(map[string]any{"at": at})
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := cborDecode.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if got, ok := asTime(decoded["at"]); !ok || !got.Equal(at) {
		t.Fatalf("time = %v, want %v", got, at)
	}
	if got, ok := asTime("2026-03-04T05:06:07.891Z"); !ok || !got.Equal(at.Truncate(time.Millisecond)) {
		t.Fatalf("string time = %v", got)
	}
	if got, ok := asTime(int64(1700000000123)); !ok || !got.Equal(time.UnixMilli(1700000000123)) {
		t.Fatalf("millisecond time = %v", got)
	}
}

func TestBackendRateLimitIsAThrottleError(t *testing.T) {
	for _, test := range []struct {
		header   http.Header
		throttle bool
		after    time.Duration
	}{
		{http.Header{"Retry-After": {"7"}}, true, 7 * time.Second},
		{http.Header{}, true, 0},
		// A firewall challenge is a transport failure, not the rate limit.
		{http.Header{"X-Vercel-Mitigated": {"challenge"}}, false, 0},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
			maps.Copy(writer.Header(), test.header)
			writer.WriteHeader(http.StatusTooManyRequests)
		}))
		api := &backend{baseURL: server.URL, http: server.Client(), oidc: func() (string, error) { return "token", nil }}
		_, err := api.request(context.Background(), entityRequest, http.MethodGet, "/v2/runs/wrun_1", nil, nil, nil)
		server.Close()
		var throttle *worlds.ThrottleError
		if errors.As(err, &throttle) != test.throttle || (test.throttle && throttle.After != test.after) {
			t.Errorf("429 with %v = %v", test.header, err)
		}
		if statusOf(err) != http.StatusTooManyRequests {
			t.Errorf("429 with %v lost its status: %v", test.header, err)
		}
	}
}

func TestInBandRefusalCarriesTheCounters(t *testing.T) {
	api := decodeAPIError(http.StatusPreconditionFailed, "application/json", []byte(`{"error":"in-band-superseded","message":"stale","seq":9,"seqInBand":4}`))
	err := classify(api, worlds.EventTypeStepCreated)
	var superseded *worlds.InBandSupersededError
	if !errors.As(err, &superseded) || superseded.Seq != 9 || superseded.SeqInBand != 4 {
		t.Fatalf("classified 412 = %#v", err)
	}
}

// The backend's /v5 event routes, as the World relies on them. TestBackendContract
// checks them against the fake backend, and TestBackendContractLive against a
// real project. TestBackendAssumptionsLive checks the behaviour the World
// assumes and cannot see from the client.

// contractBackend returns a World to address the backend under test with:
// the fake backend, or with live set a real project, when its credentials
// are in the environment.
func contractBackend(t *testing.T, live bool) *World {
	t.Helper()
	if !live {
		all, _, _ := newWorlds(t, 1)
		return all[0]
	}
	world, err := New(liveConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	return world
}

// contractRun creates a run of spec version spec through version's route and
// returns its ID.
func contractRun(t *testing.T, world *World, version string, spec int) worlds.RunID {
	t.Helper()
	runID := worlds.NewRunID()
	meta := map[string]any{"eventType": "run_created", "specVersion": spec, "workflowName": "contract", "deploymentId": "dpl_contract", "occurredAt": time.Now().UTC(), "remoteRefBehavior": "lazy", "inBand": false}
	if _, err := contractPost(t, world, version, runID, "run_created", meta, []byte(`"input"`)); err != nil {
		t.Fatalf("create run: %v", err)
	}
	// The backend takes events only for a running run, which run_started,
	// fenced on run_created, makes it.
	started := map[string]any{"specVersion": spec, "occurredAt": time.Now().UTC(), "inBand": true, "expectedSeqInBand": 1, "maxSlot": 1}
	if _, err := contractPost(t, world, version, runID, "run_started", started, nil); err != nil {
		t.Fatalf("start run: %v", err)
	}
	return runID
}

// fenceAt marks meta as an in-band write decided from the run's current log,
// as the World writes one: expecting its in-band count and holding its last
// slot.
func fenceAt(t *testing.T, world *World, runID worlds.RunID, meta map[string]any) map[string]any {
	t.Helper()
	seq, seqInBand, _ := contractCounters(t, world, runID)
	meta["inBand"], meta["expectedSeqInBand"], meta["maxSlot"] = true, seqInBand, seq
	return meta
}

// contractPost writes one event frame through version's route and decodes
// the answer.
func contractPost(t *testing.T, world *World, version string, runID worlds.RunID, eventType string, meta map[string]any, payload []byte) (map[string]any, error) {
	t.Helper()
	meta["eventType"] = eventType
	if _, ok := meta["remoteRefBehavior"]; !ok {
		meta["remoteRefBehavior"] = "lazy"
	}
	body, err := encodeFrame(nil, meta, payload)
	if err != nil {
		t.Fatal(err)
	}
	return contractSend(t, world, "/"+version+"/runs/"+pathEscape(string(runID))+"/events/"+eventType, body)
}

// contractBatch writes the frames of a batch through version's route.
func contractBatch(t *testing.T, world *World, version string, runID worlds.RunID, metas ...map[string]any) (map[string]any, error) {
	t.Helper()
	var body []byte
	for _, meta := range metas {
		var err error
		if body, err = encodeFrame(body, meta, nil); err != nil {
			t.Fatal(err)
		}
	}
	return contractSend(t, world, "/"+version+"/runs/"+pathEscape(string(runID))+"/events/batch", body)
}

func contractSend(t *testing.T, world *World, path string, body []byte) (map[string]any, error) {
	t.Helper()
	header := http.Header{}
	header.Set("Content-Type", "application/octet-stream")
	response, err := world.api.request(context.Background(), eventsRequest, http.MethodPost, path, nil, body, header)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	data, err := readAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	var answer map[string]any
	if err := cborDecode.Unmarshal(data, &answer); err != nil {
		t.Fatalf("decode answer: %v", err)
	}
	return answer, nil
}

// contractSnapshot lists a run's whole log through version's route and
// returns its events and the snapshot its headers carry, or nil counters
// when they carry none.
func contractSnapshot(t *testing.T, world *World, version string, runID worlds.RunID) (eventPage, *int, *int) {
	t.Helper()
	header := http.Header{}
	header.Set("Accept", frameContentType)
	response, err := world.api.request(context.Background(), eventsRequest, http.MethodGet, "/"+version+"/runs/"+pathEscape(string(runID))+"/events", url.Values{"returnAll": {"true"}, "remoteRefBehavior": {"resolve"}}, nil, header)
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	defer response.Body.Close()
	page, err := readEventPage(response.Body, response.Header)
	if err != nil {
		t.Fatal(err)
	}
	counter := func(name string) *int {
		value, err := strconv.Atoi(response.Header.Get(name))
		if err != nil {
			return nil
		}
		return &value
	}
	return page, counter("X-Wf-Snapshot-Seq"), counter("X-Wf-Snapshot-Seq-In-Band")
}

// contractCounters returns a run's seq and seqInBand from a /v5 listing.
func contractCounters(t *testing.T, world *World, runID worlds.RunID) (int, int, eventPage) {
	t.Helper()
	page, seq, seqInBand := contractSnapshot(t, world, "v5", runID)
	if seq == nil || seqInBand == nil || page.SeqInBand == nil || *page.SeqInBand != *seqInBand {
		t.Fatalf("snapshot = seq %v, seqInBand %v, end frame %v; want both headers and a matching end frame", seq, seqInBand, page.SeqInBand)
	}
	if *seqInBand > *seq || *seq != len(page.Events) {
		t.Fatalf("snapshot seq %d, seqInBand %d over %d events", *seq, *seqInBand, len(page.Events))
	}
	return *seq, *seqInBand, page
}

func TestBackendContract(t *testing.T) { backendContract(t, false) }

func TestBackendContractLive(t *testing.T) { backendContract(t, true) }

func backendContract(t *testing.T, live bool) {
	wait := func(id string) map[string]any {
		return map[string]any{"eventType": "wait_created", "specVersion": 9, "correlationId": id, "resumeAt": time.Now().Add(time.Hour).UTC(), "occurredAt": time.Now().UTC(), "remoteRefBehavior": "lazy", "inBand": false}
	}
	t.Run("WriteDeclaresWhetherItIsInBand", func(t *testing.T) {
		world := contractBackend(t, live)
		runID := contractRun(t, world, "v5", 9)
		// A write without inBand is refused.
		meta := wait("wait_01000000000000000000000011")
		delete(meta, "inBand")
		_, err := contractPost(t, world, "v5", runID, "wait_created", meta, nil)
		var api *apiError
		if !errors.As(err, &api) || api.Status != http.StatusBadRequest || api.Code != "v5-missing-in-band" {
			t.Fatalf("undeclared write = %v, want 400 v5-missing-in-band", err)
		}
	})
	t.Run("ListSnapshot", func(t *testing.T) {
		world := contractBackend(t, live)
		runID := contractRun(t, world, "v5", 9)
		seq, _, _ := contractCounters(t, world, runID)
		if seq != 2 {
			t.Fatalf("seq = %d after run_created and run_started, want 2", seq)
		}
	})
	t.Run("StaleInBandWriteIsRefused", func(t *testing.T) {
		world := contractBackend(t, live)
		runID := contractRun(t, world, "v5", 9)
		seq, seqInBand, _ := contractCounters(t, world, runID)
		meta := wait("wait_01000000000000000000000010")
		meta["inBand"], meta["expectedSeqInBand"], meta["maxSlot"] = true, seqInBand+1, seq
		_, err := contractPost(t, world, "v5", runID, "wait_created", meta, nil)
		var refusal *apiError
		if !errors.As(err, &refusal) || refusal.Status != http.StatusPreconditionFailed || refusal.Code != "in-band-superseded" {
			t.Fatalf("stale in-band write err = %v, want 412 in-band-superseded", err)
		}
		if got, _ := asInt(refusal.Fields["seq"]); got != seq {
			t.Errorf("refusal seq = %v, want %d", refusal.Fields["seq"], seq)
		}
		if got, _ := asInt(refusal.Fields["seqInBand"]); got != seqInBand {
			t.Errorf("refusal seqInBand = %v, want %d", refusal.Fields["seqInBand"], seqInBand)
		}
		if after, afterInBand, _ := contractCounters(t, world, runID); after != seq || afterInBand != seqInBand {
			t.Fatalf("refused write moved the counters to %d, %d", after, afterInBand)
		}
	})
	t.Run("InBandWriteNeedsExpectedCount", func(t *testing.T) {
		world := contractBackend(t, live)
		runID := contractRun(t, world, "v5", 9)
		meta := wait("wait_01000000000000000000000007")
		meta["inBand"] = true
		_, err := contractPost(t, world, "v5", runID, "wait_created", meta, nil)
		var refusal *apiError
		if !errors.As(err, &refusal) || refusal.Status != http.StatusBadRequest {
			t.Fatalf("in-band write without a count err = %v, want 400", err)
		}
	})
	t.Run("WritesMoveTheirCounters", func(t *testing.T) {
		world := contractBackend(t, live)
		runID := contractRun(t, world, "v5", 9)
		seq, seqInBand, _ := contractCounters(t, world, runID)
		// An out-of-band write moves seq only.
		if _, err := contractPost(t, world, "v5", runID, "wait_created", wait("wait_01000000000000000000000009"), nil); err != nil {
			t.Fatal(err)
		}
		if after, afterInBand, _ := contractCounters(t, world, runID); after != seq+1 || afterInBand != seqInBand {
			t.Fatalf("out-of-band write moved the counters to %d, %d from %d, %d", after, afterInBand, seq, seqInBand)
		}
		// An in-band write decided from slot seq reports the event it skipped.
		meta := wait("wait_01000000000000000000000006")
		meta["inBand"], meta["expectedSeqInBand"], meta["maxSlot"] = true, seqInBand, seq
		answer, err := contractPost(t, world, "v5", runID, "wait_created", meta, nil)
		if err != nil {
			t.Fatal(err)
		}
		if allocated, _ := asInt(answer["allocated"]); allocated != 1 {
			t.Errorf("allocated = %v, want 1", answer["allocated"])
		}
		skipped, _ := answer["events"].([]any)
		if len(skipped) != 1 || str(skipped[0].(map[string]any), "correlationId") != "wait_01000000000000000000000009" {
			t.Errorf("skipped-slot report = %v, want the out-of-band wait", answer["events"])
		}
		if more, _ := answer["hasMore"].(bool); more {
			t.Errorf("hasMore = true for a complete report")
		}
		if after, afterInBand, _ := contractCounters(t, world, runID); after != seq+2 || afterInBand != seqInBand+1 {
			t.Fatalf("in-band write moved the counters to %d, %d from %d, %d", after, afterInBand, seq+1, seqInBand)
		}
	})
	t.Run("BatchIsFencedAsOneBlock", func(t *testing.T) {
		world := contractBackend(t, live)
		runID := contractRun(t, world, "v5", 9)
		seq, seqInBand, _ := contractCounters(t, world, runID)
		fenced := func(id string, count int) map[string]any {
			meta := wait(id)
			meta["inBand"], meta["expectedSeqInBand"], meta["maxSlot"] = true, count, seq
			return meta
		}
		_, err := contractBatch(t, world, "v5", runID, fenced("wait_01000000000000000000000004", seqInBand+1), fenced("wait_01000000000000000000000005", seqInBand+1))
		var refusal *apiError
		if !errors.As(err, &refusal) || refusal.Status != http.StatusPreconditionFailed {
			t.Fatalf("stale batch err = %v, want 412", err)
		}
		answer, err := contractBatch(t, world, "v5", runID, fenced("wait_01000000000000000000000004", seqInBand), fenced("wait_01000000000000000000000005", seqInBand))
		if err != nil {
			t.Fatal(err)
		}
		if allocated, _ := asInt(answer["allocated"]); allocated != 2 {
			t.Errorf("allocated = %v, want 2", answer["allocated"])
		}
		if after, afterInBand, _ := contractCounters(t, world, runID); after != seq+2 || afterInBand != seqInBand+2 {
			t.Fatalf("batch moved the counters to %d, %d from %d, %d", after, afterInBand, seq, seqInBand)
		}
	})
	t.Run("Spec9RunsAreWrittenThroughV5", func(t *testing.T) {
		world := contractBackend(t, live)
		runID := contractRun(t, world, "v5", 9)
		_, err := contractPost(t, world, "v4", runID, "wait_created", wait("wait_01000000000000000000000012"), nil)
		var refusal *apiError
		if !errors.As(err, &refusal) || refusal.Status != http.StatusBadRequest {
			t.Fatalf("/v4 write to a spec 9 run err = %v, want 400", err)
		}
	})
}

func TestBackendAssumptions(t *testing.T) { backendAssumptions(t, false) }

func TestBackendAssumptionsLive(t *testing.T) { backendAssumptions(t, true) }

// backendAssumptions checks what the World assumes of the backend and
// cannot see from the client, against the fake backend, which implements
// them, or with live set against a real project. Each subtest is one
// assumption the Vercel World's documentation lists.
func backendAssumptions(t *testing.T, live bool) {
	t.Run("CreatedAtIsOccurredAt", func(t *testing.T) {
		world := contractBackend(t, live)
		runID := contractRun(t, world, "v5", 9)
		occurred := time.Now().Add(-time.Minute).Truncate(time.Millisecond).UTC()
		meta := fenceAt(t, world, runID, map[string]any{"specVersion": 9, "correlationId": "wait_01000000000000000000000008", "resumeAt": time.Now().Add(time.Hour).UTC(), "occurredAt": occurred})
		if _, err := contractPost(t, world, "v5", runID, "wait_created", meta, nil); err != nil {
			t.Fatal(err)
		}
		_, _, page := contractCounters(t, world, runID)
		last := page.Events[len(page.Events)-1]
		if created, ok := asTime(last.CreatedAt); !ok || !created.Equal(occurred) {
			t.Fatalf("stored createdAt = %v, want the occurredAt %v", last.CreatedAt, occurred)
		}
	})
	t.Run("StepCreationFieldsArePersisted", func(t *testing.T) {
		world := contractBackend(t, live)
		runID := contractRun(t, world, "v5", 9)
		meta := fenceAt(t, world, runID, map[string]any{"specVersion": 9, "correlationId": "step_01000000000000000000000003", "stepName": "contract", "inline": false, "creatorMessageId": "msg_contract", "occurredAt": time.Now().UTC()})
		if _, err := contractPost(t, world, "v5", runID, "step_created", meta, []byte(`{"args":[1]}`)); err != nil {
			t.Fatal(err)
		}
		_, _, page := contractCounters(t, world, runID)
		data := page.Events[len(page.Events)-1].Data
		if inline, ok := data["inline"].(bool); !ok || inline || data["creatorMessageId"] != "msg_contract" {
			t.Fatalf("stored step_created data = %v, want inline false and creatorMessageId msg_contract", data)
		}
	})
	t.Run("StepChecksOnSpec9Runs", func(t *testing.T) {
		// A finished run refuses a step's creation and start, and still
		// accepts its result.
		world := contractBackend(t, live)
		runID := contractRun(t, world, "v5", 9)
		fenced := func(meta map[string]any) map[string]any {
			meta["specVersion"], meta["occurredAt"] = 9, time.Now().UTC()
			return fenceAt(t, world, runID, meta)
		}
		if _, err := contractPost(t, world, "v5", runID, "step_created", fenced(map[string]any{"correlationId": "step_01000000000000000000000001", "stepName": "contract", "inline": false, "creatorMessageId": "msg_contract"}), []byte(`{"args":[1]}`)); err != nil {
			t.Fatal(err)
		}
		if _, err := contractPost(t, world, "v5", runID, "step_started", map[string]any{"specVersion": 9, "correlationId": "step_01000000000000000000000001", "stepName": "contract", "attempt": 1, "occurredAt": time.Now().UTC(), "inBand": false}, nil); err != nil {
			t.Fatal(err)
		}
		if _, err := contractPost(t, world, "v5", runID, "run_completed", fenced(map[string]any{}), []byte(`"done"`)); err != nil {
			t.Fatal(err)
		}
		if _, err := contractPost(t, world, "v5", runID, "step_started", map[string]any{"specVersion": 9, "correlationId": "step_01000000000000000000000001", "stepName": "contract", "attempt": 2, "occurredAt": time.Now().UTC(), "inBand": false}, nil); err == nil {
			t.Error("step_started on a finished run was accepted")
		}
		if _, err := contractPost(t, world, "v5", runID, "step_created", fenced(map[string]any{"correlationId": "step_01000000000000000000000002", "stepName": "contract", "inline": false, "creatorMessageId": "msg_contract"}), []byte(`{"args":[1]}`)); err == nil {
			t.Error("step_created on a finished run was accepted")
		}
		if _, err := contractPost(t, world, "v5", runID, "step_completed", map[string]any{"specVersion": 9, "correlationId": "step_01000000000000000000000001", "stepName": "contract", "occurredAt": time.Now().UTC(), "inBand": false}, []byte(`1`)); err != nil {
			t.Errorf("step_completed on a finished run err = %v, want it accepted", err)
		}
	})
}

// matchesError reports whether err matches want: a sentinel by errors.Is,
// and an error type by having one of that type in its chain.
func matchesError(err, want error) bool {
	if reflect.TypeOf(want) == reflect.TypeOf(errors.New("")) {
		return errors.Is(err, want)
	}
	return errors.As(err, reflect.New(reflect.TypeOf(want)).Interface())
}

func TestClassifyReadsRefusalDetailsAtTheTopLevel(t *testing.T) {
	api := decodeAPIError(http.StatusConflict, "application/json", []byte(`{"error":"start-hook-conflict","message":"taken","token":"tok","conflictingRunId":"wrun_owner"}`))
	var conflict *worlds.HookConflictError
	if err := classify(api, worlds.EventTypeRunCreated); !errors.As(err, &conflict) || !conflict.Start || conflict.Token != "tok" || conflict.RunID != "wrun_owner" {
		t.Fatalf("start-hook-conflict = %#v, want the token and its owner", err)
	}
	api = decodeAPIError(http.StatusConflict, "application/json", []byte(`{"error":"hook-force-claimed","message":"taken","claimedBy":{"runId":"wrun_new","hookId":"hook_new"}}`))
	var claimed *worlds.HookForceClaimedError
	if err := classify(api, worlds.EventTypeHookReceived); !errors.As(err, &claimed) || claimed.RunID != "wrun_new" || claimed.HookID != "hook_new" {
		t.Fatalf("hook-force-claimed = %#v, want the hook that took the token", err)
	}
}

func TestBackendDoesNotFollowRedirects(t *testing.T) {
	var followed atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { followed.Add(1) }))
	defer other.Close()
	world := newBackendWorld(t, func(writer http.ResponseWriter, request *http.Request) {
		http.Redirect(writer, request, other.URL+"/elsewhere", http.StatusTemporaryRedirect)
	})
	if _, err := world.RunsGet(context.Background(), worlds.RunsGetInput{RunID: "wrun_1"}); statusOf(err) != http.StatusTemporaryRedirect {
		t.Fatalf("redirected read = %v, want the backend's 307", err)
	}
	if followed.Load() != 0 {
		t.Fatal("the redirect was followed with the request's credentials")
	}
}

// shorten sets *value to short for the test.
func shorten(t *testing.T, value *time.Duration, short time.Duration) {
	t.Helper()
	old := *value
	*value = short
	t.Cleanup(func() { *value = old })
}

func TestBackendRetriesATransientRead(t *testing.T) {
	shorten(t, &readRetryBase, time.Millisecond)
	for _, test := range []struct {
		kind     requestKind
		method   string
		status   int
		requests int32
	}{
		{entityRequest, http.MethodGet, http.StatusBadGateway, maxReadRetries + 1},
		{eventsRequest, http.MethodGet, http.StatusServiceUnavailable, maxReadRetries + 1},
		// Only a 500, 502, 503 or 504 is worth another attempt.
		{entityRequest, http.MethodGet, http.StatusNotImplemented, 1},
		{entityRequest, http.MethodGet, http.StatusNotFound, 1},
		// A write is only sent again by retryEventWrite, and a stream request
		// by the streamer.
		{eventsRequest, http.MethodPost, http.StatusBadGateway, 1},
		{streamRequest, http.MethodGet, http.StatusBadGateway, 1},
	} {
		var requests atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
			requests.Add(1)
			writer.WriteHeader(test.status)
		}))
		api := &backend{baseURL: server.URL, http: server.Client(), oidc: func() (string, error) { return "token", nil }}
		_, err := api.request(context.Background(), test.kind, test.method, "/v2/runs/wrun_1", nil, nil, nil)
		server.Close()
		if statusOf(err) != test.status || requests.Load() != test.requests {
			t.Errorf("%s answered %d: %d requests and %v, want %d requests", test.method, test.status, requests.Load(), err, test.requests)
		}
	}
}

func TestBackendRetriesAFailedConnection(t *testing.T) {
	shorten(t, &readRetryBase, time.Millisecond)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) { writeCBOR(writer, map[string]any{}) }))
	defer server.Close()
	var dials atomic.Int32
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true, DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
		if dials.Add(1) <= 2 {
			return nil, &net.OpError{Op: "dial", Net: network, Err: syscall.ECONNREFUSED}
		}
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}}}
	api := &backend{baseURL: server.URL, http: client, oidc: func() (string, error) { return "token", nil }}
	if err := api.do(context.Background(), http.MethodGet, "/v2/runs/wrun_1", nil, nil, nil); err != nil || dials.Load() != 3 {
		t.Fatalf("read over a connection refused twice = %v after %d dials, want success on the third", err, dials.Load())
	}
	// A write that never connected is left to its caller.
	dials.Store(1)
	if err := api.do(context.Background(), http.MethodPost, "/v4/runs/purge", nil, map[string]any{}, nil); err == nil || dials.Load() != 2 {
		t.Fatalf("write over a refused connection = %v after %d dials, want its failure", err, dials.Load()-1)
	}
}

func TestEntityReadRetriesAnUnreadableAnswer(t *testing.T) {
	var requests atomic.Int32
	garbled := int32(maxRequestRetries)
	world := newBackendWorld(t, func(writer http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) <= garbled {
			writer.Header().Set("Content-Type", cborContentType)
			_, _ = writer.Write([]byte{0xff, 0xff})
			return
		}
		writeCBOR(writer, map[string]any{"runId": "wrun_1", "status": "running"})
	})
	run, err := world.getRun(context.Background(), "wrun_1", worlds.ResolveDataNone, "", 0)
	if err != nil || run.RunID != "wrun_1" || requests.Load() != garbled+1 {
		t.Fatalf("read of a garbled answer = %+v, %v after %d requests, want the run on request %d", run, err, requests.Load(), garbled+1)
	}
	requests.Store(0)
	garbled = maxRequestRetries + 1
	if _, err := world.getRun(context.Background(), "wrun_1", worlds.ResolveDataNone, "", 0); !errors.Is(err, worlds.ErrWorldContract) || requests.Load() != garbled {
		t.Fatalf("read of an answer garbled every time = %v after %d requests", err, requests.Load())
	}
	// A write's answer is not asked for again: the write may have landed.
	requests.Store(0)
	var out map[string]any
	if err := world.api.do(context.Background(), http.MethodPost, "/v4/runs/purge", nil, map[string]any{}, &out); !errors.Is(err, worlds.ErrWorldContract) || requests.Load() != 1 {
		t.Fatalf("write with a garbled answer = %v after %d requests, want one", err, requests.Load())
	}
}

func TestRequestTimeout(t *testing.T) {
	for value, want := range map[string]time.Duration{"": defaultRequestTimeout, "x": defaultRequestTimeout, "30000": 30 * time.Second, "1": minRequestTimeout, "999999": maxRequestTimeout} {
		t.Setenv("WORKFLOW_REQUEST_TIMEOUT_MS", value)
		if got := requestTimeout(); got != want {
			t.Errorf("WORKFLOW_REQUEST_TIMEOUT_MS=%q: %v, want %v", value, got, want)
		}
	}
}

func TestBackendRequestsHaveADeadline(t *testing.T) {
	t.Setenv("WORKFLOW_REQUEST_TIMEOUT_MS", "")
	shorten(t, &defaultRequestTimeout, time.Second)
	shorten(t, &eventsPhaseTimeout, time.Second)
	shorten(t, &readRetryBase, time.Millisecond)
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		var requests atomic.Int32
		release := make(chan struct{})
		t.Cleanup(func() { close(release) })
		flush := func(writer http.ResponseWriter, data []byte) {
			_, _ = writer.Write(data)
			writer.(http.Flusher).Flush()
		}
		end, _ := encodeFrame(nil, map[string]any{"_end": 1, "hasMore": false}, nil)
		slot := func(index int) []byte {
			data, _ := encodeFrame(nil, map[string]any{"runId": "wrun_1", "eventId": string(worlds.EventIDForSlot(uint64(index))), "eventType": "run_cancelled", "createdAt": time.Now()}, nil)
			return data
		}
		var mode atomic.Value
		world := newPipedBackendWorld(t, func(writer http.ResponseWriter, request *http.Request) {
			requests.Add(1)
			switch mode.Load() {
			case "silent":
				select {
				case <-release:
				case <-request.Context().Done():
				}
			case "stalled body":
				writer.Header().Set("Content-Type", frameContentType)
				flush(writer, slot(1))
				select {
				case <-release:
				case <-request.Context().Done():
				}
			case "slow body":
				// Longer in all than the phase timeout, without a silence that long.
				writer.Header().Set("Content-Type", frameContentType)
				for index := 1; index <= 6; index++ {
					flush(writer, slot(index))
					time.Sleep(200 * time.Millisecond)
				}
				next, _ := encodeFrame(nil, map[string]any{"_end": 1, "hasMore": false, "next": "eid:" + string(worlds.EventIDForSlot(6))}, nil)
				flush(writer, next)
			default:
				flush(writer, end)
			}
		})
		timedOut := func(err error) bool {
			failed, ok := errors.AsType[*transientError](err)
			return ok && failed.timeout
		}

		// An entity request has one deadline for all of it, and is not sent
		// again once it passes.
		mode.Store("silent")
		if _, err := world.getRun(ctx, "wrun_1", worlds.ResolveDataNone, "", 0); !timedOut(err) || requests.Load() != 1 {
			t.Fatalf("silent entity read = %v after %d requests, want one timeout", err, requests.Load())
		}
		// An event request waits the phase timeout for its headers.
		requests.Store(0)
		if _, err := world.readEvents(ctx, "/v5/runs/wrun_1/events", nil); !timedOut(err) || requests.Load() != 1 {
			t.Fatalf("silent event read = %v after %d requests, want one timeout", err, requests.Load())
		}
		// And for each part of its body.
		mode.Store("stalled body")
		page, err := world.readEvents(ctx, "/v5/runs/wrun_1/events", nil)
		if _, truncated := errors.AsType[*truncatedError](err); !truncated || !timedOut(err) || len(page.Events) != 1 {
			t.Fatalf("stalled event read = %d events, %v, want the event read and a timeout", len(page.Events), err)
		}
		// A body that keeps arriving is read to its end however long it takes.
		mode.Store("slow body")
		if page, err := world.readEvents(ctx, "/v5/runs/wrun_1/events", nil); err != nil || len(page.Events) != 6 {
			t.Fatalf("slow event read = %d events, %v, want all six", len(page.Events), err)
		}
		// A caller's own cancellation is not the request's timeout.
		mode.Store("silent")
		cancelled, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
		defer cancel()
		if _, err := world.getRun(cancelled, "wrun_1", worlds.ResolveDataNone, "", 0); err == nil || timedOut(err) {
			t.Fatalf("cancelled read = %v, want the caller's cancellation", err)
		}
	})
}

func TestThrottleWaiter(t *testing.T) {
	shorten(t, &throttleMinWait, time.Millisecond)
	ctx := context.Background()
	// The waits of one request add up to the budget and no further.
	waiter := throttleWaiter{}
	if !waiter.wait(ctx, 0) || waiter.waited != throttleMinWait {
		t.Fatalf("a rate limit without a wait waited %v, want the minimum", waiter.waited)
	}
	waiter.waited = throttleBudget - time.Millisecond
	if waiter.wait(ctx, 2*time.Millisecond) {
		t.Fatal("a wait past the budget was made")
	}
	// No wait runs into the reserve before the context's deadline, whatever
	// the budget.
	near, cancel := context.WithTimeout(ctx, throttleDeadlineReserve+time.Second)
	defer cancel()
	if (&throttleWaiter{}).wait(near, 2*time.Second) || (&throttleWaiter{stepOutcome: true}).wait(near, 2*time.Second) {
		t.Fatal("a wait ran into the reserve before the deadline")
	}
	// A step's outcome with a deadline has the long budget, and without one
	// the short.
	far, cancelFar := context.WithTimeout(ctx, time.Hour)
	defer cancelFar()
	outcome := throttleWaiter{stepOutcome: true, waited: throttleBudget}
	if !outcome.wait(far, 0) {
		t.Fatal("a step's outcome gave up at the short budget with time left")
	}
	if (&throttleWaiter{stepOutcome: true, waited: throttleBudget}).wait(ctx, 0) || (&throttleWaiter{waited: throttleBudget}).wait(far, 0) {
		t.Fatal("the long budget was given without a step's outcome and a deadline")
	}
}

func TestClassifyStartHookRefusals(t *testing.T) {
	disabled := decodeAPIError(http.StatusBadRequest, "application/json", []byte(`{"error":"start-hook-disabled","message":"off"}`))
	for _, eventType := range []worlds.EventType{worlds.EventTypeRunCreated, worlds.EventTypeRunStarted} {
		if err := classify(disabled, eventType); !errors.Is(err, worlds.ErrStartHookDisabled) || errors.Is(err, worlds.ErrStartHookRejected) || worlds.IsRetryableWorldError(err) || statusOf(err) != http.StatusBadRequest {
			t.Fatalf("%s with start-hook-disabled = %v, want ErrStartHookDisabled with the backend's answer and no verdict on the candidate", eventType, err)
		}
	}
	cancelled := decodeAPIError(http.StatusConflict, "application/json", []byte(`{"error":"start-hook-candidate-cancelled","message":"fenced"}`))
	for _, eventType := range []worlds.EventType{worlds.EventTypeRunCreated, worlds.EventTypeRunStarted} {
		if err := classify(cancelled, eventType); !errors.Is(err, worlds.ErrStartHookRejected) || errors.Is(err, worlds.ErrRunAlreadyExists) {
			t.Fatalf("%s of a cancelled candidate = %v, want ErrStartHookRejected", eventType, err)
		}
	}
	var expired *worlds.RunExpiredError
	if err := classify(cancelled, worlds.EventTypeRunCancelled); !errors.Is(err, worlds.ErrEntityConflict) || !errors.As(err, &expired) {
		t.Fatalf("cancellation of a cancelled candidate = %v, want the conflict of a finished run", err)
	}
}

func TestBackendServerErrorIsRetryable(t *testing.T) {
	if !worlds.IsRetryableWorldError(classify(&apiError{Status: http.StatusBadGateway}, worlds.EventTypeRunCreated)) {
		t.Fatal("a 502 on run_created is not retryable")
	}
	if worlds.IsRetryableWorldError(classify(&apiError{Status: http.StatusBadRequest}, worlds.EventTypeRunCreated)) {
		t.Fatal("a 400 on run_created is retryable")
	}
}

func TestRetryEventWrite(t *testing.T) {
	shorten(t, &throttleMinWait, time.Millisecond)
	ctx := context.Background()
	unavailable := &apiError{Status: http.StatusServiceUnavailable}
	for _, test := range []struct {
		name     string
		eligible bool
		failures []error
		calls    int
		fails    bool
	}{
		{"a transient failure of an eligible write", true, []error{unavailable, &transientError{err: errors.New("reset")}}, 3, false},
		{"more transient failures than retries", true, []error{unavailable, unavailable, unavailable}, 3, true},
		{"a transient failure of a write that may land twice", false, []error{unavailable}, 1, true},
		{"a refusal", true, []error{&apiError{Status: http.StatusConflict}}, 1, true},
		{"a request past its own deadline", true, []error{&transientError{err: errors.New("timed out"), timeout: true}}, 2, false},
		{"a firewall challenge", true, []error{&transientError{err: &apiError{Status: http.StatusTooManyRequests}}}, 2, false},
		{"a rate limit, whatever the event", false, []error{&worlds.ThrottleError{After: time.Millisecond}}, 2, false},
		{"a rate limit past the budget", false, []error{&worlds.ThrottleError{After: 2 * throttleBudget}}, 1, true},
		{"a start hook whose run is not stored yet", false, []error{&apiError{Status: http.StatusServiceUnavailable, Code: "start-hook-run-pending", RetryAfter: time.Millisecond}}, 2, false},
	} {
		calls := 0
		_, err := retryEventWrite(ctx, test.eligible, false, func() (int, error) {
			calls++
			if calls <= len(test.failures) {
				return 0, test.failures[calls-1]
			}
			return calls, nil
		})
		if calls != test.calls || (err != nil) != test.fails {
			t.Errorf("%s: %d calls and %v, want %d calls", test.name, calls, err, test.calls)
		}
	}
	for eventType, want := range map[worlds.EventType]bool{
		worlds.EventTypeStepCompleted: true,
		worlds.EventTypeStepStarted:   false,
		worlds.EventTypeStepRetrying:  false,
		worlds.EventTypeHookReceived:  false,
		worlds.EventTypeRateCreated:   true,
		worlds.EventTypeRateAcquired:  true,
		worlds.EventTypeRateFailed:    false,
		worlds.EventTypeLockCreated:   false,
		worlds.EventTypeLockAcquired:  false,
		worlds.EventTypeLockReleased:  false,
	} {
		if got := retriesTransient(eventType, false, false); got != want {
			t.Errorf("retriesTransient(%s) = %v, want %v", eventType, got, want)
		}
	}
	if !retriesTransient(worlds.EventTypeHookReceived, false, true) || retriesTransient(worlds.EventTypeStepCompleted, true, false) {
		t.Error("a resume with an ID is sent again, and an in-band write never is")
	}
}

func TestRecordsStepOutcome(t *testing.T) {
	marked := worlds.EventsCreateInput{AfterStepBody: true}
	for _, test := range []struct {
		eventType worlds.EventType
		params    worlds.EventsCreateInput
		want      bool
	}{
		{worlds.EventTypeStepCompleted, worlds.EventsCreateInput{}, true},
		{worlds.EventTypeStepRetrying, worlds.EventsCreateInput{}, true},
		// A step_failed is also written for a step that never ran, so only
		// one its writer marks gets the long budget.
		{worlds.EventTypeStepFailed, worlds.EventsCreateInput{}, false},
		{worlds.EventTypeStepFailed, marked, true},
		{worlds.EventTypeStepStarted, marked, false},
		{worlds.EventTypeRunFailed, marked, false},
	} {
		if got := recordsStepOutcome(test.eventType, test.params); got != test.want {
			t.Errorf("%s with AfterStepBody %t: %t, want %t", test.eventType, test.params.AfterStepBody, got, test.want)
		}
	}
}

// fakeBackend imitates Vercel's workflow API over a Local World. It keeps an
// event only as the backend does, as the metadata fields the backend knows
// plus one payload, and answers repeats and refusals with the backend's
// statuses, so the World's tests exercise what survives the real backend.
type fakeBackend struct {
	t      testing.TB
	store  *testsupport.AppendOnlyWorld
	server *httptest.Server
	mu     sync.Mutex
	// requests counts requests by method and route.
	requests map[string]int
	// sockets serves stream sockets, which the backend declines otherwise.
	sockets bool
	// vercelIDs holds the vercelId of each event frame written with one.
	vercelIDs []string
	// specs holds the spec version each run was created with.
	specs map[worlds.RunID]int
	// heartbeat, when set, is the interval of the events socket's heartbeats.
	heartbeat time.Duration
	// noEventsSocket declines the events socket.
	noEventsSocket bool
	// dropPush is a slot whose push the events socket loses.
	dropPush uint64
	// ticks holds the ID of each lock tick run.
	ticks []string
}

func newFakeBackend(t testing.TB, options ...testsupport.Option) *fakeBackend {
	fake := &fakeBackend{t: t, store: testsupport.New(t, nil, append([]testsupport.Option{testsupport.HoldQueue()}, options...)...), requests: map[string]int{}, specs: map[worlds.RunID]int{}}
	fake.server = httptest.NewServer(http.HandlerFunc(fake.serve))
	t.Cleanup(func() {
		fake.server.Close()
		fake.store.Close()
	})
	return fake
}

// storedKeys maps each event write meta key the backend keeps to the
// eventData key it returns it under.
var storedKeys = map[string]string{
	"workflowName":            "workflowName",
	"deploymentId":            "deploymentId",
	"attributes":              "attributes",
	"allowReservedAttributes": "allowReservedAttributes",
	"stepName":                "stepName",
	"resumeAt":                "resumeAt",
	"retryAfter":              "retryAfter",
	"hookToken":               "token",
	"hookIsWebhook":           "isWebhook",
	"hookIsSystem":            "isSystem",
	"hookTokenRetentionUntil": "tokenRetentionUntil",
	"hookForce":               "force",
	"encryptionPublicKey":     "encryptionPublicKey",
	"attempt":                 "attempt",
	"inline":                  "inline",
	"creatorMessageId":        "creatorMessageId",
	"changes":                 "changes",
	"writer":                  "writer",
	"errorCode":               "errorCode",
	"cancelReason":            "cancelReason",
	"optimizations":           "optimizations",
	"finalSchedulingReplay":   "finalSchedulingReplay",
	"eventCount":              "eventCount",
	"stepCount":               "stepCount",
	"rsfs":                    "rsfs",
	"stso":                    "stso",
	"ttfs":                    "ttfs",
	"executionContext":        "executionContext",
	"startHook":               "startHook",
	"consumedThrough":         "consumedThrough",
	"rateKey":                 "key",
	"rateLimit":               "limit",
	"ratePeriodMs":            "periodMs",
	"rateBurst":               "burst",
	"rateExpiresAt":           "expiresAt",
	"rateAllowReservedKey":    "allowReservedKey",
	"rateCreatedSlot":         "createdSlot",
	"lockKey":                 "key",
	"lockConcurrency":         "concurrency",
	"lockLeaseTtlMs":          "leaseTtlMs",
	"lockTicks":               "lockTicks",
	"lockAllowReservedKey":    "allowReservedKey",
	"lockCreatedSlot":         "createdSlot",
	"lockFencingToken":        "fencingToken",
	"lockAcquiredSlot":        "acquiredSlot",
}

func (f *fakeBackend) count(route string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.requests[route]
}

func (f *fakeBackend) serve(writer http.ResponseWriter, request *http.Request) {
	ctx := request.Context()
	oidc := request.Header.Get("X-Vercel-Trusted-Oidc-Idp-Token")
	if oidc == "" || request.Header.Get("Authorization") != "Bearer "+oidc {
		writeError(writer, http.StatusUnauthorized, "unauthorized", "missing OIDC token")
		return
	}
	parts := strings.Split(strings.Trim(request.URL.Path, "/"), "/")
	route := request.Method + " " + routeName(parts)
	f.mu.Lock()
	f.requests[route]++
	f.mu.Unlock()
	query := request.URL.Query()
	switch {
	case len(parts) == 4 && parts[0] == "websockets" && parts[1] == "v1" && parts[2] == "runs":
		f.eventsSocket(ctx, writer, request, worlds.RunID(parts[3]))
	case len(parts) == 6 && parts[0] == "websockets" && parts[1] == "v1" && parts[2] == "runs" && parts[4] == "streams":
		if !f.sockets {
			writeError(writer, http.StatusNotFound, "not_found", "no stream sockets")
			return
		}
		query.Set("runId", parts[3])
		query.Set("name", parts[5])
		request.URL.Path, request.URL.RawQuery = "/rpc/streams.writeSession", query.Encode()
		rpc.NewServer(f.store).ServeHTTP(writer, request)
	case len(parts) == 2 && parts[0] == "v5" && parts[1] == "lock-ticks" && request.Method == http.MethodPost:
		f.lockTick(ctx, writer, request)
	case len(parts) == 3 && parts[0] == "v4" && parts[1] == "runs" && parts[2] == "purge" && request.Method == http.MethodPost:
		f.purge(ctx, writer, request)
	case len(parts) == 4 && parts[0] == "v2" && parts[1] == "runs" && parts[3] == "attributes" && request.Method == http.MethodPost:
		f.setAttributes(ctx, writer, request, worlds.RunID(parts[2]))
	case len(parts) == 3 && parts[0] == "v4" && parts[1] == "runs" && parts[2] == "cancel" && request.Method == http.MethodPost:
		f.cancel(ctx, writer, request)
	case len(parts) == 5 && eventsVersion(parts[0]) && parts[1] == "runs" && parts[3] == "events" && parts[4] == "batch" && request.Method == http.MethodPost:
		f.createBatch(ctx, writer, request, worlds.RunID(parts[2]), parts[0])
	case len(parts) == 5 && eventsVersion(parts[0]) && parts[1] == "runs" && parts[3] == "events" && request.Method == http.MethodPost:
		f.createEvent(ctx, writer, request, worlds.RunID(parts[2]), parts[0])
	case len(parts) == 4 && eventsVersion(parts[0]) && parts[1] == "runs" && parts[3] == "events" && request.Method == http.MethodGet:
		f.listEvents(ctx, writer, worlds.RunID(parts[2]), query, parts[0])
	case len(parts) == 5 && eventsVersion(parts[0]) && parts[1] == "runs" && parts[3] == "events" && request.Method == http.MethodGet:
		event, err := f.store.EventsGet(ctx, worlds.EventsGetInput{RunID: worlds.RunID(parts[2]), EventID: worlds.EventID(parts[4])})
		if err != nil {
			writeGoError(writer, err)
			return
		}
		writer.Header().Set("Content-Type", frameContentType)
		_, _ = writer.Write(f.eventFrame(event))
	case len(parts) == 2 && parts[0] == "v4" && parts[1] == "events":
		// The correlation route pages by cursor, limit and order alone.
		if query.Has("returnAll") {
			writeError(writer, http.StatusBadRequest, "validation-error", "the correlation listing takes no returnAll")
			return
		}
		page, err := f.store.EventsListByCorrelationID(ctx, worlds.EventsListByCorrelationIDInput{RunID: worlds.RunID(query.Get("runId")), CorrelationID: query.Get("correlationId")})
		if err != nil {
			writeGoError(writer, err)
			return
		}
		events, cursor, hasMore := pageEvents(page.Data, query)
		f.writeEvents(writer, events, cursor, hasMore, nil)
	case len(parts) == 3 && parts[0] == "v2" && parts[1] == "runs":
		run, err := f.store.RunsGet(ctx, worlds.RunsGetInput{RunID: worlds.RunID(parts[2])})
		if err != nil {
			writeGoError(writer, err)
			return
		}
		writeCBOR(writer, f.wireRun(run, query))
	case len(parts) == 4 && parts[0] == "v2" && parts[1] == "runs" && parts[3] == "status":
		wait, _ := strconv.Atoi(query.Get("waitMs"))
		run, err := f.store.RunsWaitForTerminalStatus(ctx, worlds.RunsWaitForTerminalStatusInput{RunID: worlds.RunID(parts[2]), Timeout: time.Duration(wait) * time.Millisecond})
		if err != nil {
			writeGoError(writer, err)
			return
		}
		writeCBOR(writer, f.wireRun(run, query))
	case len(parts) == 2 && parts[0] == "v2" && parts[1] == "runs":
		input := worlds.RunsListInput{WorkflowName: query.Get("workflowName"), Pagination: pagination(query)}
		if status := query.Get("status"); status != "" {
			input.Status = []worlds.Status{worlds.Status(status)}
		}
		page, err := f.store.RunsList(ctx, input)
		if err != nil {
			writeGoError(writer, err)
			return
		}
		data := make([]map[string]any, len(page.Data))
		for index, run := range page.Data {
			data[index] = f.wireRun(run, query)
		}
		writeCBOR(writer, map[string]any{"data": data, "cursor": nilIfEmpty(page.Cursor), "hasMore": page.HasMore})
	case len(parts) == 5 && parts[0] == "v2" && parts[1] == "runs" && parts[3] == "steps":
		step, err := f.store.StepsGet(ctx, worlds.StepsGetInput{RunID: worlds.RunID(parts[2]), StepID: worlds.StepID(parts[4])})
		if err != nil {
			writeGoError(writer, err)
			return
		}
		writeCBOR(writer, f.wireStep(ctx, step, query))
	case len(parts) == 4 && parts[0] == "v2" && parts[1] == "runs" && parts[3] == "steps":
		page, err := f.store.StepsList(ctx, worlds.StepsListInput{RunID: worlds.RunID(parts[2]), Pagination: pagination(query)})
		if err != nil {
			writeGoError(writer, err)
			return
		}
		data := make([]map[string]any, len(page.Data))
		for index, step := range page.Data {
			data[index] = f.wireStep(ctx, step, query)
		}
		writeCBOR(writer, map[string]any{"data": data, "cursor": nilIfEmpty(page.Cursor), "hasMore": page.HasMore})
	case len(parts) == 3 && parts[0] == "v2" && parts[1] == "hooks" && parts[2] == "by-token":
		hook, err := f.store.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: query.Get("token")})
		f.writeHook(ctx, writer, hook, err)
	case len(parts) == 3 && parts[0] == "v2" && parts[1] == "hooks":
		hook, err := f.store.HooksGet(ctx, worlds.HooksGetInput{HookID: worlds.HookID(parts[2])})
		f.writeHook(ctx, writer, hook, err)
	case len(parts) == 2 && parts[0] == "v2" && parts[1] == "hooks":
		page, err := f.store.HooksList(ctx, worlds.HooksListInput{RunID: worlds.RunID(query.Get("runId")), Pagination: pagination(query)})
		if err != nil {
			writeGoError(writer, err)
			return
		}
		data := make([]map[string]any, 0, len(page.Data))
		for _, hook := range page.Data {
			data = append(data, f.wireHook(ctx, hook))
		}
		writeCBOR(writer, map[string]any{"data": data, "cursor": nilIfEmpty(page.Cursor), "hasMore": page.HasMore})
	case len(parts) == 5 && parts[0] == "v2" && parts[1] == "runs" && parts[3] == "stream" && request.Method == http.MethodPut:
		f.writeStream(ctx, writer, request, worlds.RunID(parts[2]), parts[4])
	case len(parts) == 5 && parts[0] == "v2" && parts[1] == "runs" && parts[3] == "stream" && request.Method == http.MethodGet:
		// The stream route answers with the stream's bytes from startIndex
		// once it is closed, whatever ID it belongs to.
		start, _ := strconv.Atoi(query.Get("startIndex"))
		for {
			info, err := f.store.StreamsGetInfo(ctx, worlds.StreamsGetInfoInput{RunID: worlds.RunID(parts[2]), Name: parts[4]})
			if err == nil && info.Done {
				break
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(10 * time.Millisecond):
			}
		}
		chunks, err := f.store.StreamsGetChunks(ctx, worlds.StreamsGetChunksInput{RunID: worlds.RunID(parts[2]), Name: parts[4], StartIndex: start, Limit: 1000})
		if err != nil {
			writeGoError(writer, err)
			return
		}
		for _, chunk := range chunks.Data {
			_, _ = writer.Write(chunk.Data)
		}
	case len(parts) == 6 && parts[0] == "v2" && parts[1] == "runs" && parts[3] == "streams" && parts[5] == "chunks":
		// The chunk routes take only a run's ID.
		if !backendRunID(worlds.RunID(parts[2])) {
			writeError(writer, http.StatusBadRequest, "validation-error", "runId must be wrun_ and a ULID")
			return
		}
		input := worlds.StreamsGetChunksInput{RunID: worlds.RunID(parts[2]), Name: parts[4], Cursor: query.Get("cursor")}
		input.Limit, _ = strconv.Atoi(query.Get("limit"))
		chunks, err := f.store.StreamsGetChunks(ctx, input)
		if err != nil {
			writeGoError(writer, err)
			return
		}
		data := make([]map[string]any, len(chunks.Data))
		for index, chunk := range chunks.Data {
			data[index] = map[string]any{"index": chunk.Index, "data": chunk.Data}
		}
		writeCBOR(writer, map[string]any{"data": data, "cursor": nilIfEmpty(chunks.Cursor), "hasMore": chunks.HasMore, "done": chunks.Done})
	case len(parts) == 6 && parts[0] == "v2" && parts[1] == "runs" && parts[3] == "streams" && parts[5] == "info":
		info, err := f.store.StreamsGetInfo(ctx, worlds.StreamsGetInfoInput{RunID: worlds.RunID(parts[2]), Name: parts[4]})
		if err != nil {
			writeGoError(writer, err)
			return
		}
		writeCBOR(writer, map[string]any{"tailIndex": info.TailIndex, "done": info.Done})
	case len(parts) == 4 && parts[0] == "v2" && parts[1] == "runs" && parts[3] == "streams":
		names, err := f.store.StreamsList(ctx, worlds.StreamsListInput{RunID: worlds.RunID(parts[2])})
		if err != nil {
			writeGoError(writer, err)
			return
		}
		writer.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(writer).Encode(names)
	case len(parts) >= 3 && parts[0] == "v2" && parts[1] == "analytics":
		f.analytics(ctx, writer, request, parts[2:], query)
	default:
		writeError(writer, http.StatusNotFound, "", "no route "+request.URL.Path)
	}
}

// eventsVersion reports whether version serves the run-scoped event routes.
// /v5 serves the runs of every spec version, and is the only route that
// writes to a spec 9 run and enforces the in-band fence. /v4 serves the runs
// below spec 9 and ignores the fence.
func eventsVersion(version string) bool { return version == "v4" || version == "v5" }

func routeName(parts []string) string {
	var names []string
	for index, part := range parts {
		if index > 0 && (parts[index-1] == "runs" || parts[index-1] == "hooks" || parts[index-1] == "stream" || parts[index-1] == "streams") && part != "by-token" {
			names = append(names, ":id")
			continue
		}
		names = append(names, part)
	}
	return strings.Join(names, "/")
}

func pagination(query map[string][]string) worlds.PaginationOptions {
	var result worlds.PaginationOptions
	if values := query["limit"]; len(values) > 0 {
		result.Limit, _ = strconv.Atoi(values[0])
	}
	if values := query["cursor"]; len(values) > 0 {
		result.Cursor = values[0]
	}
	if values := query["sortOrder"]; len(values) > 0 {
		result.SortOrder = worlds.SortOrder(values[0])
	}
	return result
}

func nilIfEmpty(value string) any {
	if value == "" {
		return nil
	}
	return value
}

// outcome is the backend's answer to one event frame.
type outcome struct {
	status  int
	code    string
	message string
	answer  map[string]any
	// seq and seqInBand are the run's position counters, for an in-band
	// refusal.
	seq, seqInBand int
	// retryAfter is the Retry-After of a 425, a step started before its
	// retry is due.
	retryAfter time.Duration
	// details holds the fields a refusal carries at the top level of its
	// body, such as the owner of a start hook's token.
	details map[string]any
}

func (f *fakeBackend) createEvent(ctx context.Context, writer http.ResponseWriter, request *http.Request, runID worlds.RunID, version string) {
	body, _ := io.ReadAll(request.Body)
	in, err := newFrameReader(strings.NewReader(string(body))).next()
	if err != nil {
		writeError(writer, http.StatusBadRequest, "bad-frame", err.Error())
		return
	}
	fence, report, refusal := f.fence(ctx, runID, version, in)
	if refusal != nil {
		writeError(writer, refusal.status, refusal.code, refusal.message)
		return
	}
	result := f.apply(ctx, runID, in, fence, report)
	switch {
	case result.status == http.StatusPreconditionFailed:
		writer.Header().Set("Content-Type", "application/json")
		writer.WriteHeader(result.status)
		_ = json.NewEncoder(writer).Encode(map[string]any{"error": result.code, "message": result.message, "seq": result.seq, "seqInBand": result.seqInBand})
	case result.details != nil:
		writer.Header().Set("Content-Type", "application/json")
		if result.retryAfter > 0 {
			writer.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(result.retryAfter.Seconds()))))
		}
		writer.WriteHeader(result.status)
		body := map[string]any{"error": result.code, "message": result.message}
		maps.Copy(body, result.details)
		_ = json.NewEncoder(writer).Encode(body)
	case result.status != http.StatusOK:
		if result.retryAfter > 0 {
			writer.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(result.retryAfter.Seconds()))))
		}
		writeError(writer, result.status, result.code, result.message)
	default:
		writeCBOR(writer, result.answer)
	}
}

// fence returns the in-band count a write on route version is fenced with,
// and the slot it reports skipped events after. /v5 fences a frame with
// inBand, refuses a write to a spec 9 run without inBand and an in-band
// write without expectedSeqInBand or maxSlot, and reports the events after
// its maxSlot. /v4 refuses a write to a spec 9 run, and fences an in-band
// write to an earlier run without reporting skipped events.
func (f *fakeBackend) fence(ctx context.Context, runID worlds.RunID, version string, in frame) (*int, *int, *outcome) {
	spec, _ := asInt(in.Meta["specVersion"])
	if worlds.EventType(str(in.Meta, "eventType")) != worlds.EventTypeRunCreated {
		spec = f.specVersion(ctx, runID)
	}
	if version == "v4" {
		if spec >= 9 {
			return nil, nil, &outcome{status: http.StatusBadRequest, code: "spec-version", message: "a spec 9 run is written through /v5"}
		}
		if inBand, _ := in.Meta["inBand"].(bool); !inBand {
			return nil, nil, nil
		}
		count, ok := asInt(in.Meta["expectedSeqInBand"])
		if !ok {
			return nil, nil, &outcome{status: http.StatusBadRequest, code: "bad-request", message: "an in-band write needs expectedSeqInBand"}
		}
		return &count, nil, nil
	}
	// inBand is required on every write to a spec 9 run.
	inBand, declared := in.Meta["inBand"].(bool)
	if !declared && spec >= 9 {
		return nil, nil, &outcome{status: http.StatusBadRequest, code: "v5-missing-in-band", message: "Writes to a single-orchestrator (spec 9) run must declare meta.inBand."}
	}
	if !inBand {
		return nil, nil, nil
	}
	count, ok := asInt(in.Meta["expectedSeqInBand"])
	if !ok {
		return nil, nil, &outcome{status: http.StatusBadRequest, code: "bad-request", message: "an in-band write needs expectedSeqInBand"}
	}
	slot, ok := asInt(in.Meta["maxSlot"])
	if !ok {
		return nil, nil, &outcome{status: http.StatusBadRequest, code: "v5-missing-max-slot", message: "An in-band write must declare meta.maxSlot."}
	}
	return &count, &slot, nil
}

// specVersion returns the spec version run_created stamped on runID.
func (f *fakeBackend) specVersion(_ context.Context, runID worlds.RunID) int { return f.spec(runID) }

// runSpec returns the spec version run_created stamped on runID in place of
// stored, the version the store minted, which stays when it is zero or the
// client stamped none.
func (f *fakeBackend) runSpec(runID worlds.RunID, stored int) int {
	if spec := f.spec(runID); spec != 0 && stored != 0 {
		return spec
	}
	return stored
}

// eventSpec returns event's spec version, the client's for its run's
// run_created.
func (f *fakeBackend) eventSpec(event worlds.Event) int {
	if event.EventType == worlds.EventTypeRunCreated {
		return f.runSpec(event.RunID, event.SpecVersion)
	}
	return event.SpecVersion
}

// spec returns the spec version run_created stamped on runID.
func (f *fakeBackend) spec(runID worlds.RunID) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.specs[runID]
}

// createBatch applies the frames of a batch in order, as one fenced
// allocation, and answers with an outcome per frame. Like the backend, it
// keeps the events it admitted when another is refused, and refuses an event
// behind a refused one of the same correlation ID.
func (f *fakeBackend) createBatch(ctx context.Context, writer http.ResponseWriter, request *http.Request, runID worlds.RunID, version string) {
	body, _ := io.ReadAll(request.Body)
	reader := newFrameReader(strings.NewReader(string(body)))
	var frames []frame
	for {
		next, err := reader.next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			writeError(writer, http.StatusBadRequest, "bad-frame", err.Error())
			return
		}
		frames = append(frames, next)
	}
	if len(frames) == 0 {
		writeError(writer, http.StatusBadRequest, "bad-request", "empty batch")
		return
	}
	if _, err := f.store.RunsGet(ctx, worlds.RunsGetInput{RunID: runID}); err != nil {
		writeGoError(writer, err)
		return
	}
	fence, report, refusal := f.fence(ctx, runID, version, frames[0])
	if refusal != nil {
		writeError(writer, refusal.status, refusal.code, refusal.message)
		return
	}
	var skipped []map[string]any
	if report != nil {
		// The events after the writer's slot that were in the log before
		// the block.
		page, _ := f.store.EventsList(ctx, worlds.EventsListInput{RunID: runID})
		for _, event := range page.Data[min(*report, len(page.Data)):] {
			skipped = append(skipped, f.wireEvent(event, true))
		}
	}
	results := make([]map[string]any, len(frames))
	failed := map[string]bool{}
	allocated := 0
	// An in-band batch refuses every item behind an outcome it refused.
	barrier := false
	for index, next := range frames {
		correlation := str(next.Meta, "correlationId")
		if barrier {
			results[index] = map[string]any{"status": http.StatusConflict, "error": "batch-earlier-item-failed", "message": "an earlier outcome of the batch failed"}
			continue
		}
		if correlation != "" && failed[correlation] {
			results[index] = map[string]any{"status": http.StatusConflict, "error": "batch-earlier-item-failed", "message": "an earlier event of " + correlation + " failed"}
			continue
		}
		result := f.apply(ctx, runID, next, fence, nil)
		if result.status == http.StatusPreconditionFailed {
			// A fenced block is allocated in one step, so a stale count
			// refuses all of it.
			writer.Header().Set("Content-Type", "application/json")
			writer.WriteHeader(result.status)
			_ = json.NewEncoder(writer).Encode(map[string]any{"error": result.code, "message": result.message, "seq": result.seq, "seqInBand": result.seqInBand})
			return
		}
		if result.status != http.StatusOK {
			failed[correlation] = true
			results[index] = map[string]any{"status": result.status, "error": result.code, "message": result.message}
			barrier = fence != nil && batchOutcome(worlds.EventType(str(next.Meta, "eventType")))
			continue
		}
		result.answer["status"] = http.StatusOK
		results[index] = result.answer
		if count, ok := result.answer["allocated"].(int); ok {
			allocated += count
			if fence != nil {
				next := *fence + count
				fence = &next
			}
		}
	}
	answer := map[string]any{"results": results}
	if fence != nil {
		answer["allocated"] = allocated
	}
	if report != nil {
		answer["events"], answer["hasMore"] = skipped, false
	}
	writeCBOR(writer, answer)
}

// apply admits one event frame into the store, keeping only what the backend
// keeps of it.
func (f *fakeBackend) apply(ctx context.Context, runID worlds.RunID, in frame, fence, report *int) outcome {
	refuse := func(err error) outcome {
		var conflict *worlds.HookConflictError
		if errors.As(err, &conflict) {
			return outcome{status: http.StatusConflict, code: "start-hook-conflict", message: err.Error(), details: map[string]any{"token": conflict.Token, "conflictingRunId": string(conflict.RunID)}}
		}
		status, code := goErrorStatus(err)
		refused := outcome{status: status, code: code, message: err.Error()}
		// A forced claim's refusal names the hook that took the token.
		if claimed, ok := errors.AsType[*worlds.HookForceClaimedError](err); ok && claimed.RunID != "" {
			refused.details = map[string]any{"claimedBy": map[string]any{"runId": string(claimed.RunID), "hookId": string(claimed.HookID)}}
		}
		var early *worlds.TooEarlyError
		if errors.As(err, &early) {
			refused.retryAfter = early.RetryAfter
			if early.RetryAt != nil {
				// A lock claim before its slot: when it asks again is in
				// the details, the handoffs and tick beside them.
				refused.code = "lock-not-granted"
				refused.details = map[string]any{"details": map[string]any{"retryAt": early.RetryAt.UTC().Format(time.RFC3339Nano)}}
				if len(early.LockHandoffs) > 0 {
					refused.details["lockHandoffs"] = wireLockHandoffs(early.LockHandoffs)
				}
				if early.LockTick != nil {
					refused.details["lockTick"] = wireLockTick(*early.LockTick)
				}
			}
		}
		return refused
	}
	eventType := worlds.EventType(str(in.Meta, "eventType"))
	if id := str(in.Meta, "vercelId"); id != "" {
		f.mu.Lock()
		f.vercelIDs = append(f.vercelIDs, id)
		f.mu.Unlock()
	}
	spec, _ := asInt(in.Meta["specVersion"])
	if spec < 8 || spec > worlds.SpecVersionLocks {
		return outcome{status: http.StatusBadRequest, code: "spec-version", message: "unexpected spec version"}
	}
	// Keep only what the backend keeps, under the names it returns.
	stored := map[string]any{}
	for key, value := range in.Meta {
		if name, ok := storedKeys[key]; ok {
			stored[name] = value
		}
	}
	if field, ok := payloadFields[eventType]; ok && len(in.Body) > 0 {
		stored[field] = in.Body
	}
	wire := wireEvent{EventType: string(eventType), CorrelationID: str(in.Meta, "correlationId"), Data: stored}
	// An in-band write is stored at the time it occurred.
	occurred, _ := asTime(in.Meta["occurredAt"])
	data, err := eventData(wire)
	if err != nil {
		return outcome{status: http.StatusBadRequest, code: "invalid", message: err.Error()}
	}
	if eventType == worlds.EventTypeRunStarted && str(in.Meta, "workflowName") != "" {
		// A first delivery's run_started carries the run's creation, which
		// creates the run when its run_created never landed.
		data, _ = eventData(wireEvent{EventType: string(worlds.EventTypeRunCreated), Data: stored})
		f.mu.Lock()
		if _, ok := f.specs[runID]; !ok {
			f.specs[runID] = spec
		}
		f.mu.Unlock()
	}
	if eventType == worlds.EventTypeRunCreated {
		input, _ := worlds.NewEventsCreateRunInput(runID, worlds.EventsCreateRequest{EventType: eventType, Data: data, SpecVersion: spec})
		if _, err := f.store.EventsCreateRun(ctx, input); err != nil {
			return refuse(err)
		}
		f.mu.Lock()
		f.specs[runID] = spec
		f.mu.Unlock()
		run, _ := f.store.RunsGet(ctx, worlds.RunsGetInput{RunID: runID})
		events, _ := f.store.EventsList(ctx, worlds.EventsListInput{RunID: runID})
		return outcome{status: http.StatusOK, answer: map[string]any{"event": f.wireEvent(events.Data[0], true), "run": f.wireRun(run, nil)}}
	}
	create := worlds.EventsCreateRequest{EventType: eventType, CorrelationID: wire.CorrelationID, Data: data, OccurredAt: occurred, SpecVersion: spec}
	if through, ok := asInt(in.Meta["consumedThrough"]); ok {
		consumed := uint64(through)
		create.ConsumedThrough = &consumed
	}
	skip, _ := in.Meta["skipPreload"].(bool)
	params := worlds.EventsCreateInput{RunID: runID, Event: create, EventCount: report, ResumeID: str(in.Meta, "resumeId"), ResumePayloadDigest: str(in.Meta, "resumePayloadDigest"), SkipPreload: skip}
	if fence != nil {
		params.InBand, params.ExpectedSeqInBand = true, fence
	}
	result, err := f.store.EventsCreate(ctx, params)
	if err != nil {
		if _, ok := errors.AsType[*worlds.InBandSupersededError](err); ok {
			seq, seqInBand := f.counters(ctx, runID)
			return outcome{status: http.StatusPreconditionFailed, code: "in-band-superseded", message: err.Error(), seq: seq, seqInBand: seqInBand}
		}
		return refuse(err)
	}
	// The backend refuses a run_started of a running run as a
	// run-already-started conflict, where the local World appends nothing.
	if eventType == worlds.EventTypeRunStarted && result.EventID == "" {
		return outcome{status: http.StatusConflict, code: "run-already-started", message: "run already started"}
	}
	event, err := f.store.EventsGet(ctx, worlds.EventsGetInput{RunID: runID, EventID: result.EventID})
	if err != nil {
		return refuse(err)
	}
	answer := map[string]any{"event": f.wireEvent(event, true)}
	if fence != nil {
		// Only an in-band write reports what it allocated.
		answer["allocated"] = result.Allocated
	}
	if len(result.LockHandoffs) > 0 {
		answer["lockHandoffs"] = wireLockHandoffs(result.LockHandoffs)
	}
	if result.LockTick != nil {
		answer["lockTick"] = wireLockTick(*result.LockTick)
	}
	if report != nil {
		// The skipped-slot report of an in-band write.
		skipped := make([]map[string]any, 0, len(result.Events))
		for _, event := range result.Events {
			skipped = append(skipped, f.wireEvent(event, true))
		}
		answer["events"], answer["hasMore"] = skipped, false
		if len(result.Events) > 0 {
			answer["cursor"] = "eid:" + string(result.Events[len(result.Events)-1].EventID)
		}
	}
	if wait := result.Wait; wait != nil {
		wire := map[string]any{"waitId": wait.WaitID, "runId": string(wait.RunID), "status": string(wait.Status), "createdAt": wait.CreatedAt, "updatedAt": wait.UpdatedAt, "specVersion": wait.SpecVersion}
		if wait.ResumeAt != nil {
			wire["resumeAt"] = *wait.ResumeAt
		}
		if wait.CompletedAt != nil {
			wire["completedAt"] = *wait.CompletedAt
		}
		answer["wait"] = wire
	}
	if result.Step != nil {
		answer["step"] = f.wireStep(ctx, *result.Step, nil)
		if result.StepCreated {
			answer["stepCreated"] = true
		}
	}
	if eventType == worlds.EventTypeHookCreated && event.EventType == worlds.EventTypeHookCreated {
		if hook, err := f.store.HooksGet(ctx, worlds.HooksGetInput{HookID: worlds.HookID(event.CorrelationID)}); err == nil {
			answer["hook"] = f.wireHook(ctx, hook)
		}
	}
	return outcome{status: http.StatusOK, answer: answer}
}

func (f *fakeBackend) listEvents(ctx context.Context, writer http.ResponseWriter, runID worlds.RunID, query map[string][]string, version string) {
	if cursor := pagination(query).Cursor; cursor != "" && !strings.HasPrefix(cursor, "eid:") {
		writeError(writer, http.StatusBadRequest, "validation-error", "cursor is not eid:<event ID>")
		return
	}
	// The counters are read before the listing, so the listing covers every
	// position they count.
	seq, seqInBand := f.counters(ctx, runID)
	page, err := f.store.EventsList(ctx, worlds.EventsListInput{RunID: runID})
	if err != nil {
		writeGoError(writer, err)
		return
	}
	events, cursor, hasMore := pageEvents(page.Data, query)
	var snapshot map[string]any
	if version == "v5" {
		snapshot = map[string]any{"seq": seq, "seqInBand": seqInBand}
		writer.Header().Set("X-Wf-Snapshot-Seq", strconv.Itoa(seq))
		writer.Header().Set("X-Wf-Snapshot-Seq-In-Band", strconv.Itoa(seqInBand))
	}
	f.writeEvents(writer, events, cursor, hasMore, snapshot)
}

// counters returns the run's position counters, the number of events in its
// log and its in-band position.
func (f *fakeBackend) counters(ctx context.Context, runID worlds.RunID) (int, int) {
	page, _ := f.store.EventsList(ctx, worlds.EventsListInput{RunID: runID, ResolveData: worlds.EventsResolveDataNone})
	return page.Snapshot.Seq, page.Snapshot.SeqInBand
}

// pageEvents applies a list's order, cursor, and limit to events. Cursors
// name the last event read, as eid:<event ID>.
func pageEvents(events []worlds.Event, query map[string][]string) ([]worlds.Event, string, bool) {
	paging := pagination(query)
	if paging.SortOrder == worlds.SortOrderDescending {
		reversed := make([]worlds.Event, len(events))
		for index, event := range events {
			reversed[len(events)-1-index] = event
		}
		events = reversed
	}
	if after, ok := strings.CutPrefix(paging.Cursor, "eid:"); ok {
		position := len(events)
		for index, event := range events {
			if string(event.EventID) == after {
				position = index + 1
				break
			}
		}
		events = events[position:]
	}
	hasMore := false
	if paging.Limit > 0 && len(events) > paging.Limit {
		events, hasMore = events[:paging.Limit], true
	}
	cursor := ""
	if len(events) > 0 {
		cursor = "eid:" + string(events[len(events)-1].EventID)
	}
	return events, cursor, hasMore
}

func (f *fakeBackend) writeEvents(writer http.ResponseWriter, events []worlds.Event, cursor string, hasMore bool, snapshot map[string]any) {
	writer.Header().Set("Content-Type", frameContentType)
	var out []byte
	for _, event := range events {
		out = append(out, f.eventFrame(event)...)
	}
	end := map[string]any{"_end": 1, "hasMore": hasMore}
	if cursor != "" {
		end["next"] = cursor
	}
	if snapshot != nil {
		end["snapshot"] = snapshot
	}
	out, _ = encodeFrame(out, end, nil)
	_, _ = writer.Write(out)
}

// eventFrame encodes an event as a list frame: the event without its
// payload as meta, and the payload as body.
func (f *fakeBackend) eventFrame(event worlds.Event) []byte {
	meta := f.wireEvent(event, false)
	var body []byte
	if field, ok := payloadFields[event.EventType]; ok {
		if data, ok := meta["eventData"].(map[string]any); ok {
			if tag, ok := data[field].(cbor.Tag); ok {
				body, _ = tag.Content.([]byte)
			}
			delete(data, field)
		}
	}
	out, err := encodeFrame(nil, meta, body)
	if err != nil {
		f.t.Errorf("encode frame: %v", err)
	}
	return out
}

// wireEvent returns an event as the backend stores it.
func (f *fakeBackend) wireEvent(event worlds.Event, _ bool) map[string]any {
	stored := map[string]any{}
	switch event.EventType {
	case worlds.EventTypeRunCreated:
		var created protocol.RunCreatedData
		_ = protocol.Unmarshal(event.Data, &created)
		stored["workflowName"], stored["deploymentId"], stored["attributes"] = created.WorkflowName, created.DeploymentID, created.Attributes
		if len(created.Input) > 0 {
			stored["input"] = uint8Array(created.Input)
		}
		if len(created.ExecutionContext) > 0 {
			stored["executionContext"] = created.ExecutionContext
		}
		if hook := created.StartHook; hook != nil {
			wire := map[string]any{"token": hook.Token}
			if hook.HookID != nil {
				wire["hookId"] = string(*hook.HookID)
			}
			if hook.TokenRetentionUntil != nil {
				wire["tokenRetentionUntil"] = utcTime(*hook.TokenRetentionUntil)
			}
			if len(hook.Metadata) > 0 {
				wire["metadata"] = uint8Array(hook.Metadata)
			}
			stored["startHook"] = wire
		}
	case worlds.EventTypeHookConflict:
		var created protocol.HookConflictData
		_ = protocol.Unmarshal(event.Data, &created)
		stored["token"], stored["conflictingRunId"] = created.Token, string(created.ConflictingRunID)
	case worlds.EventTypeRateCreated, worlds.EventTypeRateAcquired, worlds.EventTypeRateFailed, worlds.EventTypeLockCreated, worlds.EventTypeLockAcquired, worlds.EventTypeLockReleased, worlds.EventTypeLockFailed:
		// What the backend decided, under the names of the World's event
		// data, with its times as dates.
		_ = protocol.Unmarshal(event.Data, &stored)
		for key, value := range stored {
			if text, ok := value.(string); ok && decidedTimeKeys[key] {
				stored[key], _ = time.Parse(time.RFC3339Nano, text)
			}
		}
	case worlds.EventTypeHookDisposed:
		var disposed protocol.HookDisposedData
		if len(event.Data) > 0 && protocol.Unmarshal(event.Data, &disposed) == nil {
			if disposed.Token != "" {
				stored["token"] = disposed.Token
			}
			if disposed.ForceClaimedBy != nil {
				stored["forceClaimedBy"] = map[string]any{"runId": string(disposed.ForceClaimedBy.RunID), "hookId": string(disposed.ForceClaimedBy.HookID)}
			}
		}
	default:
		meta, payload, err := encodeEvent(worlds.EventsCreateRequest{EventType: event.EventType, CorrelationID: event.CorrelationID, Data: event.Data})
		if err != nil {
			f.t.Errorf("store %s: %v", event.EventType, err)
		}
		for key, value := range meta {
			if name, ok := storedKeys[key]; ok {
				stored[name] = value
			}
		}
		if field, ok := payloadFields[event.EventType]; ok && len(payload) > 0 {
			stored[field] = uint8Array(payload)
		}
		if event.EventType == worlds.EventTypeHookCreated {
			var created protocol.HookCreatedData
			if protocol.Unmarshal(event.Data, &created) == nil && created.ForceClaimedFrom != nil {
				stored["forceClaimedFrom"] = f.wireClaim(runtime.ToHookClaim(*created.ForceClaimedFrom))
			}
		}
	}
	// The backend keeps consumedThrough in the eventData.
	if event.ConsumedThrough != nil {
		stored["consumedThrough"] = *event.ConsumedThrough
	}
	wire := map[string]any{"runId": string(event.RunID), "eventId": string(event.EventID), "eventType": string(event.EventType), "createdAt": event.CreatedAt, "specVersion": f.eventSpec(event), "eventData": stored}
	if event.ResumeID != "" {
		wire["resumeId"] = event.ResumeID
	}
	if event.CorrelationID != "" {
		wire["correlationId"] = event.CorrelationID
	}
	return wire
}

func lazy(query map[string][]string) bool {
	return query != nil && len(query["remoteRefBehavior"]) > 0 && query["remoteRefBehavior"][0] == "lazy"
}

func (f *fakeBackend) wireRun(run worlds.Run, query map[string][]string) map[string]any {
	wire := map[string]any{"runId": string(run.RunID), "workflowName": run.WorkflowName, "status": string(run.Status), "deploymentId": run.DeploymentID, "attributes": run.Attributes, "createdAt": run.CreatedAt, "updatedAt": run.UpdatedAt, "specVersion": f.spec(run.RunID)}
	if run.EncryptionPublicKey != "" {
		wire["encryptionPublicKey"] = run.EncryptionPublicKey
	}
	if run.StartedAt != nil {
		wire["startedAt"] = *run.StartedAt
	}
	if run.CompletedAt != nil {
		wire["completedAt"] = *run.CompletedAt
	}
	if run.ExpiredAt != nil {
		wire["expiredAt"] = *run.ExpiredAt
	}
	if len(run.ExecutionContext) > 0 {
		wire["executionContext"] = run.ExecutionContext
	}
	if run.StartHook != nil {
		hook := map[string]any{"token": run.StartHook.Token, "hookId": string(run.StartHook.HookID)}
		if run.StartHook.TokenRetentionUntil != nil {
			hook["tokenRetentionUntil"] = *run.StartHook.TokenRetentionUntil
		}
		wire["startHook"] = hook
	}
	if len(run.Error) > 0 {
		wire["error"] = uint8Array(run.Error)
	}
	if run.ErrorCode != "" {
		wire["errorCode"] = run.ErrorCode
	}
	if !lazy(query) {
		if len(run.Input) > 0 {
			wire["input"] = uint8Array(run.Input)
		}
		if len(run.Output) > 0 {
			wire["output"] = uint8Array(run.Output)
		}
	}
	return wire
}

func (f *fakeBackend) wireStep(ctx context.Context, step worlds.Step, query map[string][]string) map[string]any {
	wire := map[string]any{"runId": string(step.RunID), "stepId": string(step.StepID), "stepName": step.StepName, "status": string(step.Status), "attempt": step.Attempt, "createdAt": step.CreatedAt, "updatedAt": step.UpdatedAt, "specVersion": step.SpecVersion}
	for key, value := range map[string]*time.Time{"startedAt": step.StartedAt, "completedAt": step.CompletedAt, "retryAfter": step.RetryAfter} {
		if value != nil {
			wire[key] = *value
		}
	}
	if len(step.Error) > 0 {
		wire["error"] = uint8Array(step.Error)
	}
	if !lazy(query) {
		if len(step.Input) > 0 {
			wire["input"] = uint8Array(step.Input)
		}
		if len(step.Output) > 0 {
			wire["output"] = uint8Array(step.Output)
		}
	}
	return wire
}

// writeHook answers a hook read.
func (f *fakeBackend) writeHook(ctx context.Context, writer http.ResponseWriter, hook worlds.Hook, err error) {
	if err != nil {
		writeGoError(writer, err)
		return
	}
	writeCBOR(writer, f.wireHook(ctx, hook))
}

func (f *fakeBackend) wireHook(ctx context.Context, hook worlds.Hook) map[string]any {
	wire := map[string]any{"runId": string(hook.RunID), "hookId": string(hook.HookID), "token": hook.Token, "ownerId": "team", "projectId": "project", "environment": "production", "createdAt": hook.CreatedAt, "specVersion": hook.SpecVersion, "resumeCapabilities": map[string]any{"hookResumeDedupVersion": worlds.HookResumeDedupVersion}, "resumeContext": map[string]any{"deploymentId": hook.ResumeContext.DeploymentID, "workflowName": hook.ResumeContext.WorkflowName, "encryptionPublicKey": hook.ResumeContext.EncryptionPublicKey, "runSpecVersion": f.runSpec(hook.RunID, hook.ResumeContext.RunSpecVersion)}}
	if hook.ResumeContext.TraceCarrier != nil {
		wire["resumeContext"].(map[string]any)["traceCarrier"] = hook.ResumeContext.TraceCarrier
	}
	if hook.TokenRetentionUntil != nil {
		wire["tokenRetentionUntil"] = *hook.TokenRetentionUntil
	}
	if hook.ClaimedFrom != nil {
		wire["claimedFrom"] = f.wireClaim(hook.ClaimedFrom)
	}
	if len(hook.Metadata) > 0 {
		wire["metadata"] = uint8Array(hook.Metadata)
	}
	if hook.IsWebhook {
		wire["isWebhook"] = true
	}
	if hook.IsSystem {
		wire["isSystem"] = true
	}
	return wire
}

func (f *fakeBackend) writeStream(ctx context.Context, writer http.ResponseWriter, request *http.Request, runID worlds.RunID, name string) {
	body, _ := io.ReadAll(request.Body)
	var err error
	switch {
	case request.Header.Get("X-Stream-Done") == "true":
		err = f.store.StreamsClose(ctx, worlds.StreamsCloseInput{RunID: runID, Name: name})
	case request.Header.Get("X-Stream-Multi") == "true":
		var chunks [][]byte
		for len(body) >= 4 {
			size := binary.BigEndian.Uint32(body)
			chunks = append(chunks, body[4:4+size])
			body = body[4+size:]
		}
		err = f.store.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiInput{RunID: runID, Name: name, Chunks: chunks})
	default:
		err = f.store.StreamsWrite(ctx, worlds.StreamsWriteInput{RunID: runID, Name: name, Chunk: body})
	}
	if err != nil {
		writeGoError(writer, err)
		return
	}
	writer.WriteHeader(http.StatusOK)
}

// uint8Array is a payload as the backend's CBOR encoder, cbor-x, writes a
// Uint8Array: the bytes under tag 64.
func uint8Array(data []byte) cbor.Tag { return cbor.Tag{Number: 64, Content: data} }

func writeCBOR(writer http.ResponseWriter, value any) {
	data, err := cborEncode.Marshal(value)
	if err != nil {
		writeError(writer, http.StatusInternalServerError, "encode", err.Error())
		return
	}
	writer.Header().Set("Content-Type", cborContentType)
	_, _ = writer.Write(data)
}

func writeError(writer http.ResponseWriter, status int, code, message string) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(map[string]any{"error": code, "message": message})
}

// writeGoError answers with the status and code the backend uses for err.
func writeGoError(writer http.ResponseWriter, err error) {
	status, code := goErrorStatus(err)
	writeError(writer, status, code, err.Error())
}

func goErrorStatus(err error) (int, string) {
	switch {
	case errors.Is(err, worlds.ErrRunNotFound):
		return http.StatusNotFound, "run-not-found"
	case errors.Is(err, worlds.ErrStepNotFound), errors.Is(err, worlds.ErrEventNotFound):
		return http.StatusNotFound, "not-found"
	case is[*worlds.HookNotFoundError](err), errors.Is(err, worlds.ErrHookNotActive):
		return http.StatusNotFound, "hook-not-found"
	case is[*worlds.TooEarlyError](err):
		return http.StatusTooEarly, "too-early"
	case is[*worlds.LockRefusedError](err):
		// A lock refusal is a 422 named by its code.
		refused, _ := errors.AsType[*worlds.LockRefusedError](err)
		return http.StatusUnprocessableEntity, refused.Code
	case errors.Is(err, worlds.ErrAttributeInvalid):
		return http.StatusBadRequest, "validation-error"
	case errors.Is(err, worlds.ErrEntityConflict) && is[*worlds.RunExpiredError](err):
		// A transition from, or a creation on, a finished run.
		return http.StatusConflict, "run-terminal"
	case errors.Is(err, worlds.ErrEntityConflict):
		return http.StatusConflict, "entity-conflict"
	case errors.Is(err, worlds.ErrRunAlreadyExists):
		return http.StatusConflict, "run-exists"
	case is[*worlds.RunExpiredError](err):
		// The backend answers a write to a finished run 410, which the
		// World reports as a RunExpiredError.
		return http.StatusGone, "run-expired"
	case errors.Is(err, worlds.ErrStepNotStartable):
		return http.StatusConflict, "step-not-startable"
	case errors.Is(err, worlds.ErrWaitCompletionOutOfBand):
		return http.StatusConflict, "wait-completion-in-band-only"
	case is[*worlds.HookForceClaimedError](err):
		return http.StatusConflict, "hook-force-claimed"
	case is[*worlds.HookConflictError](err):
		return http.StatusConflict, "hook-conflict"
	case errors.Is(err, worlds.ErrStreamClosed):
		return http.StatusConflict, "stream-closed"
	case errors.Is(err, worlds.ErrStartHookRejected):
		return http.StatusBadRequest, "start-hook-admission-rejected"
	case errors.Is(err, worlds.ErrEventInvalid):
		return http.StatusBadRequest, "validation-error"
	}
	return http.StatusInternalServerError, "internal"
}

// setAttributes changes a run's attributes as the backend's
// /v2/runs/{run}/attributes does.
func (f *fakeBackend) setAttributes(ctx context.Context, writer http.ResponseWriter, request *http.Request, runID worlds.RunID) {
	var in struct {
		Changes []struct {
			Key   string  `cbor:"key"`
			Value *string `cbor:"value"`
		} `cbor:"changes"`
		AllowReservedAttributes bool `cbor:"allowReservedAttributes"`
	}
	body, err := io.ReadAll(request.Body)
	if err == nil {
		err = cborDecode.Unmarshal(body, &in)
	}
	if err != nil {
		writeError(writer, http.StatusBadRequest, "invalid", err.Error())
		return
	}
	input := worlds.RunsSetAttributesInput{RunID: runID, AllowReservedAttributes: in.AllowReservedAttributes}
	for _, change := range in.Changes {
		input.Changes = append(input.Changes, worlds.AttributeChange{Key: change.Key, Value: change.Value})
	}
	result, err := f.store.RunsSetAttributes(ctx, input)
	if err != nil {
		writeGoError(writer, err)
		return
	}
	writeCBOR(writer, map[string]any{"attributes": result.Attributes})
}

// purge deletes run data as the backend's /v4/runs/purge does, naming the
// deleted and already_deleted outcomes purged and already_purged, and
// answering in reverse order to exercise reordering.
func (f *fakeBackend) purge(ctx context.Context, writer http.ResponseWriter, request *http.Request) {
	var in struct {
		RunIDs []worlds.RunID `cbor:"runIds"`
	}
	body, err := io.ReadAll(request.Body)
	if err == nil {
		err = cborDecode.Unmarshal(body, &in)
	}
	if err != nil {
		writeError(writer, http.StatusBadRequest, "invalid", err.Error())
		return
	}
	result, err := f.store.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyInput{RunIDs: in.RunIDs})
	if err != nil {
		writeGoError(writer, err)
		return
	}
	results := make([]map[string]any, 0, len(result.Results))
	for index := len(result.Results) - 1; index >= 0; index-- {
		value := result.Results[index]
		wire := map[string]any{"runId": string(value.RunID), "outcome": string(value.Outcome)}
		switch value.Outcome {
		case worlds.DeleteDataDeleted:
			wire["outcome"] = "purged"
		case worlds.DeleteDataAlreadyDeleted:
			wire["outcome"] = "already_purged"
		case worlds.DeleteDataSkipped:
			wire["reason"], wire["status"] = value.Reason, string(value.Status)
		}
		results = append(results, wire)
	}
	summary := result.Summary
	writeCBOR(writer, map[string]any{
		"summary": map[string]any{"requested": summary.Requested, "purged": summary.Deleted, "alreadyPurged": summary.AlreadyDeleted, "skipped": summary.Skipped, "notCreated": summary.NotCreated, "notFound": summary.NotFound, "failed": summary.Failed},
		"results": results,
	})
}

// cancel cancels runs as the backend's /v4/runs/cancel does, reporting a run
// that was already cancelled as already_cancelled, and answering in reverse
// order to exercise reordering.
func (f *fakeBackend) cancel(ctx context.Context, writer http.ResponseWriter, request *http.Request) {
	var in worlds.RunsCancelManyInput
	body, err := io.ReadAll(request.Body)
	if err == nil {
		err = cborDecode.Unmarshal(body, &in)
	}
	if err == nil {
		err = worlds.CheckCancelInput(in)
	}
	if err != nil {
		writeError(writer, http.StatusBadRequest, "invalid", err.Error())
		return
	}
	results := make([]map[string]any, 0, len(in.RunIDs))
	for index := len(in.RunIDs) - 1; index >= 0; index-- {
		id := in.RunIDs[index]
		wire := map[string]any{"runId": string(id)}
		run, err := f.store.RunsGet(ctx, worlds.RunsGetInput{RunID: id, ResolveData: worlds.ResolveDataNone})
		switch {
		case errors.Is(err, worlds.ErrRunNotFound):
			wire["outcome"] = string(worlds.CancelNotFound)
		case err != nil:
			wire["outcome"], wire["code"], wire["retryable"] = string(worlds.CancelFailed), "internal_error", true
		case run.Status == worlds.StatusCancelled:
			wire["outcome"] = string(worlds.CancelAlreadyCancelled)
		case run.Status.Terminal():
			wire["outcome"], wire["status"] = string(worlds.CancelNotCancellable), string(run.Status)
		default:
			data, _ := worlds.EncodeRunCancelled(in.CancelReason)
			if _, err := f.store.EventsCreate(ctx, worlds.EventsCreateInput{RunID: id, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCancelled, Data: data}}); err != nil {
				wire["outcome"], wire["code"], wire["retryable"] = string(worlds.CancelFailed), "internal_error", true
			} else {
				wire["outcome"] = string(worlds.CancelCancelled)
			}
		}
		results = append(results, wire)
	}
	writeCBOR(writer, map[string]any{"results": results})
}

// wireClaim returns a hook claim as the backend stores it, naming the spec
// version the client stamped on the run it took the token from.
func (f *fakeBackend) wireClaim(claim *worlds.HookClaimedFrom) map[string]any {
	wire := map[string]any{"runId": string(claim.RunID), "hookId": string(claim.HookID)}
	if claim.WorkflowName != "" {
		wire["workflowName"] = claim.WorkflowName
	}
	if claim.DeploymentID != "" {
		wire["deploymentId"] = claim.DeploymentID
	}
	if spec := f.runSpec(claim.RunID, claim.RunSpecVersion); spec != 0 {
		wire["runSpecVersion"] = spec
	}
	return wire
}

// eventsSocket serves a run's events socket: it acknowledges a subscription,
// then pushes each event of the run above its afterSlot, and heartbeats
// naming the last slot pushed when f.heartbeat is set.
func (f *fakeBackend) eventsSocket(ctx context.Context, writer http.ResponseWriter, request *http.Request, runID worlds.RunID) {
	if f.noEventsSocket {
		writeError(writer, http.StatusNotFound, "not_found", "no events socket")
		return
	}
	conn, err := websocket.Accept(writer, request, nil)
	if err != nil {
		return
	}
	defer conn.CloseNow()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	_, raw, err := conn.Read(ctx)
	if err != nil {
		return
	}
	subscribe, err := newFrameReader(bytes.NewReader(raw)).next()
	if err != nil || str(subscribe.Meta, "type") != "subscribe" {
		return
	}
	reqID, _ := asInt(subscribe.Meta["reqId"])
	after, _ := asInt(subscribe.Meta["afterSlot"])
	ack := map[string]any{"reqId": reqID, "type": "subscribe_ack", "status": http.StatusOK}
	if f.heartbeat > 0 {
		ack["heartbeatMs"] = f.heartbeat.Milliseconds()
	}
	var mu sync.Mutex
	send := func(meta map[string]any, body []byte) {
		frame, _ := encodeFrame(nil, meta, body)
		mu.Lock()
		defer mu.Unlock()
		_ = conn.Write(ctx, websocket.MessageBinary, frame)
	}
	send(ack, nil)
	var last atomic.Int64
	last.Store(int64(after))
	unsubscribe := worlds.FeedEvents(ctx, f.store, runID, uint64(after), f.store.Changed, func(event worlds.Event) {
		slot, _ := worlds.EventSlot(event.EventID)
		last.Store(int64(slot))
		if slot == f.dropPush {
			return
		}
		send(map[string]any{"reqId": reqID, "type": "run_event", "slot": slot}, f.eventFrame(event))
	}, func(error) { cancel() })
	defer unsubscribe()
	if f.heartbeat > 0 {
		go func() {
			ticker := time.NewTicker(f.heartbeat)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					send(map[string]any{"reqId": reqID, "type": "run_heartbeat", "slot": last.Load()}, nil)
				}
			}
		}()
	}
	// The client sends nothing more: the read ends when it closes.
	_, _, _ = conn.Read(ctx)
}

// lockTick runs a lock tick as the backend's POST /v5/lock-ticks does,
// answering with the handoffs it made and when it runs next.
func (f *fakeBackend) lockTick(ctx context.Context, writer http.ResponseWriter, request *http.Request) {
	var in struct {
		ID           string `cbor:"id"`
		DeploymentID string `cbor:"deploymentId"`
	}
	body, err := io.ReadAll(request.Body)
	if err == nil {
		err = cborDecode.Unmarshal(body, &in)
	}
	if err != nil || !worlds.IsLockTickID(in.ID) {
		writeError(writer, http.StatusBadRequest, "validation-error", "invalid lock tick")
		return
	}
	f.mu.Lock()
	f.ticks = append(f.ticks, in.ID)
	f.mu.Unlock()
	result, err := f.store.LocksTick(ctx, worlds.LocksTickInput{ID: in.ID, DeploymentID: in.DeploymentID})
	if err != nil {
		writeGoError(writer, err)
		return
	}
	answer := map[string]any{"lockHandoffs": wireLockHandoffs(result.LockHandoffs)}
	if result.Next != nil {
		answer["next"] = map[string]any{"at": result.Next.At.UnixMilli()}
	}
	writeCBOR(writer, answer)
}

// wireLockHandoffs returns lock handoffs as the backend sends them.
func wireLockHandoffs(handoffs []worlds.LockHandoff) []map[string]any {
	wire := make([]map[string]any, len(handoffs))
	for index, handoff := range handoffs {
		wire[index] = map[string]any{"runId": string(handoff.RunID), "correlationId": handoff.CorrelationID, "fencingToken": handoff.FencingToken}
		if handoff.WorkflowName != "" {
			wire[index]["workflowName"] = handoff.WorkflowName
		}
		if handoff.DeploymentID != "" {
			wire[index]["deploymentId"] = handoff.DeploymentID
		}
	}
	return wire
}

// wireLockTick returns a lock tick as the backend names it, its time in
// epoch milliseconds.
func wireLockTick(tick worlds.LockTickRef) map[string]any {
	return map[string]any{"id": tick.ID, "at": tick.At.UnixMilli()}
}

// batchOutcome reports whether a batch's refusal of eventType bars the
// items after it.
func batchOutcome(eventType worlds.EventType) bool {
	switch eventType {
	case worlds.EventTypeStepCompleted, worlds.EventTypeStepFailed, worlds.EventTypeStepRetrying, worlds.EventTypeWaitCompleted, worlds.EventTypeRateAcquired:
		return true
	}
	return false
}

// is reports whether err's chain has an error of type E.
func is[E error](err error) bool {
	_, ok := errors.AsType[E](err)
	return ok
}

// analytics serves /v2/analytics from the store's analytics, in the shapes
// this World's analytics read. Times are timezone-naive UTC strings, as the
// backend's ClickHouse-backed answers are.
func (f *fakeBackend) analytics(ctx context.Context, writer http.ResponseWriter, request *http.Request, parts []string, query map[string][]string) {
	store := f.store.Analytics()
	first := func(key string) string {
		if values := query[key]; len(values) > 0 {
			return values[0]
		}
		return ""
	}
	window := func() (*time.Time, *time.Time) {
		start, startErr := time.Parse(time.RFC3339Nano, first("startTime"))
		end, endErr := time.Parse(time.RFC3339Nano, first("endTime"))
		if startErr != nil || endErr != nil {
			return nil, nil
		}
		return &start, &end
	}
	var value any
	var err error
	switch {
	case len(parts) == 2 && parts[0] == "runs":
		var run worlds.AnalyticsRun
		run, err = store.RunsGet(ctx, worlds.AnalyticsRunsGetInput{RunID: worlds.RunID(parts[1])})
		value = wireAnalyticsRun(run)
	case len(parts) == 1 && parts[0] == "runs":
		input := worlds.AnalyticsRunsListInput{WorkflowName: first("workflowName"), Pagination: pagination(query)}
		input.StartTime, input.EndTime = window()
		if status := first("status"); status != "" {
			input.Status = []worlds.Status{worlds.Status(status)}
		}
		if attributes := first("attributes"); attributes != "" {
			_ = json.Unmarshal([]byte(attributes), &input.Attributes)
		}
		var page worlds.PaginatedResponse[worlds.AnalyticsRun]
		page, err = store.RunsList(ctx, input)
		value = wirePage(page, wireAnalyticsRun)
	case len(parts) == 1 && parts[0] == "attributes":
		input := worlds.AnalyticsAttributesListInput{WorkflowName: first("workflowName"), Pagination: pagination(query)}
		input.StartTime, input.EndTime = window()
		var page worlds.PaginatedResponse[worlds.AnalyticsAttribute]
		page, err = store.AttributesList(ctx, input)
		value = wirePage(page, func(attribute worlds.AnalyticsAttribute) map[string]any {
			return map[string]any{"key": attribute.Key, "runCount": attribute.RunCount, "firstSeenAt": naive(attribute.FirstSeenAt), "lastSeenAt": naive(attribute.LastSeenAt)}
		})
	case len(parts) == 4 && parts[0] == "runs" && parts[2] == "steps":
		var step worlds.AnalyticsStep
		step, err = store.StepsGet(ctx, worlds.AnalyticsStepsGetInput{RunID: worlds.RunID(parts[1]), StepID: worlds.StepID(parts[3])})
		value = wireAnalyticsStep(step)
	case len(parts) == 3 && parts[0] == "runs" && parts[2] == "steps":
		var page worlds.PaginatedResponse[worlds.AnalyticsStep]
		page, err = store.StepsList(ctx, worlds.AnalyticsStepsListInput{RunID: worlds.RunID(parts[1]), Pagination: pagination(query)})
		value = wirePage(page, wireAnalyticsStep)
	case len(parts) == 4 && parts[0] == "runs" && parts[2] == "events" && parts[3] == "get-many" && request.Method == http.MethodPost:
		var body struct {
			EventIDs []worlds.EventID `cbor:"eventIds"`
		}
		data, _ := io.ReadAll(request.Body)
		if err = cborDecode.Unmarshal(data, &body); err == nil {
			var events []worlds.AnalyticsEvent
			events, err = store.EventsGetMany(ctx, worlds.AnalyticsEventsGetManyInput{RunID: worlds.RunID(parts[1]), EventIDs: body.EventIDs})
			wire := make([]map[string]any, len(events))
			for i, event := range events {
				wire[i] = wireAnalyticsEvent(event)
			}
			value = wire
		}
	case len(parts) == 4 && parts[0] == "runs" && parts[2] == "events":
		var event worlds.AnalyticsEvent
		event, err = store.EventsGet(ctx, worlds.AnalyticsEventsGetInput{RunID: worlds.RunID(parts[1]), EventID: worlds.EventID(parts[3])})
		value = wireAnalyticsEvent(event)
	case len(parts) == 3 && parts[0] == "runs" && parts[2] == "events":
		var page worlds.PaginatedResponse[worlds.AnalyticsEvent]
		page, err = store.EventsList(ctx, worlds.AnalyticsEventsListInput{RunID: worlds.RunID(parts[1]), EventType: worlds.EventType(first("eventType")), CorrelationID: first("correlationId"), Pagination: pagination(query)})
		value = wirePage(page, wireAnalyticsEvent)
	case len(parts) == 2 && parts[0] == "hooks":
		var hook worlds.AnalyticsHook
		hook, err = store.HooksGet(ctx, worlds.AnalyticsHooksGetInput{HookID: worlds.HookID(parts[1]), RunID: worlds.RunID(first("runId"))})
		value = wireAnalyticsHook(hook)
	case len(parts) == 1 && parts[0] == "hooks":
		var page worlds.PaginatedResponse[worlds.AnalyticsHook]
		page, err = store.HooksList(ctx, worlds.AnalyticsHooksListInput{RunID: worlds.RunID(first("runId")), Pagination: pagination(query)})
		value = wirePage(page, wireAnalyticsHook)
	case len(parts) == 4 && parts[0] == "runs" && parts[2] == "waits":
		var wait worlds.AnalyticsWait
		wait, err = store.WaitsGet(ctx, worlds.AnalyticsWaitsGetInput{RunID: worlds.RunID(parts[1]), WaitID: worlds.WaitID(parts[3])})
		value = wireAnalyticsWait(wait)
	case len(parts) == 3 && parts[0] == "runs" && parts[2] == "waits":
		var page worlds.PaginatedResponse[worlds.AnalyticsWait]
		page, err = store.WaitsList(ctx, worlds.AnalyticsWaitsListInput{RunID: worlds.RunID(parts[1]), Status: worlds.WaitStatus(first("status")), Pagination: pagination(query)})
		value = wirePage(page, wireAnalyticsWait)
	default:
		writeError(writer, http.StatusNotFound, "", "no analytics route "+request.URL.Path)
		return
	}
	if err != nil {
		writeGoError(writer, err)
		return
	}
	writeCBOR(writer, value)
}

func wirePage[T any](page worlds.PaginatedResponse[T], wire func(T) map[string]any) map[string]any {
	data := make([]map[string]any, len(page.Data))
	for i, item := range page.Data {
		data[i] = wire(item)
	}
	return map[string]any{"data": data, "cursor": nilIfEmpty(page.Cursor), "hasMore": page.HasMore}
}

// naive formats a time as the backend's analytics do, without a zone.
func naive(at time.Time) string { return at.UTC().Format("2006-01-02 15:04:05.000") }

func naivePtr(at *time.Time) any {
	if at == nil {
		return nil
	}
	return naive(*at)
}

func wireAnalyticsRun(run worlds.AnalyticsRun) map[string]any {
	return map[string]any{"runId": string(run.RunID), "status": string(run.Status), "workflowName": run.WorkflowName, "deploymentId": run.DeploymentID, "specVersion": run.SpecVersion, "errorCode": nilIfEmpty(run.ErrorCode), "attributes": run.Attributes, "createdAt": naive(run.CreatedAt), "updatedAt": naive(run.UpdatedAt), "startedAt": naivePtr(run.StartedAt), "completedAt": naivePtr(run.CompletedAt)}
}

func wireAnalyticsStep(step worlds.AnalyticsStep) map[string]any {
	return map[string]any{"runId": string(step.RunID), "stepId": string(step.StepID), "stepName": step.StepName, "status": string(step.Status), "attempt": step.Attempt, "createdAt": naive(step.CreatedAt), "updatedAt": naive(step.UpdatedAt), "startedAt": naivePtr(step.StartedAt), "completedAt": naivePtr(step.CompletedAt), "retryAfter": naivePtr(step.RetryAfter)}
}

func wireAnalyticsEvent(event worlds.AnalyticsEvent) map[string]any {
	wire := map[string]any{"runId": string(event.RunID), "eventId": string(event.EventID), "eventType": string(event.EventType), "correlationId": nilIfEmpty(event.CorrelationID), "stepName": nilIfEmpty(event.StepName), "workflowName": event.WorkflowName, "deploymentId": event.DeploymentID, "specVersion": event.SpecVersion, "runCreatedAt": naive(event.RunCreatedAt), "createdAt": naive(event.CreatedAt), "resumeAt": naivePtr(event.ResumeAt), "retryAfter": naivePtr(event.RetryAfter), "errorCode": nilIfEmpty(event.ErrorCode)}
	if event.IsWebhook != nil {
		wire["isWebhook"] = *event.IsWebhook
	}
	if event.IsSystem != nil {
		wire["isSystem"] = *event.IsSystem
	}
	return wire
}

func wireAnalyticsHook(hook worlds.AnalyticsHook) map[string]any {
	return map[string]any{"runId": string(hook.RunID), "hookId": string(hook.HookID), "status": string(hook.Status), "createdAt": naive(hook.CreatedAt), "updatedAt": naive(hook.UpdatedAt), "receivedAt": naivePtr(hook.ReceivedAt), "disposedAt": naivePtr(hook.DisposedAt), "isWebhook": hook.IsWebhook, "isSystem": hook.IsSystem}
}

func wireAnalyticsWait(wait worlds.AnalyticsWait) map[string]any {
	return map[string]any{"runId": string(wait.RunID), "waitId": string(wait.WaitID), "status": string(wait.Status), "resumeAt": naivePtr(wait.ResumeAt), "createdAt": naive(wait.CreatedAt), "updatedAt": naive(wait.UpdatedAt), "completedAt": naivePtr(wait.CompletedAt)}
}
