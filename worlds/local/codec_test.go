package localworld

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"testing"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

func TestTimesFormatAsJavaScriptDoes(t *testing.T) {
	t.Parallel()
	for millis, want := range map[int64]string{
		0:                      "1970-01-01T00:00:00.000Z",
		-1:                     "1969-12-31T23:59:59.999Z",
		1_742_984_105_076:      "2025-03-26T10:15:05.076Z",
		951_782_400_000:        "2000-02-29T00:00:00.000Z",
		253_402_300_800_000:    "+010000-01-01T00:00:00.000Z",
		-62_198_755_200_000:    "-000001-01-01T00:00:00.000Z",
		8_640_000_000_000_000:  "+275760-09-13T00:00:00.000Z",
		-8_640_000_000_000_000: "-271821-04-20T00:00:00.000Z",
	} {
		if text := formatTime(millis); text != want {
			t.Errorf("formatTime(%d) = %s, want %s", millis, text, want)
		}
		if read, err := parseTime(want); err != nil || read != millis {
			t.Errorf("parseTime(%s) = %d err=%v, want %d", want, read, err, millis)
		}
	}
}

// TestEventDocuments checks an event's document is the one world-local
// writes, and that reading it returns the event with its Data unchanged.
func TestEventDocuments(t *testing.T) {
	t.Parallel()
	data := marshalData(map[string]any{
		"input": []byte{0, 1, 255}, "resumeAt": protocol.Timestamp(1_742_984_105_076), "text": "<é>\u2028\"",
		"numbers": []any{0, 23, 24, 256, 70_000, uint64(math.MaxUint64), -1, -500, 1.5}, "none": nil, "yes": true,
		"nested": map[string]any{"eventData": "kept", "__type": "Other", "empty": map[string]any{}},
	})
	event := worlds.Event{RunID: "wrun_1", EventID: worlds.EventIDForSlot(2), EventType: worlds.EventTypeStepCreated, CorrelationID: "step_a", Data: data, CreatedAt: recorded(timeOf(1_742_984_105_076)), SpecVersion: 9}
	doc, err := encodeEvent(event)
	if err != nil {
		t.Fatal(err)
	}
	var stored struct {
		CreatedAt json.RawMessage            `json:"createdAt"`
		EventData map[string]json.RawMessage `json:"eventData"`
		Data      json.RawMessage            `json:"data"`
	}
	if err := json.Unmarshal(doc, &stored); err != nil {
		t.Fatalf("%s: %v", doc, err)
	}
	if string(stored.CreatedAt) != `{"__type":"Date","value":"2025-03-26T10:15:05.076Z"}` || string(stored.EventData["input"]) != `{"__type":"Uint8Array","data":"AAH/"}` || stored.Data != nil {
		t.Fatalf("doc = %s", doc)
	}
	read, err := decodeEvent(doc)
	if err != nil || !bytes.Equal(read.Data, data) || !read.CreatedAt.Equal(event.CreatedAt) || read.EventID != event.EventID || read.CorrelationID != event.CorrelationID {
		t.Fatalf("read = %+v err=%v, want %+v", read, err, event)
	}
	for _, malformed := range []string{``, `{`, `{"createdAt":{"__type":"Date","value":"never"}}`, `{"eventData":{"input":{"__type":"Uint8Array"}}}`} {
		if _, err := decodeEvent([]byte(malformed)); err == nil {
			t.Errorf("decodeEvent(%s) succeeded", malformed)
		}
	}
}

// TestPurgeSavesUsage checks deleting a run's data saves the sizes of what
// it deleted, and that a late step write is added to them.
func TestPurgeSavesUsage(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID})
	if err != nil {
		t.Fatal(err)
	}
	appendEvent(t, world, runID, worlds.EventTypeStepCreated, "step_a", protocol.StepCreatedData{StepName: "step", Input: []byte("12345")})
	appendEvent(t, world, runID, worlds.EventTypeStepStarted, "step_a", nil)
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteInput{RunID: runID, Name: "out", Chunk: []byte("abc")}); err != nil {
		t.Fatal(err)
	}
	appendEvent(t, world, runID, worlds.EventTypeRunCompleted, "", protocol.RunCompletedData{Output: []byte("done")})
	saved := func() purgedUsage {
		t.Helper()
		var usage *purgedUsage
		if err := world.read(ctx, func(s *store) error {
			var err error
			usage, err = s.getPurgedUsage(runID)
			return err
		}); err != nil || usage == nil {
			t.Fatalf("saved usage = %v err=%v", usage, err)
		}
		return *usage
	}
	purge := func() {
		t.Helper()
		if _, err := world.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyInput{RunIDs: []worlds.RunID{runID}}); err != nil {
			t.Fatal(err)
		}
	}
	purge()
	want := purgedUsage{seq: 5, run: int64(len(run.Input) + 4), step: 5, stream: 3}
	if usage := saved(); usage != want {
		t.Fatalf("saved usage = %+v, want %+v", usage, want)
	}
	purge()
	if usage := saved(); usage != want {
		t.Fatalf("saved usage after a second deletion = %+v, want %+v", usage, want)
	}
	if err := world.write(ctx, func(s *store) error {
		late := worlds.Event{RunID: runID, EventID: worlds.EventIDForSlot(6), EventType: worlds.EventTypeStepCompleted, CorrelationID: "step_a", Data: marshalData(protocol.StepResultData{Result: []byte("late!!")}), CreatedAt: s.clock()}
		return errors.Join(s.insertEvent(late), s.purgeStepWrite(runID, "step_a", 6))
	}); err != nil {
		t.Fatal(err)
	}
	want.seq, want.step = 6, 11
	if usage := saved(); usage != want {
		t.Fatalf("saved usage after a late write = %+v, want %+v", usage, want)
	}
	if left := scalar[int](t, world, "SELECT count(*) FROM events WHERE run_id = ? AND doc LIKE '%Uint8Array%'", string(runID)); left != 0 {
		t.Fatalf("%d events kept a payload", left)
	}
}
