package rpc

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/internal/streamsocket"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/fxamacker/cbor/v2"
)

func TestTheEventFeedSendsARunsEvents(t *testing.T) {
	world := testsupport.New(t, nil, testsupport.WithEventsFeed())
	ctx := context.Background()
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "feed"}); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(NewServer(world))
	defer server.Close()
	response, err := http.Get(server.URL + httpPrefix + "/rpc/events.subscribe?afterSlot=1&runId=" + string(runID))
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}}); err != nil {
		t.Fatal(err)
	}
	meta, err := readFramePart(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	body, err := readFramePart(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	var header struct{ Type string }
	if err := cbor.Unmarshal(meta, &header); err != nil || header.Type != "events" {
		t.Fatalf("meta = %v, err = %v", header, err)
	}
	var events []map[string]any
	if err := cbor.Unmarshal(body, &events); err != nil || len(events) != 1 || events[0]["eventId"] != string(worlds.EventIDForSlot(2)) || events[0]["eventType"] != "run_started" {
		t.Fatalf("events = %v, err = %v", events, err)
	}
}

func TestTheEventFeedPingsWhileIdleAndEndsWithTheWorldsError(t *testing.T) {
	var world failingFeed
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	recorder := httptest.NewRecorder()
	sendEventsFeed(ctx, recorder, world, "wrun_1", 0, 10*time.Millisecond)
	var types []string
	err := readFeedFrames(bytes.NewReader(recorder.Body.Bytes()), func(worlds.Event) { t.Error("an event") })
	body := bytes.NewReader(recorder.Body.Bytes())
	for {
		meta, _, frameErr := streamsocket.ReadFrame(body)
		if frameErr != nil {
			break
		}
		var header frameHeader
		if decodeErr := cbor.Unmarshal(meta, &header); decodeErr != nil {
			t.Fatal(decodeErr)
		}
		types = append(types, header.Type)
	}
	if len(types) < 2 || types[0] != "ping" || types[len(types)-1] != "error" {
		t.Fatalf("frames = %v", types)
	}
	if !errors.Is(err, worlds.ErrRunNotFound) {
		t.Fatalf("err = %v", err)
	}
}

func TestTheEventFeedOfAWorldWithoutOneAnswersAnError(t *testing.T) {
	server := httptest.NewServer(NewServer(testsupport.New(t, nil)))
	defer server.Close()
	response, err := http.Get(server.URL + httpPrefix + "/rpc/events.subscribe?runId=wrun_1")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	err = readFeedFrames(response.Body, func(worlds.Event) { t.Error("an event") })
	if !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("err = %v", err)
	}
}

func TestRemoteVectorEventsFeed(t *testing.T) {
	vectors := remoteVectors(t, "remoteEventsFeed")
	if len(vectors) != 3 {
		t.Fatalf("%d event feed vectors", len(vectors))
	}
	for file, vector := range vectors {
		t.Run(file, func(t *testing.T) {
			var reads []io.Reader
			for _, read := range vector["reads"].([]any) {
				data, err := hex.DecodeString(read.(string))
				if err != nil {
					t.Fatal(err)
				}
				reads = append(reads, bytes.NewReader(data))
			}
			var got []map[string]any
			err := readFeedFrames(io.MultiReader(reads...), func(event worlds.Event) {
				got = append(got, map[string]any{"eventId": string(event.EventID), "eventType": string(event.EventType)})
			})
			expect := asMap(vector["expect"])
			var want []map[string]any
			for _, event := range expect["events"].([]any) {
				want = append(want, asMap(event))
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("events = %v, want %v", got, want)
			}
			switch expect["end"] {
			case "end":
				if !errors.Is(err, errFeedEnded) {
					t.Fatalf("err = %v", err)
				}
			case "cutOff":
				if !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("err = %v", err)
				}
			case "error":
				if asMap(expect["error"])["sentinel"] != "run_not_found" || !errors.Is(err, worlds.ErrRunNotFound) {
					t.Fatalf("err = %v, want %v", err, expect["error"])
				}
			default:
				t.Fatalf("end %v", expect["end"])
			}
		})
	}
}

// failingFeed is a World whose feed fails each subscription with
// ErrRunNotFound after 50ms. It has no other method.
type failingFeed struct{ worlds.World }

func (failingFeed) Features() worlds.Features { return worlds.Features{EventsFeed: true} }

func (failingFeed) EventsSubscribe(ctx context.Context, runID worlds.RunID, afterSlot uint64, onEvent func(worlds.Event), onError func(error)) func() {
	timer := time.AfterFunc(50*time.Millisecond, func() { onError(worlds.ErrRunNotFound) })
	return func() { timer.Stop() }
}
