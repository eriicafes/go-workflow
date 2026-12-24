package rpc

import (
	"bytes"
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/fxamacker/cbor/v2"
)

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
		meta, _, frameErr := readFrame(body)
		if frameErr != nil {
			break
		}
		var header streamReadFrame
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

// failingFeed is a World whose feed fails each subscription with
// ErrRunNotFound after 50ms. It has no other method.
type failingFeed struct{ worlds.World }

func (failingFeed) Features() worlds.Features { return worlds.Features{EventsFeed: true} }

func (failingFeed) EventsSubscribe(ctx context.Context, runID worlds.RunID, afterSlot uint64, onEvent func(worlds.Event), onError func(error)) func() {
	timer := time.AfterFunc(50*time.Millisecond, func() { onError(worlds.ErrRunNotFound) })
	return func() { timer.Stop() }
}
