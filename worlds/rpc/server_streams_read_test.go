package rpc

import (
	"context"
	"encoding/binary"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/fxamacker/cbor/v2"
)

func TestStreamReadSendsChunksAsTheyArriveAndEnds(t *testing.T) {
	ctx := context.Background()
	world := testsupport.New(t, nil)
	defer world.Close()
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "stream"}); err != nil {
		t.Fatal(err)
	}
	if err := world.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiParams{RunID: runID, Name: "out", Chunks: [][]byte{[]byte("a"), []byte("b")}}); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(NewServer(world))
	defer server.Close()

	response, err := http.Get(server.URL + httpPrefix + "/rpc/streams.read?name=out&startIndex=1&runId=" + string(runID))
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	frames := make(chan streamFrame)
	go readStreamFrames(t, response.Body, frames)

	if frame := <-frames; frame.meta["type"] != "chunks" || frame.meta["index"] != uint64(1) || !reflect.DeepEqual(frame.chunks, [][]byte{[]byte("b")}) {
		t.Fatalf("first frame = %#v", frame)
	}
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: runID, Name: "out", Chunk: []byte("c")}); err != nil {
		t.Fatal(err)
	}
	if frame := <-frames; frame.meta["type"] != "chunks" || frame.meta["index"] != uint64(2) || !reflect.DeepEqual(frame.chunks, [][]byte{[]byte("c")}) {
		t.Fatalf("live frame = %#v", frame)
	}
	if err := world.StreamsClose(ctx, worlds.StreamsCloseParams{RunID: runID, Name: "out"}); err != nil {
		t.Fatal(err)
	}
	select {
	case frame := <-frames:
		if frame.meta["type"] != "end" {
			t.Fatalf("last frame = %#v", frame)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no end frame")
	}
}

type streamFrame struct {
	meta   map[string]any
	chunks [][]byte
}

func readStreamFrames(t *testing.T, body io.Reader, frames chan<- streamFrame) {
	defer close(frames)
	for {
		meta, err := readFramePart(body)
		if err != nil {
			return
		}
		data, err := readFramePart(body)
		if err != nil {
			return
		}
		var frame streamFrame
		if err := cbor.Unmarshal(meta, &frame.meta); err != nil {
			t.Error(err)
			return
		}
		for len(data) >= 4 {
			size := binary.BigEndian.Uint32(data)
			frame.chunks = append(frame.chunks, data[4:4+size])
			data = data[4+size:]
		}
		if frame.meta["type"] != "ping" {
			frames <- frame
		}
	}
}

func readFramePart(body io.Reader) ([]byte, error) {
	var size [4]byte
	if _, err := io.ReadFull(body, size[:]); err != nil {
		return nil, err
	}
	part := make([]byte, binary.BigEndian.Uint32(size[:]))
	_, err := io.ReadFull(body, part)
	return part, err
}
