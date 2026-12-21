package workflowtest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

func conformStreams(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "streams")
	open := func() worlds.StreamWriteSession {
		t.Helper()
		writer, err := worlds.CreateStreamWriteSession(ctx, world, worlds.StreamsCreateWriteSessionOptions{RunID: runID, Name: "output", WriterID: worlds.NewWriterID()})
		if err != nil {
			t.Fatal(err)
		}
		return writer
	}
	// Writers of one stream write at once, each in order.
	first, second := open(), open()
	if err := first.Write(ctx, [][]byte{[]byte("a"), []byte("b")}); err != nil {
		t.Fatal(err)
	}
	if err := second.Write(ctx, [][]byte{[]byte("c")}); err != nil {
		t.Fatal(err)
	}
	if err := first.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if err := first.Write(ctx, [][]byte{[]byte("released")}); err == nil {
		t.Fatal("released writer accepted a write")
	}
	if err := second.Write(ctx, [][]byte{[]byte("d")}); err != nil {
		t.Fatal(err)
	}
	if err := second.CloseStream(ctx); err != nil {
		t.Fatal(err)
	}
	conformExpectDropped(t, open().Write(ctx, [][]byte{[]byte("late")}), "writer of a closed stream")
	err := world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: runID, Name: "output", Chunk: []byte("closed")})
	conformExpectDropped(t, err, "direct write on closed stream")
	if err := world.StreamsClose(ctx, worlds.StreamsCloseParams{RunID: runID, Name: "output"}); err != nil {
		t.Fatalf("closing a closed stream: %v", err)
	}

	chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: "output", Limit: 3})
	if err != nil || len(chunks.Data) != 3 || !chunks.HasMore || !chunks.Done || chunks.Cursor == "" {
		t.Fatalf("first chunk page = %#v err=%v", chunks, err)
	}
	for i, want := range []string{"a", "b", "c"} {
		if chunks.Data[i].Index != i || string(chunks.Data[i].Data) != want {
			t.Fatalf("chunk %d = %#v", i, chunks.Data[i])
		}
	}
	rest, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: "output", Cursor: chunks.Cursor})
	if err != nil || len(rest.Data) != 1 || rest.Data[0].Index != 3 || string(rest.Data[0].Data) != "d" || rest.HasMore || !rest.Done {
		t.Fatalf("second chunk page = %#v err=%v", rest, err)
	}
	tail, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: "output", Cursor: rest.Cursor, Wait: time.Second})
	if err != nil || len(tail.Data) != 0 || !tail.Done || tail.Cursor != rest.Cursor {
		t.Fatalf("tail of closed stream = %#v err=%v", tail, err)
	}
	info, err := world.StreamsGetInfo(ctx, worlds.StreamsGetInfoParams{RunID: runID, Name: "output"})
	if err != nil || info.TailIndex != 3 || !info.Done {
		t.Fatalf("stream info = %#v err=%v", info, err)
	}
	missing, err := world.StreamsGetInfo(ctx, worlds.StreamsGetInfoParams{RunID: runID, Name: "missing"})
	if err != nil || missing.TailIndex != -1 || missing.Done {
		t.Fatalf("missing stream info = %#v err=%v", missing, err)
	}
	empty, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: "missing"})
	if err != nil || len(empty.Data) != 0 || empty.Done {
		t.Fatalf("missing stream chunks = %#v err=%v", empty, err)
	}

	if events := conformAllEvents(t, world, runID); len(events) != 1 {
		t.Fatalf("streams consumed event slots: %d events", len(events))
	}
}

func conformStreamsDirect(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "streams_direct")
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: runID, Name: "b", Chunk: []byte("one")}); err != nil {
		t.Fatal(err)
	}
	if err := world.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiParams{RunID: runID, Name: "b", Chunks: [][]byte{[]byte("two"), []byte("three")}}); err != nil {
		t.Fatal(err)
	}
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: runID, Name: "a", Chunk: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	if err := world.StreamsClose(ctx, worlds.StreamsCloseParams{RunID: runID, Name: "b"}); err != nil {
		t.Fatal(err)
	}
	chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: "b"})
	if err != nil || len(chunks.Data) != 3 || string(chunks.Data[2].Data) != "three" || !chunks.Done || chunks.HasMore {
		t.Fatalf("direct chunks = %#v err=%v", chunks, err)
	}
	names, err := world.StreamsList(ctx, worlds.StreamsListParams{RunID: runID})
	if err != nil || len(names) != 2 || names[0] != "a" || names[1] != "b" {
		t.Fatalf("stream names = %v err=%v", names, err)
	}
	other, err := world.StreamsList(ctx, worlds.StreamsListParams{RunID: conformCreateRun(t, world, "streams_none")})
	if err != nil || len(other) != 0 {
		t.Fatalf("stream names of run without streams = %v err=%v", other, err)
	}
}

func conformStreamsStartIndex(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "streams_start")
	if err := world.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiParams{RunID: runID, Name: "s", Chunks: [][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("d")}}); err != nil {
		t.Fatal(err)
	}
	if err := world.StreamsClose(ctx, worlds.StreamsCloseParams{RunID: runID, Name: "s"}); err != nil {
		t.Fatal(err)
	}
	read := func(input worlds.StreamsGetChunksOptions) string {
		t.Helper()
		input.RunID, input.Name = runID, "s"
		chunks, err := world.StreamsGetChunks(ctx, input)
		if err != nil {
			t.Fatalf("StreamsGetChunks(%+v): %v", input, err)
		}
		var data, indexes string
		for _, chunk := range chunks.Data {
			data += string(chunk.Data)
			indexes += fmt.Sprint(chunk.Index)
		}
		return data + "@" + indexes
	}
	for _, test := range []struct {
		name  string
		input worlds.StreamsGetChunksOptions
		want  string
	}{
		{"start", worlds.StreamsGetChunksOptions{StartIndex: 2}, "cd@23"},
		{"last chunks", worlds.StreamsGetChunksOptions{StartIndex: -3}, "bcd@123"},
		{"before the first chunk", worlds.StreamsGetChunksOptions{StartIndex: -10}, "abcd@0123"},
		{"past the end", worlds.StreamsGetChunksOptions{StartIndex: 10}, "@"},
		{"cursor wins", worlds.StreamsGetChunksOptions{StartIndex: -1, Cursor: "1"}, "bcd@123"},
	} {
		if got := read(test.input); got != test.want {
			t.Fatalf("%s: chunks = %q, want %q", test.name, got, test.want)
		}
	}
	empty, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: "missing", StartIndex: -2})
	if err != nil || len(empty.Data) != 0 {
		t.Fatalf("last chunks of a missing stream = %#v err=%v", empty, err)
	}
}

func conformStreamsWait(t *testing.T, world worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, world, "streams_wait")
	started := time.Now()
	empty, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: "live", Wait: 100 * time.Millisecond})
	if err != nil || len(empty.Data) != 0 || empty.Done {
		t.Fatalf("empty wait = %#v err=%v", empty, err)
	}
	if time.Since(started) < 90*time.Millisecond {
		t.Fatalf("wait returned after %v", time.Since(started))
	}
	go func() {
		time.Sleep(100 * time.Millisecond)
		_ = world.StreamsWrite(context.Background(), worlds.StreamsWriteParams{RunID: runID, Name: "live", Chunk: []byte("late")})
	}()
	chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: "live", Wait: 10 * time.Second})
	if err != nil || len(chunks.Data) != 1 || string(chunks.Data[0].Data) != "late" {
		t.Fatalf("waited chunks = %#v err=%v", chunks, err)
	}
	go func() {
		time.Sleep(100 * time.Millisecond)
		_ = world.StreamsClose(context.Background(), worlds.StreamsCloseParams{RunID: runID, Name: "live"})
	}()
	done, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: "live", Cursor: chunks.Cursor, Wait: 10 * time.Second})
	if err != nil || len(done.Data) != 0 || !done.Done {
		t.Fatalf("wait for close = %#v err=%v", done, err)
	}
}
