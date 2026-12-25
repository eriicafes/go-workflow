package localworld_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	localworld "github.com/eriicafes/go-workflow/worlds/local"
)

// TestStreamsAreKeyedByName checks a stream is read, appended to, and
// described by its name alone, while StreamsList still lists a run's own
// streams.
func TestStreamsAreKeyedByName(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := startWorld(t, localworld.Config{Dir: t.TempDir()}, nil)
	other := worlds.NewRunID()
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: runA, Name: "shared", Chunk: []byte("a")}); err != nil {
		t.Fatal(err)
	}
	// A write naming another run appends to the same stream.
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: other, Name: "shared", Chunk: []byte("b")}); err != nil {
		t.Fatal(err)
	}
	for _, runID := range []worlds.RunID{runA, other, worlds.NewRunID()} {
		chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: "shared"})
		if err != nil || len(chunks.Data) != 2 || string(chunks.Data[0].Data) != "a" || string(chunks.Data[1].Data) != "b" || chunks.Data[1].Index != 1 {
			t.Fatalf("chunks read with run %s = %#v err=%v", runID, chunks, err)
		}
		if info, err := world.StreamsGetInfo(ctx, worlds.StreamsGetInfoParams{RunID: runID, Name: "shared"}); err != nil || info.TailIndex != 1 || info.Done {
			t.Fatalf("info read with run %s = %#v err=%v", runID, info, err)
		}
	}
	// Closing it under either run closes the one stream.
	if err := world.StreamsClose(ctx, worlds.StreamsCloseParams{RunID: other, Name: "shared"}); err != nil {
		t.Fatal(err)
	}
	if info, err := world.StreamsGetInfo(ctx, worlds.StreamsGetInfoParams{RunID: runA, Name: "shared"}); err != nil || !info.Done || info.TailIndex != 1 {
		t.Fatalf("info after close = %#v err=%v", info, err)
	}
	// Listing still goes by the run each chunk was written under.
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: runA, Name: "own", Chunk: []byte("c")}); err != nil {
		t.Fatal(err)
	}
	names, err := world.StreamsList(ctx, worlds.StreamsListParams{RunID: runA})
	if err != nil || !slices.Equal(names, []string{"own", "shared"}) {
		t.Fatalf("streams of run A = %q err=%v", names, err)
	}
	names, err = world.StreamsList(ctx, worlds.StreamsListParams{RunID: other})
	if err != nil || !slices.Equal(names, []string{"shared"}) {
		t.Fatalf("streams of the other run = %q err=%v", names, err)
	}
}

// TestPurgedStreamsEndInRowZero checks a run's streams are cut to an end
// marker in row 0 when its data is deleted, and that a stream first written
// or closed afterwards gets the same marker.
func TestPurgedStreamsEndInRowZero(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	world := startWorld(t, localworld.Config{Dir: dir}, nil)
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "streams"}); err != nil {
		t.Fatal(err)
	}
	if err := world.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiParams{RunID: runID, Name: "before", Chunks: [][]byte{[]byte("a"), []byte("b")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCancelled}}); err != nil {
		t.Fatal(err)
	}
	if result, err := world.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyRequest{RunIDs: []worlds.RunID{runID}}); err != nil || result.Results[0].Outcome != worlds.DeleteDataDeleted {
		t.Fatalf("deletion = %#v err=%v", result, err)
	}
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: runID, Name: "written", Chunk: []byte("c")}); err != nil {
		t.Fatal(err)
	}
	if err := world.StreamsClose(ctx, worlds.StreamsCloseParams{RunID: runID, Name: "closed"}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"before", "written", "closed"} {
		if rows := queryStrings(t, dir, "SELECT idx || ':' || eof FROM stream_chunks WHERE name = '"+name+"'"); !slices.Equal(rows, []string{"0:1"}) {
			t.Fatalf("rows of stream %q = %q, want its end marker in row 0", name, rows)
		}
		chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: name})
		if err != nil || len(chunks.Data) != 0 || !chunks.Done || chunks.HasMore {
			t.Fatalf("stream %q = %#v err=%v", name, chunks, err)
		}
		if info, err := world.StreamsGetInfo(ctx, worlds.StreamsGetInfoParams{RunID: runID, Name: name}); err != nil || info.TailIndex != -1 || !info.Done {
			t.Fatalf("info of stream %q = %#v err=%v", name, info, err)
		}
	}
	// A stream closed while its run has its data ends after its last chunk.
	live := worlds.NewRunID()
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: live, Name: "live", Chunk: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	if err := world.StreamsClose(ctx, worlds.StreamsCloseParams{RunID: live, Name: "live"}); err != nil {
		t.Fatal(err)
	}
	if rows := queryStrings(t, dir, "SELECT idx || ':' || eof FROM stream_chunks WHERE name = 'live' ORDER BY idx"); !slices.Equal(rows, []string{"1:0", "2:1"}) {
		t.Fatalf("rows of a closed stream = %q", rows)
	}
}

// TestChunkCursors checks a chunks page's cursor is base64 of {"i": count},
// the count of chunks before the next one, and that a plain count is read
// too.
func TestChunkCursors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := startWorld(t, localworld.Config{Dir: t.TempDir()}, nil)
	runID := worlds.NewRunID()
	if err := world.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiParams{RunID: runID, Name: "out", Chunks: [][]byte{[]byte("a"), []byte("b"), []byte("c")}}); err != nil {
		t.Fatal(err)
	}
	first, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: "out", Limit: 2})
	// base64 of {"i":2}.
	if err != nil || len(first.Data) != 2 || !first.HasMore || first.Cursor != "eyJpIjoyfQ==" {
		t.Fatalf("first page = %#v err=%v", first, err)
	}
	for _, cursor := range []string{first.Cursor, "2"} {
		rest, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: "out", Cursor: cursor})
		// base64 of {"i":3}.
		if err != nil || len(rest.Data) != 1 || rest.Data[0].Index != 2 || rest.HasMore || rest.Cursor != "eyJpIjozfQ==" {
			t.Fatalf("page after %q = %#v err=%v", cursor, rest, err)
		}
	}
}

func TestStreamCursorsOutOfRangeDoNotPanic(t *testing.T) {
	ctx := context.Background()
	world := startWorld(t, localworld.Config{Dir: t.TempDir()}, nil)
	runID := runCursors
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "w"}); err != nil {
		t.Fatal(err)
	}
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: runID, Name: "s", Chunk: []byte("a")}); err != nil {
		t.Fatal(err)
	}
	for _, cursor := range []string{"-3", "5", "x"} {
		if _, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: "s", Cursor: cursor}); err != nil {
			t.Fatalf("cursor %q: %v", cursor, err)
		}
	}
}

// runCursors is a run ID minted when the tests start, as a World requires
// of a run ID.
var runCursors = worlds.NewRunID()

// idleReaderCPU returns the CPU time 16 idle readers at the tail of a
// stream of chunks chunks use in a second.
func idleReaderCPU(t *testing.T, world *localworld.World, name string, chunks int) time.Duration {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runID := worlds.NewRunID()
	chunk := make([]byte, 16)
	for written := 0; written < chunks; written += 1000 {
		group := make([][]byte, min(1000, chunks-written))
		for i := range group {
			group[i] = chunk
		}
		if err := world.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiParams{RunID: runID, Name: name, Chunks: group}); err != nil {
			t.Fatal(err)
		}
	}
	var readers sync.WaitGroup
	for range 16 {
		readers.Go(func() {
			cursor := fmt.Sprint(chunks)
			for ctx.Err() == nil {
				page, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: name, Cursor: cursor, Wait: time.Minute})
				if err == nil && page.Cursor != "" {
					cursor = page.Cursor
				}
			}
		})
	}
	// The readers settle at the tail before the measurement.
	time.Sleep(200 * time.Millisecond)
	before := cpuTime(t)
	time.Sleep(time.Second)
	used := cpuTime(t) - before
	cancel()
	readers.Wait()
	return used
}

func cpuTime(t *testing.T) time.Duration {
	t.Helper()
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		t.Fatal(err)
	}
	return time.Duration(usage.Utime.Nano() + usage.Stime.Nano())
}

// TestSDKIdleStreamReaderCostsTheSameOnALongStream measures the process's
// CPU time, so it does not run in parallel with other tests.
//
// SDK: packages/world-local/src/stream-idle-readers.test.ts > an idle reader costs the same at the tail of a long stream as of a short one
func TestSDKIdleStreamReaderCostsTheSameOnALongStream(t *testing.T) {
	world := startWorld(t, localworld.Config{Dir: t.TempDir(), SkipRecovery: true}, nil)
	short := idleReaderCPU(t, world, "short", 100)
	long := idleReaderCPU(t, world, "long", 20_000)
	// Against the same measurement on a short stream, so the bound does not
	// depend on the machine, with a floor for the noise of a near-idle
	// process.
	if long >= max(2*short, 100*time.Millisecond) {
		t.Fatalf("idle readers of a long stream used %s, of a short one %s", long, short)
	}
}

// The untagged case runs in the shared conformance suite.
//
// SDK: packages/world-local/src/streamer.test.ts > streamer > list > concurrent first writes > keeps every name when two streamers share the data directory ($label)
func TestSDKTaggedStreamersShareNames(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	config := localworld.Config{Dir: dir, Tag: "vitest-x", SkipRecovery: true}
	first, second := startWorld(t, config, nil), startWorld(t, config, nil)
	for i := range 10 {
		runID := worlds.NewRunID()
		var names []string
		var writers sync.WaitGroup
		errs := make(chan error, 6)
		for _, streamer := range []struct {
			world  *localworld.World
			prefix string
		}{{first, "first"}, {second, "second"}} {
			for j := range 3 {
				name := worlds.MustUserStreamName(runID, fmt.Sprintf("%s-%d-%d", streamer.prefix, i, j))
				names = append(names, name)
				writers.Go(func() {
					errs <- streamer.world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: runID, Name: name, Chunk: []byte(streamer.prefix)})
				})
			}
		}
		writers.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
		listed, err := first.StreamsList(ctx, worlds.StreamsListParams{RunID: runID})
		slices.Sort(names)
		if err != nil || !slices.Equal(listed, names) {
			t.Fatalf("streams = %q err=%v, want %q", listed, err, names)
		}
	}
}
