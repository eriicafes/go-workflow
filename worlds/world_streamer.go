package worlds

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/internal/nativecore"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// UserStreamName returns the stored name of the user stream name of run
// runID, as the native core names it. The empty name is the run's default
// stream. It fails when the process has no native core.
func UserStreamName(runID RunID, name string) (string, error) {
	call := &protocol.PureCallStreamName{RunID: protocol.RunID(runID)}
	if name != "" {
		call.Namespace = &name
	}
	reply, err := nativecore.Pure(protocol.PureCall{StreamName: call})
	if err == nil && reply.Name == nil {
		return "", fmt.Errorf("%w: native core gave no stream name", ErrInternal)
	}
	if err != nil {
		return "", fmt.Errorf("workflow: name stream %q of run %s: %w", name, runID, err)
	}
	return reply.Name.Name, nil
}

// MustUserStreamName is UserStreamName for a process that loaded its native
// core, such as a test's: it panics when naming fails.
func MustUserStreamName(runID RunID, name string) string {
	stored, err := UserStreamName(runID, name)
	if err != nil {
		panic(err)
	}
	return stored
}

// Streamer stores streams, which are named, ordered sequences of chunks that
// a run writes and readers consume. A stream is identified by its run ID and
// name. Any number of writers may append to a stream at once: each write's
// chunks stay in order, and the writes of different writers interleave in the
// order the World stores them.
type Streamer interface {
	// StreamsWrite appends Chunk. A closed stream, and a stream of a
	// run whose data was deleted, takes no more data: the write is dropped,
	// or refused with ErrStreamClosed.
	StreamsWrite(context.Context, StreamsWriteParams) error
	// StreamsWriteMulti appends Chunks in order, as StreamsWrite does.
	StreamsWriteMulti(context.Context, StreamsWriteMultiParams) error
	// StreamsClose marks a stream done for every writer. Closing a closed
	// stream succeeds.
	StreamsClose(context.Context, StreamsCloseParams) error
	// StreamsGetChunks returns chunks after Cursor, or from StartIndex when
	// Cursor is empty. When no chunk is available and the stream is not
	// done, it blocks for up to Wait or until ctx is done.
	StreamsGetChunks(context.Context, StreamsGetChunksOptions) (StreamChunksResponse, error)
	// StreamsGetInfo returns the index of a stream's last chunk and whether the
	// stream is done.
	StreamsGetInfo(context.Context, StreamsGetInfoParams) (StreamInfoResponse, error)
	// StreamsList returns the names of streams created for a run.
	StreamsList(context.Context, StreamsListParams) ([]string, error)
}

// StreamWriteSessionCreator is implemented by a World with a faster transport for a
// writer that writes a stream many times, such as a WebSocket held for the
// writer's lifetime, or whose session is a StreamWriteDeduper. It gives the
// writer no exclusive hold on the stream.
type StreamWriteSessionCreator interface {
	// StreamsCreateWriteSession returns a writer for the stream Name of run RunID.
	StreamsCreateWriteSession(context.Context, StreamsCreateWriteSessionOptions) (StreamWriteSession, error)
}

// StreamWriteSession appends to one stream on behalf of one writer, which other
// writers of the stream do not wait for. After Dispose or Close it
// accepts no more writes.
type StreamWriteSession interface {
	// Write appends chunks in order. chunkSeq is the writer's position of
	// the first of them: how many chunks it wrote before. A closed stream
	// drops them, or refuses them with ErrStreamClosed, as StreamsWrite does.
	Write(ctx context.Context, chunkSeq int, chunks [][]byte) error
	// Release gives up the transport of an idle writer, leaving the stream
	// open. The writer can still write and close, such as over stateless
	// requests.
	Release(ctx context.Context) error
	// Dispose gives up the writer and its transport after a failed write,
	// without closing the stream.
	Dispose(ctx context.Context) error
	// Close closes the stream for every writer and gives up the
	// writer.
	Close(ctx context.Context) error
}

// StreamWriteDeduper is implemented by a StreamWriteSession of a World that
// records what each writer has stored. An rpc.Server writes through it, and
// its answers tell a client that it can send a write again.
type StreamWriteDeduper interface {
	// WriteDedupe is Write, but appends only the chunks the session's writer
	// has not stored before, in this session or another. It reports whether
	// it had stored them all.
	WriteDedupe(ctx context.Context, chunkSeq int, chunks [][]byte) (duplicate bool, err error)
}

// CreateStreamWriteSession returns a writer for a stream: streamer's own when it
// implements StreamWriteSessionCreator, and otherwise
// NewDirectStreamWriteSession's.
func CreateStreamWriteSession(ctx context.Context, streamer Streamer, input StreamsCreateWriteSessionOptions) (StreamWriteSession, error) {
	if writers, ok := streamer.(StreamWriteSessionCreator); ok {
		return writers.StreamsCreateWriteSession(ctx, input)
	}
	return NewDirectStreamWriteSession(streamer, input), nil
}

// StreamAppender is the part of a Streamer a direct write session uses.
type StreamAppender interface {
	StreamsWriteMulti(context.Context, StreamsWriteMultiParams) error
	StreamsClose(context.Context, StreamsCloseParams) error
}

// NewDirectStreamWriteSession returns a writer for a stream that writes
// through streamer's StreamsWriteMulti and StreamsClose.
func NewDirectStreamWriteSession(streamer StreamAppender, input StreamsCreateWriteSessionOptions) StreamWriteSession {
	return &directStreamWriter{streamer: streamer, runID: input.RunID, name: input.Name}
}

// directStreamWriter writes through a Streamer's stateless methods.
type directStreamWriter struct {
	streamer StreamAppender
	runID    RunID
	name     string
	mu       sync.Mutex
	done     bool
}

func (w *directStreamWriter) Write(ctx context.Context, _ int, chunks [][]byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return ErrStreamWriterDone
	}
	if len(chunks) == 0 {
		return nil
	}
	return w.streamer.StreamsWriteMulti(ctx, StreamsWriteMultiParams{RunID: w.runID, Name: w.name, Chunks: chunks})
}

func (w *directStreamWriter) Release(context.Context) error { return nil }

func (w *directStreamWriter) Dispose(context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.done = true
	return nil
}

func (w *directStreamWriter) Close(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.streamer.StreamsClose(ctx, StreamsCloseParams{RunID: w.runID, Name: w.name}); err != nil {
		return err
	}
	w.done = true
	return nil
}

// ErrStreamWriterDone is returned by a StreamWriteSession used after Dispose or
// Close.
var ErrStreamWriterDone = errors.New("workflow: stream writer is done")

type (
	// StreamsCreateWriteSessionOptions holds the arguments to StreamsCreateWriteSession.
	StreamsCreateWriteSessionOptions struct {
		RunID RunID
		Name  string
		// WriterID identifies the writer, for observability and to
		// deduplicate a write sent again. NewWriterID makes one.
		WriterID string
	}
	// StreamsWriteParams holds the arguments to StreamsWrite.
	StreamsWriteParams struct {
		RunID RunID
		Name  string
		Chunk []byte
	}
	// StreamsWriteMultiParams holds the arguments to StreamsWriteMulti.
	StreamsWriteMultiParams struct {
		RunID  RunID
		Name   string
		Chunks [][]byte
	}
	// StreamsCloseParams holds the arguments to StreamsClose.
	StreamsCloseParams struct {
		RunID RunID
		Name  string
	}
	// StreamsGetChunksOptions holds the arguments to StreamsGetChunks.
	StreamsGetChunksOptions struct {
		RunID RunID
		Name  string
		// Cursor is the Cursor of the previous result. Empty starts at
		// StartIndex.
		Cursor string
		// StartIndex is the index of the chunk to start at when Cursor is
		// empty. A negative StartIndex counts back from the end of the stream,
		// so -3 starts at the third chunk from the end, and stops at the first
		// chunk. An index past the end waits for that chunk.
		StartIndex int
		// Limit is the maximum number of chunks to return. Zero or less uses
		// the World's default.
		Limit int
		// Wait is the longest the call blocks for a chunk. Zero returns
		// without waiting.
		Wait time.Duration
	}
	// StreamsGetInfoParams holds the arguments to StreamsGetInfo.
	StreamsGetInfoParams struct {
		RunID RunID
		Name  string
	}
	// StreamsListParams holds the arguments to StreamsList.
	StreamsListParams struct {
		RunID RunID
	}
	// StreamChunksResponse is the result of StreamsGetChunks.
	StreamChunksResponse struct {
		Data []StreamChunk
		// Cursor continues reading after Data when passed back in
		// StreamsGetChunksOptions.
		Cursor string
		// HasMore reports whether chunks are already available after Data.
		HasMore bool
		// Done reports whether the stream is closed. Once Done is true and
		// HasMore is false, no more chunks will arrive.
		Done bool
		// RetryAfter is how long the caller should wait before polling again
		// when no chunk was returned and the stream is not done.
		RetryAfter time.Duration
	}
)

// StreamChunk is one chunk of a stream.
type StreamChunk struct {
	// Index is the chunk's zero-based position in the stream.
	Index int
	Data  []byte
}

// StreamInfoResponse is the result of StreamsGetInfo.
type StreamInfoResponse struct {
	// TailIndex is the index of the last chunk, or -1 when the stream has
	// no chunks.
	TailIndex int
	Done      bool
}

// StreamsStartIndex resolves input.StartIndex to the index of a chunk. A
// negative StartIndex counts back from the end of the stream, which streamer
// reports through StreamsGetInfo. It does not read the stream when
// input.Cursor is set, since the cursor takes precedence.
func StreamsStartIndex(ctx context.Context, streamer Streamer, input StreamsGetChunksOptions) (int, error) {
	if input.StartIndex >= 0 || input.Cursor != "" {
		return input.StartIndex, nil
	}
	info, err := streamer.StreamsGetInfo(ctx, StreamsGetInfoParams{RunID: input.RunID, Name: input.Name})
	if err != nil {
		return 0, err
	}
	return max(info.TailIndex+1+input.StartIndex, 0), nil
}
