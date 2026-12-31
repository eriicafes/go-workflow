package workflow

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"reflect"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/internal/devalue"
	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/internal/stream"
	"github.com/eriicafes/go-workflow/worlds"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// Streams are values too, as the Workflow SDK's ReadableStream and
// WritableStream are: a StreamReader is encoded as the SDK's ReadableStream
// value and a StreamWriter as its WritableStream value, so they pass between
// workflow code, steps, clients and runs, the SDK's included. A
// decoded reader or writer opens its stream on its first read or write, in
// the step or client it was decoded in, and refuses to in workflow code,
// which replays.

func init() {
	devalue.RegisterInterface(reflect.TypeFor[StreamReader](), func() any { return new(streamReader) })
	devalue.RegisterInterface(reflect.TypeFor[StreamWriter](), func() any { return new(streamWriter) })
}

// A stream read that fails with a transient World error is made again at
// once, then every streamReconnectDelay, up to maxStreamReconnects times in a
// row.
const (
	maxStreamReconnects  = 50
	streamReconnectDelay = time.Second
)

// WriterOptions holds the options to Writer and Run.Writer.
type WriterOptions struct {
	// Name is the stream name. The zero value names the run's default stream.
	Name string
}

func writerOption(values []WriterOptions) WriterOptions {
	if len(values) == 0 {
		return WriterOptions{}
	}
	return values[len(values)-1]
}

// StreamWriter writes a run's stream. Writers of a stream do not wait for
// each other: each writer's chunks stay in order, and different writers'
// chunks interleave.
//
// Each Write is one chunk. Write returns once the chunk is buffered, and the
// writer stores buffered chunks together in the background, so a failed
// store is reported by a later Write, Flush, Close, or CloseStream.
//
// A StreamWriter is encoded as the Workflow SDK's WritableStream value, its
// stream's name and run ID, so it passes to steps and other runs. A decoded
// writer opens its stream on its first write, in a step or outside a run,
// sealed to the stream's run as Run.Writer seals it when it belongs to
// another run, and is closed when the step returns. A writer of a byte
// stream is not encoded.
type StreamWriter interface {
	// Write buffers p as one chunk. It blocks while the buffer is full.
	io.Writer
	// WriteValue buffers v as one chunk, encoded as a payload, so a
	// Workflow SDK reader receives the value itself. A Go reader receives
	// a []byte as is, a string as UTF-8, and any other value as JSON, and
	// Values decodes the value. It blocks while the buffer is full.
	WriteValue(v any) error
	// Close stores what is buffered and gives up the writer, leaving the
	// stream open for other writers.
	io.Closer
	// Flush waits until every buffered chunk is stored.
	Flush() error
	// CloseStream stores what is buffered, then closes the stream for every
	// writer and gives up this one.
	CloseStream() error
}

// Writer returns a writer for a stream of the run ctx belongs to. In step
// context the writer is open, and it is closed when the step function
// returns, if it is still open, before the step's result is recorded, so a
// completed step's chunks are stored. A failed store fails the step.
//
// In workflow context, as the Workflow SDK's getWritable, it returns a
// writer that workflow code cannot write, since it replays, but passes to a
// step or a run it starts, which writes this run's stream. It returns
// ErrNoWorkflow outside a run.
func Writer(ctx context.Context, options ...WriterOptions) (StreamWriter, error) {
	opts := writerOption(options)
	execution, ok := stepExecutionFromContext(ctx)
	if !ok {
		if execution, ok := workflowExecutionFromContext(ctx); ok {
			name, err := execution.UserStreamName(opts.Name)
			if err != nil {
				return nil, err
			}
			return newPendingStreamWriter(ctx, execution.Run().RunID, name), nil
		}
		return nil, noWorkflow("Writer", inRun)
	}
	runID := execution.Run().RunID
	name, err := execution.UserStreamName(opts.Name)
	if err != nil {
		return nil, err
	}
	writer, err := newStreamWriter(ctx, execution.World(), runID, name, execution.StreamFrame)
	if err != nil {
		return nil, err
	}
	runtime.OnStepReturn(ctx, writer.Close)
	return writer, nil
}

// NewStreamOptions holds the options to NewStream.
type NewStreamOptions struct {
	// Bytes makes a byte stream (type: 'bytes'), whose writes are stored as
	// they are, unencrypted, in the framed-v1 framing, as the Workflow SDK
	// stores a byte stream. Its WriteValue takes only a []byte.
	Bytes bool
}

// NewStream returns a writer of a new stream of the run of the step ctx
// belongs to and a reader of it, as a Workflow SDK step that returns a
// ReadableStream makes one: the stream is named strm_ and a ULID, and is
// closed when the step returns. The step returns the reader, or passes it
// on, for workflow code to hand to other steps, which read it, or to return
// from the run, for its client to read. It returns ErrNotInStep in workflow
// context and ErrNoWorkflow outside a run.
func NewStream(ctx context.Context, options ...NewStreamOptions) (StreamWriter, StreamReader, error) {
	execution, err := stepExecution(ctx, "NewStream")
	if err != nil {
		return nil, nil, err
	}
	var opts NewStreamOptions
	if len(options) > 0 {
		opts = options[len(options)-1]
	}
	run, world := execution.Run(), execution.World()
	frame := execution.StreamFrame
	if opts.Bytes {
		frame = byteFrame
	}
	name := worlds.NewStreamName()
	writer, err := newStreamWriter(ctx, world, run.RunID, name, frame)
	if err != nil {
		return nil, nil, err
	}
	writer.bytes = opts.Bytes
	runtime.OnStepReturn(ctx, writer.CloseStream)
	reader := &streamReader{ctx: ctx, world: world, runID: run.RunID, deploymentID: run.DeploymentID, name: name, bytes: opts.Bytes, framed: opts.Bytes}
	return writer, reader, nil
}

// streamStoreTimeout bounds one store of buffered chunks.
const streamStoreTimeout = time.Minute

var errStreamWriterClosed = errors.New("workflow: stream writer is closed")

type streamWriter struct {
	// ctx is the context the writer stores with, or, until the writer is
	// open, the context it was made or decoded in.
	ctx context.Context
	// writer is the write session, nil until the writer is open.
	writer worlds.StreamWriteSession
	// chunkSeq is the number of chunks passed to writer.
	chunkSeq int
	runID    worlds.RunID
	name     string
	// bytes reports a writer of a byte stream.
	bytes bool
	// frame encodes a chunk's value as a stream frame.
	frame func(any) ([]byte, error)
	mu    sync.Mutex
	cond  *sync.Cond
	// pending holds the buffered chunks.
	pending [][]byte
	// pendingAt is when each pending chunk was buffered.
	pendingAt []time.Time
	// unstored and unstoredBytes are the number and size of the chunks
	// buffered and being stored.
	unstored, unstoredBytes int
	limits                  runtime.StreamLimits
	// storing reports a store in flight.
	storing bool
	err     error
	closed  bool
}

// newStreamWriter returns an open writer of the stream name, its stored
// name, of run runID.
func newStreamWriter(ctx context.Context, world World, runID worlds.RunID, name string, frame func(any) ([]byte, error)) (*streamWriter, error) {
	w := newPendingStreamWriter(ctx, runID, name)
	if err := w.start(world, frame); err != nil {
		return nil, err
	}
	return w, nil
}

// newPendingStreamWriter returns a writer of the stream name of run runID
// that opens on its first write, in the context it was made in.
func newPendingStreamWriter(ctx context.Context, runID worlds.RunID, name string) *streamWriter {
	w := &streamWriter{ctx: ctx, runID: runID, name: name, limits: runtime.StreamLimitsEnv()}
	w.cond = sync.NewCond(&w.mu)
	return w
}

// start opens the write session with world.
func (w *streamWriter) start(world World, frame func(any) ([]byte, error)) error {
	writer, err := worlds.CreateStreamWriteSession(w.ctx, world, worlds.StreamsCreateWriteSessionInput{RunID: w.runID, Name: w.name, WriterID: worlds.NewWriterID()})
	if err != nil {
		return err
	}
	// Stores outlive the step's context, so a step that returns, or is
	// cancelled, still stores what it wrote.
	w.ctx, w.writer, w.frame = context.WithoutCancel(w.ctx), writer, frame
	return nil
}

// open opens a writer that is not open yet: in a step, with the step's
// World, the stream of the step's run encrypted as its chunks are and
// another run's sealed to it, closing the writer when the step returns; and
// outside a run, with the World of the run it was decoded from, as
// Run.Writer writes. Workflow code cannot write.
func (w *streamWriter) open() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.writer != nil || w.closed {
		return nil
	}
	if _, ok := workflowExecutionFromContext(w.ctx); ok {
		return inWorkflow("StreamWriter.Write")
	}
	if execution, ok := stepExecutionFromContext(w.ctx); ok {
		world := execution.World()
		own := execution.Run().RunID
		if w.runID == "" {
			w.runID = own
		}
		frame := execution.StreamFrame
		if w.runID != own {
			var err error
			if frame, err = outsideStreamFrame(w.ctx, world, w.runID); err != nil {
				return err
			}
		}
		if err := w.start(world, frame); err != nil {
			return err
		}
		runtime.OnStepReturn(w.ctx, w.Close)
		return nil
	}
	if bound, ok := w.ctx.Value(streamRunKey{}).(streamRun); ok && w.runID != "" {
		frame, err := outsideStreamFrame(w.ctx, bound.world, w.runID)
		if err != nil {
			return err
		}
		return w.start(bound.world, frame)
	}
	return &contextError{call: "StreamWriter.Write", where: inStep, err: ErrNotInStep}
}

func (w *streamWriter) Write(data []byte) (int, error) {
	if len(data) == 0 {
		return 0, nil
	}
	if err := w.WriteValue(data); err != nil {
		return 0, err
	}
	return len(data), nil
}

func (w *streamWriter) WriteValue(v any) error {
	if err := w.open(); err != nil {
		return err
	}
	if w.frame == nil {
		return errStreamWriterClosed
	}
	frame, err := w.frame(v)
	if err != nil {
		return err
	}
	return w.writeFrame(frame)
}

// writeFrame buffers frame as one chunk, as it is.
func (w *streamWriter) writeFrame(frame []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return errStreamWriterClosed
	}
	if w.err != nil {
		return w.err
	}
	w.pending = append(w.pending, frame)
	w.pendingAt = append(w.pendingAt, time.Now())
	w.unstored++
	w.unstoredBytes += len(frame)
	if !w.storing {
		w.storing = true
		go w.store()
	}
	for (w.unstored >= w.limits.BufferedChunks || w.unstoredBytes >= w.limits.BufferedBytes) && w.err == nil {
		w.cond.Wait()
	}
	return w.err
}

// store stores buffered chunks until none remain or a store fails.
func (w *streamWriter) store() {
	w.mu.Lock()
	defer w.mu.Unlock()
	for len(w.pending) > 0 && w.err == nil {
		count, bytes := w.batch()
		chunks, buffered := w.pending[:count], w.pendingAt[0]
		w.pending, w.pendingAt = w.pending[count:], w.pendingAt[count:]
		w.mu.Unlock()
		ctx, cancel := context.WithTimeout(w.ctx, streamStoreTimeout)
		dispatched := time.Now()
		err := w.writer.Write(ctx, w.chunkSeq, chunks)
		cancel()
		w.chunkSeq += len(chunks)
		if err == nil {
			recordStreamSpan(w.ctx, "workflow.stream.flush", buffered, w.runID, w.name,
				attribute.String("workflow.stream.operation", "flush"),
				attribute.Int64("workflow.stream.flush.buffer_dwell_ms", dispatched.Sub(buffered).Milliseconds()),
				attribute.Int("workflow.stream.flush.chunks", len(chunks)),
				attribute.Int("workflow.stream.flush.bytes", bytes),
				attribute.Int64("workflow.stream.write.chunk_rtt", time.Since(dispatched).Milliseconds()),
			)
		}
		w.mu.Lock()
		w.unstored -= count
		w.unstoredBytes -= bytes
		if err != nil {
			w.err = err
			w.pending, w.pendingAt, w.unstored, w.unstoredBytes = nil, nil, 0, 0
		}
		w.cond.Broadcast()
	}
	w.storing = false
	w.cond.Broadcast()
}

// batch returns the number and size of the pending chunks to store next.
func (w *streamWriter) batch() (count, bytes int) {
	for _, chunk := range w.pending {
		if count == w.limits.BatchChunks || count > 0 && bytes+len(chunk) > w.limits.BatchBytes {
			break
		}
		count++
		bytes += len(chunk)
	}
	return count, bytes
}

// flushLocked waits until nothing is buffered or in flight.
func (w *streamWriter) flushLocked() error {
	for (w.storing || len(w.pending) > 0) && w.err == nil {
		w.cond.Wait()
	}
	return w.err
}

func (w *streamWriter) Flush() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.flushLocked()
}

func (w *streamWriter) Close() error {
	return w.finish(func(ctx context.Context) error { return w.writer.Release(ctx) })
}

func (w *streamWriter) CloseStream() error {
	if err := w.open(); err != nil {
		return err
	}
	return w.finish(func(ctx context.Context) error {
		started := time.Now()
		if err := w.writer.Close(ctx); err != nil {
			return err
		}
		recordStreamSpan(w.ctx, "workflow.stream.close", started, w.runID, w.name,
			attribute.String("workflow.stream.operation", "close"),
			attribute.Int64("workflow.stream.close.rpc_ms", time.Since(started).Milliseconds()),
		)
		return nil
	})
}

// abort stores what is buffered and gives up the writer, leaving the
// stream open, as the Workflow SDK aborts a stream whose source failed.
func (w *streamWriter) abort() {
	_ = w.finish(func(ctx context.Context) error { return w.writer.Dispose(ctx) })
}

// finish stores what is buffered, then gives up the writer with end. Later
// calls, and calls on a writer that never opened, return nil.
func (w *streamWriter) finish(end func(context.Context) error) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	if w.writer == nil {
		w.closed = true
		return nil
	}
	err := w.flushLocked()
	w.closed = true
	ctx, cancel := context.WithTimeout(w.ctx, streamStoreTimeout)
	defer cancel()
	if err != nil {
		_ = w.writer.Dispose(ctx)
		return err
	}
	return end(ctx)
}

// MarshalPayload encodes the writer as the Workflow SDK's WritableStream
// value: its stream's name and run ID, so a writer passed to another run
// writes the same stream.
func (w *streamWriter) MarshalPayload() (any, error) {
	if w.bytes {
		return nil, errors.New("workflow: the writer of a byte stream is not encoded")
	}
	runID := w.runID
	if execution, ok := stepExecutionFromContext(w.ctx); ok && runID == "" {
		// A writer decoded in a step without a run writes the step's run.
		runID = execution.Run().RunID
	}
	return stream.Ref{Name: w.name, RunID: string(runID)}.Reduce(stream.WritableType), nil
}

// UnmarshalPayloadContext decodes the SDK's WritableStream value as a writer
// that opens on its first write, in ctx.
func (w *streamWriter) UnmarshalPayloadContext(ctx context.Context, decode func(any) error) error {
	ref, err := decodeStreamRef(decode, stream.WritableType)
	if err != nil || ref == nil {
		return err
	}
	*w = streamWriter{ctx: ctx, runID: worlds.RunID(ref.RunID), name: ref.Name, limits: runtime.StreamLimitsEnv()}
	w.cond = sync.NewCond(&w.mu)
	return nil
}

// ReaderOptions holds the options to Reader and Run.Reader.
type ReaderOptions struct {
	// Name is the stream name. The zero value names the run's default stream.
	Name string
	// StartIndex is the index of the chunk to start reading at. Each write is
	// one chunk. A negative StartIndex counts back from the end of the
	// stream, so -3 reads the last three chunks.
	StartIndex int
}

func readerOption(values []ReaderOptions) ReaderOptions {
	if len(values) == 0 {
		return ReaderOptions{}
	}
	return values[len(values)-1]
}

// StreamChunk is one chunk of a stream: the data of one write and its
// zero-based index in the stream.
type StreamChunk = worlds.StreamChunk

// Reader returns a reader for a stream of the run ctx belongs to, from
// ReaderOptions.StartIndex. Reads block until data is written and return io.EOF
// once the stream is closed. It must be called in step context. It returns
// ErrNotInStep in workflow context and ErrNoWorkflow outside a run.
func Reader(ctx context.Context, options ...ReaderOptions) (StreamReader, error) {
	execution, err := stepExecution(ctx, "Reader")
	if err != nil {
		return nil, err
	}
	run := execution.Run()
	reader, err := newStreamReader(ctx, execution.World(), run.RunID, readerOption(options))
	if err != nil {
		return nil, err
	}
	reader.deploymentID = run.DeploymentID
	return reader, nil
}

// StreamReader reads a run's stream. Read joins the stream's chunks into
// bytes, while Next returns one chunk at a time with its index, so a reader
// can relay whole writes and resume after the last index it saw. Values
// decodes the values written with WriteValue instead.
//
// A StreamReader is encoded as the Workflow SDK's ReadableStream value: its
// stream's name, its start index, the type and framing of a byte stream, or
// the body of a reader of a body in memory. It names the stream, not how far
// the reader read: a decoded reader starts at its start index, or at the
// first chunk, as a Workflow SDK reader does. Workflow code passes readers
// to steps and returns them; a decoded reader opens on its first read, in a
// step with the stream of the step's run, and from Run.Value with the stream
// of that run, and refuses to read in workflow code. A reader of a run's
// stream passed to another run, in a Start's arguments, a step's return
// value or a hook's payload, names a copy of the stream in that run.
type StreamReader interface {
	// Read reads the stream's bytes, blocking until data is written. It
	// returns io.EOF once the stream is closed and read.
	io.Reader
	// Next returns the next chunk, blocking until one is written. After a
	// partial Read, it returns the rest of the current chunk. It returns
	// io.EOF once the stream is closed and read.
	Next() (StreamChunk, error)
	// TailIndex returns the index of the stream's last chunk, or -1 when it
	// has none. A reconnecting client can resume from the index after the
	// last chunk it received.
	TailIndex() (int, error)
}

// Values returns an iterator over the values of reader's stream, each
// decoded into T, until the stream is closed and read, as a Workflow SDK
// reader receives the values written with WriteValue. A byte stream's
// values are its chunks, read as a []byte. It reads from the value after
// those Read and Next returned, and yields an error once and stops.
func Values[T any](reader StreamReader) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		r, ok := reader.(*streamReader)
		if !ok {
			var zero T
			yield(zero, fmt.Errorf("workflow: Values reads a StreamReader of this package, not %T", reader))
			return
		}
		r.partial = StreamChunk{}
		for {
			value, err := r.pop()
			if err == io.EOF {
				return
			}
			var decoded T
			if err == nil {
				err = decodeStreamValue(r.ctx, value, &decoded)
			}
			if !yield(decoded, err) || err != nil {
				return
			}
		}
	}
}

type streamReader struct {
	// ctx is the context the reader reads with, or, until the reader is
	// open, the context it was decoded in.
	ctx context.Context
	// world is the World the reader reads with, nil until it is open.
	world World
	runID worlds.RunID
	// deploymentID is the run's deployment, when known, to read its keys
	// with.
	deploymentID string
	name         string
	// bytes reports a byte stream.
	bytes bool
	// framed reports a byte stream in the framed-v1 framing.
	framed     bool
	startIndex int
	// body is the body a reader of a body in memory reads as one chunk.
	body []byte
	// isBody reports a reader of a body in memory.
	isBody bool
	// pipe is the source a Start pipes into the stream, for a reader made
	// with ReaderFrom or ReaderFromBytes.
	pipe *streamPipe
	// copied is the pipe of the copy of the stream the latest value the
	// reader was passed to another run in made.
	copied *streamPipe
	// keys opens the run's stream frames, once resolved.
	keys     *worlds.RunKeys
	resolved bool
	cursor   string
	values   []streamValue
	// partial is what a Read left of a chunk.
	partial StreamChunk
	closed  bool
	// readStart is when the first read asked the World for chunks.
	readStart time.Time
	// firstChunk reports that a chunk with data arrived since readStart.
	firstChunk bool
	completed  bool
	// delivered counts the chunks read from the World.
	delivered int
	// deliveredBytes is the size of the chunks read from the World.
	deliveredBytes int
}

// streamValue is one value a reader read: the devalue text of a payload, or
// the bytes of a byte stream.
type streamValue struct {
	index int
	text  []byte
	raw   []byte
	isRaw bool
}

func newStreamReader(ctx context.Context, world World, runID worlds.RunID, options ReaderOptions) (*streamReader, error) {
	name, err := worlds.UserStreamName(runID, options.Name)
	if err != nil {
		return nil, err
	}
	return &streamReader{ctx: ctx, world: world, runID: runID, name: name, startIndex: options.StartIndex}, nil
}

// streamReaderOf returns a reader of the stream ref names, or of its body,
// that opens on its first read, in ctx.
func streamReaderOf(ctx context.Context, ref stream.Ref) *streamReader {
	r := &streamReader{ctx: ctx, name: ref.Name, bytes: ref.Type == stream.TypeBytes, framed: ref.Framing == stream.FramedV1}
	if ref.StartIndex != nil {
		r.startIndex = *ref.StartIndex
	}
	if ref.Name == "" {
		r.body, r.isBody, r.bytes = ref.BodyInit, true, true
	}
	return r
}

// open opens a reader that is not open yet: with the stream of the run
// whose result held it, as Run.Value decodes it, and otherwise in a step
// with the stream of the step's run. Workflow code cannot read.
func (r *streamReader) open() error {
	if r.world != nil || r.isBody {
		return nil
	}
	if r.pipe != nil {
		return errors.New("workflow: a reader made with ReaderFrom or ReaderFromBytes is read by the run it is passed to")
	}
	if _, ok := workflowExecutionFromContext(r.ctx); ok {
		return inWorkflow("StreamReader.Read")
	}
	if bound, ok := r.ctx.Value(streamRunKey{}).(streamRun); ok {
		r.world, r.runID = bound.world, bound.runID
		return nil
	}
	if execution, ok := stepExecutionFromContext(r.ctx); ok {
		run := execution.Run()
		r.world, r.runID, r.deploymentID = execution.World(), run.RunID, run.DeploymentID
		return nil
	}
	return &contextError{call: "StreamReader.Read", where: inStep, err: ErrNotInStep}
}

func (r *streamReader) Read(data []byte) (int, error) {
	for len(r.partial.Data) == 0 {
		chunk, err := r.next()
		if err != nil {
			return 0, err
		}
		r.partial = chunk
	}
	n := copy(data, r.partial.Data)
	r.partial.Data = r.partial.Data[n:]
	return n, nil
}

func (r *streamReader) Next() (StreamChunk, error) {
	if len(r.partial.Data) > 0 {
		chunk := r.partial
		r.partial = StreamChunk{}
		return chunk, nil
	}
	return r.next()
}

// next returns the next value with data as a chunk of bytes.
func (r *streamReader) next() (StreamChunk, error) {
	for {
		value, err := r.pop()
		if err != nil {
			return StreamChunk{}, err
		}
		data, err := streamValueBytes(value)
		if err != nil {
			return StreamChunk{}, err
		}
		if len(data) > 0 {
			return StreamChunk{Index: value.index, Data: data}, nil
		}
	}
}

func (r *streamReader) TailIndex() (int, error) {
	if r.isBody {
		return 0, nil
	}
	if err := r.open(); err != nil {
		return 0, err
	}
	info, err := r.world.StreamsGetInfo(r.ctx, worlds.StreamsGetInfoInput{RunID: r.runID, Name: r.name})
	if err != nil {
		return 0, err
	}
	return info.TailIndex, nil
}

// MarshalPayloadContext encodes the reader as the Workflow SDK's
// ReadableStream value. A reader made with ReaderFrom or ReaderFromBytes is
// encoded only in the arguments of a Start outside workflow code, a step's
// return value or a hook's payload, which claims its source to pipe it into
// the run the value goes to. A reader of another run's stream encoded there
// names a copy of the stream in that run, from the reader's start index,
// which is piped as the source is.
func (r *streamReader) MarshalPayloadContext(ctx context.Context) (any, error) {
	if r.pipe != nil {
		if err := claimStreamSource(ctx, r.name, r.pipe); err != nil {
			return nil, err
		}
	} else if streams, ok := ctx.Value(payloadStreamsKey{}).(*payloadStreams); ok && !r.isBody {
		if err := r.open(); err != nil {
			return nil, fmt.Errorf("workflow: a reader passed to another run copies its run's stream: %w", err)
		}
		if r.runID != streams.runID {
			name, pipe := streams.copyStream(r, runStream{world: r.world, runID: r.runID, deploymentID: r.deploymentID, name: r.name, startIndex: r.startIndex, bytes: r.bytes})
			r.copied = pipe
			ref := stream.Ref{Name: name}
			if r.bytes {
				ref.Type = stream.TypeBytes
				if r.framed {
					ref.Framing = stream.FramedV1
				}
			}
			return ref.Reduce(stream.ReadableType), nil
		}
	}
	ref := stream.Ref{Name: r.name}
	if r.isBody {
		ref = stream.Ref{BodyInit: r.body}
	}
	if r.startIndex != 0 {
		ref.StartIndex = &r.startIndex
	}
	if r.bytes {
		ref.Type = stream.TypeBytes
		if r.framed {
			ref.Framing = stream.FramedV1
		}
	}
	return ref.Reduce(stream.ReadableType), nil
}

// UnmarshalPayloadContext decodes the SDK's ReadableStream value as a reader
// that opens on its first read, in ctx.
func (r *streamReader) UnmarshalPayloadContext(ctx context.Context, decode func(any) error) error {
	ref, err := decodeStreamRef(decode, stream.ReadableType)
	if err != nil || ref == nil {
		return err
	}
	*r = *streamReaderOf(ctx, *ref)
	return nil
}

// pop returns the next buffered value, reading more when none is.
func (r *streamReader) pop() (streamValue, error) {
	if err := r.open(); err != nil {
		return streamValue{}, err
	}
	for len(r.values) == 0 {
		more, err := r.fill()
		if err != nil {
			return streamValue{}, err
		}
		if !more {
			r.recordComplete()
			return streamValue{}, io.EOF
		}
	}
	value := r.values[0]
	r.values = r.values[1:]
	return value, nil
}

// fill reads the next page of chunks into the buffer, and reports whether
// the stream may hold more.
func (r *streamReader) fill() (bool, error) {
	if r.closed {
		return false, nil
	}
	if r.isBody {
		r.closed = true
		if len(r.body) > 0 {
			r.values = append(r.values, streamValue{raw: r.body, isRaw: true})
		}
		return true, nil
	}
	if r.readStart.IsZero() {
		r.readStart = time.Now()
	}
	result, err := r.nextPage()
	if err != nil {
		return false, err
	}
	r.cursor, r.closed = result.Cursor, result.Done && !result.HasMore
	for _, chunk := range result.Data {
		if len(chunk.Data) == 0 {
			continue
		}
		if !r.firstChunk {
			r.firstChunk = true
			r.recordFirstChunk()
		}
		r.delivered++
		r.deliveredBytes += len(chunk.Data)
		if err := r.decodeChunk(chunk); err != nil {
			return false, err
		}
	}
	return true, nil
}

// nextPage reads the page of chunks after the cursor. It reads again from the
// same cursor after a transient World error, as the Workflow SDK's reader
// reconnects from the next chunk.
func (r *streamReader) nextPage() (worlds.StreamChunksResponse, error) {
	for reconnects := 0; ; reconnects++ {
		result, err := r.world.StreamsGetChunks(r.ctx, worlds.StreamsGetChunksInput{RunID: r.runID, Name: r.name, Cursor: r.cursor, StartIndex: r.startIndex, Wait: worldWait})
		if err == nil || r.ctx.Err() != nil || reconnects == maxStreamReconnects || !worlds.IsRetryableWorldError(err) {
			return result, err
		}
		var delay time.Duration
		if reconnects > 0 {
			delay = streamReconnectDelay
		}
		delay = worlds.DeliveryRetryDelay(err, delay)
		slog.Warn("workflow: stream read failed, reconnecting", "runId", r.runID, "attempt", reconnects+1, "retryIn", delay, "error", err)
		if err := pause(r.ctx, delay); err != nil {
			return worlds.StreamChunksResponse{}, err
		}
	}
}

// decodeChunk buffers the values one stored chunk holds: the bytes of a raw
// byte stream, the frames of a framed one, and otherwise the payloads of
// its frames, read with the run's keys when one is encrypted.
func (r *streamReader) decodeChunk(chunk worlds.StreamChunk) error {
	if r.bytes && !r.framed {
		r.values = append(r.values, streamValue{index: chunk.Index, raw: chunk.Data, isRaw: true})
		return nil
	}
	frames, err := worlds.SplitStreamFrames(chunk.Data)
	if err != nil {
		return err
	}
	for _, frame := range frames {
		if r.bytes {
			r.values = append(r.values, streamValue{index: chunk.Index, raw: frame, isRaw: true})
			continue
		}
		if worlds.PayloadProtected(frame) {
			if err := r.resolveKeys(); err != nil {
				return err
			}
		}
		text, err := worlds.OpenPayload(frame, r.keys)
		if err != nil {
			return err
		}
		r.values = append(r.values, streamValue{index: chunk.Index, text: text})
	}
	return nil
}

// decodeStreamValue decodes value into target: as bytes, as Next returns
// them, when it is a *[]byte. Readers and writers in it open in ctx, as the
// reader that read it does.
func decodeStreamValue[T any](ctx context.Context, value streamValue, target *T) error {
	if data, ok := any(target).(*[]byte); ok {
		var err error
		*data, err = streamValueBytes(value)
		return err
	}
	text := value.text
	if value.isRaw {
		var err error
		if text, err = devalue.Marshal(value.raw); err != nil {
			return err
		}
	}
	return devalue.UnmarshalContext(ctx, text, target)
}

// streamValueBytes returns value as bytes: a Uint8Array as it is, a string
// as UTF-8, and any other value as JSON.
func streamValueBytes(value streamValue) ([]byte, error) {
	if value.isRaw {
		return value.raw, nil
	}
	var decoded any
	if err := devalue.Unmarshal(value.text, &decoded); err != nil {
		return nil, err
	}
	return worlds.StreamValueBytes(decoded)
}

// recordComplete records the workflow.stream.read.complete span once, when
// the reader reaches the end of the stream: the whole read, from the first
// read until now.
func (r *streamReader) recordComplete() {
	if r.completed || r.readStart.IsZero() {
		return
	}
	r.completed = true
	recordStreamSpan(r.ctx, "workflow.stream.read.complete", r.readStart, r.runID, r.name,
		attribute.String("workflow.stream.operation", "read_complete"),
		attribute.Int64("workflow.stream.read.total_ms", time.Since(r.readStart).Milliseconds()),
		attribute.Int("workflow.stream.read.chunks", r.delivered),
		attribute.Int("workflow.stream.read.bytes", r.deliveredBytes),
	)
}

// recordFirstChunk records the workflow.stream.read span: the time from the
// first read to the first chunk with data.
func (r *streamReader) recordFirstChunk() {
	attributes := []attribute.KeyValue{
		attribute.String("workflow.stream.operation", "read"),
		attribute.Int64("workflow.stream.read.ttfc_ms", time.Since(r.readStart).Milliseconds()),
	}
	if r.startIndex != 0 {
		attributes = append(attributes, attribute.Int("workflow.stream.start_index", r.startIndex))
	}
	recordStreamSpan(r.ctx, "workflow.stream.read", r.readStart, r.runID, r.name, attributes...)
}

// resolveKeys resolves the keys of the run's stream frames, once.
func (r *streamReader) resolveKeys() error {
	if r.resolved {
		return nil
	}
	started := time.Now()
	keys, err := r.lookupKeys()
	if err != nil || keys != nil {
		recordStreamSpan(r.ctx, "workflow.stream.read.resolve_key", started, r.runID, r.name,
			attribute.Bool("workflow.stream.read.key_succeeded", err == nil))
	}
	if err != nil {
		return err
	}
	r.keys, r.resolved = keys, true
	return nil
}

// lookupKeys returns the keys of the run's stream frames, or nil for a run
// without them, reading the run for its deployment when it is not known.
func (r *streamReader) lookupKeys() (*worlds.RunKeys, error) {
	deploymentID := r.deploymentID
	if deploymentID == "" {
		run, err := r.world.RunsGet(r.ctx, worlds.RunsGetInput{RunID: r.runID, ResolveData: worlds.ResolveDataNone})
		if err != nil {
			return nil, err
		}
		deploymentID = run.DeploymentID
	}
	return worlds.RunKeysFor(r.ctx, r.world, r.runID, deploymentID)
}

// outsideStreamFrame returns how a writer outside the run writes its stream
// frames: sealed to the run's public key, encrypted with its key when it
// published none, or plain when it has no key. A lookup that fails for good
// returns an *EncryptionKeyLookupError.
func outsideStreamFrame(ctx context.Context, world World, runID worlds.RunID) (func(any) ([]byte, error), error) {
	run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID, ResolveData: worlds.ResolveDataNone})
	if err != nil {
		return nil, keyLookupError(runID, err)
	}
	if publicKey := worlds.DecodePublicKey(run.EncryptionPublicKey); publicKey != nil {
		return func(value any) ([]byte, error) { return worlds.EncodeStreamFrame(value, nil, publicKey) }, nil
	}
	keys, err := worlds.RunKeysFor(ctx, world, runID, run.DeploymentID)
	if err != nil {
		return nil, keyLookupError(runID, err)
	}
	return func(value any) ([]byte, error) { return worlds.EncodeStreamFrame(value, keys, nil) }, nil
}

// keyLookupError returns the error of a failed lookup of run runID's
// encryption key: err when it is transient, and otherwise an
// *EncryptionKeyLookupError.
func keyLookupError(runID worlds.RunID, err error) error {
	if worlds.IsRetryableWorldError(err) || errors.Is(err, context.Canceled) {
		return err
	}
	return &EncryptionKeyLookupError{RunID: runID, Cause: err}
}

// recordStreamSpan records a client span named name for stream name of run
// runID, from start until now.
func recordStreamSpan(ctx context.Context, name string, start time.Time, runID worlds.RunID, stream string, attributes ...attribute.KeyValue) {
	attributes = append(attributes, attribute.String("workflow.run.id", string(runID)), attribute.String("workflow.stream.name", stream))
	_, span := runtime.Tracer().Start(ctx, name, trace.WithTimestamp(start), trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attributes...))
	span.End()
}

// streamRun is the run, and the World, of the result readers and writers
// outside a run are decoded from.
type streamRun struct {
	world World
	runID worlds.RunID
}

type streamRunKey struct{}

// withStreamRun returns a copy of ctx in which readers and writers decoded
// outside a run read and write the streams of run runID with world.
func withStreamRun(ctx context.Context, world World, runID worlds.RunID) context.Context {
	return context.WithValue(ctx, streamRunKey{}, streamRun{world: world, runID: runID})
}

// decodeStreamRef decodes a stream reference of type typ, or nil for null.
func decodeStreamRef(decode func(any) error, typ string) (*stream.Ref, error) {
	var value any
	if err := decode(&value); err != nil {
		return nil, err
	}
	return stream.ParseRef(value, typ)
}

// stepExecution returns the Execution of the step ctx belongs to, or for
// call an error matching ErrNotInStep in workflow context and ErrNoWorkflow
// outside a run.
func stepExecution(ctx context.Context, call string) (*runtime.Execution, error) {
	if execution, ok := stepExecutionFromContext(ctx); ok {
		return execution, nil
	}
	if _, ok := workflowExecutionFromContext(ctx); ok {
		return nil, inWorkflow(call)
	}
	return nil, noWorkflow(call, inStep)
}

// byteFrame returns a []byte as one framed-v1 frame of a byte stream.
func byteFrame(value any) ([]byte, error) {
	data, ok := value.([]byte)
	if !ok {
		return nil, fmt.Errorf("workflow: a byte stream takes []byte, not %T", value)
	}
	return worlds.AppendByteFrame(make([]byte, 0, 4+len(data)), data), nil
}
