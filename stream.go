package workflow

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/internal/core"
	"github.com/eriicafes/go-workflow/internal/envelope"
	"github.com/eriicafes/go-workflow/worlds"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// WriterOption holds the options to Writer and Run.Writer.
type WriterOption struct {
	// Name is the stream name. The zero value names the run's default stream.
	Name string
}

func writerOption(values []WriterOption) WriterOption {
	if len(values) == 0 {
		return WriterOption{}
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
type StreamWriter interface {
	// Write buffers p as one chunk. It blocks while the buffer is full.
	io.Writer
	// WriteValue buffers v as one chunk, encoded as a payload, so a
	// Workflow SDK reader receives the value itself. A Go reader receives
	// a []byte as is, a string as UTF-8, and any other value as JSON. It
	// blocks while the buffer is full.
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

// Writer returns a writer for a stream of the run ctx belongs to. It must be
// called in step context. It returns ErrNotInStep in workflow context and
// ErrNoWorkflow outside a run.
//
// When the step function returns, the writer is closed if it is still open,
// before the step's result is recorded, so a completed step's chunks are
// stored. A failed store fails the step.
func Writer(ctx context.Context, options ...WriterOption) (StreamWriter, error) {
	execution, ok := stepExecutionFromContext(ctx)
	if !ok {
		if _, ok := workflowExecutionFromContext(ctx); ok {
			return nil, ErrNotInStep
		}
		return nil, ErrNoWorkflow
	}
	opts := writerOption(options)
	writer, err := newStreamWriter(ctx, NewClient(execution.World()), execution.Run().RunID, opts.Name, execution.StreamFrame)
	if err != nil {
		return nil, err
	}
	core.OnStepReturn(ctx, writer.Close)
	return writer, nil
}

const (
	// streamBufferBytes is how many bytes a writer buffers before Write
	// blocks.
	streamBufferBytes = 1 << 20
	// streamChunksPerStore is the most chunks a writer stores at once.
	streamChunksPerStore = 1000
	// streamStoreTimeout bounds one store of buffered chunks.
	streamStoreTimeout = time.Minute
)

var errStreamWriterClosed = errors.New("workflow: stream writer is closed")

type streamWriter struct {
	ctx    context.Context
	writer worlds.StreamWriter
	runID  worlds.RunID
	name   string
	// frame encodes a chunk's value as a stream frame.
	frame func(any) ([]byte, error)
	mu    sync.Mutex
	cond  *sync.Cond
	// pending holds the buffered chunks, pendingAt when each was buffered,
	// pendingBytes their size, and storing reports a store in flight.
	pending      [][]byte
	pendingAt    []time.Time
	pendingBytes int
	storing      bool
	err          error
	closed       bool
}

func newStreamWriter(ctx context.Context, client Client, runID worlds.RunID, name string, frame func(any) ([]byte, error)) (*streamWriter, error) {
	name = worlds.UserStreamName(runID, name)
	writer, err := client.StreamsOpenWriter(ctx, worlds.StreamsOpenWriterInput{RunID: runID, Name: name, WriterID: worlds.NewWriterID()})
	if err != nil {
		return nil, err
	}
	// Stores outlive the step's context, so a step that returns, or is
	// cancelled, still stores what it wrote.
	w := &streamWriter{ctx: context.WithoutCancel(ctx), writer: writer, runID: runID, name: name, frame: frame}
	w.cond = sync.NewCond(&w.mu)
	return w, nil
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
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return errStreamWriterClosed
	}
	if w.err != nil {
		return w.err
	}
	frame, err := w.frame(v)
	if err != nil {
		return err
	}
	w.pending = append(w.pending, frame)
	w.pendingAt = append(w.pendingAt, time.Now())
	w.pendingBytes += len(frame)
	if !w.storing {
		w.storing = true
		go w.store()
	}
	for w.pendingBytes > streamBufferBytes && w.err == nil {
		w.cond.Wait()
	}
	return w.err
}

// store stores buffered chunks until none remain or a store fails.
func (w *streamWriter) store() {
	w.mu.Lock()
	defer w.mu.Unlock()
	for len(w.pending) > 0 && w.err == nil {
		count := min(len(w.pending), streamChunksPerStore)
		chunks, buffered := w.pending[:count], w.pendingAt[0]
		w.pending, w.pendingAt = w.pending[count:], w.pendingAt[count:]
		w.mu.Unlock()
		ctx, cancel := context.WithTimeout(w.ctx, streamStoreTimeout)
		dispatched := time.Now()
		err := w.writer.Write(ctx, chunks)
		cancel()
		bytes := 0
		for _, chunk := range chunks {
			bytes += len(chunk)
		}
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
		w.pendingBytes -= bytes
		if err != nil {
			w.err = err
			w.pending, w.pendingAt, w.pendingBytes = nil, nil, 0
		}
		w.cond.Broadcast()
	}
	w.storing = false
	w.cond.Broadcast()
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
	return w.finish(func(ctx context.Context) error {
		started := time.Now()
		if err := w.writer.CloseStream(ctx); err != nil {
			return err
		}
		recordStreamSpan(w.ctx, "workflow.stream.close", started, w.runID, w.name,
			attribute.String("workflow.stream.operation", "close"),
			attribute.Int64("workflow.stream.close.rpc_ms", time.Since(started).Milliseconds()),
		)
		return nil
	})
}

// finish stores what is buffered, then gives up the writer with end. Later
// calls return nil.
func (w *streamWriter) finish(end func(context.Context) error) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	err := w.flushLocked()
	w.closed = true
	ctx, cancel := context.WithTimeout(w.ctx, streamStoreTimeout)
	defer cancel()
	if err != nil {
		_ = w.writer.Release(ctx)
		return err
	}
	return end(ctx)
}

// ReaderOption holds the options to Reader and Run.Reader.
type ReaderOption struct {
	// Name is the stream name. The zero value names the run's default stream.
	Name string
	// StartIndex is the index of the chunk to start reading at. Each write is
	// one chunk. A negative StartIndex counts back from the end of the
	// stream, so -3 reads the last three chunks.
	StartIndex int
}

func readerOption(values []ReaderOption) ReaderOption {
	if len(values) == 0 {
		return ReaderOption{}
	}
	return values[len(values)-1]
}

// StreamChunk is one chunk of a stream: the data of one write and its
// zero-based index in the stream.
type StreamChunk = worlds.StreamChunk

// Reader returns a reader for a stream of the run ctx belongs to, from
// ReaderOption.StartIndex. Reads block until data is written and return io.EOF
// once the stream is closed. It must be called in step context. It returns
// ErrNotInStep in workflow context and ErrNoWorkflow outside a run.
func Reader(ctx context.Context, options ...ReaderOption) (StreamReader, error) {
	execution, ok := stepExecutionFromContext(ctx)
	if !ok {
		if _, ok := workflowExecutionFromContext(ctx); ok {
			return nil, ErrNotInStep
		}
		return nil, ErrNoWorkflow
	}
	return newStreamReader(ctx, NewClient(execution.World()), execution.Run().RunID, readerOption(options)), nil
}

// StreamReader reads a run's stream. Read joins the stream's chunks into
// bytes, while Next returns one chunk at a time with its index, so a reader
// can relay whole writes and resume after the last index it saw.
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

type streamReader struct {
	ctx    context.Context
	client Client
	// keys opens the run's stream frames, once resolved.
	keys       *worlds.RunKeys
	resolved   bool
	runID      worlds.RunID
	name       string
	startIndex int
	cursor     string
	chunks     []StreamChunk
	closed     bool
	// readStart is when the first read asked the World for chunks, and
	// firstChunk reports that a chunk with data arrived since. delivered and
	// deliveredBytes count the chunks read from the World and their size.
	readStart      time.Time
	firstChunk     bool
	completed      bool
	delivered      int
	deliveredBytes int
}

func newStreamReader(ctx context.Context, client Client, runID worlds.RunID, options ReaderOption) *streamReader {
	return &streamReader{ctx: ctx, client: client, runID: runID, name: worlds.UserStreamName(runID, options.Name), startIndex: options.StartIndex}
}

func (r *streamReader) Read(data []byte) (int, error) {
	if err := r.fill(); err != nil {
		return 0, err
	}
	chunk := &r.chunks[0]
	n := copy(data, chunk.Data)
	chunk.Data = chunk.Data[n:]
	if len(chunk.Data) == 0 {
		r.chunks = r.chunks[1:]
	}
	return n, nil
}

func (r *streamReader) Next() (StreamChunk, error) {
	if err := r.fill(); err != nil {
		return StreamChunk{}, err
	}
	chunk := r.chunks[0]
	r.chunks = r.chunks[1:]
	return chunk, nil
}

func (r *streamReader) TailIndex() (int, error) {
	info, err := r.client.StreamsGetInfo(r.ctx, worlds.StreamsGetInfoInput{RunID: r.runID, Name: r.name})
	if err != nil {
		return 0, err
	}
	return info.TailIndex, nil
}

// fill waits until a chunk with data is buffered, or returns io.EOF once the
// stream is closed and read.
func (r *streamReader) fill() error {
	for len(r.chunks) > 0 && len(r.chunks[0].Data) == 0 {
		r.chunks = r.chunks[1:]
	}
	for len(r.chunks) == 0 {
		if r.closed {
			r.recordComplete()
			return io.EOF
		}
		if r.readStart.IsZero() {
			r.readStart = time.Now()
		}
		result, err := r.client.StreamsGetChunks(r.ctx, worlds.StreamsGetChunksInput{RunID: r.runID, Name: r.name, Cursor: r.cursor, StartIndex: r.startIndex, Wait: clientWait})
		if err != nil {
			return err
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
			if err := r.resolveKeys(); err != nil {
				return err
			}
			values, err := worlds.DecodeStreamFrames(chunk.Data, r.keys)
			if err != nil {
				return err
			}
			chunk.Data = bytes.Join(values, nil)
			if len(chunk.Data) > 0 {
				r.chunks = append(r.chunks, chunk)
			}
		}
	}
	return nil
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

// resolveKeys resolves the keys of the run's stream frames.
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
// without them.
func (r *streamReader) lookupKeys() (*worlds.RunKeys, error) {
	run, err := r.client.RunsGet(r.ctx, worlds.RunsGetInput{RunID: r.runID, ResolveData: worlds.ResolveDataNone})
	if err != nil {
		return nil, err
	}
	return r.client.RunKeys(r.ctx, worlds.RunKeysInput{RunID: r.runID, DeploymentID: run.DeploymentID})
}

// outsideStreamFrame returns how a writer outside the run writes its stream
// frames: sealed to the run's public key, or, for a run that published none,
// encrypted with its key, or plain when it has none. A lookup of the run or
// its key that fails for good, such as for a run that does not exist,
// returns an *EncryptionKeyLookupError; a transient failure is returned as
// it is.
func outsideStreamFrame(ctx context.Context, client Client, runID worlds.RunID) (func(any) ([]byte, error), error) {
	run, err := client.RunsGet(ctx, worlds.RunsGetInput{RunID: runID, ResolveData: worlds.ResolveDataNone})
	if err != nil {
		return nil, keyLookupError(runID, err)
	}
	if publicKey := envelope.DecodePublicKey(run.EncryptionPublicKey); publicKey != nil {
		sealer, err := envelope.NewSealer(publicKey)
		if err != nil {
			return nil, err
		}
		return func(value any) ([]byte, error) { return worlds.EncodeStreamFrame(value, nil, sealer) }, nil
	}
	keys, err := client.RunKeys(ctx, worlds.RunKeysInput{RunID: runID, DeploymentID: run.DeploymentID})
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
	_, span := worlds.Tracer().Start(ctx, name, trace.WithTimestamp(start), trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attributes...))
	span.End()
}
