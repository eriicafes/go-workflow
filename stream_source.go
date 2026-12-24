package workflow

import (
	"bytes"
	"context"
	"errors"
	"io"
	"iter"
	"log/slog"
	"sync"

	"github.com/eriicafes/go-workflow/internal/devalue"
	"github.com/eriicafes/go-workflow/internal/envelope"
	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
)

// Streams in a run's arguments, a step's return value and a hook's payload,
// as the Workflow SDK's start, step and resumeHook pipe a ReadableStream
// among them into the run the value goes to: ReaderFrom and ReaderFromBytes
// make a reader of a Go source, and encoding it pipes the source into a new
// stream of that run.
//
// Such a reader encodes as the SDK's ReadableStream value: the name of a new
// stream, strm_ and a ULID. Encoding it claims its source for the value
// being encoded. A Start pipes it in the background once the run is created,
// and, for a Start with a hook, only once the run is admitted, so a Start
// that fails or is refused never reads the source. A step pipes it into its
// run in the background once its return value is encoded, and ResumeHook
// pipes it into the hook's run before it sends the payload.
//
// A reader of another run's stream is copied the same way: the value names a
// new stream of the run it goes to, which the stream is copied into, from
// the reader's start index, until the stream is closed. A child run started
// from workflow code gets its copies from the step that creates it, once the
// run is created. A reader of the run the value goes to keeps naming its
// stream, so within a run a reader passed between workflow code and steps
// names the run's own stream.

// ErrStreamNotPiped is returned by Piped for a reader whose Start failed or
// was refused, or whose value failed to encode, so its source was never read.
var ErrStreamNotPiped = errors.New("workflow: the stream was not piped: the start it was passed to failed or was refused")

// byteSourceChunk is the most bytes of a byte source one chunk holds.
const byteSourceChunk = 64 << 10

// ReaderFrom returns a reader of a new stream that source is piped into, for
// passing a stream in a run's arguments, as the Workflow SDK's start takes a
// ReadableStream:
//
//	numbers := workflow.ReaderFrom(func(yield func(int, error) bool) {
//		for n := range 5 {
//			if !yield(n, nil) {
//				return
//			}
//		}
//	})
//	run, err := workflow.Start(ctx, Sum{Numbers: numbers})
//
// The workflow receives a StreamReader and passes it to a step, which reads
// it with Values. Once the run is created, and, with a hook, admitted, Start
// pipes the source in the background: each value is one chunk, encoded as
// WriteValue encodes it and sealed to the run's public key, and readers in
// the values are piped into the same run. The stream is closed once the
// source ends, and left open when it fails, as the SDK aborts it, which is
// logged. Piped reports how the pipe ended.
//
// The source is pulled only by the pipe, so a Start that fails or is refused
// never reads it. The reader is piped into one run only: passed to a Start
// outside workflow code, whose replays cannot read a source, returned from a
// step, which pipes it into the step's run as the SDK pipes a ReadableStream
// a step returns, or sent to a hook with ResumeHook, which pipes it into the
// hook's run. Encoding it anywhere else fails, and so does reading it.
func ReaderFrom[T any](source iter.Seq2[T, error]) StreamReader {
	values := func(yield func(any, error) bool) {
		for value, err := range source {
			if !yield(value, err) {
				return
			}
		}
	}
	return &streamReader{name: worlds.NewStreamName(), pipe: newStreamPipe(streamSource{values: values})}
}

// ReaderFromBytes returns a reader of a new byte stream (type: 'bytes') that
// Start pipes source into, as ReaderFrom does for values: each read is
// written as it is, in the framed-v1 framing, unencrypted, as the Workflow
// SDK writes a byte stream. A source that is an io.Closer is closed once it
// is piped, or once its pipe fails.
func ReaderFromBytes(source io.Reader) StreamReader {
	return &streamReader{name: worlds.NewStreamName(), bytes: true, framed: true, pipe: newStreamPipe(streamSource{reader: source})}
}

// Piped waits until the stream of a reader made with ReaderFrom or
// ReaderFromBytes is piped, as the Rust SDK's piped does: nil once the
// source was written and the stream closed, the source's or the write's
// error when the pipe failed, and ErrStreamNotPiped when its Start failed or
// was refused, or its value failed to encode, its source unread. It waits
// until that pipe ends, or until ctx is done. For a reader of a run's stream
// passed to another run, it waits for the copy the latest such value made,
// which ends once the stream is closed. Any other reader is piped at once.
func Piped(ctx context.Context, reader StreamReader) error {
	r, ok := reader.(*streamReader)
	if !ok {
		return nil
	}
	pipe := r.pipe
	if pipe == nil {
		pipe = r.copied
	}
	if pipe == nil {
		return nil
	}
	select {
	case <-pipe.done:
		return pipe.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// streamSource is the source of a reader: the values of an object stream,
// the reader of a byte stream, or a run's stream to copy.
type streamSource struct {
	values iter.Seq2[any, error]
	reader io.Reader
	stream *runStream
}

// runStream is a stream of a run copied into another run, read with client
// from its start index.
type runStream struct {
	client       Client
	runID        worlds.RunID
	deploymentID string
	name         string
	startIndex   int
	// bytes reports a byte stream, whose chunks are copied as they are.
	bytes bool
	// resume skips the chunks the copy already holds, so a retried step that
	// creates a child copies again into the same stream and continues it.
	resume bool
}

// streamPipe holds a reader's source until a payload claims it, and how its
// pipe ended.
type streamPipe struct {
	mu      sync.Mutex
	source  streamSource
	claimed bool
	done    chan struct{}
	once    sync.Once
	err     error
}

func newStreamPipe(source streamSource) *streamPipe {
	return &streamPipe{source: source, done: make(chan struct{})}
}

// end records how the pipe ended. Later calls do nothing.
func (p *streamPipe) end(err error) {
	p.once.Do(func() {
		p.err = err
		close(p.done)
	})
}

// payloadStreams holds the sources a payload claimed as it was encoded: a
// Start's arguments, a step's return value or a hook's payload. They are
// piped into the run the payload goes to.
type payloadStreams struct {
	mu sync.Mutex
	// runID is the run the payload goes to, whose streams its readers keep
	// naming: a step's run, a hook's, or the run a source's values are piped
	// into. It is empty for a Start's arguments, encoded before their run
	// exists.
	runID   worlds.RunID
	claimed []claimedStream
}

// claimedStream is a source a payload claimed, under the name of its
// stream, and the reader that claimed a copy of a run's stream.
type claimedStream struct {
	name   string
	pipe   *streamPipe
	source streamSource
	reader *streamReader
}

type payloadStreamsKey struct{}

// withPayloadStreams returns a copy of ctx in which encoding a reader made
// of a source, or a reader of a run other than streams.runID, claims its
// source into streams.
func withPayloadStreams(ctx context.Context, streams *payloadStreams) context.Context {
	return context.WithValue(ctx, payloadStreamsKey{}, streams)
}

// claimStreamSource claims pipe's source, as the stream name, for the
// payload ctx encodes.
func claimStreamSource(ctx context.Context, name string, pipe *streamPipe) error {
	streams, ok := ctx.Value(payloadStreamsKey{}).(*payloadStreams)
	if !ok {
		return errors.New("workflow: a reader made with ReaderFrom or ReaderFromBytes is passed only to a Start outside workflow code, returned from a step or sent to a hook")
	}
	streams.mu.Lock()
	defer streams.mu.Unlock()
	for _, claimed := range streams.claimed {
		if claimed.pipe == pipe {
			return nil
		}
	}
	pipe.mu.Lock()
	defer pipe.mu.Unlock()
	if pipe.claimed {
		return errors.New("workflow: a reader made with ReaderFrom or ReaderFromBytes is piped into one run only")
	}
	pipe.claimed = true
	streams.claimed = append(streams.claimed, claimedStream{name: name, pipe: pipe, source: pipe.source})
	pipe.source = streamSource{}
	return nil
}

// copyStream claims a copy of stream, under the name of a new stream, and
// returns the name and the copy's pipe. A reader encoded again in the same
// arguments names the same copy.
func (s *payloadStreams) copyStream(reader *streamReader, stream runStream) (string, *streamPipe) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, claimed := range s.claimed {
		if reader != nil && claimed.reader == reader {
			return claimed.name, claimed.pipe
		}
	}
	name, pipe := worlds.NewStreamName(), newStreamPipe(streamSource{})
	s.claimed = append(s.claimed, claimedStream{name: name, pipe: pipe, source: streamSource{stream: &stream}, reader: reader})
	return name, pipe
}

// notPiped reports each claimed source as not piped, its payload having
// failed to encode, or its Start having failed or been refused.
func (s *payloadStreams) notPiped() {
	for _, stream := range s.take() {
		stream.pipe.end(ErrStreamNotPiped)
	}
}

// spawn pipes each claimed source into its stream of run runID in the
// background, sealing values to the run's public key, when it has one. A
// pipe that fails aborts its stream and logs a warning.
func (s *payloadStreams) spawn(ctx context.Context, client Client, runID worlds.RunID, publicKey []byte) {
	// Pipes outlive the context that encoded the payload, as the SDK flushes
	// them with waitUntil.
	ctx = context.WithoutCancel(ctx)
	for _, stream := range s.take() {
		go stream.pipeInto(ctx, client, runID, publicKey)
	}
}

// pipe pipes each claimed source into its stream of run runID, as spawn
// does, and waits until every pipe has ended. It returns the errors of the
// pipes that failed.
func (s *payloadStreams) pipe(ctx context.Context, client Client, runID worlds.RunID, publicKey []byte) error {
	claimed := s.take()
	errs := make([]error, len(claimed))
	var wg sync.WaitGroup
	for index, stream := range claimed {
		wg.Go(func() { errs[index] = stream.pipeInto(ctx, client, runID, publicKey) })
	}
	wg.Wait()
	return errors.Join(errs...)
}

// take returns the claimed sources and forgets them.
func (s *payloadStreams) take() []claimedStream {
	s.mu.Lock()
	defer s.mu.Unlock()
	claimed := s.claimed
	s.claimed = nil
	return claimed
}

// pipeInto pipes the claimed source into its stream of run runID and
// records how the pipe ended. A pipe that fails logs a warning.
func (c claimedStream) pipeInto(ctx context.Context, client Client, runID worlds.RunID, publicKey []byte) error {
	err := pipeSource(ctx, client, runID, c.name, c.source, publicKey)
	if err != nil {
		slog.WarnContext(ctx, "Background flush of workflow streams failed", "workflowRunId", string(runID), "stream", c.name, "error", err.Error())
	}
	c.pipe.end(err)
	return err
}

// pipeSource writes source to the stream name of run runID and closes it,
// or, when the source or a write fails, stores what was written and leaves
// the stream open. A copy that resumes continues after the chunks the stream
// holds, and does nothing once it is closed.
func pipeSource(ctx context.Context, client Client, runID worlds.RunID, name string, source streamSource, publicKey []byte) error {
	var sealer *envelope.Sealer
	if publicKey != nil {
		var err error
		if sealer, err = envelope.NewSealer(publicKey); err != nil {
			return err
		}
	}
	skip := 0
	if source.stream != nil && source.stream.resume {
		info, err := client.StreamsGetInfo(ctx, worlds.StreamsGetInfoParams{RunID: runID, Name: name})
		if err != nil {
			return err
		}
		if info.Done {
			return nil
		}
		skip = info.TailIndex + 1
	}
	writer, err := newStreamWriter(ctx, client, runID, name, nil)
	if err != nil {
		return err
	}
	switch {
	case source.stream != nil:
		err = pipeStream(ctx, client, runID, writer, *source.stream, skip, publicKey, sealer)
	case source.reader != nil:
		err = pipeBytes(writer, source.reader)
		if closer, ok := source.reader.(io.Closer); ok {
			_ = closer.Close()
		}
	default:
		err = pipeValues(ctx, client, runID, writer, source.values, publicKey, sealer)
	}
	if err != nil {
		writer.abort()
		return err
	}
	return writer.CloseStream()
}

// pipeValues writes each value of values as one payload frame, piping the
// readers made of sources it holds into the same run.
func pipeValues(ctx context.Context, client Client, runID worlds.RunID, writer *streamWriter, values iter.Seq2[any, error], publicKey []byte, sealer *envelope.Sealer) error {
	for value, err := range values {
		if err != nil {
			return err
		}
		nested := &payloadStreams{runID: runID}
		text, err := devalue.MarshalContext(withPayloadStreams(ctx, nested), value)
		if err != nil {
			nested.notPiped()
			return err
		}
		nested.spawn(ctx, client, runID, publicKey)
		frame, err := worlds.EncodeDevalueStreamFrame(text, nil, sealer)
		if err != nil {
			return err
		}
		if err := writer.writeFrame(frame); err != nil {
			return err
		}
	}
	return nil
}

// pipeStream copies stream into writer's stream of run runID, each chunk as
// one chunk, after the first skip: a byte stream's chunks as they are, and an
// object stream's payloads sealed with sealer, the readers they hold of
// stream's run copied into run runID too. It waits for the chunks written
// while it copies, until the stream is closed.
func pipeStream(ctx context.Context, client Client, runID worlds.RunID, writer *streamWriter, stream runStream, skip int, publicKey []byte, sealer *envelope.Sealer) error {
	reader := &streamReader{ctx: ctx, client: stream.client, runID: stream.runID, deploymentID: stream.deploymentID, name: stream.name, startIndex: stream.startIndex, bytes: stream.bytes}
	var chunk []byte
	for copied := 0; ; {
		value, err := reader.pop()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if copied >= skip {
			frame := value.raw
			if !stream.bytes {
				nested := &payloadStreams{}
				text, err := copyStreams(ctx, value.text, stream, nested)
				if err != nil {
					nested.notPiped()
					return err
				}
				nested.spawn(ctx, client, runID, publicKey)
				if frame, err = worlds.EncodeDevalueStreamFrame(text, nil, sealer); err != nil {
					return err
				}
			}
			chunk = append(chunk, frame...)
		}
		// The values a chunk holds are read together.
		if len(reader.values) > 0 && reader.values[0].index == value.index {
			continue
		}
		if copied >= skip {
			if err := writer.writeFrame(chunk); err != nil {
				return err
			}
		}
		copied, chunk = copied+1, nil
	}
}

// copyStreams returns devalue text read from a stream of origin's run with
// the readers it holds of that run's streams copied into the run streams
// pipes into, as renameStreams renames them.
func copyStreams(ctx context.Context, text []byte, origin runStream, streams *payloadStreams) ([]byte, error) {
	return renameStreams(ctx, text, origin.runID, func(ref runtime.StreamRef) string {
		stream := origin
		stream.name, stream.startIndex, stream.bytes, stream.resume = ref.Name, 0, ref.Type == runtime.StreamTypeBytes, false
		if ref.StartIndex != nil {
			stream.startIndex = *ref.StartIndex
		}
		name, _ := streams.copyStream(nil, stream)
		return name
	})
}

// renameStreams returns devalue text with the readers it holds of run
// runID's streams renamed: rename names a copy of each, which starts at the
// reader's start index, so the copy is named with no start index. Writers
// that name no run are given runID. This is how the Workflow SDK's start
// passes another run's streams to the run it starts.
func renameStreams(ctx context.Context, text []byte, runID worlds.RunID, rename func(runtime.StreamRef) string) ([]byte, error) {
	if !bytes.Contains(text, []byte(`"`+runtime.ReadableStreamType+`"`)) && !bytes.Contains(text, []byte(`"`+runtime.WritableStreamType+`"`)) {
		return text, nil
	}
	types := []string{runtime.ReadableStreamType, runtime.WritableStreamType}
	return devalue.ReplaceReduced(ctx, text, types, func(value devalue.Reduced) (any, bool, error) {
		ref, err := runtime.ParseStreamRef(value, value.Type)
		if err != nil || ref == nil {
			return nil, false, err
		}
		if value.Type == runtime.WritableStreamType {
			if ref.RunID != "" {
				return nil, false, nil
			}
			ref.RunID = string(runID)
			return ref.Reduce(runtime.WritableStreamType), true, nil
		}
		if ref.Name == "" {
			return nil, false, nil
		}
		copied := runtime.StreamRef{Name: rename(*ref), Type: ref.Type, Framing: ref.Framing}
		return copied.Reduce(runtime.ReadableStreamType), true, nil
	})
}

// pipeBytes writes each read of reader as one framed-v1 frame.
func pipeBytes(writer *streamWriter, reader io.Reader) error {
	buffer := make([]byte, byteSourceChunk)
	for {
		n, err := reader.Read(buffer)
		if n > 0 {
			if err := writer.writeFrame(envelope.AppendFrame(make([]byte, 0, 4+n), buffer[:n])); err != nil {
				return err
			}
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
	}
}
