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
	"github.com/eriicafes/go-workflow/internal/stream"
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
// ReaderFromBytes is piped: nil once the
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

// runStream is a stream of a run copied into another run, read with world
// from its start index.
type runStream struct {
	world        World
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
func (s *payloadStreams) spawn(ctx context.Context, world World, runID worlds.RunID, publicKey []byte) {
	// Pipes outlive the context that encoded the payload, as the SDK flushes
	// them with waitUntil.
	ctx = context.WithoutCancel(ctx)
	for _, stream := range s.take() {
		go stream.pipeInto(ctx, world, runID, publicKey)
	}
}

// pipe pipes each claimed source into its stream of run runID, as spawn
// does, and waits until every pipe has ended. It returns the errors of the
// pipes that failed.
func (s *payloadStreams) pipe(ctx context.Context, world World, runID worlds.RunID, publicKey []byte) error {
	claimed := s.take()
	errs := make([]error, len(claimed))
	var wg sync.WaitGroup
	for index, stream := range claimed {
		wg.Go(func() { errs[index] = stream.pipeInto(ctx, world, runID, publicKey) })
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
func (c claimedStream) pipeInto(ctx context.Context, world World, runID worlds.RunID, publicKey []byte) error {
	err := pipeSource(ctx, world, runID, c.name, c.source, publicKey)
	if err != nil {
		slog.WarnContext(ctx, "Background flush of workflow streams failed", "workflowRunId", string(runID), "stream", c.name, "error", err.Error())
	}
	c.pipe.end(err)
	return err
}

// copyStreams returns devalue text read from a stream of origin's run with
// the readers it holds of that run's streams copied into the run streams
// pipes into, as renameStreams renames them.
func copyStreams(ctx context.Context, text []byte, origin runStream, streams *payloadStreams) ([]byte, error) {
	return renameStreams(ctx, text, origin.runID, func(ref stream.Ref) string {
		copied := origin
		copied.name, copied.startIndex, copied.bytes, copied.resume = ref.Name, 0, ref.Type == stream.TypeBytes, false
		if ref.StartIndex != nil {
			copied.startIndex = *ref.StartIndex
		}
		name, _ := streams.copyStream(nil, copied)
		return name
	})
}

// renameStreams returns devalue text with the readers it holds of run
// runID's streams renamed: rename names a copy of each, which starts at the
// reader's start index, so the copy is named with no start index. Writers
// that name no run are given runID. This is how the Workflow SDK's start
// passes another run's streams to the run it starts.
func renameStreams(ctx context.Context, text []byte, runID worlds.RunID, rename func(stream.Ref) string) ([]byte, error) {
	if !bytes.Contains(text, []byte(`"`+stream.ReadableType+`"`)) && !bytes.Contains(text, []byte(`"`+stream.WritableType+`"`)) {
		return text, nil
	}
	types := []string{stream.ReadableType, stream.WritableType}
	return devalue.ReplaceReduced(ctx, text, types, func(value devalue.Reduced) (any, bool, error) {
		ref, err := stream.ParseRef(value, value.Type)
		if err != nil || ref == nil {
			return nil, false, err
		}
		if value.Type == stream.WritableType {
			if ref.RunID != "" {
				return nil, false, nil
			}
			ref.RunID = string(runID)
			return ref.Reduce(stream.WritableType), true, nil
		}
		if ref.Name == "" {
			return nil, false, nil
		}
		copied := stream.Ref{Name: rename(*ref), Type: ref.Type, Framing: ref.Framing}
		return copied.Reduce(stream.ReadableType), true, nil
	})
}
