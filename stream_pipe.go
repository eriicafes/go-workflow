package workflow

import (
	"context"
	"io"
	"iter"
	"sync"

	"github.com/eriicafes/go-workflow/internal/devalue"
	"github.com/eriicafes/go-workflow/worlds"
)

// pipeSource writes source to the stream name of run runID and closes it,
// or, when the source or a write fails, stores what was written and leaves
// the stream open. A copy that resumes continues after the chunks the stream
// holds, and does nothing once it is closed.
func pipeSource(ctx context.Context, world World, runID worlds.RunID, name string, source streamSource, publicKey []byte) error {
	sealer := publicKey
	skip := 0
	if source.stream != nil && source.stream.resume {
		info, err := world.StreamsGetInfo(ctx, worlds.StreamsGetInfoParams{RunID: runID, Name: name})
		if err != nil {
			return err
		}
		if info.Done {
			return nil
		}
		skip = info.TailIndex + 1
	}
	writer, err := newStreamWriter(ctx, world, runID, name, nil)
	if err != nil {
		return err
	}
	switch {
	case source.stream != nil:
		err = pipeStream(ctx, world, runID, writer, *source.stream, skip, publicKey, sealer)
	case source.reader != nil:
		err = pipeBytes(writer, source.reader)
		if closer, ok := source.reader.(io.Closer); ok {
			_ = closer.Close()
		}
	default:
		err = pipeValues(ctx, world, runID, writer, source.values, publicKey, sealer)
	}
	if err != nil {
		writer.abort()
		return err
	}
	return writer.CloseStream()
}

// pipeValues writes each value of values as one payload frame, piping the
// readers made of sources it holds into the same run.
func pipeValues(ctx context.Context, world World, runID worlds.RunID, writer *streamWriter, values iter.Seq2[any, error], publicKey []byte, sealer []byte) error {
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
		nested.spawn(ctx, world, runID, publicKey)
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
func pipeStream(ctx context.Context, world World, runID worlds.RunID, writer *streamWriter, stream runStream, skip int, publicKey []byte, sealer []byte) error {
	reader := &streamReader{ctx: ctx, world: stream.world, runID: stream.runID, deploymentID: stream.deploymentID, name: stream.name, startIndex: stream.startIndex, bytes: stream.bytes}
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
				nested.spawn(ctx, world, runID, publicKey)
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

// pipeBytes writes each read of reader as one framed-v1 frame.
func pipeBytes(writer *streamWriter, reader io.Reader) error {
	buffer := make([]byte, byteSourceChunk)
	for {
		n, err := reader.Read(buffer)
		if n > 0 {
			if err := writer.writeFrame(worlds.AppendByteFrame(make([]byte, 0, 4+n), buffer[:n])); err != nil {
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
