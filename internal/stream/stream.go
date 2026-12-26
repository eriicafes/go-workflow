// Package stream holds the references to a run's streams that payloads carry,
// as the Workflow SDK's ReadableStream and WritableStream values, and the
// reading and writing of a run's byte streams.
package stream

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"time"

	"github.com/eriicafes/go-workflow/internal/devalue"
	"github.com/eriicafes/go-workflow/worlds"
)

// pollWait is how long one read of a stream waits for more chunks.
const pollWait = time.Second

// Ref refers to a stream of a run, as a payload's ReadableStream and
// WritableStream values do. A ReadableStream made from a body in memory holds
// the body in BodyInit instead of naming a stream.
type Ref struct {
	Name string
	// Type is "bytes" for a byte stream, and empty for a stream of values.
	Type string
	// StartIndex is the chunk a ReadableStream starts reading at, when set.
	StartIndex *int
	// Framing is "framed-v1" for a byte stream whose chunks are each
	// prefixed with their big-endian u32 length.
	Framing string
	// BodyInit is the body of a ReadableStream made from it.
	BodyInit []byte
	// RunID is the run of a WritableStream's stream, when it names one.
	RunID string
}

const (
	// ReadableType and WritableType are the devalue types of a
	// stream reference.
	ReadableType = "ReadableStream"
	WritableType = "WritableStream"
	// TypeBytes is the Type of a byte stream.
	TypeBytes = "bytes"
	// FramedV1 is the Framing of a byte stream whose chunks are each
	// prefixed with their big-endian u32 length.
	FramedV1 = "framed-v1"
)

// readableRef and writableRef are the Workflow SDK's ReadableStream and
// WritableStream values, in the SDK's field order.
type readableRef struct {
	Name       string `json:"name"`
	Type       string `json:"type,omitempty"`
	StartIndex *int   `json:"startIndex,omitempty"`
	Framing    string `json:"framing,omitempty"`
}

type bodyRef struct {
	BodyInit []byte `json:"bodyInit"`
}

type writableRef struct {
	Name  string `json:"name"`
	RunID string `json:"runId,omitempty"`
}

// Reduce returns the reference as a value of typ, ReadableType or
// WritableType.
func (r Ref) Reduce(typ string) devalue.Reduced {
	if typ == WritableType {
		return devalue.Reduced{Type: typ, Value: writableRef{Name: r.Name, RunID: r.RunID}}
	}
	if r.Name == "" {
		return devalue.Reduced{Type: typ, Value: bodyRef{BodyInit: r.BodyInit}}
	}
	return devalue.Reduced{Type: typ, Value: readableRef{Name: r.Name, Type: r.Type, StartIndex: r.StartIndex, Framing: r.Framing}}
}

// ParseRef returns the reference a decoded value of typ holds, or nil
// for a nil value.
func ParseRef(value any, typ string) (*Ref, error) {
	reduced, ok := value.(devalue.Reduced)
	if !ok {
		if value == nil {
			return nil, nil
		}
		return nil, fmt.Errorf("%w: stream reference is %T", devalue.ErrInvalid, value)
	}
	fields, ok := reduced.Value.(map[string]any)
	if reduced.Type != typ || !ok {
		return nil, fmt.Errorf("%w: %s is not a %s", devalue.ErrInvalid, reduced.Type, typ)
	}
	ref := &Ref{}
	ref.Name, _ = fields["name"].(string)
	ref.Type, _ = fields["type"].(string)
	ref.Framing, _ = fields["framing"].(string)
	ref.RunID, _ = fields["runId"].(string)
	if index, ok := fields["startIndex"].(float64); ok {
		start := int(index)
		ref.StartIndex = &start
	}
	_, hasBody := fields["bodyInit"]
	switch body := fields["bodyInit"].(type) {
	case []byte:
		ref.BodyInit = body
	case string:
		ref.BodyInit = []byte(body)
	}
	if ref.Name == "" && (typ == WritableType || !hasBody) {
		return nil, fmt.Errorf("%w: a %s that names no stream", devalue.ErrInvalid, typ)
	}
	return ref, nil
}

// WriteBytes writes data to a new byte stream of runID in one framed
// chunk, and closes it.
func WriteBytes(ctx context.Context, world worlds.World, runID worlds.RunID, name string, data []byte) error {
	frame := binary.BigEndian.AppendUint32(make([]byte, 0, 4+len(data)), uint32(len(data)))
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: runID, Name: name, Chunk: append(frame, data...)}); err != nil {
		return err
	}
	return world.StreamsClose(ctx, worlds.StreamsCloseParams{RunID: runID, Name: name})
}

// ReadBytes returns the whole of a byte stream of runID once it is
// closed, unframing a framed one, or the body of a ReadableStream made from
// one in memory.
func ReadBytes(ctx context.Context, reader interface {
	StreamsGetChunks(context.Context, worlds.StreamsGetChunksOptions) (worlds.StreamChunksResponse, error)
}, runID worlds.RunID, ref Ref) ([]byte, error) {
	if ref.Name == "" {
		return bytes.Clone(ref.BodyInit), nil
	}
	var out []byte
	cursor := ""
	for {
		page, err := reader.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: ref.Name, Cursor: cursor, Wait: pollWait})
		if err != nil {
			return nil, err
		}
		for _, chunk := range page.Data {
			if ref.Framing != FramedV1 {
				out = append(out, chunk.Data...)
				continue
			}
			frames, err := worlds.SplitStreamFrames(chunk.Data)
			if err != nil {
				return nil, err
			}
			for _, frame := range frames {
				out = append(out, frame...)
			}
		}
		if page.Done && !page.HasMore {
			return out, nil
		}
		cursor = page.Cursor
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
}
