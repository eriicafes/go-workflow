package devalue

import (
	"fmt"
)

// StreamRef refers to a stream of a run, as a payload's ReadableStream and
// WritableStream values do. A ReadableStream made from a body in memory holds
// the body in BodyInit instead of naming a stream.
type StreamRef struct {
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
	// ReadableStreamType and WritableStreamType are the devalue types of a
	// stream reference.
	ReadableStreamType = "ReadableStream"
	WritableStreamType = "WritableStream"
	// StreamTypeBytes is the Type of a byte stream.
	StreamTypeBytes = "bytes"
	// ByteStreamFraming names the length-prefixed framing of a byte stream.
	ByteStreamFraming = "framed-v1"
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

// Reduce returns the reference as a value of typ, ReadableStreamType or
// WritableStreamType.
func (r StreamRef) Reduce(typ string) Reduced {
	if typ == WritableStreamType {
		return Reduced{Type: typ, Value: writableRef{Name: r.Name, RunID: r.RunID}}
	}
	if r.Name == "" {
		return Reduced{Type: typ, Value: bodyRef{BodyInit: r.BodyInit}}
	}
	return Reduced{Type: typ, Value: readableRef{Name: r.Name, Type: r.Type, StartIndex: r.StartIndex, Framing: r.Framing}}
}

// ParseStreamRef returns the reference a decoded value of typ holds, or nil
// for a nil value.
func ParseStreamRef(value any, typ string) (*StreamRef, error) {
	reduced, ok := value.(Reduced)
	if !ok {
		if value == nil {
			return nil, nil
		}
		return nil, fmt.Errorf("%w: stream reference is %T", ErrInvalid, value)
	}
	fields, ok := reduced.Value.(map[string]any)
	if reduced.Type != typ || !ok {
		return nil, fmt.Errorf("%w: %s is not a %s", ErrInvalid, reduced.Type, typ)
	}
	ref := &StreamRef{}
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
	if ref.Name == "" && (typ == WritableStreamType || !hasBody) {
		return nil, fmt.Errorf("%w: a %s that names no stream", ErrInvalid, typ)
	}
	return ref, nil
}
