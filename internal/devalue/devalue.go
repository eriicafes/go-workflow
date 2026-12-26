// Package devalue encodes Go values as devalue text, the format the Workflow
// SDK stores payloads in, and decodes them back. devalue is a flat array of
// values that refer to each other by index, so it holds shared references,
// undefined, NaN, -0, sparse arrays and reduced JavaScript types such as
// Date, Uint8Array, BigInt, Map and Error, which JSON cannot. Values map onto
// devalue's JavaScript types: []byte is a Uint8Array, time.Time a Date,
// *big.Int a BigInt, *url.URL a URL, http.Header Headers, a map with keys
// other than strings a Map, and an error an Error.
//
// Go pointers, maps and slices have identity, as JavaScript objects have:
// within one value, one is encoded once wherever it recurs, and separate
// equal ones apart, as devalue writes objects. A slice's identity is its
// first item's address and its length; an empty slice has none. Decoding
// gives a node the payload shares one Go value wherever the Go type is a
// pointer, map or slice.
//
// Values are encoded to, and decoded from, a tree of nodes: nil for null,
// Undefined, bool, string, Number, []any, *Object, Typed for a reduced type,
// and devalue's special numbers.
package devalue

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
)

// ErrInvalid reports a payload that cannot be decoded.
var ErrInvalid = errors.New("workflow: invalid payload")

// Marshaler is implemented by a type that chooses its own payload
// encoding: MarshalPayload returns the value to encode in its place.
type Marshaler interface {
	MarshalPayload() (any, error)
}

// ContextMarshaler is implemented by a type whose encoding depends on the
// call that encodes it: MarshalPayloadContext returns the value to encode in
// its place, given the context of MarshalContext, or context.Background()
// for Marshal.
type ContextMarshaler interface {
	MarshalPayloadContext(ctx context.Context) (any, error)
}

// Unmarshaler is implemented by a type that decodes its own payload:
// UnmarshalPayload calls decode with a pointer to decode the payload into.
type Unmarshaler interface {
	UnmarshalPayload(decode func(any) error) error
}

// ContextUnmarshaler is implemented by a type whose decoding depends on the
// call that decodes it: UnmarshalPayloadContext is UnmarshalPayload given
// the context of UnmarshalContext, or context.Background() for Unmarshal.
type ContextUnmarshaler interface {
	UnmarshalPayloadContext(ctx context.Context, decode func(any) error) error
}

// interfaces maps the interface types registered with RegisterInterface to
// the functions that make their values.
var interfaces sync.Map

// RegisterInterface registers newValue to decode a value held where the
// static type is the interface t: newValue returns a pointer to a new value
// that implements t, which the payload is decoded into. null decodes as a
// nil interface.
func RegisterInterface(t reflect.Type, newValue func() any) {
	interfaces.Store(t, newValue)
}

// Reduced is a value of a reduced type, devalue's ["Type", value],
// such as a Request or a ReadableStream reference. Decoding into a
// Reduced whose Value holds a pointer decodes the reduced value into
// it. Otherwise Value holds it as an any does.
type Reduced struct {
	Type  string
	Value any
}

// Marshal returns value as devalue text, with reducers for the
// JavaScript types Go values map onto. An error is recorded with sdkerror.
func Marshal(value any) ([]byte, error) {
	return MarshalContext(context.Background(), value)
}

// MarshalContext is Marshal, giving ctx to the values that implement
// ContextMarshaler.
func MarshalContext(ctx context.Context, value any) ([]byte, error) {
	node, err := newEncoder(ctx).encodeNode(reflect.ValueOf(value))
	if err != nil {
		return nil, err
	}
	return writeNode(node), nil
}

// MarshalError returns err as devalue text, as an error held where its
// static type is error is encoded.
func MarshalError(err error) ([]byte, error) {
	node, encodeErr := encodeError(err)
	if encodeErr != nil {
		return nil, encodeErr
	}
	return writeNode(node), nil
}

// Unmarshal decodes devalue text into value, a pointer. An Error decodes as
// an *sdkerror.Error.
func Unmarshal(data []byte, value any) error {
	return UnmarshalContext(context.Background(), data, value)
}

// UnmarshalContext is Unmarshal, giving ctx to the values that implement
// ContextUnmarshaler.
func UnmarshalContext(ctx context.Context, data []byte, value any) error {
	target := reflect.ValueOf(value)
	if target.Kind() != reflect.Pointer || target.IsNil() {
		return fmt.Errorf("workflow: decode payload into non-pointer %T", value)
	}
	node, err := parse(data)
	if err != nil {
		return err
	}
	return newDecoder(ctx).decodeNode(node, target.Elem())
}

// NodeJSON returns a node as JSON text, for types decoded from JSON. Numbers
// keep their text and objects their key order, so JSON written by JSONNode
// reads back as it was, including integers beyond float64's precision.
func NodeJSON(node any) ([]byte, error) {
	var buffer bytes.Buffer
	if err := newDecoder(nil).writeNodeJSON(&buffer, node); err != nil {
		return nil, err
	}
	return buffer.Bytes(), nil
}
