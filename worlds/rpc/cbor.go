package rpc

import (
	"bytes"
	"encoding"
	"fmt"
	"reflect"
	"strings"
	"time"
	"unicode"

	"github.com/fxamacker/cbor/v2"
)

const contentType = "application/cbor"

type wireResponse struct {
	Output cbor.RawMessage `cbor:"output,omitempty"`
	Error  *wireError      `cbor:"error,omitempty"`
}

var cborNull, cborEmptyMap = []byte{0xf6}, []byte{0xa0}

// rpcEncoding writes times as tagged RFC 3339 strings with nanoseconds, so
// the SDK's clients decode them as Dates and Go clients keep full precision.
var rpcEncoding = func() cbor.EncMode {
	mode, err := cbor.EncOptions{Time: cbor.TimeRFC3339Nano, TimeTag: cbor.EncTagRequired}.EncMode()
	if err != nil {
		panic(err)
	}
	return mode
}()

// genericDecoding decodes CBOR maps as map[string]any.
var genericDecoding = func() cbor.DecMode {
	mode, err := cbor.DecOptions{DefaultMapType: reflect.TypeFor[map[string]any]()}.DecMode()
	if err != nil {
		panic(err)
	}
	return mode
}()

// An empty or null body is an input without fields.
func decodeInput(body []byte, input any) error {
	if len(body) == 0 || bytes.Equal(body, cborNull) {
		body = cborEmptyMap
	}
	if err := genericDecoding.Unmarshal(body, input); err != nil {
		return fmt.Errorf("%w: decode input: %w", errRPCInvalidInput, err)
	}
	return eventDataFromJSON(input)
}

func encodeOutput(output any) (cbor.RawMessage, error) {
	if err := eventDataToJSON(output); err != nil {
		return nil, err
	}
	return marshalRPC(output)
}

// The RPC names struct fields in lower camel case, as the SDK does: RunID
// travels as runId. A field with a cbor or json tag name keeps it, and map keys
// travel unchanged. Decoding needs no change, since fields match keys
// regardless of case.

func marshalRPC(value any) ([]byte, error) {
	return rpcEncoding.Marshal(rpcWire(reflect.ValueOf(value)))
}

var (
	timeType      = reflect.TypeFor[time.Time]()
	marshalerType = reflect.TypeFor[cbor.Marshaler]()
	binaryType    = reflect.TypeFor[encoding.BinaryMarshaler]()
)

// rpcWire returns value with every struct in it replaced by a wireMap.
func rpcWire(value reflect.Value) any {
	if !value.IsValid() {
		return nil
	}
	valueType := value.Type()
	if valueType == timeType || valueType.Implements(marshalerType) || valueType.Implements(binaryType) {
		return value.Interface()
	}
	switch value.Kind() {
	case reflect.Pointer, reflect.Interface:
		if value.IsNil() {
			return nil
		}
		return rpcWire(value.Elem())
	case reflect.Struct:
		var fields wireMap
		appendWireFields(&fields, value)
		return fields
	case reflect.Map:
		if value.IsNil() {
			return nil
		}
		if !needsWire(valueType.Elem()) {
			return value.Interface()
		}
		entries := make(map[any]any, value.Len())
		iterator := value.MapRange()
		for iterator.Next() {
			entries[iterator.Key().Interface()] = rpcWire(iterator.Value())
		}
		return entries
	case reflect.Slice, reflect.Array:
		if value.Kind() == reflect.Slice && value.IsNil() {
			return nil
		}
		if !needsWire(valueType.Elem()) {
			return value.Interface()
		}
		items := make([]any, value.Len())
		for i := range items {
			items[i] = rpcWire(value.Index(i))
		}
		return items
	default:
		return value.Interface()
	}
}

func appendWireFields(fields *wireMap, value reflect.Value) {
	valueType := value.Type()
	for i := range valueType.NumField() {
		field := valueType.Field(i)
		name, omitEmpty, skip := wireFieldName(field)
		if skip {
			continue
		}
		if field.Anonymous && name == "" {
			embedded := value.Field(i)
			if embedded.Kind() == reflect.Pointer {
				if embedded.IsNil() {
					continue
				}
				embedded = embedded.Elem()
			}
			if embedded.Kind() == reflect.Struct {
				appendWireFields(fields, embedded)
				continue
			}
		}
		if !field.IsExported() {
			continue
		}
		item := value.Field(i)
		if omitEmpty && item.IsZero() {
			continue
		}
		if name == "" {
			name = lowerCamel(field.Name)
		}
		*fields = append(*fields, wireEntry{name, rpcWire(item)})
	}
}

func wireFieldName(field reflect.StructField) (name string, omitEmpty, skip bool) {
	tag, ok := field.Tag.Lookup("cbor")
	if !ok {
		tag = field.Tag.Get("json")
	}
	if tag == "-" {
		return "", false, true
	}
	name, options, _ := strings.Cut(tag, ",")
	for option := range strings.SplitSeq(options, ",") {
		if option == "omitempty" || option == "omitzero" {
			omitEmpty = true
		}
	}
	return name, omitEmpty, false
}

// needsWire reports whether values of t can hold a struct that rpcWire
// renames.
func needsWire(t reflect.Type) bool {
	if t == timeType || t.Implements(marshalerType) || t.Implements(binaryType) {
		return false
	}
	switch t.Kind() {
	case reflect.Struct, reflect.Interface:
		return true
	case reflect.Pointer, reflect.Slice, reflect.Array, reflect.Map:
		return needsWire(t.Elem())
	default:
		return false
	}
}

// lowerCamel returns a Go field name in lower camel case, splitting it into
// words as the SDK's names split: RunID is runId, SDKMessage sdkMessage.
func lowerCamel(name string) string {
	runes := []rune(name)
	var words []string
	for start := 0; start < len(runes); {
		end := start + 1
		switch {
		case unicode.IsDigit(runes[start]):
			for end < len(runes) && unicode.IsDigit(runes[end]) {
				end++
			}
		case unicode.IsUpper(runes[start]):
			for end < len(runes) && unicode.IsUpper(runes[end]) {
				end++
			}
			if end-start > 1 && end < len(runes) && unicode.IsLower(runes[end]) {
				// The last capital starts the next word, as in SDKMessage.
				end--
				break
			}
			for end < len(runes) && unicode.IsLower(runes[end]) {
				end++
			}
		default:
			for end < len(runes) && unicode.IsLower(runes[end]) {
				end++
			}
		}
		words = append(words, string(runes[start:end]))
		start = end
	}
	var builder strings.Builder
	for i, word := range words {
		word = strings.ToLower(word)
		if i > 0 {
			word = strings.ToUpper(word[:1]) + word[1:]
		}
		builder.WriteString(word)
	}
	return builder.String()
}

// wireMap is a struct as the RPC encodes it, its fields in declared order.
type wireMap []wireEntry

type wireEntry struct {
	key   string
	value any
}

func (m wireMap) MarshalCBOR() ([]byte, error) {
	header := uint64(len(m))
	var out []byte
	switch {
	case header < 24:
		out = []byte{0xa0 | byte(header)}
	case header < 1<<8:
		out = []byte{0xb8, byte(header)}
	default:
		out = []byte{0xb9, byte(header >> 8), byte(header)}
	}
	for _, entry := range m {
		key, err := rpcEncoding.Marshal(entry.key)
		if err != nil {
			return nil, err
		}
		value, err := rpcEncoding.Marshal(entry.value)
		if err != nil {
			return nil, err
		}
		out = append(append(out, key...), value...)
	}
	return out, nil
}
