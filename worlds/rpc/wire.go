package rpc

import (
	"encoding"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/fxamacker/cbor/v2"
)

// The RPC names struct fields in lower camel case, as JavaScript does, so a
// struct's Go field names do not reach the wire: RunID travels as runId and
// CreatedAt as createdAt. A field with a cbor or json tag name keeps it. Map
// keys are data and travel unchanged. Decoding needs no change, since fields
// match keys regardless of case.

// marshalRPC encodes value for the RPC, with its struct fields named in lower
// camel case.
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

// wireFieldName returns a field's name from its cbor tag, or its json tag
// without one, and whether the tag omits it when empty or skips it.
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
// words as JavaScript names split: RunID is runId, SDKMessage sdkMessage.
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

// wireMap is a struct as the RPC encodes it: a map of its fields in their
// declared order.
type wireMap []wireEntry

type wireEntry struct {
	key   string
	value any
}

// MarshalCBOR encodes the fields as a CBOR map in their declared order.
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

// genericDecoding decodes CBOR maps as map[string]any.
var genericDecoding = func() cbor.DecMode {
	mode, err := cbor.DecOptions{DefaultMapType: reflect.TypeFor[map[string]any]()}.DecMode()
	if err != nil {
		panic(err)
	}
	return mode
}()

// isError reports whether err's chain has an error of type E.
func isError[E error](err error) bool {
	_, ok := errors.AsType[E](err)
	return ok
}

// Event data travels the RPC in JSON, as World Remote carries it: the text
// worlds.EventDataJSON writes, which a World holds in CBOR. toWireEvents and
// fromWireEvents convert the events an RPC value holds, copying them so the
// value's sources are left as they were.

// toWireEvents converts the data of the events value points to for the
// RPC.
func toWireEvents(value any) error {
	return convertEvents(value, worlds.EventDataJSON)
}

// fromWireEvents converts the data of the events value points to from the
// RPC.
func fromWireEvents(value any) error {
	return convertEvents(value, worlds.EventDataFromJSON)
}

// convertEvents converts the data of the events value points to with
// convert: the events of an RPC method's input or output.
func convertEvents(value any, convert func(worlds.EventType, []byte) ([]byte, error)) error {
	var err error
	data := func(eventType worlds.EventType, data *[]byte) {
		if err == nil && len(*data) > 0 {
			*data, err = convert(eventType, *data)
		}
	}
	event := func(event **worlds.Event) {
		if *event != nil {
			copied := **event
			data(copied.EventType, &copied.Data)
			*event = &copied
		}
	}
	events := func(list *[]worlds.Event) {
		if *list == nil {
			return
		}
		*list = slices.Clone(*list)
		for i := range *list {
			data((*list)[i].EventType, &(*list)[i].Data)
		}
	}
	switch value := value.(type) {
	case *worlds.Event:
		data(value.EventType, &value.Data)
	case *worlds.EventsListResponse:
		events(&value.Data)
	case *worlds.PaginatedResponse[worlds.Event]:
		events(&value.Data)
	case *wireEventResult:
		event(&value.Event)
		events(&value.Events)
	case *wireEventBatchResult:
		value.Results = slices.Clone(value.Results)
		for i := range value.Results {
			event(&value.Results[i].Event)
		}
		events(&value.Events)
	case *wireEventsCreate:
		data(value.Event.EventType, &value.Event.Data)
	case *worlds.EventsCreateBatchParams:
		value.Events = slices.Clone(value.Events)
		for i := range value.Events {
			data(value.Events[i].EventType, &value.Events[i].Data)
		}
	default:
		return fmt.Errorf("workflow/rpc: %T holds no events", value)
	}
	return err
}
