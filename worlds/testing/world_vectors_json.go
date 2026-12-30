package testingworld

import (
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// World vectors are JSON, with bytes in base64 and times in Unix
// milliseconds. The protocol's types are CBOR, with bytes as byte strings.
// A vector's JSON converts to CBOR by the kinds of its fields, which the
// protocol's FieldKinds and ContentTypes name, and CBOR converts back to
// JSON by its own types.

// vectorCall returns the WorldCall a vector's call holds.
func vectorCall(value any) (protocol.WorldCall, error) {
	var call protocol.WorldCall
	return call, vectorDecode(value, "object:WorldCall", &call)
}

// vectorResult returns the result a vector's entry holds.
func vectorResult(value any) (protocol.ResultWorldResultOrWorldError, error) {
	var result protocol.ResultWorldResultOrWorldError
	return result, vectorDecode(value, "object:ResultWorldResultOrWorldError", &result)
}

// vectorJSON returns a protocol value as a vector's JSON holds it.
func vectorJSON(value any) (any, error) {
	encoded, err := protocol.Marshal(value)
	if err != nil {
		return nil, err
	}
	var decoded any
	if err := protocol.Unmarshal(encoded, &decoded); err != nil {
		return nil, err
	}
	return fromCBORValue(decoded)
}

// vectorDecode decodes a vector's JSON value of kind into target.
func vectorDecode(value any, kind string, target any) error {
	converted, err := toCBORValue(value, kind)
	if err != nil {
		return err
	}
	encoded, err := protocol.Marshal(converted)
	if err != nil {
		return err
	}
	return protocol.Unmarshal(encoded, target)
}

// vectorKinds names the kinds of the fields FieldKinds leaves out: those of
// the types that answer World calls.
var vectorKinds = map[string]map[string]string{
	"ResultWorldResultOrWorldError": {"ok": "object:WorldResult", "err": "object:WorldError"},
	"WorldResult": {
		"run": "object:Run", "events": "object:EventsListResponse", "event": "object:EventResult",
		"eventBatch": "object:EventBatchResult", "queuedBatch": "array:object:ResultQueueResultOrWorldError",
		"encryptionKey": "bytes", "lockTick": "object:LockTickResult",
	},
	"EventBatchResult":              {"results": "array:object:ResultEventResultOrWorldError", "events": "array:object:Event"},
	"ResultEventResultOrWorldError": {"ok": "object:EventResult", "err": "object:WorldError"},
	"ResultQueueResultOrWorldError": {"err": "object:WorldError"},
}

// unionTags names the field that tags each union whose variants are types
// of their own.
var unionTags = map[string]string{"WorldCall": "method"}

// toCBORValue returns a JSON value of kind with its bytes decoded from
// base64 and its whole numbers as integers.
func toCBORValue(value any, kind string) (any, error) {
	switch value := value.(type) {
	case float64:
		if value == math.Trunc(value) && math.Abs(value) < 1<<63 {
			return int64(value), nil
		}
		return value, nil
	case string:
		if kind == "bytes" {
			return base64.StdEncoding.DecodeString(value)
		}
		return value, nil
	case []any:
		item, _ := strings.CutPrefix(kind, "array:")
		converted := make([]any, len(value))
		for i, element := range value {
			var err error
			if converted[i], err = toCBORValue(element, item); err != nil {
				return nil, fmt.Errorf("[%d]: %w", i, err)
			}
		}
		return converted, nil
	case map[string]any:
		kinds, err := objectKinds(kind, value)
		if err != nil {
			return nil, err
		}
		converted := make(map[string]any, len(value))
		for name, element := range value {
			if converted[name], err = toCBORValue(element, kinds(name)); err != nil {
				return nil, fmt.Errorf("%s: %w", name, err)
			}
		}
		return converted, nil
	}
	return value, nil
}

// objectKinds returns the kinds of the members of an object of kind.
func objectKinds(kind string, object map[string]any) (func(string) string, error) {
	if value, ok := strings.CutPrefix(kind, "map:"); ok {
		return func(string) string { return value }, nil
	}
	name, ok := strings.CutPrefix(kind, "object:")
	if !ok {
		return func(string) string { return "" }, nil
	}
	if tag, ok := unionTags[name]; ok {
		variant, _ := object[tag].(string)
		if variant == "" {
			return nil, fmt.Errorf("%s has no %s", name, tag)
		}
		name += pascalCase(variant)
	}
	contents, union := protocol.ContentTypes[name]
	return func(member string) string {
		if union && member == "data" {
			eventType, _ := object["eventType"].(string)
			if content := contents[eventType]; content != "" {
				return "object:" + content
			}
			return ""
		}
		if kind, ok := vectorKinds[name][member]; ok {
			return kind
		}
		return protocol.FieldKinds[name][member]
	}, nil
}

// pascalCase returns a union tag such as events.createBatch as the suffix of
// its variant's type, EventsCreateBatch.
func pascalCase(tag string) string {
	var name strings.Builder
	for part := range strings.SplitSeq(tag, ".") {
		if part != "" {
			name.WriteString(strings.ToUpper(part[:1]) + part[1:])
		}
	}
	return name.String()
}

// fromCBORValue returns a decoded CBOR value as JSON holds it: byte strings
// in base64, and numbers and times, in Unix milliseconds, as float64.
func fromCBORValue(value any) (any, error) {
	switch value := value.(type) {
	case protocol.Timestamp:
		return float64(value), nil
	case []byte:
		return base64.StdEncoding.EncodeToString(value), nil
	case uint64:
		return float64(value), nil
	case int64:
		return float64(value), nil
	case float32:
		return float64(value), nil
	case []any:
		converted := make([]any, len(value))
		for i, element := range value {
			var err error
			if converted[i], err = fromCBORValue(element); err != nil {
				return nil, err
			}
		}
		return converted, nil
	case map[string]any:
		converted := make(map[string]any, len(value))
		for name, element := range value {
			var err error
			if converted[name], err = fromCBORValue(element); err != nil {
				return nil, err
			}
		}
		return converted, nil
	case map[any]any:
		return nil, errors.New("a map has a key that is not text")
	case nil, bool, string, float64:
		return value, nil
	}
	return nil, fmt.Errorf("unexpected CBOR value %T", value)
}
