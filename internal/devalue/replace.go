package devalue

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
)

// ReplaceReduced returns devalue text data with values of the reduced types
// types replaced. replace takes each such value, as an any holds it, and
// returns the value to encode in its place, encoded as MarshalContext
// encodes it with ctx, or false to keep it. The rest of the text is kept as
// it is, references shared between values included.
func ReplaceReduced(ctx context.Context, data []byte, types []string, replace func(Reduced) (any, bool, error)) ([]byte, error) {
	if !bytes.HasPrefix(bytes.TrimSpace(data), []byte{'['}) {
		return data, nil
	}
	var entries []json.RawMessage
	if err := json.Unmarshal(data, &entries); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	root, err := JSONNode(data)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	values, _ := root.([]any)
	p := &parser{values: values, hydrated: make([]any, len(values)), done: make([]bool, len(values)), active: make([]bool, len(values))}
	w := writer{values: make([][]byte, len(entries))}
	for index, entry := range entries {
		w.values[index] = entry
	}
	replaced := false
	for index, value := range values {
		items, ok := value.([]any)
		if !ok || len(items) != 2 {
			continue
		}
		if typ, ok := items[0].(string); !ok || !slices.Contains(types, typ) {
			continue
		}
		node, err := p.hydrate(index)
		if err != nil {
			return nil, err
		}
		decoded, err := newDecoder(ctx, len(data), p.shares).nodeAny(node)
		if err != nil {
			return nil, err
		}
		reduced, ok := decoded.(Reduced)
		if !ok {
			continue
		}
		replacement, ok, err := replace(reduced)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		encoded, err := newEncoder(ctx).encodeNode(reflect.ValueOf(replacement))
		if err != nil {
			return nil, err
		}
		// The replacement is written at the end, and its entry moved into the
		// replaced value's place, so references to that value reach it.
		at := w.add(encoded)
		if at < 0 {
			return nil, fmt.Errorf("workflow: a %s is replaced by a value devalue does not store", reduced.Type)
		}
		w.values[index], w.values[at] = w.values[at], []byte("null")
		replaced = true
	}
	if !replaced {
		return data, nil
	}
	return append(append([]byte{'['}, bytes.Join(w.values, []byte{','})...), ']'), nil
}
