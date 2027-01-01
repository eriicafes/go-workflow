package devalue

import (
	"bytes"
	"encoding/json"
	"strconv"
)

// writeNode returns node as devalue text.
func writeNode(node any) []byte {
	var w writer
	root := w.add(node)
	if root < 0 {
		return []byte(strconv.Itoa(root))
	}
	return append(append([]byte{'['}, bytes.Join(w.values, []byte{','})...), ']')
}

// writer flattens nodes into devalue's array. Equal primitives share one
// index, as devalue's stringify gives them, and so does a shared node
// wherever it recurs.
type writer struct {
	values     [][]byte
	primitives map[string]int
	shared     map[*shared]int
}

func (w *writer) add(node any) int {
	switch node := node.(type) {
	case Undefined:
		return indexUndefined
	case special:
		return int(node)
	case *shared:
		if index, ok := w.shared[node]; ok {
			return index
		}
		if w.shared == nil {
			w.shared = map[*shared]int{}
		}
		index := w.add(node.node)
		w.shared[node] = index
		return index
	}
	if literal, ok := primitiveLiteral(node); ok {
		if index, ok := w.primitives[string(literal)]; ok {
			return index
		}
		if w.primitives == nil {
			w.primitives = map[string]int{}
		}
		index := len(w.values)
		w.values = append(w.values, literal)
		w.primitives[string(literal)] = index
		return index
	}
	index := len(w.values)
	w.values = append(w.values, nil)
	var out []byte
	switch node := node.(type) {
	case []any:
		out = append(out, '[')
		for i, item := range node {
			if i > 0 {
				out = append(out, ',')
			}
			out = strconv.AppendInt(out, int64(w.add(item)), 10)
		}
		out = append(out, ']')
	case *Object:
		out = append(out, '{')
		for i, key := range node.keys {
			if i > 0 {
				out = append(out, ',')
			}
			out = append(append(out, quoteString(key)...), ':')
			out = strconv.AppendInt(out, int64(w.add(node.values[i])), 10)
		}
		out = append(out, '}')
	case Typed:
		out = append(append(append(out, '['), quoteString(node.Type)...), ',')
		out = append(strconv.AppendInt(out, int64(w.add(node.Value)), 10), ']')
	case *frozen:
		out = append(append(append(out, '['), quoteString(FrozenTag)...), ',')
		out = strconv.AppendInt(out, int64(w.add(node.value)), 10)
		if node.token != "" {
			out = append(append(out, ','), quoteString(node.token)...)
		}
		out = append(out, ']')
	}
	w.values[index] = out
	return index
}

// primitiveLiteral returns the devalue text of a null, boolean, string or
// number node.
func primitiveLiteral(node any) ([]byte, bool) {
	switch node := node.(type) {
	case nil:
		return []byte("null"), true
	case bool:
		return strconv.AppendBool(nil, node), true
	case string:
		return quoteString(node), true
	case Number:
		return []byte(node), true
	}
	return nil, false
}

// quoteString returns s as a JSON string. Printable ASCII without a quote or
// a backslash needs no escapes, and is quoted as it is.
func quoteString(s string) []byte {
	plain := true
	for i := 0; plain && i < len(s); i++ {
		plain = s[i] >= ' ' && s[i] <= '~' && s[i] != '"' && s[i] != '\\'
	}
	if plain {
		return append(append(append(make([]byte, 0, len(s)+2), '"'), s...), '"')
	}
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	_ = encoder.Encode(s)
	return bytes.TrimSuffix(buffer.Bytes(), []byte("\n"))
}
