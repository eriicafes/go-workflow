package devalue

import (
	"context"
	"encoding"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
)

// maxSafeInteger is 2^53 - 1: a float64 holds every integer up to it exactly.
const maxSafeInteger = 1<<53 - 1

// encoder encodes Go values as nodes. ctx is given to the values that
// implement ContextMarshaler. A pointer, map or slice, and a frozen value,
// is encoded as one shared node wherever it recurs in the value, as devalue
// gives an object one index: separate values are separate nodes,
// however equal.
type encoder struct {
	ctx        context.Context
	marks      bool
	identities *Identities
	values     map[identityKey]*shared
	frozen     map[*FrozenID]*shared
	tokens     map[string]*shared
}

func newEncoder(ctx context.Context) *encoder {
	return &encoder{
		ctx:        ctx,
		marks:      MarksFrozen(ctx),
		identities: identitiesOf(ctx),
		values:     map[identityKey]*shared{},
		frozen:     map[*FrozenID]*shared{},
		tokens:     map[string]*shared{},
	}
}

var (
	timeType        = reflect.TypeFor[time.Time]()
	bigIntType      = reflect.TypeFor[big.Int]()
	urlType         = reflect.TypeFor[url.URL]()
	headerType      = reflect.TypeFor[http.Header]()
	errorType       = reflect.TypeFor[error]()
	rawMessageType  = reflect.TypeFor[json.RawMessage]()
	reducedType     = reflect.TypeFor[Reduced]()
	frozenType      = reflect.TypeFor[FrozenValue]()
	payloadMarshal  = reflect.TypeFor[Marshaler]()
	contextMarshal  = reflect.TypeFor[ContextMarshaler]()
	payloadUnmarsh  = reflect.TypeFor[Unmarshaler]()
	frozenUnmarsh   = reflect.TypeFor[FrozenUnmarshaler]()
	jsonMarshaler   = reflect.TypeFor[json.Marshaler]()
	jsonUnmarshaler = reflect.TypeFor[json.Unmarshaler]()
	textMarshaler   = reflect.TypeFor[encoding.TextMarshaler]()
	textUnmarshaler = reflect.TypeFor[encoding.TextUnmarshaler]()
)

// RunsMarshaler reports whether encoding value starts with a marshal method
// of its type's own code. A frozen value only wraps the value it holds.
func RunsMarshaler(value any) bool {
	t := reflect.TypeOf(value)
	if t == nil || t == rawMessageType || t.Implements(frozenUnmarsh) || reflect.PointerTo(t).Implements(frozenUnmarsh) {
		return false
	}
	return t.Implements(contextMarshal) || t.Implements(payloadMarshal) || t.Implements(jsonMarshaler) || t.Implements(textMarshaler)
}

// encodeNode returns the node of v.
func (e *encoder) encodeNode(v reflect.Value) (any, error) {
	if !v.IsValid() {
		return nil, nil
	}
	if v.Kind() == reflect.Interface {
		if v.IsNil() {
			return nil, nil
		}
		if v.Type() == errorType {
			return encodeError(v.Interface().(error))
		}
		return e.encodeNode(v.Elem())
	}
	if v.Kind() == reflect.Pointer && v.IsNil() {
		return nil, nil
	}
	t := v.Type()
	if t.Implements(contextMarshal) {
		replacement, err := v.Interface().(ContextMarshaler).MarshalPayloadContext(e.ctx)
		if err != nil {
			return nil, err
		}
		return e.encodeNode(reflect.ValueOf(replacement))
	}
	if t.Implements(payloadMarshal) {
		replacement, err := v.Interface().(Marshaler).MarshalPayload()
		if err != nil {
			return nil, err
		}
		return e.encodeNode(reflect.ValueOf(replacement))
	}
	switch t {
	case frozenType:
		return e.encodeFrozen(v.Interface().(FrozenValue))
	case reducedType:
		reduced := v.Interface().(Reduced)
		value, err := e.encodeNode(reflect.ValueOf(reduced.Value))
		if err != nil {
			return nil, err
		}
		return Typed{reduced.Type, value}, nil
	case timeType:
		return Typed{"Date", dateText(v.Interface().(time.Time))}, nil
	case bigIntType:
		value := v.Interface().(big.Int)
		return Typed{"BigInt", value.String()}, nil
	case urlType:
		value := v.Interface().(url.URL)
		return Typed{"URL", value.String()}, nil
	case headerType:
		var entries []any
		header := v.Interface().(http.Header)
		for _, name := range slices.Sorted(mapKeys(header)) {
			for _, value := range header[name] {
				entries = append(entries, []any{strings.ToLower(name), value})
			}
		}
		return Typed{"Headers", entries}, nil
	case rawMessageType:
		if v.Len() == 0 {
			return nil, nil
		}
		return JSONNode(v.Bytes())
	}
	if t.Kind() == reflect.Pointer && t.Elem().Kind() == reflect.Struct && (t.Elem() == bigIntType || t.Elem() == urlType || t.Elem() == timeType) {
		return e.encodeNode(v.Elem())
	}
	if t.Implements(jsonMarshaler) && t.Kind() != reflect.Interface {
		data, err := v.Interface().(json.Marshaler).MarshalJSON()
		if err != nil {
			return nil, err
		}
		return JSONNode(data)
	}
	if t.Implements(textMarshaler) {
		text, err := v.Interface().(encoding.TextMarshaler).MarshalText()
		if err != nil {
			return nil, err
		}
		return string(text), nil
	}
	switch t.Kind() {
	case reflect.Bool:
		return v.Bool(), nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		// An integer past maxSafeInteger is a BigInt.
		if n := v.Int(); n > maxSafeInteger || n < -maxSafeInteger {
			return Typed{"BigInt", strconv.FormatInt(n, 10)}, nil
		}
		return Number(strconv.FormatInt(v.Int(), 10)), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		if v.Uint() > maxSafeInteger {
			return Typed{"BigInt", strconv.FormatUint(v.Uint(), 10)}, nil
		}
		return Number(strconv.FormatUint(v.Uint(), 10)), nil
	case reflect.Float32, reflect.Float64:
		return floatNode(v.Float(), t.Bits()), nil
	case reflect.String:
		return v.String(), nil
	case reflect.Slice:
		if v.IsNil() {
			return nil, nil
		}
		return e.encodeShared(v, func() (any, error) {
			if t.Elem().Kind() == reflect.Uint8 && !t.Elem().Implements(payloadMarshal) {
				return Typed{"Uint8Array", encodeBase64(v.Bytes())}, nil
			}
			return e.encodeItems(v)
		})
	case reflect.Array:
		return e.encodeItems(v)
	case reflect.Map:
		if v.IsNil() {
			return nil, nil
		}
		return e.encodeShared(v, func() (any, error) { return e.encodeMap(v) })
	case reflect.Struct:
		return e.encodeStruct(v)
	case reflect.Pointer:
		return e.encodeShared(v, func() (any, error) { return e.encodeNode(v.Elem()) })
	}
	return nil, fmt.Errorf("workflow: encode payload: unsupported type %s", t)
}

// encodeShared returns the shared node of v, a pointer, map or slice,
// encoding it with encode the first time: wrapped in FrozenTag with its
// token when the native core handed it over with one.
func (e *encoder) encodeShared(v reflect.Value, encode func() (any, error)) (any, error) {
	key, ok := identityOf(v)
	if !ok {
		return encode()
	}
	if node, ok := e.values[key]; ok {
		if !node.done {
			return nil, fmt.Errorf("workflow: encode payload: cycle through %s", v.Type())
		}
		return node, nil
	}
	node := &shared{}
	e.values[key] = node
	value, err := encode()
	if err != nil {
		return nil, err
	}
	if token := e.identities.token(key); token != "" && e.marks {
		value = &frozen{token: token, value: value}
	}
	node.node, node.done = value, true
	return node, nil
}

// encodeFrozen returns the shared node of a frozen value: one per
// identity, and one per token.
func (e *encoder) encodeFrozen(value FrozenValue) (any, error) {
	token := ""
	if value.ID != nil {
		token = value.ID.Token
		if node, ok := e.frozen[value.ID]; ok {
			return node, nil
		}
	}
	if node, ok := e.tokens[token]; ok && token != "" {
		return node, nil
	}
	inner, err := e.encodeNode(reflect.ValueOf(value.Value))
	if err != nil {
		return nil, err
	}
	node := &shared{node: inner, done: true}
	if e.marks {
		node.node = &frozen{token: token, value: inner}
	}
	if value.ID != nil {
		e.frozen[value.ID] = node
	}
	if token != "" {
		e.tokens[token] = node
	}
	return node, nil
}

func (e *encoder) encodeItems(v reflect.Value) (any, error) {
	items := make([]any, v.Len())
	for i := range items {
		item, err := e.encodeNode(v.Index(i))
		if err != nil {
			return nil, err
		}
		items[i] = item
	}
	return items, nil
}

func mapKeys[V any](m map[string]V) func(func(string) bool) {
	return func(yield func(string) bool) {
		for key := range m {
			if !yield(key) {
				return
			}
		}
	}
}

func floatNode(f float64, bits int) any {
	switch {
	case math.IsNaN(f):
		return special(indexNaN)
	case math.IsInf(f, 1):
		return special(indexPosInf)
	case math.IsInf(f, -1):
		return special(indexNegInf)
	case f == 0 && math.Signbit(f):
		return special(indexNegZero)
	}
	data, _ := json.Marshal(f)
	if bits == 32 {
		data, _ = json.Marshal(float32(f))
	}
	return Number(data)
}

func encodeBase64(data []byte) string {
	if len(data) == 0 {
		return "."
	}
	return base64.StdEncoding.EncodeToString(data)
}

func decodeBase64(value string) ([]byte, error) {
	if value == "." || value == "" {
		return []byte{}, nil
	}
	data, err := base64.StdEncoding.DecodeString(value)
	if err != nil {
		data, err = base64.RawStdEncoding.DecodeString(strings.TrimRight(value, "="))
	}
	return data, err
}

func (e *encoder) encodeMap(v reflect.Value) (any, error) {
	keyType := v.Type().Key()
	type entry struct {
		key  reflect.Value
		text string
	}
	entries := make([]entry, 0, v.Len())
	stringKeys := keyType.Kind() == reflect.String
	for _, key := range v.MapKeys() {
		text := ""
		if stringKeys {
			text = key.String()
		} else {
			text = fmt.Sprint(key.Interface())
		}
		entries = append(entries, entry{key, text})
	}
	slices.SortFunc(entries, func(a, b entry) int {
		if !stringKeys && a.key.CanInt() && b.key.CanInt() {
			return cmpInt(a.key.Int(), b.key.Int())
		}
		return strings.Compare(a.text, b.text)
	})
	if stringKeys {
		object := &Object{}
		for _, item := range entries {
			value, err := e.encodeNode(v.MapIndex(item.key))
			if err != nil {
				return nil, err
			}
			object.Set(item.text, value)
		}
		return object, nil
	}
	pairs := make([]any, 0, len(entries))
	for _, item := range entries {
		key, err := e.encodeNode(item.key)
		if err != nil {
			return nil, err
		}
		value, err := e.encodeNode(v.MapIndex(item.key))
		if err != nil {
			return nil, err
		}
		pairs = append(pairs, []any{key, value})
	}
	return Typed{"Map", pairs}, nil
}

func cmpInt(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func (e *encoder) encodeStruct(v reflect.Value) (any, error) {
	object := &Object{}
	for _, field := range structFields(v.Type()) {
		value, ok := fieldByIndex(v, field.index)
		if !ok {
			continue
		}
		if field.omitEmpty && isEmptyValue(value) || field.omitZero && value.IsZero() {
			continue
		}
		node, err := e.encodeNode(value)
		if err != nil {
			return nil, err
		}
		if field.quoted {
			if number, ok := node.(Number); ok {
				node = string(number)
			} else if b, ok := node.(bool); ok {
				node = strconv.FormatBool(b)
			}
		}
		object.Set(field.name, node)
	}
	return object, nil
}

// dateText returns t as the SDK writes a Date: a year outside
// 0 to 9999 is written with its sign and six digits.
func dateText(t time.Time) string {
	t = t.UTC()
	rest := t.Format("-01-02T15:04:05.000Z")
	if year := t.Year(); year < 0 || year > 9999 {
		return fmt.Sprintf("%+07d", year) + rest
	}
	return t.Format("2006") + rest
}
