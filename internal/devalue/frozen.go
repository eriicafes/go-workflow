package devalue

import (
	"context"
	"reflect"
	"sync"
)

// FrozenTag is the devalue type a frozen value is wrapped in for the
// native core: ["Frozen", value], or ["Frozen", value, token] for a value
// the core handed over with that token.
const FrozenTag = "Frozen"

// FrozenID is the identity of a frozen value: copies of the value share
// it, and a value frozen anew has a new one. Token is the token the native
// core handed the value over with, when it was decoded with one.
type FrozenID struct {
	Token string
}

// FrozenValue is a frozen value to encode: Value, with the identity ID.
// Frozen values of one ID, or of one token, are encoded once wherever they
// recur. Encoded with WithFrozenMarks, a frozen value is wrapped in
// FrozenTag with its token; otherwise it is encoded as Value.
type FrozenValue struct {
	ID    *FrozenID
	Value any
}

// FrozenUnmarshaler is implemented by a frozen value's type, to decode a
// value the native core handed over as ["Frozen", value, token]:
// UnmarshalFrozen calls decode with a pointer to decode the value into.
type FrozenUnmarshaler interface {
	UnmarshalFrozen(token string, decode func(any) error) error
}

type marksFrozenKey struct{}

// WithFrozenMarks returns ctx for encoding a step's arguments or result:
// the frozen values encoded with it are wrapped in FrozenTag, so the native
// core stores them as state references.
func WithFrozenMarks(ctx context.Context) context.Context {
	return context.WithValue(ctx, marksFrozenKey{}, true)
}

// MarksFrozen reports whether values encoded with ctx wrap frozen values
// in FrozenTag.
func MarksFrozen(ctx context.Context) bool {
	marks, _ := ctx.Value(marksFrozenKey{}).(bool)
	return marks
}

// Identities holds the tokens the native core handed over with the
// pointers, maps and slices decoded with it, the identity they stand for
// in the core's state, as a JavaScript object's identity names it. Values
// encoded with it, with WithFrozenMarks, are wrapped in FrozenTag with
// their token, so the core knows them for the objects they were read as.
// It keeps the values it holds tokens of, so their addresses are not
// reused; one serves a workflow's execution, or a step's attempt.
type Identities struct {
	mu     sync.Mutex
	tokens map[identityKey]string
	keep   []any
}

// NewIdentities returns an empty Identities.
func NewIdentities() *Identities {
	return &Identities{tokens: map[identityKey]string{}}
}

type identitiesKey struct{}

// WithIdentities returns ctx for decoding values whose identities
// identities records, and for encoding values with their tokens.
func WithIdentities(ctx context.Context, identities *Identities) context.Context {
	return context.WithValue(ctx, identitiesKey{}, identities)
}

func identitiesOf(ctx context.Context) *Identities {
	if ctx == nil {
		return nil
	}
	identities, _ := ctx.Value(identitiesKey{}).(*Identities)
	return identities
}

// identityKey is a Go value's identity: a pointer or map by its type and
// address, and a slice by its type, the address of its first item and its
// length, so slices of one backing array with the same length are one
// value. Other values have none.
type identityKey struct {
	t      reflect.Type
	ptr    uintptr
	length int
}

func identityOf(v reflect.Value) (identityKey, bool) {
	switch v.Kind() {
	case reflect.Pointer, reflect.Map:
		if v.IsNil() {
			return identityKey{}, false
		}
		return identityKey{t: v.Type(), ptr: v.Pointer()}, true
	case reflect.Slice:
		if v.Len() == 0 {
			return identityKey{}, false
		}
		return identityKey{t: v.Type(), ptr: v.Pointer(), length: v.Len()}, true
	}
	return identityKey{}, false
}

func (i *Identities) add(v reflect.Value, token string) {
	key, ok := identityOf(v)
	if i == nil || !ok || token == "" || !v.CanInterface() {
		return
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	if _, known := i.tokens[key]; !known {
		i.keep = append(i.keep, v.Interface())
	}
	i.tokens[key] = token
}

func (i *Identities) token(key identityKey) string {
	if i == nil {
		return ""
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.tokens[key]
}
