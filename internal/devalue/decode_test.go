package devalue

import (
	"bytes"
	"context"
	"errors"
	"math"
	"math/big"
	"math/rand/v2"
	"net/http"
	"net/url"
	"reflect"
	"testing"
	"time"
)

type record struct {
	Name   string            `json:"name"`
	Data   []byte            `json:"data"`
	At     time.Time         `json:"at"`
	Big    *big.Int          `json:"big"`
	Link   *url.URL          `json:"link"`
	Header http.Header       `json:"header"`
	Tags   map[string]string `json:"tags"`
	Scores map[int]float64   `json:"scores"`
	Skip   string            `json:"-"`
	Inner  `json:"inner"`
}

type Inner struct{ Value string }

func TestUnmarshalRoundTripsMappedTypes(t *testing.T) {
	link, _ := url.Parse("https://example.com/x")
	value := record{
		Name: "n", Data: []byte{0, 1}, At: time.Date(2024, 5, 6, 7, 8, 9, 0, time.UTC), Big: big.NewInt(-5), Link: link,
		Header: http.Header{"X-Test": {"a", "b"}}, Tags: map[string]string{"b": "2", "a": "1"},
		Scores: map[int]float64{2: 0.5, 1: 1}, Skip: "skipped", Inner: Inner{Value: "in"},
	}
	data, err := Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	var got record
	if err := Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	value.Skip = ""
	if got.Big.Cmp(value.Big) != 0 || got.Link.String() != link.String() || !got.At.Equal(value.At) {
		t.Fatalf("got %+v", got)
	}
	got.Big, value.Big, got.Link, value.Link, got.At, value.At = nil, nil, nil, nil, time.Time{}, time.Time{}
	if !reflect.DeepEqual(got, value) {
		t.Fatalf("got %+v, want %+v", got, value)
	}
}

func TestUnmarshalReadsSpecialsHolesAndSharedValues(t *testing.T) {
	var specials []float64
	if err := Unmarshal([]byte(`[[-3,-6,-4,-5,1],1]`), &specials); err != nil {
		t.Fatal(err)
	}
	if !math.IsNaN(specials[0]) || !math.Signbit(specials[1]) || !math.IsInf(specials[2], 1) || !math.IsInf(specials[3], -1) || specials[4] != 1 {
		t.Fatalf("specials = %v", specials)
	}
	var holes []*int
	if err := Unmarshal([]byte(`[[1,-2,2],1,3]`), &holes); err != nil || len(holes) != 3 || holes[1] != nil || *holes[2] != 3 {
		t.Fatalf("holes = %v err=%v", holes, err)
	}
	var shared []any
	if err := Unmarshal([]byte(`[[1,1,2],"a",{"k":1}]`), &shared); err != nil || !reflect.DeepEqual(shared, []any{"a", "a", map[string]any{"k": "a"}}) {
		t.Fatalf("shared = %v err=%v", shared, err)
	}
}

func TestUnmarshalDecodesIntoAny(t *testing.T) {
	var value any
	if err := Unmarshal([]byte(`[["Uint8Array",1],"AQID"]`), &value); err != nil || !bytes.Equal(value.([]byte), []byte{1, 2, 3}) {
		t.Fatalf("value = %#v err=%v", value, err)
	}
	if err := Unmarshal([]byte(`[["Request",1],"x"]`), &value); err != nil || !reflect.DeepEqual(value, Reduced{Type: "Request", Value: "x"}) {
		t.Fatalf("reduced = %#v err=%v", value, err)
	}
}

func TestUnmarshalRefusesNonPointersAndMismatches(t *testing.T) {
	var n int
	if err := Unmarshal([]byte(`[1]`), n); err == nil {
		t.Fatal("decoded into a non-pointer")
	}
	if err := Unmarshal([]byte(`["x"]`), &n); !errors.Is(err, ErrInvalid) {
		t.Fatalf("string into int: %v", err)
	}
}

type named interface{ Name() string }

type contextName struct{ name, ctxValue string }

func (n *contextName) Name() string { return n.name }

type contextKey struct{}

func (n *contextName) UnmarshalPayloadContext(ctx context.Context, decode func(any) error) error {
	n.ctxValue, _ = ctx.Value(contextKey{}).(string)
	return decode(&n.name)
}

func TestRegisteredInterfacesDecodeWithTheirCallersContext(t *testing.T) {
	RegisterInterface(reflect.TypeFor[named](), func() any { return new(contextName) })
	var holder struct{ A, B named }
	ctx := context.WithValue(context.Background(), contextKey{}, "caller")
	if err := UnmarshalContext(ctx, []byte(`[{"A":1,"B":2},"a",null]`), &holder); err != nil {
		t.Fatal(err)
	}
	a, ok := holder.A.(*contextName)
	if !ok || a.name != "a" || a.ctxValue != "caller" || holder.B != nil {
		t.Fatalf("holder = %#v", holder)
	}
	if err := Unmarshal([]byte(`[{"A":1},"a"]`), &holder); err != nil || holder.A.(*contextName).ctxValue != "" {
		t.Fatalf("holder without a context = %#v, %v", holder, err)
	}
}

// A shared node decodes as one Go value where the type allows it, and
// separate nodes as separate ones.
func TestUnmarshalSharesValues(t *testing.T) {
	var parts []*identityPart
	if err := Unmarshal([]byte(`[[1,1,3],{"n":2},1,{"n":2}]`), &parts); err != nil {
		t.Fatal(err)
	}
	if parts[0] != parts[1] || parts[0] == parts[2] {
		t.Fatalf("parts = %p %p %p", parts[0], parts[1], parts[2])
	}
	var lists [][]int
	if err := Unmarshal([]byte(`[[1,1],[2],1]`), &lists); err != nil {
		t.Fatal(err)
	}
	if &lists[0][0] != &lists[1][0] {
		t.Fatal("a shared array decodes as separate slices")
	}
}

// A shared node decodes into any as one map or slice, whatever it is read
// through, and separate nodes as separate ones.
func TestUnmarshalSharesValuesInAny(t *testing.T) {
	var value struct {
		List  []any
		Field any
		Typed map[string]any
	}
	text := `[{"List":1,"Field":2,"Typed":2},[2,3,4,4,6,8],{"n":5},["Frozen",2,"1.5"],["Map",7],1,{"n":5},[9],{"n":5},[5,2]]`
	if err := Unmarshal([]byte(text), &value); err != nil {
		t.Fatal(err)
	}
	pointer := func(value any) uintptr { return reflect.ValueOf(value).Pointer() }
	list := value.List
	if pointer(list[0]) != pointer(list[1]) || pointer(list[0]) != pointer(value.Field) || pointer(list[0]) != pointer(list[2].(map[any]any)[1.0]) {
		t.Error("a shared object decodes as separate maps")
	}
	if pointer(list[2]) != pointer(list[3]) {
		t.Error("a shared Map decodes as separate maps")
	}
	if pointer(list[0]) == pointer(list[4]) || pointer(list[4]) == pointer(list[5]) {
		t.Error("separate objects decode as one map")
	}
	if pointer(value.Field) == pointer(value.Typed) {
		t.Error("an any and a map[string]any hold one map")
	}
	var maps []map[int]map[string]int
	if err := Unmarshal([]byte(`[[1,1],["Map",2],[3],[4,5],1,{"n":4}]`), &maps); err != nil {
		t.Fatal(err)
	}
	if pointer(maps[0]) != pointer(maps[1]) {
		t.Error("a shared Map decodes as separate typed maps")
	}
	// Values of a shared object decoded into two structs are shared too.
	var structs []struct{ V any }
	if err := Unmarshal([]byte(`[[1,1],{"V":2},{"n":3},4]`), &structs); err != nil {
		t.Fatal(err)
	}
	if pointer(structs[0].V) != pointer(structs[1].V) {
		t.Error("a value of a shared object decodes as separate maps")
	}
	// The value of a Map is separate from an array of the same entries.
	var mixed []any
	if err := Unmarshal([]byte(`[[1,2],["Map",2],[3],[4,4],1]`), &mixed); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(mixed, []any{map[any]any{1.0: 1.0}, []any{[]any{1.0, 1.0}}}) {
		t.Errorf("mixed = %v", mixed)
	}
}

// Generated by devalue's stringify, with the Workflow SDK's Map reducer:
// const list = [1, 2], map = new Map([['k', list]]);
// stringify([list, list, {a: list, b: map}, map]).
func TestUnmarshalAnyKeepsTheTextOfSharedValues(t *testing.T) {
	text := `[[1,1,4,5],[2,3],1,2,{"a":1,"b":5},["Map",6],[7],[8,1],"k"]`
	var value any
	if err := Unmarshal([]byte(text), &value); err != nil {
		t.Fatal(err)
	}
	if got, err := Marshal(value); err != nil || string(got) != text {
		t.Fatalf("written again = %s, %v, want %s", got, err, text)
	}
}

// Values that share their parts, some of them 2^60 values when copied, are
// written again as the text they were read from, and hold the same values.
func TestUnmarshalAnyKeepsRandomSharing(t *testing.T) {
	random := rand.New(rand.NewPCG(1, 2))
	for round := range 2000 {
		// Rounds from 1000 on are too large to compare copied out.
		deep, size := round >= 1000, 8
		if deep {
			size = 60
		}
		values := []any{"a", 1.5, nil, true}
		for range size {
			pick := func() any {
				if deep {
					return values[len(values)-1]
				}
				return values[random.IntN(len(values))]
			}
			var value any = []any{pick(), pick()}
			switch random.IntN(3) {
			case 0:
				value = map[string]any{"x": pick(), "y": pick()}
			case 1:
				value = map[any]any{1.0: pick(), 2.0: pick()}
			}
			values = append(values, value)
		}
		text, err := Marshal(values)
		if err != nil {
			t.Fatal(err)
		}
		var decoded any
		if err := Unmarshal(text, &decoded); err != nil {
			t.Fatal(err)
		}
		again, err := Marshal(decoded)
		if err != nil || !bytes.Equal(again, text) {
			t.Fatalf("written again = %s, %v, want %s", again, err, text)
		}
		if !deep && !reflect.DeepEqual(decoded, any(values)) {
			t.Fatalf("decoded = %v, want %v", decoded, values)
		}
	}
}

// A node that fails to decode fails wherever it recurs.
func TestUnmarshalAnyReportsAnErrorInASharedValue(t *testing.T) {
	var value any
	if err := Unmarshal([]byte(`[[1,1],[2],["Date",3],"x"]`), &value); !errors.Is(err, ErrInvalid) {
		t.Fatalf("err = %v", err)
	}
	if err := Unmarshal([]byte(`[[1,1],[0]]`), &value); !errors.Is(err, ErrInvalid) {
		t.Fatalf("cycle: %v", err)
	}
}
