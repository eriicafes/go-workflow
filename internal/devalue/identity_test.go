package devalue

import (
	"context"
	"testing"
)

type identityPart struct {
	N int `json:"n"`
}

// Within one payload a pointer, map or slice is written once wherever it
// recurs, as devalue writes an object, and separate equal ones apart.
func TestMarshalWritesSharedValuesOnce(t *testing.T) {
	part := &identityPart{N: 1}
	items := []int{1}
	byKey := map[string]int{"a": 1}
	for _, test := range []struct {
		value any
		want  string
	}{
		{[]*identityPart{part, part}, `[[1,1],{"n":2},1]`},
		{[]*identityPart{part, {N: 1}}, `[[1,3],{"n":2},1,{"n":2}]`},
		{[][]int{items, items, items[:0]}, `[[1,1,3],[2],1,[]]`},
		{[]map[string]int{byKey, byKey, {"a": 1}}, `[[1,1,3],{"a":2},1,{"a":2}]`},
	} {
		got, err := Marshal(test.value)
		if err != nil || string(got) != test.want {
			t.Errorf("Marshal(%#v) = %s err=%v, want %s", test.value, got, err, test.want)
		}
	}
	cycle := &struct{ Next any }{}
	cycle.Next = cycle
	if _, err := Marshal(cycle); err == nil {
		t.Error("a cycle encodes")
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

type identityFrozen struct {
	token string
	value identityPart
}

func (f *identityFrozen) UnmarshalFrozen(token string, decode func(any) error) error {
	f.token = token
	return decode(&f.value)
}

func (f identityFrozen) MarshalPayload() (any, error) {
	return FrozenValue{ID: &FrozenID{Token: f.token}, Value: f.value}, nil
}

// The values the native core hands over with a token are written with it
// when they are passed on, and only with frozen marks.
func TestIdentitiesKeepTheCoresTokens(t *testing.T) {
	identities := NewIdentities()
	ctx := WithIdentities(context.Background(), identities)
	var parts []*identityPart
	text := `[[1,1,4],["Frozen",2,"1.5"],{"n":3},1,["Frozen",2]]`
	if err := UnmarshalContext(ctx, []byte(text), &parts); err != nil {
		t.Fatal(err)
	}
	if parts[0] != parts[1] || parts[0] == parts[2] {
		t.Fatalf("parts = %p %p %p", parts[0], parts[1], parts[2])
	}
	value := []*identityPart{parts[2], parts[0], {N: 1}}
	marked, err := MarshalContext(WithFrozenMarks(ctx), value)
	if want := `[[1,3,5],{"n":2},1,["Frozen",4,"1.5"],{"n":2},{"n":2}]`; err != nil || string(marked) != want {
		t.Fatalf("marked = %s, %v, want %s", marked, err, want)
	}
	plain, err := MarshalContext(ctx, value)
	if want := `[[1,3,4],{"n":2},1,{"n":2},{"n":2}]`; err != nil || string(plain) != want {
		t.Fatalf("plain = %s, %v, want %s", plain, err, want)
	}
	var frozen []identityFrozen
	if err := UnmarshalContext(ctx, []byte(text), &frozen); err != nil {
		t.Fatal(err)
	}
	if frozen[0].token != "1.5" || frozen[2].token != "" {
		t.Fatalf("tokens = %q %q", frozen[0].token, frozen[2].token)
	}
	written, err := MarshalContext(WithFrozenMarks(context.Background()), frozen)
	if want := `[[1,1,4],["Frozen",2,"1.5"],{"n":3},1,["Frozen",5],{"n":3}]`; err != nil || string(written) != want {
		t.Fatalf("written = %s, %v, want %s", written, err, want)
	}
}
