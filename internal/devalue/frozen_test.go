package devalue

import (
	"context"
	"testing"
)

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
