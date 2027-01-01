package devalue

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
)

// bigID marshals itself as JSON holding a 64-bit integer.
type bigID struct{ N uint64 }

func (b bigID) MarshalJSON() ([]byte, error) { return fmt.Appendf(nil, `{"n":%d}`, b.N), nil }

func (b *bigID) UnmarshalJSON(data []byte) error {
	var value struct{ N uint64 }
	err := json.Unmarshal(data, &value)
	b.N = value.N
	return err
}

func TestJSONKeepsNumbersAndKeyOrder(t *testing.T) {
	type record struct {
		Raw json.RawMessage `json:"raw"`
		ID  bigID           `json:"id"`
	}
	raw := `{"z":12345678901234567890,"a":[1.50,-0,1e400],"m":{"b":null,"a":"x"}}`
	data, err := Marshal(record{Raw: json.RawMessage(raw), ID: bigID{N: math.MaxUint64}})
	if err != nil {
		t.Fatal(err)
	}
	var got record
	if err := Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if string(got.Raw) != raw || got.ID.N != math.MaxUint64 {
		t.Fatalf("raw = %s, id = %d", got.Raw, got.ID.N)
	}
}

func TestNodeJSONRoundTripsJSONNode(t *testing.T) {
	text := `{"b":[1,2.50,"x",true,null],"a":{}}`
	node, err := JSONNode([]byte(text))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := newDecoder(nil, len(text), false).nodeJSON(node); err != nil || string(got) != text {
		t.Fatalf("nodeJSON = %s err=%v", got, err)
	}
}

// JSON holds a shared value wherever it recurs, so one that would be far
// larger than its text is refused, whatever reads it.
func TestJSONOfSharedValuesIsLimited(t *testing.T) {
	// Each array holds the next twice.
	var levels strings.Builder
	for level := 2; level <= 27; level++ {
		fmt.Fprintf(&levels, "[%d,%d],", level, level)
	}
	doubled := levels.String() + `"leaf"]`
	var raw json.RawMessage
	var set struct {
		Raw json.RawMessage `json:"raw"`
	}
	var id bigID
	repeated := "[[" + strings.Repeat("1,", 999) + `1],"` + strings.Repeat("a", 1<<20) + `"]`
	for text, target := range map[string]any{
		"[[1,1]," + doubled:     &raw,
		`[{"raw":1},` + doubled: &set,
		`[{"n":1},` + doubled:   &id,
		`[["Set",1],` + doubled: &raw,
		repeated:                &raw,
	} {
		if err := Unmarshal([]byte(text), target); !errors.Is(err, ErrInvalid) {
			t.Errorf("Unmarshal(%.40s) err = %v", text, err)
		}
	}
	if err := Unmarshal([]byte("[["+strings.Repeat("1,", 9_999)+`1],{"a":2},"b"]`), &raw); err != nil || len(raw) != 100_001 {
		t.Errorf("read %d bytes: %v", len(raw), err)
	}
}
