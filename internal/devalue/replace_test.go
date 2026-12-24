package devalue

import (
	"context"
	"testing"
)

func TestReplaceReducedReplacesValuesOfItsTypes(t *testing.T) {
	// Both fields share one ReadableStream, and the Date is kept.
	text := `[{"a":1,"b":1,"at":4},["ReadableStream",2],{"name":3},"strm_a",["Date","2026-01-01T00:00:00.000Z"]]`
	type named struct {
		Name string `json:"name"`
	}
	calls := 0
	replaced, err := ReplaceReduced(context.Background(), []byte(text), []string{"ReadableStream"}, func(value Reduced) (any, bool, error) {
		calls++
		fields, _ := value.Value.(map[string]any)
		return Reduced{Type: value.Type, Value: named{Name: fields["name"].(string) + "_copy"}}, true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := `[{"a":1,"b":1,"at":4},["ReadableStream",6],{"name":3},"strm_a",["Date","2026-01-01T00:00:00.000Z"],null,{"name":7},"strm_a_copy"]`
	if calls != 1 || string(replaced) != want {
		t.Fatalf("replaced %d values: %s", calls, replaced)
	}
	var decoded struct{ A, B any }
	if err := Unmarshal(replaced, &decoded); err != nil {
		t.Fatal(err)
	}
	// A value left as it is keeps its text.
	kept, err := ReplaceReduced(context.Background(), []byte(text), []string{"ReadableStream"}, func(Reduced) (any, bool, error) { return nil, false, nil })
	if err != nil || string(kept) != text {
		t.Fatalf("kept = %s, %v", kept, err)
	}
	if root, err := ReplaceReduced(context.Background(), []byte("-1"), nil, nil); err != nil || string(root) != "-1" {
		t.Fatalf("undefined = %s, %v", root, err)
	}
}
