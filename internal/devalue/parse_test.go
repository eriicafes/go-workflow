package devalue

import (
	"errors"
	"testing"
)

func TestParseRefusesMalformedText(t *testing.T) {
	for _, text := range []string{``, `{`, `[`, `[[5]]`, `[["Date"]]`, `-99`} {
		var value any
		if err := Unmarshal([]byte(text), &value); !errors.Is(err, ErrInvalid) {
			t.Errorf("Unmarshal(%q) err = %v", text, err)
		}
	}
}

func TestSparseArraysHoldUpToAMillionHoles(t *testing.T) {
	var items []any
	if err := Unmarshal([]byte(`[[-7,1000000,999999,1],"last"]`), &items); err != nil || len(items) != 1_000_000 || items[999_999] != "last" {
		t.Fatalf("read %d items: %v", len(items), err)
	}
	// Together, however many arrays hold them.
	for _, text := range []string{`[[-7,16000000]]`, `[[1,2],[-7,600000],[-7,600000]]`} {
		var value any
		if err := Unmarshal([]byte(text), &value); !errors.Is(err, ErrInvalid) {
			t.Errorf("Unmarshal(%s) err = %v", text, err)
		}
	}
}
