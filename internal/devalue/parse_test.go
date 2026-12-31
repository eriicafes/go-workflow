package devalue

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestParseRefusesMalformedText(t *testing.T) {
	for _, text := range []string{``, `{`, `[`, `[[5]]`, `[["Date"]]`, `-99`} {
		var value any
		if err := Unmarshal([]byte(text), &value); !errors.Is(err, ErrInvalid) {
			t.Errorf("Unmarshal(%q) err = %v", text, err)
		}
	}
}

func TestSparseArraysAreLimited(t *testing.T) {
	var items []any
	if err := Unmarshal([]byte(`[[-7,100000,99999,1],"last"]`), &items); err != nil || len(items) != 100_000 || items[99_999] != "last" {
		t.Fatalf("read %d items: %v", len(items), err)
	}
	// Together, however many arrays hold them.
	many := "[[1,2,3,4,5,6,7,8,9,10,11]" + strings.Repeat(",[-7,100000]", 11) + "]"
	for _, text := range []string{`[[-7,100001]]`, many} {
		var value any
		if err := Unmarshal([]byte(text), &value); !errors.Is(err, ErrInvalid) {
			t.Errorf("Unmarshal(%s) err = %v", text, err)
		}
	}
}

// Each array holds the next twice, so a value that is not shared wherever it
// recurs doubles with every level.
func TestSharedValuesReadOnceIntoAny(t *testing.T) {
	const levels = 64
	text := "["
	for level := 1; level <= levels; level++ {
		text += fmt.Sprintf("[%d,%d],", level, level)
	}
	var value any
	done := make(chan error, 1)
	go func() { done <- Unmarshal([]byte(text+`"leaf"]`), &value) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the shared values were read again wherever they recur")
	}
	for range levels {
		value = value.([]any)[1]
	}
	if value != "leaf" {
		t.Fatalf("read %v", value)
	}
}
