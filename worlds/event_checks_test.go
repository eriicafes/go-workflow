package worlds

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

func TestCheckAttributesMatchesTheSDKLimits(t *testing.T) {
	many := map[string]string{}
	for index := range MaxAttributesPerRun + 1 {
		many[fmt.Sprint(index)] = "v"
	}
	// Keys count UTF-16 code units: an astral rune is two.
	astral := strings.Repeat("😀", MaxAttributeKeyLength/2)
	for _, test := range []struct {
		attributes    map[string]string
		allowReserved bool
		valid         bool
	}{
		{map[string]string{astral: "v"}, false, true},
		{map[string]string{astral + "x": "v"}, false, false},
		{map[string]string{"$parentRunId": "v"}, true, true},
		{map[string]string{"$parentRunId": "v"}, false, false},
		{many, false, false},
	} {
		err := CheckAttributes(test.attributes, test.allowReserved)
		if (err == nil) != test.valid || (err != nil && !errors.Is(err, ErrAttributeInvalid)) {
			t.Errorf("CheckAttributes(%d attributes, %t) = %v, want valid %t", len(test.attributes), test.allowReserved, err, test.valid)
		}
	}
}

func TestCheckAttributeChangesUsesTheSDKMessages(t *testing.T) {
	value := func(s string) *string { return &s }
	overCap := make([]AttributeChange, MaxAttributesPerRun+1)
	for index := range overCap {
		overCap[index] = AttributeChange{Key: fmt.Sprint("k", index), Value: value("v")}
	}
	for _, test := range []struct {
		changes []AttributeChange
		message string
	}{
		{[]AttributeChange{{Key: "$system", Value: value("x")}}, `Attribute key "$system" starts with reserved prefix "$" — that namespace is reserved for framework/library code. Set { allowReservedAttributes: true } only if your caller is framework-level.`},
		{[]AttributeChange{{Key: "", Value: value("v")}}, "Attribute key must not be empty"},
		{[]AttributeChange{{Key: strings.Repeat("<", 257), Value: value("v")}}, `Attribute key length 257 exceeds limit 256: "` + strings.Repeat("<", 32) + "\"\u2026"},
		{[]AttributeChange{{Key: "note", Value: value(strings.Repeat("é", 200))}}, "Attribute value byte length 400 exceeds limit 256"},
		{[]AttributeChange{{Key: "a", Value: value("1")}, {Key: "a", Value: nil}}, `Attribute key "a" appears more than once in the same batch`},
		{overCap, "Run attribute count would exceed limit 64 (post-merge 65)"},
	} {
		err := CheckAttributeChanges(nil, test.changes, false)
		if err == nil || err.Error() != test.message || !errors.Is(err, ErrAttributeInvalid) {
			t.Errorf("CheckAttributeChanges = %v, want %q matching ErrAttributeInvalid", err, test.message)
		}
	}
}

func TestCheckAttrSetRefusesDataOverTheLimit(t *testing.T) {
	var changes []protocol.AttributeChange
	for index := range 40 {
		value := strings.Repeat("v", MaxAttributeValueBytes)
		changes = append(changes, protocol.AttributeChange{Key: fmt.Sprintf("key-%d", index), Value: &value})
	}
	data, err := protocol.Marshal(protocol.AttrSetData{Changes: changes})
	if err != nil || len(data) <= MaxAttrSetDataBytes {
		t.Fatalf("attr_set data is %d bytes, %v", len(data), err)
	}
	if err := CheckAttrSet(nil, data); !errors.Is(err, ErrAttributeInvalid) {
		t.Fatalf("CheckAttrSet over the limit = %v", err)
	}
	if data, _ = protocol.Marshal(protocol.AttrSetData{Changes: changes[:8]}); CheckAttrSet(nil, data) != nil {
		t.Fatalf("CheckAttrSet within the limit = %v", CheckAttrSet(nil, data))
	}
}

func TestAttrSetDataSizeCountsMarkupAsWritten(t *testing.T) {
	value := "<a&b>"
	data, err := protocol.Marshal(protocol.AttrSetData{Changes: []protocol.AttributeChange{{Key: "k", Value: &value}}})
	if err != nil {
		t.Fatal(err)
	}
	// The JSON counted writes <, & and > as themselves.
	text := `{"changes":[{"key":"k","value":"<a&b>"}],"writer":{"type":""}}`
	if AttrSetDataSize(data) != len(text) {
		t.Fatalf("attr_set data is %d bytes, want %d", AttrSetDataSize(data), len(text))
	}
}

func TestCheckAttributeChangesCountsOnlySets(t *testing.T) {
	var removals []AttributeChange
	for index := range MaxAttributesPerRun + 1 {
		removals = append(removals, AttributeChange{Key: fmt.Sprintf("key-%d", index)})
	}
	if err := CheckAttributeChanges(nil, removals, false); err != nil {
		t.Fatalf("removals of unknown keys = %v", err)
	}
}
