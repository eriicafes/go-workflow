package postgresworld

import (
	"context"
	"encoding/hex"
	"errors"
	"reflect"
	"testing"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// TestColumnsAreWrittenAsCborXDoes checks the bytes of a column of each kind
// of value, and that they read back as what they were.
func TestColumnsAreWrittenAsCborXDoes(t *testing.T) {
	for name, test := range map[string]struct {
		value any
		want  string
	}{
		"a payload is a Uint8Array":        {map[string]any{"a": []byte{1, 2}}, "b900016161d840420102"},
		"text, booleans and null":          {[]any{"é", true, nil}, "8362c3a9f5f6"},
		"integers of 32 bits":              {[]any{uint64(4294967295), int64(-1)}, "821affffffff20"},
		"integers past 32 bits are floats": {[]any{uint64(4294967296), int64(-4294967297)}, "82fb41f0000000000000fbc1f0000000100000"},
		"a fraction":                       {[]any{1.5}, "81fb3ff8000000000000"},
		"an empty map":                     {map[string]any{}, "b90000"},
	} {
		column, err := encodeColumn(test.value)
		if err != nil || hex.EncodeToString(column) != test.want {
			t.Errorf("%s = %x, %v, want %s", name, column, err, test.want)
			continue
		}
		var got any
		if err := decodeColumn(column, &got); err != nil || !reflect.DeepEqual(got, test.value) {
			t.Errorf("%s reads back as %#v, %v", name, got, err)
		}
	}
	for ms, want := range map[protocol.Timestamp]string{
		1700000000000: "c11a6553f100",
		5000:          "c11a00000005",
		1700000000250: "c1fb41d954fc40100000",
	} {
		column, err := encodeColumn(protocol.WaitCreatedData{ResumeAt: ms})
		if err != nil || hex.EncodeToString(column) != "b90001"+"68"+hex.EncodeToString([]byte("resumeAt"))+want {
			t.Errorf("a time = %x, %v, want %s", column, err, want)
		}
		var got protocol.WaitCreatedData
		if err := decodeColumn(column, &got); err != nil || got.ResumeAt != ms {
			t.Errorf("time %d reads back as %d, %v", ms, got.ResumeAt, err)
		}
	}
	for _, payload := range [][]byte{nil, {}, []byte("devl[1]")} {
		if got, err := decodePayload(encodePayload(payload)); err != nil || !reflect.DeepEqual(got, payload) {
			t.Errorf("payload %v reads back as %v, %v", payload, got, err)
		}
	}
	for _, column := range []string{"d840", "4301", "9f01", "b900016161", "5f"} {
		data, _ := hex.DecodeString(column)
		if got, err := decodeCBOR(data); err == nil {
			t.Errorf("malformed column %s reads as %x", column, got)
		}
	}
}

// TestRepeatedAttrSetIsRefused checks a step's attr_set is written once for
// its correlation ID.
func TestRepeatedAttrSetIsRefused(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	runID := startRun(t, world, "")
	set := worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeAttrSet, CorrelationID: "attr_1", Data: marshalData(protocol.AttrSetData{
		Changes: []protocol.AttributeChange{{Key: "a", Value: new("1")}}, Writer: protocol.AttributeWriter{Type: worlds.AttributeWriterStep, StepID: new(protocol.StepID("step_1")), Attempt: new(uint32(1))},
	})}}
	if _, err := world.EventsCreate(context.Background(), set); err != nil {
		t.Fatal(err)
	}
	if _, err := world.EventsCreate(context.Background(), set); !errors.Is(err, worlds.ErrEntityConflict) {
		t.Fatalf("repeated attr_set = %v, want an entity conflict", err)
	}
}
