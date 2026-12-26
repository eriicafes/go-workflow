package devalue

import (
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/internal/sdkerror"
)

// failure holds an error where its static type is error, which is where
// errors are recorded as Errors.
type failure struct{ Err error }

func TestErrorsAreRecordedWithSDKError(t *testing.T) {
	data, err := Marshal(failure{errors.New("nope")})
	if err != nil || string(data) != `[{"Err":1},["Error",2],{"message":3,"stack":-1},"nope"]` {
		t.Fatalf("Marshal = %s err=%v", data, err)
	}
	var got failure
	if err := Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	recorded, ok := got.Err.(*sdkerror.Error)
	if !ok || recorded.Name != "" || recorded.Error() != "nope" {
		t.Fatalf("Unmarshal = %#v", got.Err)
	}
}

func TestErrorsKeepTheirCauses(t *testing.T) {
	inner := errors.New("inner")
	data, err := MarshalError(errors.Join(errors.New("outer"), inner))
	if err != nil {
		t.Fatal(err)
	}
	var got error
	if err := Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(got, inner) || got.Error() != "outer\ninner" {
		t.Fatalf("Unmarshal = %v", got)
	}
}

func TestIntegersPastTheSafeRangeAreBigInts(t *testing.T) {
	type counts struct {
		Small int64
		Large int64
		Huge  uint64
	}
	in := counts{Small: 1<<53 - 1, Large: -(1<<53 + 1), Huge: 1<<64 - 1}
	data, err := Marshal(in)
	if err != nil || string(data) != `[{"Small":1,"Large":2,"Huge":4},9007199254740991,["BigInt",3],"-9007199254740993",["BigInt",5],"18446744073709551615"]` {
		t.Fatalf("Marshal = %s err=%v", data, err)
	}
	var out counts
	if err := Unmarshal(data, &out); err != nil || out != in {
		t.Fatalf("Unmarshal = %+v err=%v", out, err)
	}
}

// sdkValues returns the values the Workflow SDK's serializer writes, by name,
// as testdata/generate.mjs records them.
func sdkValues(t *testing.T) map[string]string {
	t.Helper()
	data, err := os.ReadFile("testdata/sdk.json")
	if err != nil {
		t.Fatal(err)
	}
	var values map[string]string
	if err := json.Unmarshal(data, &values); err != nil {
		t.Fatal(err)
	}
	return values
}

// Every value the SDK writes is read and written back as the SDK wrote it.
func TestSDKValuesAreWrittenBackAsRead(t *testing.T) {
	for name, text := range sdkValues(t) {
		node, err := parse([]byte(text))
		if err != nil {
			t.Errorf("%s: parse: %v", name, err)
			continue
		}
		if got := string(writeNode(node)); got != text {
			t.Errorf("%s: written as\n%s\nwant\n%s", name, got, text)
		}
	}
}

// written asserts that the SDK's text for name decodes into a T that is
// encoded as the same text.
func written[T any](t *testing.T, values map[string]string, name string) {
	t.Helper()
	text := values[name]
	var value T
	if err := Unmarshal([]byte(text), &value); err != nil {
		t.Errorf("%s: Unmarshal into %T: %v", name, value, err)
		return
	}
	data, err := Marshal(value)
	if err != nil {
		t.Errorf("%s: Marshal: %v", name, err)
		return
	}
	if string(data) != text {
		t.Errorf("%s: %T written as\n%s\nwant\n%s", name, value, data, text)
	}
}

// read asserts that the SDK's text for name decodes into want's type as
// want.
func read[T any](t *testing.T, values map[string]string, name string, want T) {
	t.Helper()
	var got T
	if err := Unmarshal([]byte(values[name]), &got); err != nil {
		t.Errorf("%s: Unmarshal into %T: %v", name, got, err)
		return
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s: read as %#v, want %#v", name, got, want)
	}
}

// The Go types devalue maps JavaScript types onto are written as the SDK
// writes those types, and read from them.
func TestGoTypesAreWrittenAsTheSDKWritesTheirJavaScriptTypes(t *testing.T) {
	values := sdkValues(t)
	for _, name := range []string{"date", "dateEpoch", "dateBeforeEpoch", "dateFarFuture", "dateNegativeYear"} {
		written[time.Time](t, values, name)
	}
	read(t, values, "date", time.Date(2024, 1, 2, 3, 4, 5, 678e6, time.UTC))
	for _, name := range []string{"uint8Array", "uint8ArrayEmpty"} {
		written[[]byte](t, values, name)
	}
	read(t, values, "uint8Array", []byte{1, 2, 3, 250, 255, 0, 128, 64})
	read(t, values, "arrayBuffer", []byte{1, 2, 3, 250, 255, 0, 128, 64})
	for _, name := range []string{"bigInt", "bigIntNegative"} {
		written[*big.Int](t, values, name)
	}
	written[*url.URL](t, values, "url")
	for _, name := range []string{"headers", "headersEmpty"} {
		written[http.Header](t, values, name)
	}
	read(t, values, "headers", http.Header{"Content-Type": {"text/plain"}, "X-A": {"1, 2"}})
	read(t, values, "set", []any{"a", 1.0, "b"})
	read(t, values, "setEmpty", []any{})
	read(t, values, "map", map[any]any{"k": 1.0, 2.0: "v"})
	read(t, values, "mapStringKeys", map[string]float64{"a": 1})
	read(t, values, "mixed", struct {
		When time.Time `json:"when"`
		Tags []string  `json:"tags"`
		Link *url.URL  `json:"link"`
		N    *big.Int  `json:"n"`
	}{time.Unix(1, 0).UTC(), []string{"x"}, &url.URL{Scheme: "https", Host: "a.example", Path: "/"}, big.NewInt(1)})
}

// Errors the SDK writes are read as errors and written back as the SDK
// wrote them.
func TestSDKErrorsAreWrittenBackAsRead(t *testing.T) {
	values := sdkValues(t)
	for _, name := range []string{
		"error", "errorNamed", "errorCause", "errorNoStack",
		"typeError", "rangeError", "referenceError", "syntaxError", "evalError", "uriError",
		"aggregateError", "fatalError", "retryableError", "hookConflictError", "lockFailedError", "domException",
	} {
		text := values[name]
		var err error
		if decodeErr := Unmarshal([]byte(text), &err); decodeErr != nil || err == nil {
			t.Errorf("%s: Unmarshal = %v, %v", name, err, decodeErr)
			continue
		}
		data, encodeErr := MarshalError(err)
		if encodeErr != nil {
			t.Errorf("%s: MarshalError: %v", name, encodeErr)
			continue
		}
		if string(data) != text {
			t.Errorf("%s: written as\n%s\nwant\n%s", name, data, text)
		}
	}
}
