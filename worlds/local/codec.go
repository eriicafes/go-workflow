package localworld

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	"github.com/fxamacker/cbor/v2"
)

// Entities and events are stored as the Workflow SDK's world-local stores
// them: JSON documents, with each time as {"__type":"Date","value":"<ISO
// 8601>"} and each byte string as {"__type":"Uint8Array","data":"<base64>"}.
// A document is converted to and from the CBOR of the protocol's types,
// whose fields have the same names, except an event's data, which a
// document names eventData. Fields keep their order, so an event's Data is
// read back as the core wrote it.

// The CBOR major types the core writes.
const (
	cborUint = iota
	cborNegative
	cborBytes
	cborText
	cborArray
	cborMap
	cborTag
	cborSimple
)

// cborBreak ends an array or map of unknown length.
const cborBreak = 0xff

var errDocument = errors.New("workflow/local: malformed document")

// encodeDocument returns the document of value, one of the protocol's
// types.
func encodeDocument(value interface{ MarshalCBOR() ([]byte, error) }) ([]byte, error) {
	data, err := value.MarshalCBOR()
	if err != nil {
		return nil, err
	}
	doc, _, err := appendJSON(nil, data)
	return doc, err
}

// decodeDocument reads a document into value, one of the protocol's types.
func decodeDocument(doc []byte, value interface{ UnmarshalCBOR([]byte) error }) error {
	reader := documentReader{Decoder: json.NewDecoder(bytes.NewReader(doc))}
	reader.UseNumber()
	data, err := reader.appendCBOR(nil)
	if err != nil {
		return err
	}
	return value.UnmarshalCBOR(data)
}

func encodeRun(run worlds.Run) ([]byte, error)    { return encodeDocument(runtime.FromRun(run)) }
func encodeStep(step worlds.Step) ([]byte, error) { return encodeDocument(runtime.FromStep(step)) }
func encodeWait(wait worlds.Wait) ([]byte, error) { return encodeDocument(runtime.FromWait(wait)) }

// encodeHook returns a hook's document: with the owner world-local records,
// and without its resume context, which is its run's.
func encodeHook(hook worlds.Hook) ([]byte, error) {
	value := runtime.FromHook(hook)
	value.ResumeContext = nil
	doc, err := encodeDocument(value)
	if err != nil {
		return nil, err
	}
	return append(doc[:len(doc)-1], `,"ownerId":"local-owner","projectId":"local-project","environment":"local"}`...), nil
}

// encodeEvent returns an event's document, without data when it has none.
func encodeEvent(event worlds.Event) ([]byte, error) {
	value, err := runtime.FromEvent(event)
	if err != nil {
		return nil, err
	}
	value.Data = nil
	doc, err := encodeDocument(value)
	if err != nil || len(event.Data) == 0 {
		return doc, err
	}
	doc, _, err = appendJSON(append(doc[:len(doc)-1], `,"eventData":`...), event.Data)
	return append(doc, '}'), err
}

func decodeRun(doc []byte) (worlds.Run, error) {
	var run protocol.Run
	if err := decodeDocument(doc, &run); err != nil {
		return worlds.Run{}, fmt.Errorf("workflow/local: decode run: %w", err)
	}
	return runtime.ToRun(run), nil
}

func decodeStep(doc []byte) (worlds.Step, error) {
	var step protocol.Step
	if err := decodeDocument(doc, &step); err != nil {
		return worlds.Step{}, fmt.Errorf("workflow/local: decode step: %w", err)
	}
	return runtime.ToStep(step), nil
}

func decodeWait(doc []byte) (worlds.Wait, error) {
	var wait protocol.Wait
	if err := decodeDocument(doc, &wait); err != nil {
		return worlds.Wait{}, fmt.Errorf("workflow/local: decode wait: %w", err)
	}
	return runtime.ToWait(wait), nil
}

func decodeHook(doc []byte) (worlds.Hook, error) {
	hook := protocol.Hook{}
	if err := decodeDocument(doc, &hook); err != nil {
		return worlds.Hook{}, fmt.Errorf("workflow/local: decode hook: %w", err)
	}
	hook.ResumeContext = &protocol.HookResumeContext{}
	return runtime.ToHook(hook), nil
}

func decodeEvent(doc []byte) (worlds.Event, error) {
	var event protocol.Event
	if err := decodeDocument(doc, &event); err != nil {
		return worlds.Event{}, fmt.Errorf("workflow/local: decode event: %w", err)
	}
	return runtime.ToEvent(event)
}

// appendJSON appends the first CBOR item of data to dst as tagged JSON, and
// returns what follows it in data.
func appendJSON(dst, data []byte) ([]byte, []byte, error) {
	if len(data) == 0 {
		return nil, nil, errDocument
	}
	major, info := data[0]>>5, data[0]&0x1f
	if major == cborSimple {
		return appendSimple(dst, data)
	}
	if info == 31 && (major == cborArray || major == cborMap) {
		return appendJSONItems(dst, data[1:], major, math.MaxUint64)
	}
	size := 0
	if info >= 24 {
		size = 1 << (info - 24)
	}
	if info > 27 || len(data) < 1+size {
		return nil, nil, errDocument
	}
	n := uint64(info)
	if size > 0 {
		var padded [8]byte
		copy(padded[8-size:], data[1:1+size])
		n = binary.BigEndian.Uint64(padded[:])
	}
	rest := data[1+size:]
	var err error
	switch major {
	case cborUint:
		return strconv.AppendUint(dst, n, 10), rest, nil
	case cborNegative:
		return strconv.AppendInt(dst, -1-int64(n), 10), rest, nil
	case cborBytes, cborText:
		if n > uint64(len(rest)) {
			return nil, nil, errDocument
		}
		if major == cborText {
			dst, err = appendString(dst, string(rest[:n]))
			return dst, rest[n:], err
		}
		dst = append(dst, `{"__type":"Uint8Array","data":"`...)
		return append(base64.StdEncoding.AppendEncode(dst, rest[:n]), `"}`...), rest[n:], nil
	case cborArray, cborMap:
		return appendJSONItems(dst, rest, major, n)
	}
	if n != 1 {
		return nil, nil, fmt.Errorf("%w: CBOR tag %d", errDocument, n)
	}
	var seconds float64
	if rest, err = cbor.UnmarshalFirst(rest, &seconds); err != nil {
		return nil, nil, err
	}
	dst = append(dst, `{"__type":"Date","value":"`...)
	return append(append(dst, formatTime(int64(math.Round(seconds*1000)))...), `"}`...), rest, nil
}

// appendJSONItems appends the n items of an array or map, or those before
// the break that ends one of unknown length.
func appendJSONItems(dst, rest []byte, major byte, n uint64) ([]byte, []byte, error) {
	open, end := byte('['), byte(']')
	if major == cborMap {
		open, end = '{', '}'
	}
	dst = append(dst, open)
	var err error
	for i := uint64(0); i < n; i++ {
		if len(rest) > 0 && rest[0] == cborBreak {
			rest = rest[1:]
			break
		}
		if i > 0 {
			dst = append(dst, ',')
		}
		if major == cborMap {
			if len(rest) == 0 || rest[0]>>5 != cborText {
				return nil, nil, errDocument
			}
			if dst, rest, err = appendJSON(dst, rest); err != nil {
				return nil, nil, err
			}
			dst = append(dst, ':')
		}
		if dst, rest, err = appendJSON(dst, rest); err != nil {
			return nil, nil, err
		}
	}
	return append(dst, end), rest, nil
}

// appendSimple appends a boolean, a null or a float.
func appendSimple(dst, data []byte) ([]byte, []byte, error) {
	var value any
	rest, err := cbor.UnmarshalFirst(data, &value)
	if err != nil {
		return nil, nil, err
	}
	if number, ok := value.(float64); ok && (math.IsNaN(number) || math.IsInf(number, 0)) {
		value = nil
	}
	text, err := json.Marshal(value)
	return append(dst, text...), rest, err
}

func appendString(dst []byte, text string) ([]byte, error) {
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	err := encoder.Encode(text)
	return append(dst, bytes.TrimSuffix(buffer.Bytes(), []byte("\n"))...), err
}

// documentReader reads a document's tokens.
type documentReader struct {
	*json.Decoder
	// depth is how many arrays and objects are open.
	depth int
}

// appendCBOR appends the next value to dst as CBOR.
func (r *documentReader) appendCBOR(dst []byte) ([]byte, error) {
	token, err := r.Token()
	if err != nil {
		return nil, err
	}
	return r.appendToken(dst, token)
}

// appendToken appends the value that token starts to dst as CBOR.
func (r *documentReader) appendToken(dst []byte, token json.Token) ([]byte, error) {
	switch value := token.(type) {
	case string:
		return appendText(dst, value), nil
	case json.Number:
		if number, err := strconv.ParseUint(value.String(), 10, 64); err == nil {
			return appendHead(dst, cborUint, number), nil
		}
		if number, err := strconv.ParseInt(value.String(), 10, 64); err == nil {
			return appendHead(dst, cborNegative, uint64(-1-number)), nil
		}
		number, err := value.Float64()
		return appendFloat(dst, number), err
	case json.Delim:
		r.depth++
		defer func() { r.depth-- }()
		return r.appendItems(dst, value)
	}
	simple, err := cbor.Marshal(token)
	return append(dst, simple...), err
}

// appendItems appends the array or object that open starts, or the time or
// byte string a tagged object stands for.
func (r *documentReader) appendItems(dst []byte, open json.Delim) ([]byte, error) {
	major := byte(cborArray)
	if open == '{' {
		major = cborMap
	}
	var items []byte
	count := uint64(0)
	for ; r.More(); count++ {
		token, err := r.Token()
		if err != nil {
			return nil, err
		}
		if major == cborMap {
			key, _ := token.(string)
			if token, err = r.Token(); err != nil {
				return nil, err
			}
			if key == "__type" && (token == "Date" || token == "Uint8Array") {
				return r.appendTagged(dst, token == "Date")
			}
			if key == "eventData" && r.depth == 1 {
				key = "data"
			}
			items = appendText(items, key)
		}
		if items, err = r.appendToken(items, token); err != nil {
			return nil, err
		}
	}
	if _, err := r.Token(); err != nil {
		return nil, err
	}
	return append(appendHead(dst, major, count), items...), nil
}

// appendTagged appends the time or byte string of the tagged object whose
// type was read.
func (r *documentReader) appendTagged(dst []byte, date bool) ([]byte, error) {
	var tokens [3]json.Token
	for i := range tokens {
		var err error
		if tokens[i], err = r.Token(); err != nil {
			return nil, err
		}
	}
	text, ok := tokens[1].(string)
	if !ok || tokens[2] != json.Delim('}') {
		return nil, errDocument
	}
	if !date {
		data, err := base64.StdEncoding.DecodeString(text)
		return append(appendHead(dst, cborBytes, uint64(len(data))), data...), err
	}
	millis, err := parseTime(text)
	if err != nil {
		return nil, err
	}
	dst = appendHead(dst, cborTag, 1)
	switch {
	case millis%1000 != 0:
		return appendFloat(dst, float64(millis)/1000), nil
	case millis < 0:
		return appendHead(dst, cborNegative, uint64(-1-millis/1000)), nil
	}
	return appendHead(dst, cborUint, uint64(millis/1000)), nil
}

func appendHead(dst []byte, major byte, n uint64) []byte {
	major <<= 5
	switch {
	case n < 24:
		return append(dst, major|byte(n))
	case n <= math.MaxUint8:
		return append(dst, major|24, byte(n))
	case n <= math.MaxUint16:
		return binary.BigEndian.AppendUint16(append(dst, major|25), uint16(n))
	case n <= math.MaxUint32:
		return binary.BigEndian.AppendUint32(append(dst, major|26), uint32(n))
	}
	return binary.BigEndian.AppendUint64(append(dst, major|27), n)
}

func appendText(dst []byte, text string) []byte {
	return append(appendHead(dst, cborText, uint64(len(text))), text...)
}

func appendFloat(dst []byte, value float64) []byte {
	return binary.BigEndian.AppendUint64(append(dst, 0xfb), math.Float64bits(value))
}

// formatTime returns Unix milliseconds as JavaScript's toISOString does: a
// year outside 0 to 9999 has a sign and six digits.
func formatTime(millis int64) string {
	at := time.UnixMilli(millis).UTC()
	if year := at.Year(); year < 0 || year > 9999 {
		return fmt.Sprintf("%+07d", year) + at.Format("-01-02T15:04:05.000Z")
	}
	return at.Format("2006-01-02T15:04:05.000Z")
}

func parseTime(text string) (int64, error) {
	if len(text) < 7 || text[0] != '+' && text[0] != '-' {
		at, err := time.Parse(time.RFC3339Nano, text)
		return at.UnixMilli(), err
	}
	year, err := strconv.Atoi(text[:7])
	if err != nil {
		return 0, err
	}
	// 2000 is a leap year, so it has every day a year has.
	at, err := time.Parse(time.RFC3339Nano, strings.Replace(text, text[:7], "2000", 1))
	return time.Date(year, at.Month(), at.Day(), at.Hour(), at.Minute(), at.Second(), at.Nanosecond(), time.UTC).UnixMilli(), err
}
