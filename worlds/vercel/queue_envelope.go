package vercelworld

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"time"

	"github.com/fxamacker/cbor/v2"

	"github.com/eriicafes/go-workflow/worlds"
)

// queueEnvelope is the body of a Vercel Queues message as the Workflow SDK's CBOR
// transport writes it: the message, the queue it was sent to, and the
// deployment it was addressed to when its sender named one.
type queueEnvelope struct {
	Payload      worlds.QueuePayload
	QueueName    string
	DeploymentID string
}

// encode writes the envelope as cbor-x encodes the SDK's object: byte values
// as Uint8Arrays under tag 64, times as Unix milliseconds, a start hook's
// tokenRetentionUntil as a Date under tag 1, every map with a 16-bit length,
// and integers past 32 bits as 64-bit floats.
func (e queueEnvelope) encode() ([]byte, error) {
	data, err := e.Payload.MarshalJSON()
	if err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	payload, err := readOrdered(decoder)
	if err != nil {
		return nil, err
	}
	payload, err = sdkValue(payload, "")
	if err != nil {
		return nil, err
	}
	body := object{{"payload", payload}, {"queueName", e.QueueName}}
	if e.DeploymentID != "" {
		body = append(body, member{"deploymentId", e.DeploymentID})
	}
	var out []byte
	writeCBORX(body, &out)
	return out, nil
}

// decodeQueueEnvelope reads a message body, CBOR or else JSON. It reads times as
// numbers, dates or ISO text, unwraps tags, drops nulls and byte values that
// are not bytes, reads a health check's legacy runId as its probe run, and
// names a run's root run when its run context does not.
func decodeQueueEnvelope(body []byte) (queueEnvelope, error) {
	var value any
	if err := envelopeDecoding.Unmarshal(body, &value); err != nil || reflect.TypeOf(value) != reflect.TypeFor[map[string]any]() {
		decoder := json.NewDecoder(bytes.NewReader(body))
		decoder.UseNumber()
		value = nil
		if err := decoder.Decode(&value); err != nil {
			return queueEnvelope{}, fmt.Errorf("workflow/vercel: the message body is neither CBOR nor JSON: %w", err)
		}
	}
	fields, ok := value.(map[string]any)
	if !ok {
		return queueEnvelope{}, errors.New("workflow/vercel: the message body is not an object")
	}
	var decoded queueEnvelope
	if decoded.QueueName, ok = fields["queueName"].(string); !ok {
		return queueEnvelope{}, errors.New("workflow/vercel: the message has no queueName")
	}
	decoded.DeploymentID, _ = fields["deploymentId"].(string)
	payload, ok := normalize(fields["payload"], "").(map[string]any)
	if !ok {
		return queueEnvelope{}, errors.New("workflow/vercel: the message has no payload")
	}
	switch {
	case payload["__healthCheck"] == true:
		if _, ok := payload["probeRunId"]; !ok {
			payload["probeRunId"] = payload["runId"]
		}
	case payload["__lockTick"] == true:
	default:
		if _, ok := worlds.QueueWorkflowName(decoded.QueueName); !ok {
			return queueEnvelope{}, fmt.Errorf("workflow/vercel: %s is not a workflow's queue", decoded.QueueName)
		}
		if run, ok := payload["runContext"].(map[string]any); ok {
			if _, ok := run["rootRunId"]; !ok {
				run["rootRunId"] = payload["runId"]
			}
		}
	}
	data, err := cbor.Marshal(payload)
	if err != nil {
		return queueEnvelope{}, err
	}
	if err := decoded.Payload.UnmarshalCBOR(data); err != nil {
		return queueEnvelope{}, err
	}
	return decoded, nil
}

// object is a JSON object with its members in order.
type object []member

type member struct {
	key   string
	value any
}

// date is a time cbor-x writes as a Date.
type date time.Time

// readOrdered reads one JSON value with objects as objects, numbers as
// json.Number.
func readOrdered(decoder *json.Decoder) (any, error) {
	token, err := decoder.Token()
	if err != nil {
		return nil, err
	}
	switch token {
	case json.Delim('{'):
		var members object
		for decoder.More() {
			key, err := decoder.Token()
			if err != nil {
				return nil, err
			}
			value, err := readOrdered(decoder)
			if err != nil {
				return nil, err
			}
			members = append(members, member{key.(string), value})
		}
		_, err := decoder.Token()
		return members, err
	case json.Delim('['):
		items := []any{}
		for decoder.More() {
			item, err := readOrdered(decoder)
			if err != nil {
				return nil, err
			}
			items = append(items, item)
		}
		_, err := decoder.Token()
		return items, err
	}
	return token, nil
}

// sdkValue turns a value of the message's JSON form under key into what the
// SDK's CBOR transport writes: Uint8Array objects into bytes and the start
// hook's tokenRetentionUntil into a date. Data a run carries, its
// executionContext, is left as it is.
func sdkValue(value any, key string) (any, error) {
	switch value := value.(type) {
	case object:
		if len(value) == 2 && value[0] == (member{"__type", "Uint8Array"}) && value[1].key == "data" {
			encoded, _ := value[1].value.(string)
			return base64.StdEncoding.DecodeString(encoded)
		}
		if key == "executionContext" {
			return value, nil
		}
		for i, field := range value {
			item, err := sdkValue(field.value, field.key)
			if err != nil {
				return nil, err
			}
			value[i].value = item
		}
	case string:
		if key == "tokenRetentionUntil" {
			at, err := time.Parse(time.RFC3339Nano, value)
			return date(at), err
		}
	}
	return value, nil
}

// writeCBORX encodes value as cbor-x encodes the object it stands for.
func writeCBORX(value any, out *[]byte) {
	switch value := value.(type) {
	case nil:
		*out = append(*out, 0xf6)
	case bool:
		if value {
			*out = append(*out, 0xf5)
		} else {
			*out = append(*out, 0xf4)
		}
	case json.Number:
		if n, err := strconv.ParseInt(string(value), 10, 64); err == nil {
			writeInteger(n, out)
		} else {
			f, _ := value.Float64()
			writeFloat(f, out)
		}
	case string:
		writeHead(3, uint64(len(value)), out)
		*out = append(*out, value...)
	case []byte:
		writeHead(6, 64, out)
		writeHead(2, uint64(len(value)), out)
		*out = append(*out, value...)
	case date:
		millis := time.Time(value).UnixMilli()
		writeHead(6, 1, out)
		if millis%1000 == 0 && millis >= 0 && millis/1000 < 1<<32 {
			*out = append(*out, 0x1a)
			*out = binary.BigEndian.AppendUint32(*out, uint32(millis/1000))
		} else {
			*out = append(*out, 0xfb)
			*out = binary.BigEndian.AppendUint64(*out, math.Float64bits(float64(millis)/1000))
		}
	case []any:
		writeHead(4, uint64(len(value)), out)
		for _, item := range value {
			writeCBORX(item, out)
		}
	case object:
		if len(value) < 1<<16 {
			*out = append(*out, 0xb9)
			*out = binary.BigEndian.AppendUint16(*out, uint16(len(value)))
		} else {
			*out = append(*out, 0xba)
			*out = binary.BigEndian.AppendUint32(*out, uint32(len(value)))
		}
		for _, field := range value {
			writeCBORX(field.key, out)
			writeCBORX(field.value, out)
		}
	}
}

// writeInteger writes n as cbor-x does: as an integer within 32 bits, and
// as a 64-bit float past them.
func writeInteger(n int64, out *[]byte) {
	switch {
	case n >= 0 && n < 1<<32:
		writeHead(0, uint64(n), out)
	case n < 0 && n >= -(1<<32):
		writeHead(1, uint64(-1-n), out)
	default:
		*out = append(*out, 0xfb)
		*out = binary.BigEndian.AppendUint64(*out, math.Float64bits(float64(n)))
	}
}

func writeFloat(f float64, out *[]byte) {
	if f == math.Trunc(f) && math.Abs(f) < 1<<32 {
		writeInteger(int64(f), out)
		return
	}
	*out = append(*out, 0xfb)
	*out = binary.BigEndian.AppendUint64(*out, math.Float64bits(f))
}

func writeHead(major byte, n uint64, out *[]byte) {
	major <<= 5
	switch {
	case n < 24:
		*out = append(*out, major|byte(n))
	case n <= math.MaxUint8:
		*out = append(*out, major|24, byte(n))
	case n <= math.MaxUint16:
		*out = append(*out, major|25)
		*out = binary.BigEndian.AppendUint16(*out, uint16(n))
	case n <= math.MaxUint32:
		*out = append(*out, major|26)
		*out = binary.BigEndian.AppendUint32(*out, uint32(n))
	default:
		*out = append(*out, major|27)
		*out = binary.BigEndian.AppendUint64(*out, n)
	}
}

// normalize reads a decoded value under key as the message's CBOR form
// does: tags unwrapped, dates and times as Unix milliseconds, nulls and byte
// values that are not bytes dropped, and JSON numbers as integers or floats.
func normalize(value any, key string) any {
	switch value := value.(type) {
	case cbor.Tag:
		return normalize(value.Content, key)
	case time.Time:
		return value.UnixMilli()
	case json.Number:
		if n, err := value.Int64(); err == nil {
			return n
		}
		f, _ := value.Float64()
		return normalize(f, key)
	case float64:
		if timeKeys[key] {
			return int64(math.Round(value))
		}
	case string:
		if timeKeys[key] {
			if at, err := time.Parse(time.RFC3339Nano, value); err == nil {
				return at.UnixMilli()
			}
		}
	case []any:
		for i, item := range value {
			value[i] = normalize(item, "")
		}
	case map[string]any:
		for name, item := range value {
			item = normalize(item, name)
			if _, bytes := item.([]byte); item == nil || payloadKeys[name] && !bytes {
				delete(value, name)
				continue
			}
			value[name] = item
		}
	}
	return value
}

// timeKeys are the keys of the message's times, and payloadKeys those of its
// byte values.
var (
	timeKeys    = map[string]bool{"stepCreatedAt": true, "startedAt": true, "tokenRetentionUntil": true, "resumeAtMs": true, "hopAtMs": true}
	payloadKeys = map[string]bool{"input": true, "payload": true, "metadata": true}
)

// envelopeDecoding reads message bodies with maps as map[string]any and
// tagged times as time.Time.
var envelopeDecoding = func() cbor.DecMode {
	mode, err := cbor.DecOptions{DefaultMapType: reflect.TypeFor[map[string]any](), TimeTag: cbor.DecTagOptional}.DecMode()
	if err != nil {
		panic(err)
	}
	return mode
}()
