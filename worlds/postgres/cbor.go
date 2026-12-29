package postgresworld

import (
	"encoding/binary"
	"errors"
	"math"

	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	"github.com/fxamacker/cbor/v2"
)

// The CBOR columns hold what cbor-x writes for the Workflow SDK's Postgres
// World: byte strings are Uint8Arrays, tag 64, maps have a 16-bit length,
// and a number past 32 bits is a float unless it is a fraction of one. The
// native core's CBOR has the same values otherwise, a time included, so a
// column is converted item by item.

// The CBOR major types.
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

const (
	tagDate       = 1
	tagUint8Array = 64
	// cborBreak ends an array or map of unknown length.
	cborBreak = 0xff
	// maxInteger is the largest integer a float holds exactly.
	maxInteger = 1 << 53
)

var errColumn = errors.New("workflow/postgres: malformed CBOR column")

// encodeColumn returns value, one of the protocol's types, as a CBOR column.
func encodeColumn(value any) ([]byte, error) {
	data, err := protocol.Marshal(value)
	if err != nil {
		return nil, err
	}
	return encodeCBOR(data)
}

// decodeColumn reads a CBOR column into value, which it leaves alone when
// the column is NULL.
func decodeColumn(column []byte, value any) error {
	if len(column) == 0 {
		return nil
	}
	data, err := decodeCBOR(column)
	if err != nil {
		return err
	}
	return protocol.Unmarshal(data, value)
}

// encodePayload returns a payload as a CBOR column, or nil for none.
func encodePayload(payload []byte) []byte {
	if payload == nil {
		return nil
	}
	return append(appendHead(appendHead(nil, cborTag, tagUint8Array), cborBytes, uint64(len(payload))), payload...)
}

// decodePayload returns the payload a CBOR column holds, or nil for NULL.
func decodePayload(column []byte) ([]byte, error) {
	if len(column) == 0 {
		return nil, nil
	}
	head, rest, err := readHead(column)
	if err == nil && head.major == cborTag {
		head, rest, err = readHead(rest)
	}
	if err != nil || head.major != cborBytes || head.n != uint64(len(rest)) {
		return nil, errColumn
	}
	return rest, nil
}

// encodeCBOR returns the native core's CBOR as cbor-x writes it, or nil for
// none.
func encodeCBOR(data []byte) ([]byte, error) {
	if len(data) == 0 {
		return nil, nil
	}
	column, _, err := appendColumn(nil, data)
	return column, err
}

// decodeCBOR returns a CBOR column as the native core reads it, or nil for
// NULL.
func decodeCBOR(column []byte) ([]byte, error) {
	if len(column) == 0 {
		return nil, nil
	}
	data, _, err := appendCore(make([]byte, 0, len(column)), column)
	return data, err
}

// appendColumn appends the first item of data to dst as cbor-x writes it,
// and returns what follows it in data.
func appendColumn(dst, data []byte) ([]byte, []byte, error) {
	head, rest, err := readHead(data)
	if err != nil {
		return nil, nil, err
	}
	switch head.major {
	case cborUint:
		if head.n > math.MaxUint32 {
			return appendFloat(dst, float64(head.n)), rest, nil
		}
	case cborNegative:
		if head.n > math.MaxUint32 {
			return appendFloat(dst, -1-float64(head.n)), rest, nil
		}
	case cborBytes, cborText:
		if head.n > uint64(len(rest)) {
			return nil, nil, errColumn
		}
		if head.major == cborBytes {
			dst = appendHead(dst, cborTag, tagUint8Array)
		}
		return append(appendHead(dst, head.major, head.n), rest[:head.n]...), rest[head.n:], nil
	case cborArray, cborMap:
		var items []byte
		count := uint64(0)
		for ; head.more(count, rest); count++ {
			if items, rest, err = appendColumn(items, rest); err != nil {
				return nil, nil, err
			}
			if head.major == cborMap {
				if items, rest, err = appendColumn(items, rest); err != nil {
					return nil, nil, err
				}
			}
		}
		if head.endless {
			if len(rest) == 0 {
				return nil, nil, errColumn
			}
			rest = rest[1:]
		}
		if head.major == cborMap && count <= math.MaxUint16 {
			dst = binary.BigEndian.AppendUint16(append(dst, cborMap<<5|25), uint16(count))
		} else {
			dst = appendHead(dst, head.major, count)
		}
		return append(dst, items...), rest, nil
	case cborTag:
		dst = appendHead(dst, cborTag, head.n)
		if head.n == tagDate {
			// A date's whole seconds always take 32 bits.
			if at, after, err := readHead(rest); err == nil && at.major == cborUint && at.n <= math.MaxUint32 {
				return binary.BigEndian.AppendUint32(append(dst, cborUint<<5|26), uint32(at.n)), after, nil
			}
		}
		return appendColumn(dst, rest)
	case cborSimple:
		if head.info < 25 {
			break
		}
		var value float64
		if rest, err = cbor.UnmarshalFirst(data, &value); err != nil {
			return nil, nil, err
		}
		if value == math.Trunc(value) && math.Abs(value) <= math.MaxUint32 {
			return appendInteger(dst, value), rest, nil
		}
		return appendFloat(dst, value), rest, nil
	}
	return appendHead(dst, head.major, head.n), rest, nil
}

// appendCore appends the first item of data, a column's, to dst as the
// native core reads it, and returns what follows it in data.
func appendCore(dst, data []byte) ([]byte, []byte, error) {
	head, rest, err := readHead(data)
	if err != nil {
		return nil, nil, err
	}
	raw := data[:len(data)-len(rest)]
	switch head.major {
	case cborBytes, cborText:
		if head.n > uint64(len(rest)) {
			return nil, nil, errColumn
		}
		return append(append(dst, raw...), rest[:head.n]...), rest[head.n:], nil
	case cborArray, cborMap:
		dst = append(dst, raw...)
		for count := uint64(0); head.more(count, rest); count++ {
			if dst, rest, err = appendCore(dst, rest); err != nil {
				return nil, nil, err
			}
			if head.major == cborMap {
				if dst, rest, err = appendCore(dst, rest); err != nil {
					return nil, nil, err
				}
			}
		}
		if head.endless {
			if len(rest) == 0 {
				return nil, nil, errColumn
			}
			dst, rest = append(dst, cborBreak), rest[1:]
		}
		return dst, rest, nil
	case cborTag:
		switch head.n {
		case tagUint8Array:
			return appendCore(dst, rest)
		case tagDate:
			_, after, err := readHead(rest)
			if err != nil {
				return nil, nil, err
			}
			return append(dst, data[:len(data)-len(after)]...), after, nil
		}
	case cborSimple:
		if head.info == 27 {
			if value := math.Float64frombits(head.n); value == math.Trunc(value) && math.Abs(value) <= maxInteger {
				return appendInteger(dst, value), rest, nil
			}
		}
	}
	return append(dst, raw...), rest, nil
}

// cborHead is the start of an item: its major type, and its value, length
// or tag.
type cborHead struct {
	major, info byte
	n           uint64
	// endless reports that a break ends the item.
	endless bool
}

// more reports whether an array or map has an item after count of them, in
// rest.
func (h cborHead) more(count uint64, rest []byte) bool {
	if h.endless {
		return len(rest) > 0 && rest[0] != cborBreak
	}
	return count < h.n
}

// readHead reads the head of the first item of data, and returns what
// follows it.
func readHead(data []byte) (cborHead, []byte, error) {
	if len(data) == 0 {
		return cborHead{}, nil, errColumn
	}
	head := cborHead{major: data[0] >> 5, info: data[0] & 0x1f}
	switch {
	case head.info < 24:
		head.n = uint64(head.info)
		return head, data[1:], nil
	case head.info == 31 && (head.major == cborArray || head.major == cborMap):
		head.endless = true
		return head, data[1:], nil
	case head.info > 27 || len(data) < 1+1<<(head.info-24):
		return cborHead{}, nil, errColumn
	}
	size := 1 << (head.info - 24)
	var padded [8]byte
	copy(padded[8-size:], data[1:1+size])
	head.n = binary.BigEndian.Uint64(padded[:])
	return head, data[1+size:], nil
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

// appendInteger appends a whole number.
func appendInteger(dst []byte, value float64) []byte {
	if value < 0 {
		return appendHead(dst, cborNegative, uint64(-1-value))
	}
	return appendHead(dst, cborUint, uint64(value))
}

func appendFloat(dst []byte, value float64) []byte {
	return binary.BigEndian.AppendUint64(append(dst, cborSimple<<5|27), math.Float64bits(value))
}
