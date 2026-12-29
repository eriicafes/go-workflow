package streamsocket

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/fxamacker/cbor/v2"
)

// EncodeFrame returns the frame of meta, encoded as CBOR, and body.
func EncodeFrame(meta any, body []byte) ([]byte, error) {
	encoded, err := cbor.Marshal(meta)
	if err != nil {
		return nil, err
	}
	frame := binary.BigEndian.AppendUint32(nil, uint32(len(encoded)))
	frame = append(frame, encoded...)
	frame = binary.BigEndian.AppendUint32(frame, uint32(len(body)))
	return append(frame, body...), nil
}

// DecodeFrame splits one whole frame into its meta and body.
func DecodeFrame(data []byte) (cbor.RawMessage, []byte, error) {
	if len(data) < 4 {
		return nil, nil, errors.New("workflow: stream socket frame is too short")
	}
	metaEnd := 4 + int(binary.BigEndian.Uint32(data))
	if metaEnd+4 > len(data) || metaEnd < 4 {
		return nil, nil, errors.New("workflow: stream socket frame is too short")
	}
	bodyEnd := metaEnd + 4 + int(binary.BigEndian.Uint32(data[metaEnd:]))
	if bodyEnd != len(data) || bodyEnd < metaEnd+4 {
		return nil, nil, errors.New("workflow: stream socket frame length does not match")
	}
	return cbor.RawMessage(data[4:metaEnd]), data[metaEnd+4 : bodyEnd], nil
}

// EncodeChunks returns the body of a frame that carries chunks.
func EncodeChunks(chunks [][]byte) []byte {
	var body []byte
	for _, chunk := range chunks {
		body = binary.BigEndian.AppendUint32(body, uint32(len(chunk)))
		body = append(body, chunk...)
	}
	return body
}

// DecodeChunks splits the body of a frame that carries count chunks.
func DecodeChunks(body []byte, count int) ([][]byte, error) {
	chunks := make([][]byte, 0, count)
	for len(body) > 0 {
		if len(body) < 4 {
			return nil, errors.New("workflow: stream socket chunk is truncated")
		}
		size := int(binary.BigEndian.Uint32(body))
		if size > len(body)-4 {
			return nil, errors.New("workflow: stream socket chunk is truncated")
		}
		chunks = append(chunks, body[4:4+size])
		body = body[4+size:]
	}
	if len(chunks) != count {
		return nil, fmt.Errorf("workflow: stream socket write declares %d chunks but carries %d", count, len(chunks))
	}
	return chunks, nil
}

// ReadFrame reads one frame, its meta and body, from body.
func ReadFrame(body io.Reader) (cbor.RawMessage, []byte, error) {
	meta, err := readLengthPrefixed(body)
	if err != nil {
		return nil, nil, err
	}
	frame, err := readLengthPrefixed(body)
	if errors.Is(err, io.EOF) {
		err = io.ErrUnexpectedEOF
	}
	return meta, frame, err
}

// readLengthPrefixed reads a u32_be length and that many bytes.
func readLengthPrefixed(body io.Reader) ([]byte, error) {
	var length [4]byte
	if _, err := io.ReadFull(body, length[:]); err != nil {
		return nil, err
	}
	data := make([]byte, binary.BigEndian.Uint32(length[:]))
	if _, err := io.ReadFull(body, data); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return data, nil
}
