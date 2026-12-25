package worlds

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"

	"github.com/eriicafes/go-workflow/internal/devalue"
	"github.com/eriicafes/go-workflow/internal/nativecore"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// Payloads are encoded as the Workflow SDK encodes them, so SDK tooling reads
// a Go run's data as its own: devalue text in the payload envelope, which the
// native core writes and opens, optionally compressed and encrypted with the
// run's keys. Values map onto devalue's JavaScript types, and errors are
// recorded with sdkerror.

// ErrPayloadInvalid reports a payload that cannot be decoded.
var ErrPayloadInvalid = devalue.ErrInvalid

// PayloadMarshaler is implemented by a type that chooses its own payload
// encoding: MarshalPayload returns the value to encode in its place.
type PayloadMarshaler = devalue.Marshaler

// PayloadUnmarshaler is implemented by a type that decodes its own payload:
// UnmarshalPayload calls decode with a pointer to decode the payload into.
type PayloadUnmarshaler = devalue.Unmarshaler

// PayloadOptions says how EncodePayload protects a payload. SealTo takes
// precedence over Keys. With neither, the payload is not encrypted.
type PayloadOptions struct {
	// Keys encrypts the payload with the run's key.
	Keys *RunKeys
	// SealTo seals the payload to a run's public key.
	SealTo []byte
	// NoCompression stores the payload uncompressed.
	NoCompression bool
	// SpecVersion is the spec version of the run the payload is written
	// into, which compresses it from version 5; zero is the core's.
	SpecVersion int
	// Reader is the resume context of another run the payload is written
	// into: the payload is written at its spec version, in only the formats
	// its recorded runtime reads, as the Workflow SDK's writers detect them.
	Reader *HookResumeContext
}

// protection returns how options protect a payload.
func (options PayloadOptions) protection() protocol.Protection {
	return protection(options.Keys, options.SealTo)
}

// protection returns a payload's protection: sealed to sealTo, or encrypted
// with keys, or none.
func protection(keys *RunKeys, sealTo []byte) protocol.Protection {
	switch {
	case sealTo != nil:
		return protocol.Protection{Sealed: &protocol.ProtectionSealed{PublicKey: sealTo}}
	case keys != nil:
		return protocol.Protection{Run: &protocol.ProtectionRun{RunKey: keys.key}}
	}
	return protocol.Protection{None: &protocol.ProtectionNone{}}
}

// CompressionCodec returns the codec payloads are compressed with, as the
// Workflow SDK's writers read it from the environment: zstd, or gzip with
// WORKFLOW_COMPRESSION_CODEC=gzip. WORKFLOW_DISABLE_COMPRESSION=1 turns
// compression off.
func CompressionCodec() protocol.Codec {
	switch {
	case os.Getenv("WORKFLOW_DISABLE_COMPRESSION") == "1":
		return protocol.CodecNone
	case os.Getenv("WORKFLOW_COMPRESSION_CODEC") == "gzip":
		return protocol.CodecGzip
	}
	return protocol.CodecZstd
}

// entropy returns 32 random bytes, which seed an encrypted payload's nonce
// and ephemeral key.
func entropy() protocol.Payload {
	seed := make(protocol.Payload, 32)
	rand.Read(seed)
	return seed
}

// pureBytes returns the bytes the core answers call with.
func pureBytes(call protocol.PureCall) ([]byte, error) {
	reply, err := nativecore.Pure(call)
	if err != nil {
		return nil, err
	}
	if reply.Bytes == nil {
		return nil, errors.New("workflow: the core answered without bytes")
	}
	return reply.Bytes.Bytes, nil
}

// Payloads

// EncodePayload encodes value as a payload.
func EncodePayload(value any, options PayloadOptions) ([]byte, error) {
	data, err := devalue.Marshal(value)
	if err != nil {
		return nil, err
	}
	return EncodeDevaluePayload(data, options)
}

// EncodeDevaluePayload encodes devalue text, as devalue.Marshal returns it, as
// a payload, for a value encoded before its run's keys are known.
func EncodeDevaluePayload(data []byte, options PayloadOptions) ([]byte, error) {
	wrap := &protocol.PureCallWrap{Value: protocol.DevalueValue(data), Codec: CompressionCodec(), Protection: new(options.protection()), Entropy: entropy()}
	if options.NoCompression {
		wrap.Codec = protocol.CodecNone
	}
	if options.SpecVersion > 0 {
		wrap.SpecVersion = new(uint32(options.SpecVersion))
	}
	if reader := options.Reader; reader != nil {
		if reader.RunSpecVersion > 0 {
			wrap.SpecVersion = new(uint32(reader.RunSpecVersion))
		}
		wrap.Reader = &protocol.PayloadReader{WorkflowCoreVersion: reader.WorkflowCoreVersion, NodeVersion: reader.NodeVersion}
	}
	return pureBytes(protocol.PureCall{Wrap: wrap})
}

// DecodePayload decodes a payload into value, a pointer, opening it with
// keys when it is encrypted or sealed. An empty payload leaves value as it is.
func DecodePayload(data []byte, keys *RunKeys, value any) error {
	return DecodePayloadContext(context.Background(), data, keys, value)
}

// DecodePayloadContext is DecodePayload, giving ctx to the values that
// decode with their caller's context, such as a workflow.StreamReader.
func DecodePayloadContext(ctx context.Context, data []byte, keys *RunKeys, value any) error {
	if len(data) == 0 {
		return nil
	}
	text, err := OpenPayload(data, keys)
	if err != nil {
		return err
	}
	return devalue.UnmarshalContext(ctx, text, value)
}

// OpenPayload returns the devalue text a payload holds, opening it with
// keys when it is encrypted or sealed.
func OpenPayload(data []byte, keys *RunKeys) ([]byte, error) {
	open := &protocol.PureCallOpen{Payload: data}
	if keys != nil {
		open.RunKey = keys.key
	}
	reply, err := nativecore.Pure(protocol.PureCall{Open: open})
	if err != nil {
		return nil, fmt.Errorf("%w: %s", ErrPayloadInvalid, err)
	}
	if reply.Value == nil {
		return nil, fmt.Errorf("%w: the core answered without a value", ErrPayloadInvalid)
	}
	text, ok := reply.Value.Value.Devalue()
	if !ok {
		return nil, fmt.Errorf("%w: the value lacks its devl prefix", ErrPayloadInvalid)
	}
	return text, nil
}

// PayloadPrefix is the format prefix a payload's outer layer starts with.
type PayloadPrefix string

// Payload prefixes.
const (
	PayloadPrefixDevalue   PayloadPrefix = "devl"
	PayloadPrefixEncrypted PayloadPrefix = "encr"
	PayloadPrefixSealed    PayloadPrefix = "encp"
	PayloadPrefixGzip      PayloadPrefix = "gzip"
	PayloadPrefixZstd      PayloadPrefix = "zstd"
)

// PeekPayload returns a payload's outer prefix, or "" when it is too short
// for one.
func PeekPayload(data []byte) PayloadPrefix {
	if len(data) < 4 {
		return ""
	}
	return PayloadPrefix(data[:4])
}

// PayloadProtected reports whether a payload is encrypted with its run's
// key or sealed to its public key, and so needs the run's keys to open.
func PayloadProtected(data []byte) bool {
	prefix := PeekPayload(data)
	return prefix == PayloadPrefixEncrypted || prefix == PayloadPrefixSealed
}

// EncodeErrorPayload encodes err as an Error value.
func EncodeErrorPayload(err error, options PayloadOptions) ([]byte, error) {
	text, encodeErr := devalue.MarshalError(err)
	if encodeErr != nil {
		return nil, encodeErr
	}
	return EncodeDevaluePayload(text, options)
}

// DecodeErrorPayload decodes an error payload. A payload that cannot be
// read becomes an Error saying so.
func DecodeErrorPayload(data []byte, keys *RunKeys) *Error {
	if len(data) == 0 {
		return nil
	}
	var err error
	if decodeErr := DecodePayload(data, keys, &err); decodeErr != nil {
		return &Error{Message: decodeErr.Error()}
	}
	if recorded, ok := err.(*Error); ok {
		return recorded
	}
	return NewError(err)
}

// Streams

// EncodeStreamFrame returns value as one frame of an object stream, which
// the native core writes: a big-endian u32 length, then value's payload,
// encrypted with keys or sealed to sealTo when set. A Go stream writer's
// chunk is a []byte, a Uint8Array. Stream frames are never compressed.
func EncodeStreamFrame(value any, keys *RunKeys, sealTo []byte) ([]byte, error) {
	text, err := devalue.Marshal(value)
	if err != nil {
		return nil, err
	}
	return EncodeDevalueStreamFrame(text, keys, sealTo)
}

// EncodeDevalueStreamFrame is EncodeStreamFrame with the value already
// encoded as devalue text.
func EncodeDevalueStreamFrame(text []byte, keys *RunKeys, sealTo []byte) ([]byte, error) {
	return pureBytes(protocol.PureCall{WriteFrame: &protocol.PureCallWriteFrame{Value: protocol.DevalueValue(text), Protection: new(protection(keys, sealTo)), Entropy: entropy()}})
}

// AppendByteFrame appends data to frames as one frame of a framed byte
// stream: a big-endian u32 length, then data.
func AppendByteFrame(frames, data []byte) []byte {
	return append(binary.BigEndian.AppendUint32(frames, uint32(len(data))), data...)
}

// maxFrame bounds a stream frame.
const maxFrame = 100_000_000

// SplitStreamFrames returns the data of the frames a stored stream chunk
// holds: payloads, for DecodePayload, or a framed byte stream's bytes.
func SplitStreamFrames(chunk []byte) ([][]byte, error) {
	var frames [][]byte
	for len(chunk) > 0 {
		if len(chunk) < 4 {
			return nil, fmt.Errorf("%w: truncated stream frame", ErrPayloadInvalid)
		}
		size := binary.BigEndian.Uint32(chunk)
		if size > maxFrame || int(size) > len(chunk)-4 {
			return nil, fmt.Errorf("%w: stream frame of %d bytes", ErrPayloadInvalid, size)
		}
		frames = append(frames, chunk[4:4+size])
		chunk = chunk[4+size:]
	}
	return frames, nil
}

// DecodeStreamFrames returns the values of the frames a stored stream chunk
// holds, as bytes: a Uint8Array as is, a string as UTF-8, and any other
// value as JSON.
func DecodeStreamFrames(chunk []byte, keys *RunKeys) ([][]byte, error) {
	payloads, err := SplitStreamFrames(chunk)
	if err != nil {
		return nil, err
	}
	values := make([][]byte, 0, len(payloads))
	for _, payload := range payloads {
		var value any
		if err := DecodePayload(payload, keys, &value); err != nil {
			return nil, err
		}
		data, err := StreamValueBytes(value)
		if err != nil {
			return nil, err
		}
		values = append(values, data)
	}
	return values, nil
}

// StreamValueBytes returns a decoded stream value as bytes: a Uint8Array as
// is, a string as UTF-8, and any other value as JSON.
func StreamValueBytes(value any) ([]byte, error) {
	switch value := value.(type) {
	case []byte:
		return value, nil
	case string:
		return []byte(value), nil
	}
	data, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("%w: stream value: %v", ErrPayloadInvalid, err)
	}
	return data, nil
}

// Keys

// RunKeys holds what a run's key opens and seals payloads with: the key
// itself and the X25519 public key the core derives from it.
type RunKeys struct {
	key []byte
	// PublicKey is the run's X25519 public key, which writers outside the
	// run seal payloads to.
	PublicKey []byte
}

// NewRunKeys returns the keys of a run's 32-byte key.
func NewRunKeys(runKey []byte) (*RunKeys, error) {
	if len(runKey) != 32 {
		return nil, fmt.Errorf("workflow: run key is %d bytes, want 32", len(runKey))
	}
	publicKey, err := pureBytes(protocol.PureCall{PublicKey: &protocol.PureCallPublicKey{RunKey: runKey}})
	if err != nil {
		return nil, err
	}
	return &RunKeys{key: bytes.Clone(runKey), PublicKey: publicKey}, nil
}

// EncodePublicKey returns a run's public key as runs publish it: standard
// base64.
func EncodePublicKey(publicKey []byte) string {
	return base64.StdEncoding.EncodeToString(publicKey)
}

// DecodePublicKey returns the public key a run published, or nil when value
// is empty, not base64, or not 32 bytes, and writers then fall back to the
// run's key.
func DecodePublicKey(value string) []byte {
	key, err := base64.StdEncoding.DecodeString(value)
	if err != nil || len(key) != 32 {
		return nil
	}
	return key
}

// DeriveRunKey returns a run's 32-byte key derived from a 32-byte key, such
// as a deployment key, as the native core derives it: HKDF-SHA256 with a
// zero salt and "{scope}|{runID}" as info.
func DeriveRunKey(key []byte, scope string, runID RunID) ([]byte, error) {
	return pureBytes(protocol.PureCall{DeriveRunKey: &protocol.PureCallDeriveRunKey{Key: key, Scope: scope, RunID: protocol.RunID(runID)}})
}

// RunKeysFor returns the keys of a run's payloads from world, or nil when
// they are not encrypted. A run's keys are cached, since they never change.
func RunKeysFor(ctx context.Context, world World, runID RunID, deploymentID string) (*RunKeys, error) {
	provider, ok := world.(EncryptionKeys)
	if !ok {
		return nil, nil
	}
	cacheKey := runKeysCacheKey{provider, runID}
	if cached, ok := runKeysCache.Load(cacheKey); ok {
		return cached.(*RunKeys), nil
	}
	key, err := provider.EncryptionKeyForRun(ctx, runID, deploymentID)
	if err != nil {
		return nil, fmt.Errorf("workflow: encryption key of run %s: %w", runID, err)
	}
	var keys *RunKeys
	if key != nil {
		if keys, err = NewRunKeys(key); err != nil {
			return nil, err
		}
	}
	if runKeysCacheSize.Add(1) > runKeysCacheMax {
		runKeysCache.Clear()
		runKeysCacheSize.Store(1)
	}
	runKeysCache.Store(cacheKey, keys)
	return keys, nil
}

// runKeysCacheKey is a run's keys' entry in runKeysCache, by the World that
// resolved them.
type runKeysCacheKey struct {
	provider EncryptionKeys
	runID    RunID
}

// runKeysCache holds resolved run keys, and runKeysCacheSize counts its
// entries.
var (
	runKeysCache     sync.Map
	runKeysCacheSize atomic.Int64
)

// runKeysCacheMax bounds the run keys a process remembers.
const runKeysCacheMax = 10_000
