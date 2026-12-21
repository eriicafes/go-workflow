package worlds

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
)

// Snapshots is an optional, experimental World interface that stores the
// Workflow SDK's QuickJS virtual machine snapshots, so a JavaScript runtime
// using the World resumes a run from its last suspension instead of
// replaying its log. Go never takes snapshots. A World without it runs every
// delivery with a full replay, which is always correct.
//
// A snapshot's metadata is a JSON object the World stores with its data and
// returns unchanged: a snapshot paired with another suspension's metadata
// replays from the wrong position. EncodeSnapshotEnvelope packs both into
// one blob, so one write stores them together.
type Snapshots interface {
	// SnapshotsSave stores a run's snapshot, replacing the one it had.
	SnapshotsSave(context.Context, SnapshotsSaveParams) error
	// SnapshotsLoad returns a run's snapshot, or nil when it has none.
	SnapshotsLoad(context.Context, SnapshotsLoadParams) (*Snapshot, error)
	// SnapshotsDelete deletes a run's snapshot. Deleting a snapshot that
	// does not exist succeeds.
	SnapshotsDelete(context.Context, SnapshotsDeleteParams) error
}

type (
	// SnapshotsSaveParams holds the arguments to SnapshotsSave.
	SnapshotsSaveParams struct {
		RunID RunID
		Snapshot
	}
	// SnapshotsLoadParams holds the arguments to SnapshotsLoad.
	SnapshotsLoadParams struct {
		RunID RunID
	}
	// SnapshotsDeleteParams holds the arguments to SnapshotsDelete.
	SnapshotsDeleteParams struct {
		RunID RunID
	}
	// Snapshot is a run's virtual machine snapshot: its opaque data and its
	// metadata, a JSON object.
	Snapshot struct {
		Data     []byte
		Metadata json.RawMessage
	}
)

// snapshotEnvelopeMagic opens every snapshot envelope.
var snapshotEnvelopeMagic = []byte("WSNP")

const (
	// snapshotEnvelopeVersion is the envelope format version.
	snapshotEnvelopeVersion = 1
	// snapshotEnvelopeHeader is the length of the magic, the version and
	// the metadata length.
	snapshotEnvelopeHeader = 9
)

// EncodeSnapshotEnvelope packs snapshot into one blob, as the Workflow SDK's
// encodeSnapshotEnvelope does: the magic "WSNP", the format version, the
// metadata's length as a little-endian uint32, the metadata, and the data.
func EncodeSnapshotEnvelope(snapshot Snapshot) []byte {
	out := make([]byte, snapshotEnvelopeHeader, snapshotEnvelopeHeader+len(snapshot.Metadata)+len(snapshot.Data))
	copy(out, snapshotEnvelopeMagic)
	out[4] = snapshotEnvelopeVersion
	binary.LittleEndian.PutUint32(out[5:], uint32(len(snapshot.Metadata)))
	out = append(out, snapshot.Metadata...)
	return append(out, snapshot.Data...)
}

// DecodeSnapshotEnvelope returns the snapshot EncodeSnapshotEnvelope packed
// into envelope, or nil when envelope is not one: a wrong magic, an unknown
// version, a truncated blob, or metadata that is not a JSON object with the
// SDK's eventsCursor and createdAt. A nil snapshot is a miss, and the run
// replays in full.
func DecodeSnapshotEnvelope(envelope []byte) *Snapshot {
	if len(envelope) < snapshotEnvelopeHeader || !bytes.Equal(envelope[:4], snapshotEnvelopeMagic) || envelope[4] != snapshotEnvelopeVersion {
		return nil
	}
	end := snapshotEnvelopeHeader + int(binary.LittleEndian.Uint32(envelope[5:]))
	if end > len(envelope) {
		return nil
	}
	var object map[string]json.RawMessage
	if json.Unmarshal(envelope[snapshotEnvelopeHeader:end], &object) != nil || object["eventsCursor"] == nil || object["createdAt"] == nil {
		return nil
	}
	return &Snapshot{
		Metadata: bytes.Clone(envelope[snapshotEnvelopeHeader:end]),
		Data:     bytes.Clone(envelope[end:]),
	}
}
