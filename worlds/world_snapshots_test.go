package worlds

import (
	"bytes"
	"testing"
)

func TestSnapshotEnvelope(t *testing.T) {
	snapshot := Snapshot{Data: []byte{7, 8}, Metadata: []byte(`{"eventsCursor":null,"createdAt":"2026-01-01T00:00:00.000Z"}`)}
	envelope := EncodeSnapshotEnvelope(snapshot)
	// The layout of the SDK's encodeSnapshotEnvelope.
	header := []byte{'W', 'S', 'N', 'P', 1, byte(len(snapshot.Metadata)), 0, 0, 0}
	if !bytes.Equal(envelope[:9], header) || !bytes.Equal(envelope[9:], append(bytes.Clone(snapshot.Metadata), 7, 8)) {
		t.Fatalf("envelope = %v", envelope)
	}
	got := DecodeSnapshotEnvelope(envelope)
	if got == nil || !bytes.Equal(got.Data, snapshot.Data) || !bytes.Equal(got.Metadata, snapshot.Metadata) {
		t.Fatalf("decoded = %+v", got)
	}
	for name, bad := range map[string][]byte{
		"short":          envelope[:8],
		"magic":          append([]byte("XSNP"), envelope[4:]...),
		"version":        append(append(bytes.Clone(envelope[:4]), 2), envelope[5:]...),
		"truncated":      envelope[:20],
		"not JSON":       EncodeSnapshotEnvelope(Snapshot{Metadata: []byte("{")}),
		"missing cursor": EncodeSnapshotEnvelope(Snapshot{Metadata: []byte(`{"createdAt":"2026-01-01T00:00:00.000Z"}`)}),
		"not an object":  EncodeSnapshotEnvelope(Snapshot{Metadata: []byte(`[]`)}),
	} {
		if DecodeSnapshotEnvelope(bad) != nil {
			t.Errorf("%s envelope decoded", name)
		}
	}
}
