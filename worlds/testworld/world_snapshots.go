package testworld

import (
	"context"

	"github.com/eriicafes/go-workflow/worlds"
)

var _ worlds.Snapshots = (*World)(nil)

func (m *World) SnapshotsSave(ctx context.Context, input worlds.SnapshotsSaveParams) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snapshots[input.RunID] = worlds.EncodeSnapshotEnvelope(input.Snapshot)
	return nil
}

func (m *World) SnapshotsLoad(ctx context.Context, input worlds.SnapshotsLoadParams) (*worlds.Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	envelope, ok := m.snapshots[input.RunID]
	if !ok {
		return nil, nil
	}
	return worlds.DecodeSnapshotEnvelope(envelope), nil
}

func (m *World) SnapshotsDelete(ctx context.Context, input worlds.SnapshotsDeleteParams) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.snapshots, input.RunID)
	return nil
}
