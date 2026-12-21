package localworld

import (
	"context"
	"database/sql"
	"errors"

	"github.com/eriicafes/go-workflow/worlds"
)

var _ worlds.Snapshots = (*World)(nil)

func (w *World) SnapshotsSave(ctx context.Context, input worlds.SnapshotsSaveParams) error {
	if err := checkID("run ID", string(input.RunID)); err != nil {
		return err
	}
	return w.write(ctx, func(s *store) error {
		return s.exec("INSERT INTO snapshots (run_id, envelope) VALUES (?, ?) ON CONFLICT (run_id) DO UPDATE SET envelope = excluded.envelope",
			string(input.RunID), worlds.EncodeSnapshotEnvelope(input.Snapshot))
	})
}

func (w *World) SnapshotsLoad(ctx context.Context, input worlds.SnapshotsLoadParams) (*worlds.Snapshot, error) {
	if err := checkID("run ID", string(input.RunID)); err != nil {
		return nil, err
	}
	var envelope []byte
	err := w.read(ctx, func(s *store) error {
		return s.q.QueryRowContext(s.ctx, "SELECT envelope FROM snapshots WHERE run_id = ?", string(input.RunID)).Scan(&envelope)
	})
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	// An envelope that does not decode is a miss: the run replays in full.
	return worlds.DecodeSnapshotEnvelope(envelope), nil
}

func (w *World) SnapshotsDelete(ctx context.Context, input worlds.SnapshotsDeleteParams) error {
	if err := checkID("run ID", string(input.RunID)); err != nil {
		return err
	}
	return w.write(ctx, func(s *store) error {
		return s.exec("DELETE FROM snapshots WHERE run_id = ?", string(input.RunID))
	})
}
