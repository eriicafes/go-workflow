package localworld

import (
	"bytes"
	"database/sql"

	"github.com/eriicafes/go-workflow/worlds"
)

// purgeRun deletes the data of a run whose ExpiredAt is set: the payloads in
// its events, which are also its run, step, and hook payloads, and its
// streams' chunks, leaving each stream only an end marker in row 0, so it
// reads as empty and closed.
func (s *store) purgeRun(run runRecord) error {
	events, err := s.readEvents(run.RunID, 1, run.EventCount)
	if err != nil {
		return err
	}
	for _, event := range events {
		scrubbed := worlds.ScrubEventData(event.EventType, event.Data)
		if bytes.Equal(scrubbed, event.Data) {
			continue
		}
		event.Data = scrubbed
		if err := s.updateEventData(event); err != nil {
			return err
		}
	}
	rows, err := s.q.QueryContext(s.ctx, "SELECT DISTINCT name, tag FROM stream_chunks WHERE run_id = ?", string(run.RunID))
	if err != nil {
		return err
	}
	type stream struct {
		name string
		tag  sql.NullString
	}
	var streams []stream
	for rows.Next() {
		var value stream
		if err := rows.Scan(&value.name, &value.tag); err != nil {
			rows.Close()
			return err
		}
		streams = append(streams, value)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, table := range []string{"stream_chunks", "stream_writers"} {
		if err := s.exec("DELETE FROM "+table+" WHERE run_id = ?", string(run.RunID)); err != nil {
			return err
		}
	}
	// A snapshot holds the run's heap, and a finished run never resumes
	// from it.
	if err := s.exec("DELETE FROM snapshots WHERE run_id = ?", string(run.RunID)); err != nil {
		return err
	}
	for _, value := range streams {
		var tag any
		if value.tag.Valid {
			tag = value.tag.String
		}
		if err := s.exec("INSERT INTO stream_chunks (name, idx, run_id, tag, data, eof) VALUES (?, 0, ?, ?, NULL, 1)", value.name, string(run.RunID), tag); err != nil {
			return err
		}
	}
	return nil
}

// scrubEvent deletes the payload of the run's event in slot.
func (s *store) scrubEvent(runID worlds.RunID, slot int) error {
	event, ok, err := s.readEvent(runID, slot)
	if err != nil || !ok {
		return err
	}
	event.Data = worlds.ScrubEventData(event.EventType, event.Data)
	return s.updateEventData(event)
}
