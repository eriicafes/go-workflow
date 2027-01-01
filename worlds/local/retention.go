package localworld

import (
	"database/sql"
	"errors"
	"strings"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// payloadFields are the fields of event data that hold payloads, by type.
var payloadFields = worlds.EventPayloadFields()

// purgeRun deletes the data of a run: the payloads of its steps, events and
// hooks, its snapshot, and its streams' chunks, leaving each stream only an
// end marker in row 0, so it reads as empty and closed. The rules delete the
// run's own payloads. The sizes of what it deletes are saved first, except
// those of a run purgedBefore without any: its rows were scrubbed already.
func (s *store) purgeRun(runID worlds.RunID, purgedBefore bool) error {
	steps, err := s.listSteps(runID, entityQuery{})
	if err != nil {
		return err
	}
	for _, step := range steps {
		step.Input, step.Output, step.Error = nil, nil, nil
		if err := s.putStep(step); err != nil {
			return err
		}
	}
	usage, err := s.getPurgedUsage(runID)
	if err != nil {
		return err
	}
	save := usage != nil || !purgedBefore
	if usage == nil {
		usage = &purgedUsage{}
	}
	events, err := s.readEvents(runID, 1, maxSlot)
	if err != nil {
		return err
	}
	for _, event := range events {
		usage.add(event)
		if err := s.scrubEvent(event); err != nil {
			return err
		}
	}
	if save {
		// An earlier purge deleted the chunks it measured: these came after it.
		var streamBytes int64
		if err := s.q.QueryRowContext(s.ctx, "SELECT coalesce(sum(length(data)), 0) FROM stream_chunks WHERE run_id = ?", string(runID)).Scan(&streamBytes); err != nil {
			return err
		}
		usage.stream += streamBytes
		if err := s.putPurgedUsage(runID, usage); err != nil {
			return err
		}
	}
	hooks, err := s.runHooks(runID)
	if err != nil {
		return err
	}
	for _, hook := range hooks {
		hook.Metadata = nil
		doc, err := encodeHook(hook)
		if err != nil {
			return err
		}
		if err := s.exec("UPDATE hooks SET doc = ? WHERE hook_id = ?", string(doc), string(hook.HookID)); err != nil {
			return err
		}
	}
	rows, err := s.q.QueryContext(s.ctx, "SELECT DISTINCT name, tag FROM stream_chunks WHERE run_id = ?", string(runID))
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
		if err := s.exec("DELETE FROM "+table+" WHERE run_id = ?", string(runID)); err != nil {
			return err
		}
	}
	// A snapshot holds the run's heap, and a finished run never resumes
	// from it.
	if err := s.exec("DELETE FROM snapshots WHERE run_id = ?", string(runID)); err != nil {
		return err
	}
	for _, value := range streams {
		var tag any
		if value.tag.Valid {
			tag = value.tag.String
		}
		if err := s.exec("INSERT INTO stream_chunks (name, idx, run_id, tag, data, eof) VALUES (?, 0, ?, ?, NULL, 1)", value.name, string(runID), tag); err != nil {
			return err
		}
	}
	return nil
}

// purgeStepWrite deletes what a step still running when its run's data was
// deleted wrote since: its output and error, and the payload of its event in
// slot, whose size is added to the run's saved sizes.
func (s *store) purgeStepWrite(runID worlds.RunID, stepID worlds.StepID, slot int) error {
	step, err := s.getStep(runID, stepID)
	if err != nil {
		return err
	}
	if step != nil {
		step.Output, step.Error = nil, nil
		if err := s.putStep(*step); err != nil {
			return err
		}
	}
	event, ok, err := s.readEvent(runID, slot)
	if err != nil || !ok {
		return err
	}
	usage, err := s.getPurgedUsage(runID)
	if err != nil {
		return err
	}
	if usage != nil && slot > usage.seq {
		events, err := s.readEvents(runID, usage.seq+1, slot)
		if err != nil {
			return err
		}
		for _, event := range events {
			usage.add(event)
		}
		if err := s.putPurgedUsage(runID, usage); err != nil {
			return err
		}
	}
	return s.scrubEvent(event)
}

// scrubEvent deletes the payloads of an event.
func (s *store) scrubEvent(event worlds.Event) error {
	event.Data = worlds.ScrubEventData(event.EventType, event.Data)
	return s.updateEvent(event)
}

// purgedUsage is the sizes of a purged run's data, by what wrote it.
type purgedUsage struct {
	// seq is the last slot the sizes cover.
	seq                     int
	run, step, hook, stream int64
}

// add counts the payloads of an event past the ones counted.
func (u *purgedUsage) add(event worlds.Event) {
	slot := eventSlot(event)
	if slot <= u.seq {
		return
	}
	u.seq = slot
	var data map[string]any
	if len(event.Data) == 0 || protocol.Unmarshal(event.Data, &data) != nil {
		return
	}
	payload, _ := data[payloadFields[event.EventType]].([]byte)
	size := int64(len(payload))
	if start, ok := data["startHook"].(map[string]any); ok {
		metadata, _ := start["metadata"].([]byte)
		size += int64(len(metadata))
	}
	switch kind := string(event.EventType); {
	case strings.HasPrefix(kind, "step_"):
		u.step += size
	case strings.HasPrefix(kind, "hook_"):
		u.hook += size
	default:
		u.run += size
	}
}

// getPurgedUsage returns the sizes saved when the run's data was deleted, or
// nil.
func (s *store) getPurgedUsage(runID worlds.RunID) (*purgedUsage, error) {
	var usage purgedUsage
	err := s.q.QueryRowContext(s.ctx, "SELECT seq, run_bytes, step_bytes, hook_bytes, stream_bytes FROM run_usage_purged WHERE run_id = ?", string(runID)).Scan(&usage.seq, &usage.run, &usage.step, &usage.hook, &usage.stream)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return &usage, err
}

func (s *store) putPurgedUsage(runID worlds.RunID, usage *purgedUsage) error {
	return s.exec(`INSERT INTO run_usage_purged (run_id, seq, run_bytes, step_bytes, hook_bytes, stream_bytes) VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT (run_id) DO UPDATE SET seq = excluded.seq, run_bytes = excluded.run_bytes, step_bytes = excluded.step_bytes, hook_bytes = excluded.hook_bytes, stream_bytes = excluded.stream_bytes`,
		string(runID), usage.seq, usage.run, usage.step, usage.hook, usage.stream)
}
