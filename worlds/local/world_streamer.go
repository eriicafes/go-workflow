package localworld

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

const streamRetryAfter = 50 * time.Millisecond

func (w *World) StreamsWrite(ctx context.Context, input worlds.StreamsWriteParams) error {
	return w.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiParams{RunID: input.RunID, Name: input.Name, Chunks: [][]byte{input.Chunk}})
}

func (w *World) StreamsWriteMulti(ctx context.Context, input worlds.StreamsWriteMultiParams) error {
	_, err := w.writeStream(ctx, worlds.StreamsCreateWriteSessionOptions{RunID: input.RunID, Name: input.Name}, 0, input.Chunks)
	return err
}

// StreamsCreateWriteSession returns a writer that is also a
// worlds.StreamWriteDeduper.
func (w *World) StreamsCreateWriteSession(_ context.Context, input worlds.StreamsCreateWriteSessionOptions) (worlds.StreamWriteSession, error) {
	return &streamWriteSession{StreamWriteSession: worlds.NewDirectStreamWriteSession(w, input), world: w, input: input}, nil
}

type streamWriteSession struct {
	worlds.StreamWriteSession
	world *World
	input worlds.StreamsCreateWriteSessionOptions
}

func (s *streamWriteSession) WriteDedupe(ctx context.Context, chunkSeq int, chunks [][]byte) (bool, error) {
	return s.world.writeStream(ctx, s.input, chunkSeq, chunks)
}

// writeStream appends the chunks the writer has not stored, and reports
// whether it had stored them all. A write that names no writer has them all
// to store.
func (w *World) writeStream(ctx context.Context, input worlds.StreamsCreateWriteSessionOptions, chunkSeq int, chunks [][]byte) (bool, error) {
	duplicate := false
	err := w.write(ctx, func(s *store) error {
		duplicate = false
		if len(chunks) == 0 {
			return nil
		}
		count, closed, err := s.streamState(input.Name)
		if err != nil {
			return err
		}
		if closed {
			// A closed stream takes no more data.
			return nil
		}
		if count == 0 {
			// A deleted run's streams take no more data: its purge closed the
			// streams it had, and a new one is closed as it is first written.
			if purged, err := s.endPurgedStream(input.RunID, input.Name); err != nil || purged {
				return err
			}
		}
		fresh := chunks
		if input.WriterID != "" {
			stored, err := s.storedBy(input.Name, input.WriterID)
			if err != nil {
				return err
			}
			skip := max(stored-chunkSeq, 0)
			if skip >= len(chunks) {
				duplicate = true
				return nil
			}
			fresh = chunks[skip:]
			if err := s.exec("INSERT INTO stream_writers (name, writer_id, run_id, tag, stored) VALUES (?, ?, ?, ?, ?) ON CONFLICT (name, writer_id) DO UPDATE SET stored = excluded.stored", input.Name, input.WriterID, string(input.RunID), s.tagValue(), chunkSeq+len(chunks)); err != nil {
				return err
			}
		}
		for index, chunk := range fresh {
			if chunk == nil {
				chunk = []byte{}
			}
			if err := s.exec("INSERT INTO stream_chunks (run_id, name, idx, tag, data, eof) VALUES (?, ?, ?, ?, ?, 0)", string(input.RunID), input.Name, count+index+1, s.tagValue(), chunk); err != nil {
				return err
			}
		}
		return nil
	})
	return duplicate, err
}

func (w *World) StreamsClose(ctx context.Context, input worlds.StreamsCloseParams) error {
	return w.write(ctx, func(s *store) error {
		count, closed, err := s.streamState(input.Name)
		if err != nil || closed {
			return err
		}
		if count == 0 {
			// A deleted run's new stream is closed as its purge closed the
			// others.
			if purged, err := s.endPurgedStream(input.RunID, input.Name); err != nil || purged {
				return err
			}
		}
		return s.exec("INSERT INTO stream_chunks (run_id, name, idx, tag, data, eof) VALUES (?, ?, ?, ?, NULL, 1)", string(input.RunID), input.Name, count+1, s.tagValue())
	})
}

func (w *World) StreamsGetChunks(ctx context.Context, input worlds.StreamsGetChunksOptions) (worlds.StreamChunksResponse, error) {
	// Sleep on this process's commits, polling for other processes', until a
	// chunk past the cursor exists, the stream is done, or Wait elapses.
	start := parseChunkCursor(input.Cursor)
	if input.Cursor == "" {
		var err error
		if start, err = worlds.StreamsStartIndex(ctx, w, input); err != nil {
			return worlds.StreamChunksResponse{}, err
		}
	}
	limit := input.Limit
	if limit <= 0 {
		limit = 100
	}
	deadline := time.Now().Add(input.Wait)
	timer := time.NewTimer(input.Wait)
	defer timer.Stop()
	for {
		mark, err := w.mark(ctx)
		if err != nil {
			return worlds.StreamChunksResponse{}, err
		}
		var result worlds.StreamChunksResponse
		ready := false
		err = w.read(ctx, func(s *store) error {
			var err error
			result, ready, err = s.readChunks(input.Name, start, limit)
			return err
		})
		if err != nil || ready || !time.Now().Before(deadline) {
			return result, err
		}
		if err := w.waitChange(ctx, mark, timer.C); err != nil {
			return worlds.StreamChunksResponse{}, err
		}
	}
}

func (w *World) StreamsGetInfo(ctx context.Context, input worlds.StreamsGetInfoParams) (worlds.StreamInfoResponse, error) {
	var info worlds.StreamInfoResponse
	err := w.read(ctx, func(s *store) error {
		count, closed, err := s.streamState(input.Name)
		info = worlds.StreamInfoResponse{TailIndex: count - 1, Done: closed}
		return err
	})
	return info, err
}

func (w *World) StreamsList(ctx context.Context, input worlds.StreamsListParams) ([]string, error) {
	names := []string{}
	err := w.read(ctx, func(s *store) error {
		// A run's streams are listed whatever their tag.
		rows, err := s.q.QueryContext(s.ctx, "SELECT DISTINCT name FROM stream_chunks WHERE run_id = ? ORDER BY name", string(input.RunID))
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				return err
			}
			names = append(names, name)
		}
		return rows.Err()
	})
	return names, err
}

// A stream's chunks are rows numbered from 1, chunk index 0 being row 1. An
// end marker row follows the last chunk once the stream is closed, and
// nothing is appended after it. A run whose data was deleted keeps only its
// streams' end markers.

// storedBy returns how many chunks a writer of a stream has stored.
func (s *store) storedBy(name, writerID string) (int, error) {
	var stored int
	err := s.q.QueryRowContext(s.ctx, "SELECT stored FROM stream_writers WHERE name = ? AND writer_id = ?", name, writerID).Scan(&stored)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return stored, err
}

// streamState returns how many chunks a stream has and whether it is closed.
// A stream is keyed by its name alone: the run ID is stored with each chunk,
// for StreamsList and purges, but a read, an append, or an info of a stream
// names it only.
//
// It reads the stream's last row alone, so it costs the same however long
// the stream is: chunks fill rows 1 to count, and an end marker is the row
// after them, or row 0 when a purge left only the marker.
func (s *store) streamState(name string) (int, bool, error) {
	var last, eof int
	err := s.q.QueryRowContext(s.ctx, "SELECT idx, eof FROM stream_chunks WHERE name = ? ORDER BY idx DESC LIMIT 1", name).Scan(&last, &eof)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	if eof == 1 {
		return max(last-1, 0), true, nil
	}
	return last, false, nil
}

// endPurgedStream writes the end marker of a new stream of a run whose data
// was deleted, in row 0 as the run's purge leaves its other streams, and
// reports whether it did.
func (s *store) endPurgedStream(runID worlds.RunID, name string) (bool, error) {
	run, err := s.getRunAnyTag(runID)
	if errors.Is(err, worlds.ErrRunNotFound) {
		return false, nil
	}
	if err != nil || !worlds.RunDataExpired(run.Run, s.now()) {
		return false, err
	}
	return true, s.exec("INSERT INTO stream_chunks (name, idx, run_id, tag, data, eof) VALUES (?, 0, ?, ?, NULL, 1)", name, string(runID), s.tagValue())
}

func (s *store) readChunks(name string, start, limit int) (worlds.StreamChunksResponse, bool, error) {
	count, closed, err := s.streamState(name)
	if err != nil {
		return worlds.StreamChunksResponse{}, false, err
	}
	end := max(start, min(start+limit, count))
	result := worlds.StreamChunksResponse{Data: []worlds.StreamChunk{}, Cursor: chunkCursor(end), HasMore: end < count, Done: closed, RetryAfter: streamRetryAfter}
	if end > start {
		rows, err := s.q.QueryContext(s.ctx, "SELECT idx, data FROM stream_chunks WHERE name = ? AND eof = 0 AND idx > ? AND idx <= ? ORDER BY idx", name, start, end)
		if err != nil {
			return worlds.StreamChunksResponse{}, false, err
		}
		defer rows.Close()
		for rows.Next() {
			var idx int
			var data []byte
			if err := rows.Scan(&idx, &data); err != nil {
				return worlds.StreamChunksResponse{}, false, err
			}
			if data == nil {
				data = []byte{}
			}
			result.Data = append(result.Data, worlds.StreamChunk{Index: idx - 1, Data: data})
		}
		if err := rows.Err(); err != nil {
			return worlds.StreamChunksResponse{}, false, err
		}
	}
	return result, len(result.Data) > 0 || closed, nil
}
