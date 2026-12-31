package postgresworld

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/jackc/pgx/v5"
	"github.com/oklog/ulid/v2"
)

const (
	defaultChunkLimit = 100
	streamRetryAfter  = 50 * time.Millisecond
	// maxNotifyPayload is the longest payload pg_notify takes, in bytes.
	maxNotifyPayload = 7999
)

// A stream's chunks are rows ordered by their chnk_<ULID> id. A stream is
// keyed by its name alone: each chunk stores its run, for StreamsList and
// purges, but appends, reads, and infos name the stream only. An eof row with
// empty data closes the stream. A chunk's index is its position among the
// stream's other chunks. Writers of one stream take its advisory lock, so each
// new id follows the stream's last.

func (w *World) StreamsWrite(ctx context.Context, input worlds.StreamsWriteInput) error {
	return w.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiInput{RunID: input.RunID, Name: input.Name, Chunks: [][]byte{input.Chunk}})
}

func (w *World) StreamsWriteMulti(ctx context.Context, input worlds.StreamsWriteMultiInput) error {
	_, err := w.writeStream(ctx, worlds.StreamsCreateWriteSessionInput{RunID: input.RunID, Name: input.Name}, 0, input.Chunks)
	return err
}

// StreamsCreateWriteSession returns a writer that is also a
// worlds.StreamWriteDeduper.
func (w *World) StreamsCreateWriteSession(_ context.Context, input worlds.StreamsCreateWriteSessionInput) (worlds.StreamWriteSession, error) {
	return &streamWriteSession{StreamWriteSession: worlds.NewDirectStreamWriteSession(w, input), world: w, input: input}, nil
}

type streamWriteSession struct {
	worlds.StreamWriteSession
	world *World
	input worlds.StreamsCreateWriteSessionInput
}

func (s *streamWriteSession) WriteDedupe(ctx context.Context, chunkSeq int, chunks [][]byte) (bool, error) {
	return s.world.writeStream(ctx, s.input, chunkSeq, chunks)
}

// writeStream appends the chunks the writer has not stored, and reports
// whether it had stored them all. A write that names no writer has them all
// to store.
func (w *World) writeStream(ctx context.Context, input worlds.StreamsCreateWriteSessionInput, chunkSeq int, chunks [][]byte) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if len(chunks) == 0 {
		return false, nil
	}
	duplicate := false
	err := w.inTx(ctx, func(tx pgx.Tx) error {
		duplicate = false
		// The run's row lock orders the write against a purge of its data,
		// and a deleted run's streams take no more data.
		expired, swept, err := w.streamRun(ctx, tx, input.RunID)
		if err != nil || swept {
			return err
		}
		last, closed, err := w.lockStream(ctx, tx, input.Name)
		if err != nil {
			return err
		}
		if closed {
			// A closed stream takes no more data: the write is dropped.
			return nil
		}
		if expired {
			// A deleted run's new stream is closed as it is first written.
			id := chunkIDs(last, 1)[0]
			if _, err := tx.Exec(ctx, w.q(`INSERT INTO workflow.workflow_stream_chunks (id, stream_id, run_id, data, eof) VALUES ($1, $2, $3, '', true)`), id, input.Name, input.RunID); err != nil {
				return err
			}
			return announceChunks(ctx, tx, input.Name, id)
		}
		fresh := chunks
		if input.WriterID != "" {
			stored, err := w.storedBy(ctx, tx, input.Name, input.WriterID)
			if err != nil {
				return err
			}
			skip := max(stored-chunkSeq, 0)
			if skip >= len(chunks) {
				duplicate = true
				return nil
			}
			fresh = chunks[skip:]
			if _, err := tx.Exec(ctx, w.q(`INSERT INTO workflow.workflow_stream_writers (stream_id, writer_id, run_id, stored) VALUES ($1, $2, $3, $4)
				ON CONFLICT (stream_id, writer_id) DO UPDATE SET stored = excluded.stored`), input.Name, input.WriterID, input.RunID, chunkSeq+len(chunks)); err != nil {
				return err
			}
		}
		ids := chunkIDs(last, len(fresh))
		values := make([][]byte, len(fresh))
		for i, chunk := range fresh {
			values[i] = chunk
			if values[i] == nil {
				values[i] = []byte{}
			}
		}
		if _, err := tx.Exec(ctx, w.q(`INSERT INTO workflow.workflow_stream_chunks (id, stream_id, run_id, data, eof)
			SELECT c.id, $1, $2, c.data, false FROM unnest($3::varchar[], $4::bytea[]) AS c(id, data)`), input.Name, input.RunID, ids, values); err != nil {
			return err
		}
		return announceChunks(ctx, tx, input.Name, ids...)
	})
	return duplicate, err
}

// storedBy returns how many chunks a writer of a stream has stored.
func (w *World) storedBy(ctx context.Context, tx pgx.Tx, name, writerID string) (int, error) {
	var stored int
	err := tx.QueryRow(ctx, w.q(`SELECT stored FROM workflow.workflow_stream_writers WHERE stream_id = $1 AND writer_id = $2`), name, writerID).Scan(&stored)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	return stored, err
}

func (w *World) StreamsClose(ctx context.Context, input worlds.StreamsCloseInput) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return w.inTx(ctx, func(tx pgx.Tx) error {
		if _, swept, err := w.streamRun(ctx, tx, input.RunID); err != nil || swept {
			return err
		}
		last, closed, err := w.lockStream(ctx, tx, input.Name)
		if err != nil || closed {
			return err
		}
		id := chunkIDs(last, 1)[0]
		if _, err := tx.Exec(ctx, w.q(`INSERT INTO workflow.workflow_stream_chunks (id, stream_id, run_id, data, eof) VALUES ($1, $2, $3, '', true)`), id, input.Name, input.RunID); err != nil {
			return err
		}
		return announceChunks(ctx, tx, input.Name, id)
	})
}

func (w *World) StreamsGetChunks(ctx context.Context, input worlds.StreamsGetChunksInput) (worlds.StreamChunksResponse, error) {
	start, err := worlds.StreamsStartIndex(ctx, w, input)
	if err != nil {
		return worlds.StreamChunksResponse{}, err
	}
	// A cursor that does not decode reads from the start.
	if value, err := strconv.Atoi(input.Cursor); input.Cursor != "" && err == nil && value >= 0 {
		start = value
	}
	limit := input.Limit
	if limit <= 0 {
		limit = defaultChunkLimit
	}
	deadline := time.Now().Add(input.Wait)
	for {
		wake, release := w.notifier.wait(channelStreams, input.Name)
		result, available, err := w.readChunks(ctx, input.Name, start, limit)
		remaining := time.Until(deadline)
		if err != nil || available || result.Done || input.Wait <= 0 || remaining <= 0 {
			release()
			return result, err
		}
		timer := time.NewTimer(min(remaining, w.interval))
		select {
		case <-ctx.Done():
			release()
			return worlds.StreamChunksResponse{}, ctx.Err()
		case <-wake:
		case <-timer.C:
		}
		release()
	}
}

func (w *World) StreamsGetInfo(ctx context.Context, input worlds.StreamsGetInfoInput) (worlds.StreamInfoResponse, error) {
	var info worlds.StreamInfoResponse
	var count int64
	err := w.pool.QueryRow(ctx, w.q(`SELECT count(*) FILTER (WHERE NOT eof), coalesce(bool_or(eof), false) FROM workflow.workflow_stream_chunks WHERE stream_id = $1`), input.Name).Scan(&count, &info.Done)
	if err != nil {
		return worlds.StreamInfoResponse{}, err
	}
	info.TailIndex = int(count) - 1
	return info, nil
}

func (w *World) StreamsList(ctx context.Context, input worlds.StreamsListInput) ([]string, error) {
	rows, err := w.pool.Query(ctx, w.q(`SELECT DISTINCT stream_id COLLATE "C" FROM workflow.workflow_stream_chunks WHERE run_id = $1 ORDER BY 1`), input.RunID)
	if err != nil {
		return nil, err
	}
	return collect(rows, func(row pgx.Row) (string, error) {
		var name string
		err := row.Scan(&name)
		return name, err
	})
}

// streamRun takes the share lock of the row of the run runID, a stream
// write's, and reports whether the run's data was deleted, and whether
// Config.MetadataRetention deleted the run. A deleted run's streams take
// nothing, not even a close, and the write is dropped, as the Workflow
// SDK's world-postgres drops it. A write that waited for the run's
// deletion finds no row, and the deletion's tombstone, read by a statement
// of its own, which sees the deletion's commit.
func (w *World) streamRun(ctx context.Context, tx pgx.Tx, runID worlds.RunID) (expired, swept bool, err error) {
	err = tx.QueryRow(ctx, w.q(`SELECT expired_at IS NOT NULL FROM workflow.workflow_runs WHERE id = $1 FOR SHARE`), runID).Scan(&expired)
	if errors.Is(err, pgx.ErrNoRows) {
		swept, err = w.runSwept(ctx, tx, runID)
	}
	return expired, swept, err
}

// lockStream takes the stream's write lock and returns its last chunk ID and
// whether it is closed.
func (w *World) lockStream(ctx context.Context, tx pgx.Tx, name string) (string, bool, error) {
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, w.schema+streamKey(name)); err != nil {
		return "", false, err
	}
	var last *string
	var closed bool
	err := tx.QueryRow(ctx, w.q(`SELECT max(id), coalesce(bool_or(eof), false) FROM workflow.workflow_stream_chunks WHERE stream_id = $1`), name).Scan(&last, &closed)
	if err != nil || last == nil {
		return "", closed, err
	}
	return *last, closed, nil
}

// readChunks reads the stream's state and chunks in one transaction, so the
// page is consistent with Done.
func (w *World) readChunks(ctx context.Context, name string, start, limit int) (worlds.StreamChunksResponse, bool, error) {
	var result worlds.StreamChunksResponse
	available := false
	err := pgx.BeginTxFunc(ctx, w.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		var closed bool
		var count int64
		err := tx.QueryRow(ctx, w.q(`SELECT coalesce(bool_or(eof), false), count(*) FILTER (WHERE NOT eof) FROM workflow.workflow_stream_chunks WHERE stream_id = $1`), name).Scan(&closed, &count)
		if err != nil {
			return err
		}
		total := int(count)
		result = worlds.StreamChunksResponse{Data: []worlds.StreamChunk{}, Done: closed, RetryAfter: streamRetryAfter, Cursor: strconv.Itoa(start)}
		if start >= total {
			return nil
		}
		end := min(start+limit, total)
		// A chunk of a run Config.MetadataRetention deleted reads as empty,
		// should one have outlived the deletion.
		rows, err := tx.Query(ctx, w.q(`SELECT CASE WHEN EXISTS (SELECT 1 FROM workflow.workflow_swept_runs t WHERE t.run_id = c.run_id) THEN ''::bytea ELSE c.data END
			FROM workflow.workflow_stream_chunks c WHERE c.stream_id = $1 AND NOT c.eof ORDER BY c.id OFFSET $2 LIMIT $3`),
			name, start, end-start)
		if err != nil {
			return err
		}
		index := start
		chunks, err := collect(rows, func(row pgx.Row) (worlds.StreamChunk, error) {
			chunk := worlds.StreamChunk{Index: index}
			index++
			err := row.Scan(&chunk.Data)
			return chunk, err
		})
		if err != nil {
			return err
		}
		result.Data, result.HasMore, result.Cursor = chunks, end < total, strconv.Itoa(end)
		available = true
		return nil
	})
	return result, available, err
}

// purgeStreams deletes the chunks of a run's streams, leaving each empty and
// closed.
func (w *World) purgeStreams(ctx context.Context, tx pgx.Tx, runID worlds.RunID) error {
	rows, err := tx.Query(ctx, w.q(`SELECT DISTINCT stream_id FROM workflow.workflow_stream_chunks WHERE run_id = $1`), runID)
	if err != nil {
		return err
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, table := range []string{"workflow_stream_chunks", "workflow_stream_writers"} {
		if _, err := tx.Exec(ctx, w.q(`DELETE FROM workflow.`+table+` WHERE run_id = $1`), runID); err != nil {
			return err
		}
	}
	for _, name := range names {
		if _, err := tx.Exec(ctx, w.q(`INSERT INTO workflow.workflow_stream_chunks (id, stream_id, run_id, data, eof) VALUES ($1, $2, $3, '', true)`), chunkIDs("", 1)[0], name, runID); err != nil {
			return err
		}
	}
	return nil
}

// chunkIDs returns count new chunk IDs, each after the one before, the first
// after last.
func chunkIDs(last string, count int) []string {
	ids := make([]string, count)
	previous, _ := ulid.ParseStrict(strings.TrimPrefix(last, "chnk_"))
	for i := range ids {
		next := ulid.Make()
		if next.Compare(previous) <= 0 {
			next = incrementULID(previous)
		}
		ids[i], previous = "chnk_"+next.String(), next
	}
	return ids
}

// incrementULID returns the ULID after id.
func incrementULID(id ulid.ULID) ulid.ULID {
	for i := len(id) - 1; i >= 0; i-- {
		id[i]++
		if id[i] != 0 {
			break
		}
	}
	return id
}

// streamKey identifies a stream in its advisory lock.
func streamKey(name string) string {
	sum := sha256.Sum256([]byte(name))
	return hex.EncodeToString(sum[:])
}

// announceChunks sends a workflow_event_chunk notification for each of the
// chunks ids a write appended, in order, in the Workflow SDK's format: the
// last names the first, and the others say it follows, so a reader reads the
// chunks once.
//
// They are sent in the write's transaction, which holds the stream's lock, so
// they arrive in the order of the chunk IDs: the Workflow SDK's reader skips a
// chunk announced after a later one. A stream whose name makes a notification
// too long is not announced, and its readers find its chunks as they poll.
func announceChunks(ctx context.Context, tx pgx.Tx, name string, ids ...string) error {
	payloads := make([]string, len(ids))
	for i, id := range ids {
		chunk := chunkNotification{StreamID: name, ChunkID: id, RangeFollows: true}
		if i == len(ids)-1 {
			chunk.FirstChunkID, chunk.RangeFollows = ids[0], false
		}
		payload, err := json.Marshal(chunk)
		if err != nil {
			return err
		}
		if len(payload) > maxNotifyPayload {
			return nil
		}
		payloads[i] = string(payload)
	}
	_, err := tx.Exec(ctx, `SELECT pg_notify($1, n.payload) FROM unnest($2::text[]) WITH ORDINALITY AS n(payload, place) ORDER BY n.place`, channelStreams, payloads)
	return err
}
