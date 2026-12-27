package testsupport

import (
	"context"
	"slices"
	"strconv"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// stream is a stream's chunks, and whether it is closed. A stream is keyed
// by its name alone; its run is kept for StreamsList and purges.
type stream struct {
	runID  worlds.RunID
	chunks [][]byte
	closed bool
}

// streamRetryAfter is how soon a reader of an open stream reads again.
const streamRetryAfter = 50 * time.Millisecond

func (w *AppendOnlyWorld) StreamsWrite(ctx context.Context, input worlds.StreamsWriteParams) error {
	return w.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiParams{RunID: input.RunID, Name: input.Name, Chunks: [][]byte{input.Chunk}})
}

// StreamsWriteMulti appends the chunks, unless the stream is closed. A run
// whose data was deleted takes no more: its new streams are closed.
func (w *AppendOnlyWorld) StreamsWriteMulti(ctx context.Context, input worlds.StreamsWriteMultiParams) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(input.Chunks) == 0 {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	value := w.stream(input.RunID, input.Name)
	if !value.closed {
		for _, chunk := range input.Chunks {
			value.chunks = append(value.chunks, append([]byte{}, chunk...))
		}
	}
	w.signal()
	return nil
}

func (w *AppendOnlyWorld) StreamsClose(ctx context.Context, input worlds.StreamsCloseParams) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.stream(input.RunID, input.Name).closed = true
	w.signal()
	return nil
}

// StreamsGetChunks returns the chunks after the cursor, waiting up to Wait
// for one when there is none and the stream is open.
func (w *AppendOnlyWorld) StreamsGetChunks(ctx context.Context, input worlds.StreamsGetChunksOptions) (worlds.StreamChunksResponse, error) {
	// A cursor is the count of chunks before the next one; one that does
	// not parse is the start of the stream.
	start, _ := strconv.Atoi(input.Cursor)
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
	timer := time.NewTimer(input.Wait)
	defer timer.Stop()
	for {
		w.mu.RLock()
		changed := w.changed
		var chunks [][]byte
		closed := false
		if value, ok := w.streams[input.Name]; ok {
			chunks, closed = value.chunks, value.closed
		}
		w.mu.RUnlock()
		// A start past the last chunk waits for the chunks up to it.
		start = max(start, 0)
		end := max(start, min(start+limit, len(chunks)))
		result := worlds.StreamChunksResponse{Data: []worlds.StreamChunk{}, Cursor: strconv.Itoa(end), HasMore: end < len(chunks), Done: closed, RetryAfter: streamRetryAfter}
		for index := start; index < end; index++ {
			result.Data = append(result.Data, worlds.StreamChunk{Index: index, Data: chunks[index]})
		}
		if len(result.Data) > 0 || closed {
			return result, nil
		}
		select {
		case <-ctx.Done():
			return worlds.StreamChunksResponse{}, ctx.Err()
		case <-timer.C:
			return result, nil
		case <-changed:
		}
	}
}

func (w *AppendOnlyWorld) StreamsGetInfo(ctx context.Context, input worlds.StreamsGetInfoParams) (worlds.StreamInfoResponse, error) {
	if err := ctx.Err(); err != nil {
		return worlds.StreamInfoResponse{}, err
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	value, ok := w.streams[input.Name]
	if !ok {
		return worlds.StreamInfoResponse{TailIndex: -1}, nil
	}
	return worlds.StreamInfoResponse{TailIndex: len(value.chunks) - 1, Done: value.closed}, nil
}

func (w *AppendOnlyWorld) StreamsList(ctx context.Context, input worlds.StreamsListParams) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	names := []string{}
	for name, value := range w.streams {
		if value.runID == input.RunID {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names, nil
}

// stream returns the named stream, creating it, closed when its run's data
// was deleted. The caller holds w.mu.
func (w *AppendOnlyWorld) stream(runID worlds.RunID, name string) *stream {
	value, ok := w.streams[name]
	if !ok {
		value = &stream{runID: runID, closed: w.records.purgedRuns[runID]}
		w.streams[name] = value
	}
	return value
}
