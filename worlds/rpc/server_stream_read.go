package rpc

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// A stream read is a GET of <prefix>/runs/{runId}/streams/{name}, with an
// optional startIndex query parameter that is negative to count back from
// the stream's end. Its body is a sequence of frames in the stream socket's
// encoding:
//
//	frame := u32_be(meta_len) || cbor(meta) || u32_be(body_len) || body
//
// A chunks frame's meta is {type: "chunks", index, numChunks}, where index
// is the index of its first chunk, and its body the chunks, each a u32_be
// length and its bytes. An end frame, {type: "end"}, follows the last chunk
// of a closed stream. An error frame, {type: "error", error}, carries an RPC
// error and ends the body. A ping frame, {type: "ping"}, is sent while no
// chunk arrives, so idle connections stay open. A reader that loses the body
// reads again from the index after the last chunk it received.

const (
	// streamReadRoute is the stream read route under an HTTP prefix.
	streamReadRoute = "/runs/{runId}/streams/{name...}"
	// streamReadPing is how long a stream read waits for a chunk before it
	// sends a ping frame.
	streamReadPing = 15 * time.Second
	// streamReadPoll is how long a stream read waits before it reads again
	// from a World that returned no chunk without waiting.
	streamReadPoll = 100 * time.Millisecond
)

type streamReadFrame struct {
	Type  string     `cbor:"type"`
	Error *wireError `cbor:"error,omitempty"`
}

type streamReadChunks struct {
	Type      string `cbor:"type"`
	Index     int    `cbor:"index"`
	NumChunks int    `cbor:"numChunks"`
}

// StreamReadHandler returns the stream read endpoint for world. Mount it at
// GET <prefix>/runs/{runId}/streams/{name...}, the path HTTPHandler serves it
// at.
func StreamReadHandler(world worlds.World) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		startIndex := 0
		if value := r.URL.Query().Get("startIndex"); value != "" {
			index, err := strconv.Atoi(value)
			if err != nil {
				http.Error(w, "workflow: startIndex must be an integer", http.StatusBadRequest)
				return
			}
			startIndex = index
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Accel-Buffering", "no")
		w.WriteHeader(http.StatusOK)
		readStream(r.Context(), w, world, worlds.StreamsGetChunksOptions{
			RunID:      worlds.RunID(r.PathValue("runId")),
			Name:       r.PathValue("name"),
			StartIndex: startIndex,
			Wait:       streamReadPing,
		})
	})
}

func readStream(ctx context.Context, w http.ResponseWriter, world worlds.World, input worlds.StreamsGetChunksOptions) {
	controller := http.NewResponseController(w)
	lastSent := time.Now()
	send := func(meta any, body []byte) bool {
		frame, err := encodeSocketFrame(meta, body)
		if err != nil {
			return false
		}
		if _, err := w.Write(frame); err != nil {
			return false
		}
		lastSent = time.Now()
		return controller.Flush() == nil
	}
	for {
		started := time.Now()
		page, err := world.StreamsGetChunks(ctx, input)
		if err != nil {
			if ctx.Err() == nil || !errors.Is(err, ctx.Err()) {
				send(streamReadFrame{Type: "error", Error: newRPCError(err)}, nil)
			}
			return
		}
		if len(page.Data) > 0 {
			chunks := make([][]byte, len(page.Data))
			for i, chunk := range page.Data {
				chunks[i] = chunk.Data
			}
			meta := streamReadChunks{Type: "chunks", Index: page.Data[0].Index, NumChunks: len(chunks)}
			if !send(meta, encodeSocketChunks(chunks)) {
				return
			}
		}
		if page.Done && !page.HasMore {
			send(streamReadFrame{Type: "end"}, nil)
			return
		}
		if len(page.Data) == 0 {
			if time.Since(lastSent) >= streamReadPing && !send(streamReadFrame{Type: "ping"}, nil) {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(max(page.RetryAfter, streamReadPoll-time.Since(started))):
			}
		}
		if page.Cursor != "" {
			input.Cursor = page.Cursor
		}
	}
}
