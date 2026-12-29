package rpc

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/eriicafes/go-workflow/internal/streamsocket"
	"github.com/eriicafes/go-workflow/worlds"
)

const (
	// streamReadPing is how long a read is idle before it sends a ping.
	streamReadPing = 15 * time.Second
	// streamReadPoll is the wait before reading again from a World that returned no
	// chunk without waiting.
	streamReadPoll = 100 * time.Millisecond
)

type streamReadChunks struct {
	Type      string `cbor:"type"`
	Index     int    `cbor:"index"`
	NumChunks int    `cbor:"numChunks"`
}

func (s *Server) streamsRead(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	runID := worlds.RunID(query.Get("runId"))
	if runID == "" {
		http.Error(w, "workflow/rpc: runId is required", http.StatusBadRequest)
		return
	}
	startIndex := 0
	if value := query.Get("startIndex"); value != "" {
		index, err := strconv.Atoi(value)
		if err != nil {
			http.Error(w, "workflow/rpc: startIndex must be an integer", http.StatusBadRequest)
			return
		}
		startIndex = index
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	readStream(r.Context(), w, s.world, worlds.StreamsGetChunksOptions{
		RunID:      runID,
		Name:       query.Get("name"),
		StartIndex: startIndex,
		Wait:       streamReadPing,
	})
}

func readStream(ctx context.Context, w http.ResponseWriter, world worlds.World, input worlds.StreamsGetChunksOptions) {
	controller := http.NewResponseController(w)
	lastSent := time.Now()
	send := func(meta any, body []byte) bool {
		frame, err := streamsocket.EncodeFrame(meta, body)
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
				send(frameHeader{Type: "error", Error: newRPCError(err)}, nil)
			}
			return
		}
		if len(page.Data) > 0 {
			chunks := make([][]byte, len(page.Data))
			for i, chunk := range page.Data {
				chunks[i] = chunk.Data
			}
			meta := streamReadChunks{Type: "chunks", Index: page.Data[0].Index, NumChunks: len(chunks)}
			if !send(meta, streamsocket.EncodeChunks(chunks)) {
				return
			}
		}
		if page.Done && !page.HasMore {
			send(frameHeader{Type: "end"}, nil)
			return
		}
		if len(page.Data) == 0 {
			if time.Since(lastSent) >= streamReadPing && !send(frameHeader{Type: "ping"}, nil) {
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
