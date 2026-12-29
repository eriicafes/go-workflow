package rpc

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/coder/websocket"
	"github.com/eriicafes/go-workflow/internal/streamsocket"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/fxamacker/cbor/v2"
)

const streamSocketReadLimit = 16 << 20

func (s *Server) streamsWriteSession(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	runID := worlds.RunID(query.Get("runId"))
	if runID == "" {
		http.Error(w, "workflow/rpc: runId is required", http.StatusBadRequest)
		return
	}
	writerID := query.Get("writerId")
	if writerID == "" {
		http.Error(w, "workflow/rpc: writerId is required", http.StatusBadRequest)
		return
	}
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	conn.SetReadLimit(streamSocketReadLimit)
	ctx := r.Context()
	input := worlds.StreamsCreateWriteSessionOptions{RunID: runID, Name: query.Get("name"), WriterID: writerID}
	writer, err := worlds.CreateStreamWriteSession(ctx, s.world, input)
	if err != nil {
		_ = conn.Close(websocket.StatusInternalError, "open stream writer")
		return
	}
	closed := false
	defer func() {
		if !closed {
			_ = writer.Release(context.WithoutCancel(ctx))
		}
	}()
	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return
		}
		reply, end := applySocketRequest(ctx, writer, data)
		if reply != nil {
			if err := conn.Write(ctx, websocket.MessageBinary, reply); err != nil {
				return
			}
		}
		if end {
			closed = true
			_ = conn.Close(websocket.StatusNormalClosure, "closed")
			return
		}
	}
}

// applySocketRequest returns its reply, and whether the stream was closed.
func applySocketRequest(ctx context.Context, writer worlds.StreamWriteSession, data []byte) ([]byte, bool) {
	meta, body, err := streamsocket.DecodeFrame(data)
	var request struct {
		Type      string `cbor:"type"`
		ReqID     *int   `cbor:"reqId"`
		ChunkSeq  int    `cbor:"chunkSeq"`
		NumChunks int    `cbor:"numChunks"`
		WriterID  string `cbor:"writerId"`
	}
	if err == nil {
		err = cbor.Unmarshal(meta, &request)
	}
	if err != nil || request.ReqID == nil {
		reply, _ := streamsocket.EncodeFrame(streamsocket.Reply{Type: "error", Status: http.StatusBadRequest, Message: "invalid request"}, nil)
		return reply, false
	}
	refuse := func(err error) []byte {
		status, retryAfter := http.StatusInternalServerError, ""
		throttled, isThrottled := errors.AsType[*worlds.ThrottleError](err)
		switch {
		case errors.Is(err, worlds.ErrStreamClosed):
			status = http.StatusConflict
		case errors.Is(err, worlds.ErrRunNotFound):
			status = http.StatusNotFound
		case errors.Is(err, worlds.ErrStreamWriterDone):
			status = http.StatusGone
		case isThrottled:
			// The World refused the request for its rate limit, without
			// applying it, so the writer may send it again.
			status = http.StatusTooManyRequests
			if throttled.After > 0 {
				retryAfter = strconv.Itoa(int((throttled.After + time.Second - 1) / time.Second))
			}
		}
		if status == http.StatusInternalServerError {
			slog.Warn("workflow/rpc: stream socket request failed", "type", request.Type, "error", err)
		}
		reply, _ := streamsocket.EncodeFrame(streamsocket.Reply{Type: "error", ReqID: request.ReqID, Status: status, Message: err.Error(), RetryAfter: retryAfter}, nil)
		return reply
	}
	switch request.Type {
	case "write":
		chunks, err := streamsocket.DecodeChunks(body, request.NumChunks)
		if err != nil {
			reply, _ := streamsocket.EncodeFrame(streamsocket.Reply{Type: "error", ReqID: request.ReqID, Status: http.StatusBadRequest, Message: err.Error()}, nil)
			return reply, false
		}
		dedupe := ""
		if deduper, ok := writer.(worlds.StreamWriteDeduper); ok && request.WriterID != "" {
			dedupe, err = writeDedupe(ctx, deduper, request.ChunkSeq, chunks)
		} else {
			err = writer.Write(ctx, request.ChunkSeq, chunks)
		}
		if err != nil {
			return refuse(err), false
		}
		reply, _ := streamsocket.EncodeFrame(streamsocket.Reply{Type: "write_ack", ReqID: request.ReqID, Dedupe: dedupe}, nil)
		return reply, false
	case "close":
		if err := writer.Close(ctx); err != nil {
			return refuse(err), false
		}
		reply, _ := streamsocket.EncodeFrame(streamsocket.Reply{Type: "close_ack", ReqID: request.ReqID}, nil)
		return reply, true
	}
	reply, _ := streamsocket.EncodeFrame(streamsocket.Reply{Type: "error", ReqID: request.ReqID, Status: http.StatusBadRequest, Message: "unknown request type " + request.Type}, nil)
	return reply, false
}

func writeDedupe(ctx context.Context, writer worlds.StreamWriteDeduper, chunkSeq int, chunks [][]byte) (string, error) {
	duplicate, err := writer.WriteDedupe(ctx, chunkSeq, chunks)
	switch {
	case err != nil:
		return "", err
	case duplicate:
		return "duplicate", nil
	}
	return "applied", nil
}
