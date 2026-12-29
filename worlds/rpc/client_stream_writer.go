package rpc

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// The first resend goes out at once, and each later one waits streamResendBase,
// doubling. None starts once streamResendDeadline has passed.
const (
	streamResendAttempts = 4
	streamResendDeadline = 15 * time.Second
)

var streamResendBase = 500 * time.Millisecond

// streamWriter sends a write whose outcome is unknown again only once the server
// has answered one with a dedupe. Until then the write fails, since sending it
// again could store it twice.
type streamWriter struct {
	worlds.StreamWriteSession
	client  *Client
	input   worlds.StreamsCreateWriteSessionOptions
	dedupes bool
}

func (w *streamWriter) WriterID() string { return w.input.WriterID }

func (w *streamWriter) Acknowledged(dedupe string) {
	if dedupe != "" {
		w.dedupes = true
	}
}

func (w *streamWriter) Write(ctx context.Context, chunkSeq int, chunks [][]byte) error {
	if len(chunks) == 0 {
		return nil
	}
	err := w.send(ctx, chunkSeq, chunks)
	if unknownWriteOutcome(err) {
		return w.Resend(ctx, err, chunkSeq, chunks)
	}
	return err
}

// Resend treats no answer, a 5xx and a 429 as an outcome still unknown.
func (w *streamWriter) Resend(ctx context.Context, reason error, chunkSeq int, chunks [][]byte) error {
	if !w.dedupes {
		return &worlds.StreamWriteOutcomeUnknownError{Reason: reason, Cause: reason}
	}
	failure := reason
	resends := 0
	deadline := time.Now().Add(streamResendDeadline)
	for resends < streamResendAttempts {
		if resends > 0 {
			wait := streamResendBase << (resends - 1)
			if time.Now().Add(wait).After(deadline) {
				break
			}
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return &worlds.StreamWriteOutcomeUnknownError{Reason: reason, Resends: resends, Cause: failure}
			case <-timer.C:
			}
		}
		resends++
		err := w.send(ctx, chunkSeq, chunks)
		if err == nil || errors.Is(err, worlds.ErrStreamClosed) {
			return err
		}
		failure = err
		if !unknownWriteOutcome(err) && statusOf(err) != http.StatusTooManyRequests {
			break
		}
	}
	return &worlds.StreamWriteOutcomeUnknownError{Reason: reason, Resends: resends, Cause: failure}
}

func (w *streamWriter) send(ctx context.Context, chunkSeq int, chunks [][]byte) error {
	var result streamsWriteOutput
	err := w.client.call(ctx, "streams.writeMulti", streamsWriteInput{RunID: w.input.RunID, Name: w.input.Name, WriterID: w.input.WriterID, ChunkSeq: chunkSeq, Chunks: chunks}, &result)
	w.Acknowledged(result.Dedupe)
	if errors.Is(err, worlds.ErrStreamClosed) {
		// The stream takes no more chunks, so retrying the step can't help.
		return worlds.FatalError{Cause: err}
	}
	return err
}

func unknownWriteOutcome(err error) bool {
	status := statusOf(err)
	return err != nil && (status == 0 || status >= http.StatusInternalServerError)
}

// statusOf returns 0 when the server did not answer.
func statusOf(err error) int {
	if failure, ok := errors.AsType[interface {
		error
		HTTPStatus() int
	}](err); ok {
		return failure.HTTPStatus()
	}
	return 0
}
