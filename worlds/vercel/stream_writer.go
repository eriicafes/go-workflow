package vercelworld

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// Resend bounds for a write whose outcome is unknown. The first resend goes
// out at once, and each later one waits streamResendBase, doubling. None
// starts once streamResendDeadline has passed, so a step blocked on the write
// fails while it still has time to be retried.
const streamResendMaxAttempts = 4

var (
	streamResendBase     = 500 * time.Millisecond
	streamResendDeadline = 15 * time.Second
)

// streamWriter writes a stream through HTTP for one writer. Each write names
// the writer and the position of its first chunk among the writer's chunks.
// Once the backend has answered one of the writer's writes with how it
// deduplicated it, a write whose outcome is unknown is sent again unchanged:
// the backend stores it if the earlier attempt never landed, and only
// acknowledges it if it did.
type streamWriter struct {
	worlds.StreamWriteSession
	world *World
	input worlds.StreamsCreateWriteSessionOptions
	// dedupes is set once the backend has shown that it deduplicates the
	// writer's writes.
	dedupes bool
}

func (w *streamWriter) WriterID() string { return w.input.WriterID }

func (w *streamWriter) Acknowledged(dedupe string) {
	if dedupe == "applied" || dedupe == "duplicate" {
		w.dedupes = true
	}
}

// WriteAt sends chunks in requests of at most streamChunksPerWrite, so a
// failed request is sent again alone.
func (w *streamWriter) WriteAt(ctx context.Context, chunkSeq int, chunks [][]byte) error {
	for start := 0; start < len(chunks); start += streamChunksPerWrite {
		page := chunks[start:min(start+streamChunksPerWrite, len(chunks))]
		_, err := w.put(ctx, chunkSeq+start, page, false)
		if unknownWriteOutcome(ctx, err) {
			err = w.Resend(ctx, err, chunkSeq+start, page)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// put sends one write and returns how the backend deduplicated it.
func (w *streamWriter) put(ctx context.Context, chunkSeq int, chunks [][]byte, resend bool) (string, error) {
	header := http.Header{}
	header.Set("X-Stream-Writer-Id", w.input.WriterID)
	header.Set("X-Stream-Chunk-Seq", strconv.Itoa(chunkSeq))
	if resend {
		header.Set("X-Stream-Write-Resend", "true")
	}
	answer, err := w.world.putChunks(ctx, w.input.RunID, w.input.Name, chunks, header)
	if statusOf(err) == http.StatusConflict {
		// The stream takes no more chunks, so retrying the step can't help.
		err = worlds.FatalError{Cause: err}
	}
	dedupe := answer.Get("X-Stream-Write-Dedupe")
	w.Acknowledged(dedupe)
	return dedupe, err
}

// unknownWriteOutcome reports whether a write that failed with err may be
// stored: it was sent, and the backend did not answer or answered a 5xx.
func unknownWriteOutcome(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if status := statusOf(err); status != 0 {
		return status >= http.StatusInternalServerError
	}
	_, sent := errors.AsType[*transientError](err)
	return sent && !connectFailure(ctx, err)
}

// Resend sends a write whose outcome is unknown again until the backend
// acknowledges it, within the resend bounds. It is sent again after no
// answer, a 5xx or a 429. Any other answer is the backend's last word.
func (w *streamWriter) Resend(ctx context.Context, reason error, chunkSeq int, chunks [][]byte) error {
	log := slog.With("runId", w.input.RunID, "stream", w.input.Name, "writerId", w.input.WriterID, "chunkSeq", chunkSeq, "chunks", len(chunks), "reason", reason)
	if !w.dedupes {
		log.Warn("workflow/vercel: stream write outcome unknown", "outcome", "unsupported")
		return &worlds.StreamWriteOutcomeUnknownError{Reason: reason, Cause: reason}
	}
	started := time.Now()
	failure, resends := reason, 0
	for resends < streamResendMaxAttempts {
		if resends > 0 {
			wait := streamResendBase << (resends - 1)
			if time.Since(started)+wait > streamResendDeadline || sleep(ctx, wait) != nil {
				break
			}
		}
		resends++
		dedupe, err := w.put(ctx, chunkSeq, chunks, true)
		if err == nil {
			outcome := "resent-acked"
			if dedupe == "duplicate" {
				outcome = "resent-duplicate-acked"
			}
			log.Info("workflow/vercel: stream write outcome unknown", "outcome", outcome, "resends", resends)
			return nil
		}
		failure = err
		status := statusOf(err)
		if status == http.StatusConflict {
			log.Warn("workflow/vercel: stream write outcome unknown", "outcome", "failed", "resends", resends, "error", failure)
			return failure
		}
		if status != 0 && status < http.StatusInternalServerError && status != http.StatusTooManyRequests {
			break
		}
	}
	log.Warn("workflow/vercel: stream write outcome unknown", "outcome", "failed", "resends", resends, "error", failure)
	return &worlds.StreamWriteOutcomeUnknownError{Reason: reason, Resends: resends, Cause: failure}
}
