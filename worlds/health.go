package worlds

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"time"

	"github.com/eriicafes/go-workflow/internal/envelope"
)

// AnswerHealthCheck writes the answer to check to world and closes its
// stream, as the Workflow SDK's handleHealthCheckMessage does: a JSON object
// with healthy, correlationId, specVersion, timestamp, and, for a ProbeRunID
// of a World that encrypts runs, the run's encryptionPublicKey.
func AnswerHealthCheck(ctx context.Context, world World, check HealthCheckPayload) error {
	answer := map[string]any{
		"healthy":       true,
		"correlationId": check.CorrelationID,
		"specVersion":   SpecVersion,
		"timestamp":     time.Now().UnixMilli(),
	}
	if check.ProbeRunID != "" {
		// The key is best-effort: the caller falls back to a key lookup.
		keys, err := RunKeysFor(ctx, world, check.ProbeRunID, world.DeploymentID())
		switch {
		case err != nil:
			log.Printf("workflow: health check %s could not derive a run public key; the caller will fall back to a key lookup: %v", check.CorrelationID, err)
		case keys != nil:
			answer["encryptionPublicKey"] = envelope.EncodePublicKey(keys.PublicKey)
		}
	}
	data, err := json.Marshal(answer)
	if err != nil {
		return err
	}
	runID, name := HealthCheckRunID(check.CorrelationID), HealthCheckStreamName(check.CorrelationID)
	if err := world.StreamsWrite(ctx, StreamsWriteParams{RunID: runID, Name: name, Chunk: data}); err != nil {
		return err
	}
	return world.StreamsClose(ctx, StreamsCloseParams{RunID: runID, Name: name})
}

// HealthCheckRunID returns the run ID a health check's answer is written
// under: wrun_hc_ and its correlation ID, which names no real run.
func HealthCheckRunID(correlationID string) RunID { return RunID("wrun_hc_" + correlationID) }

// HealthCheckStreamName returns the name of a health check's answer stream.
func HealthCheckStreamName(correlationID string) string {
	return "__health_check__" + correlationID
}

// WithHealthCheck wraps handler, an app's flow route, to answer a request
// with a __health query parameter as the Workflow SDK's withHealthCheck
// does: 200 with the JSON object {healthy, endpoint, specVersion}, endpoint
// the request's path, with CORS headers that let another origin check, and
// 204 to an OPTIONS preflight. A nil handler answers other requests with 404.
func WithHealthCheck(handler http.Handler) http.Handler {
	if handler == nil {
		handler = http.NotFoundHandler()
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !r.URL.Query().Has("__health") {
			handler.ServeHTTP(w, r)
			return
		}
		header := w.Header()
		header.Set("Access-Control-Allow-Origin", "*")
		header.Set("Access-Control-Allow-Methods", "POST, OPTIONS, GET, HEAD")
		header.Set("Access-Control-Allow-Headers", "Content-Type")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		header.Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"healthy": true, "endpoint": r.URL.Path, "specVersion": SpecVersion})
	})
}
