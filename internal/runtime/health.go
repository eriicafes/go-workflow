package runtime

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/eriicafes/go-workflow/internal/envelope"
	"github.com/eriicafes/go-workflow/worlds"
)

// AnswerHealthCheck writes the answer to check to world and closes its
// stream, as the Workflow SDK's handleHealthCheckMessage does: a JSON object
// with healthy, correlationId, specVersion, timestamp, and, for a ProbeRunID
// of a World that encrypts runs, the run's encryptionPublicKey.
func AnswerHealthCheck(ctx context.Context, world worlds.World, check worlds.HealthCheckPayload) error {
	answer := map[string]any{
		"healthy":       true,
		"correlationId": check.CorrelationID,
		"specVersion":   worlds.SpecVersion,
		"timestamp":     time.Now().UnixMilli(),
	}
	if check.ProbeRunID != "" {
		// The key is best-effort: the caller falls back to a key lookup.
		keys, err := worlds.RunKeysFor(ctx, world, check.ProbeRunID, world.DeploymentID())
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
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: runID, Name: name, Chunk: data}); err != nil {
		return err
	}
	return world.StreamsClose(ctx, worlds.StreamsCloseParams{RunID: runID, Name: name})
}

// HealthCheckRunID returns the run ID a health check's answer is written
// under: wrun_hc_ and its correlation ID, which names no real run.
func HealthCheckRunID(correlationID string) worlds.RunID {
	return worlds.RunID("wrun_hc_" + correlationID)
}

// HealthCheckStreamName returns the name of a health check's answer stream.
func HealthCheckStreamName(correlationID string) string {
	return "__health_check__" + correlationID
}
