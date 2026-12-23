package rpc

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// maxDelivery is the largest delivery body a queue handler reads.
const maxDelivery = 8 << 20

// QueueHandler executes a delivered message, as an Executor bound to a
// Runtime does.
type QueueHandler func(ctx context.Context, message worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error)

// NewQueueHandler returns the route that serves the deliveries of the queues
// whose names start with prefix, as the Workflow SDK's createQueueHandler
// does: a POST of the message as JSON, with its meta in the x-vqs-* headers,
// which RemoteExecutor sends. It answers {"timeoutSeconds": n} when handler
// asks for the message again, {"ok": true} when it acknowledges it, and 500
// when it fails. It does not authorize requests.
func NewQueueHandler(prefix string, handler QueueHandler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodPost {
			respondJSON(writer, http.StatusMethodNotAllowed, map[string]any{"error": "deliveries are POST requests"})
			return
		}
		meta := worlds.QueueMeta{QueueName: request.Header.Get("x-vqs-queue-name"), MessageID: request.Header.Get("x-vqs-message-id")}
		if meta.QueueName == "" || meta.MessageID == "" {
			respondJSON(writer, http.StatusBadRequest, map[string]any{"error": "the delivery has no x-vqs-queue-name or x-vqs-message-id"})
			return
		}
		if !strings.HasPrefix(meta.QueueName, prefix) {
			respondJSON(writer, http.StatusBadRequest, map[string]any{"error": "queue " + meta.QueueName + " is not served by this route, which serves " + prefix})
			return
		}
		body, err := io.ReadAll(io.LimitReader(request.Body, maxDelivery))
		if err != nil {
			respondJSON(writer, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		var message worlds.QueuePayload
		if err := json.Unmarshal(body, &message); err != nil {
			respondJSON(writer, http.StatusBadRequest, map[string]any{"error": "could not decode the delivery: " + err.Error()})
			return
		}
		meta.Attempt = max(headerInt(request, "x-vqs-message-attempt"), 1)
		meta.DeliveryCount = max(headerInt(request, "x-vqs-message-delivery-count"), meta.Attempt)
		if created, err := time.Parse(time.RFC3339Nano, request.Header.Get("x-vqs-message-created-at")); err == nil {
			meta.CreatedAt = created
		}
		result, err := handler(request.Context(), message, meta)
		if err != nil {
			respondJSON(writer, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			return
		}
		if result.Timeout != nil {
			respondJSON(writer, http.StatusOK, map[string]any{"timeoutSeconds": result.Timeout.Seconds()})
			return
		}
		respondJSON(writer, http.StatusOK, map[string]any{"ok": true})
	})
}

func headerInt(request *http.Request, name string) int {
	value, _ := strconv.Atoi(request.Header.Get(name))
	return value
}

func respondJSON(writer http.ResponseWriter, status int, body any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(body)
}
