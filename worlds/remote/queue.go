package remote

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/core"
)

// maxDelivery is the largest delivery body the flow route reads.
const maxDelivery = 8 << 20

// Queue returns the app's flow route, which executes the deliveries the
// server pushes with executor and answers as the Workflow SDK's queue
// handler does. Mount it at POST /.well-known/workflow/v1/flow, or where
// the server's worlds.RemoteExecutor posts.
//
// Without middleware, the route serves only deliveries that carry the
// World's token, or every delivery when the World has none. Middleware
// decides in its place, such as by a signature or the caller's address;
// several wrap the route in order, the first outermost.
func Queue(world *World, executor worlds.Executor, middleware ...func(http.Handler) http.Handler) http.Handler {
	execute := worlds.BoundExecutor{Executor: executor, Runtime: core.NewRuntime(world)}.Execute
	var handler http.Handler = http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		serveDelivery(writer, request, execute)
	})
	if len(middleware) == 0 {
		middleware = []func(http.Handler) http.Handler{requireToken(world.token)}
	}
	for index := len(middleware) - 1; index >= 0; index-- {
		handler = middleware[index](handler)
	}
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodPost {
			respond(writer, http.StatusMethodNotAllowed, map[string]any{"error": "deliveries are POST requests"})
			return
		}
		handler.ServeHTTP(writer, request)
	})
}

// requireToken returns middleware that serves only requests that carry
// token as a bearer token, or every request when token is empty.
func requireToken(token string) func(http.Handler) http.Handler {
	expected := []byte("Bearer " + token)
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			if token != "" && subtle.ConstantTimeCompare([]byte(request.Header.Get("Authorization")), expected) != 1 {
				respond(writer, http.StatusUnauthorized, map[string]any{"error": "unauthorized"})
				return
			}
			next.ServeHTTP(writer, request)
		})
	}
}

// serveDelivery executes the message request carries: its JSON body, with
// its meta in the x-vqs-* headers. It answers {"timeoutSeconds": n} when the
// executor asks for the message again, and {"ok": true} otherwise.
func serveDelivery(writer http.ResponseWriter, request *http.Request, execute func(context.Context, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error)) {
	meta := worlds.QueueMeta{QueueName: request.Header.Get("x-vqs-queue-name"), MessageID: request.Header.Get("x-vqs-message-id")}
	if meta.QueueName == "" || meta.MessageID == "" {
		respond(writer, http.StatusBadRequest, map[string]any{"error": "the delivery has no x-vqs-queue-name or x-vqs-message-id"})
		return
	}
	if _, ok := worlds.QueueWorkflowName(meta.QueueName); !ok && worlds.LockTickQueueName(meta.QueueName) != meta.QueueName {
		respond(writer, http.StatusBadRequest, map[string]any{"error": "queue " + meta.QueueName + " is not served by the flow route"})
		return
	}
	body, err := io.ReadAll(io.LimitReader(request.Body, maxDelivery))
	if err != nil {
		respond(writer, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	var message worlds.QueuePayload
	if err := json.Unmarshal(body, &message); err != nil {
		respond(writer, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	meta.Attempt = max(headerInt(request, "x-vqs-message-attempt"), 1)
	meta.DeliveryCount = max(headerInt(request, "x-vqs-message-delivery-count"), meta.Attempt)
	if created, err := time.Parse(time.RFC3339Nano, request.Header.Get("x-vqs-message-created-at")); err == nil {
		meta.CreatedAt = created
	}
	result, err := execute(request.Context(), message, meta)
	if err != nil {
		respond(writer, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	if result.Timeout != nil {
		respond(writer, http.StatusOK, map[string]any{"timeoutSeconds": result.Timeout.Seconds()})
		return
	}
	respond(writer, http.StatusOK, map[string]any{"ok": true})
}

func headerInt(request *http.Request, name string) int {
	value, _ := strconv.Atoi(request.Header.Get(name))
	return value
}

func respond(writer http.ResponseWriter, status int, body any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(body)
}
