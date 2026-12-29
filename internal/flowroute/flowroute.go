// Package flowroute is the HTTP format of the Workflow SDK's flow route, the
// one its local and Postgres Worlds deliver queue messages with: a POST of
// the message as JSON, its queue name, message ID, attempt, delivery count
// and creation time in the x-vqs-queue-name, x-vqs-message-id,
// x-vqs-message-attempt, x-vqs-message-delivery-count and
// x-vqs-message-created-at headers, and a JSON answer, where
// {"timeoutSeconds": n} asks for the message again after n seconds, 0 being a
// handoff, and anything else acknowledges it.
package flowroute

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// BasePath is the path, under an app's base URL, of the Workflow SDK's routes.
const BasePath = "/.well-known/workflow/v1/"

// Path is the flow route's path under an app's base URL.
const Path = BasePath + "flow"

// AuthHeader is the request header that carries the app's queue key to the
// flow route, the Workflow SDK's QUEUE_AUTH_HEADER.
const AuthHeader = "x-workflow-auth"

// authEnv is the environment variable that, set to off, turns the check of
// the queue key off, as WORKFLOW_QUEUE_AUTH does in the Workflow SDK.
const authEnv = "WORKFLOW_QUEUE_AUTH"

// refusedHeader and refusedCode mark the 401 of a delivery refused for its
// queue key, as the Workflow SDK's runtime marks it.
const (
	refusedHeader = "x-workflow-auth-refused"
	refusedCode   = "QUEUE_AUTH_REFUSED"
)

// MaxRedelivery caps the redelivery delay a flow route asks for with
// timeoutSeconds. A longer delay, including Infinity, is shortened to it.
const MaxRedelivery = 15 * time.Minute

// ErrUnauthorized is the error of a delivery the flow route refused with 401
// Unauthorized.
var ErrUnauthorized = errors.New("workflow: the flow route refused the delivery's credentials")

// maxDelivery is the largest delivery body Handler reads.
const maxDelivery = 8 << 20

// Handler serves the deliveries of the queues whose names start with
// prefix, as the Workflow SDK's createQueueHandler does, executing each with
// execute. It answers {"timeoutSeconds": n} when execute asks for the
// message again, {"ok": true} when it acknowledges it, and 500 when it
// fails. It does not authorize requests.
func Handler(prefix string, execute func(context.Context, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error)) http.Handler {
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
		result, err := execute(request.Context(), message, meta)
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

// Send posts message to the flow route at url with client, nil being
// http.DefaultClient, and returns its answer. header is sent with the
// request; the delivery's own headers take precedence. A 401 is
// ErrUnauthorized, and any other response that is not 2xx, or a request that
// fails, is an error the World retries.
func Send(ctx context.Context, client *http.Client, url string, header http.Header, message worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
	body, err := json.Marshal(message)
	if err != nil {
		return worlds.QueueHandlerResult{}, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return worlds.QueueHandlerResult{}, err
	}
	for name, values := range header {
		request.Header[http.CanonicalHeaderKey(name)] = slices.Clone(values)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("x-vqs-queue-name", meta.QueueName)
	request.Header.Set("x-vqs-message-id", meta.MessageID)
	request.Header.Set("x-vqs-message-attempt", strconv.Itoa(max(meta.Attempt, 1)))
	if meta.DeliveryCount > 0 {
		request.Header.Set("x-vqs-message-delivery-count", strconv.Itoa(meta.DeliveryCount))
	}
	if !meta.CreatedAt.IsZero() {
		request.Header.Set("x-vqs-message-created-at", meta.CreatedAt.UTC().Format("2006-01-02T15:04:05.000Z"))
	}
	if client == nil {
		client = http.DefaultClient
	}
	response, err := client.Do(request)
	if err != nil {
		return worlds.QueueHandlerResult{}, fmt.Errorf("workflow: deliver to %s: %w", url, err)
	}
	defer response.Body.Close()
	data, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return worlds.QueueHandlerResult{}, fmt.Errorf("workflow: read the delivery response from %s: %w", url, err)
	}
	switch {
	case response.StatusCode == http.StatusUnauthorized:
		return worlds.QueueHandlerResult{}, ErrUnauthorized
	case response.StatusCode < 200 || response.StatusCode > 299:
		return worlds.QueueHandlerResult{}, fmt.Errorf("workflow: deliver to %s: %s: %s", url, response.Status, bytes.TrimSpace(data[:min(len(data), 512)]))
	}
	return outcome(data), nil
}

// LocalURL returns the flow route URL of an app on this machine:
// configured, else Path under WORKFLOW_LOCAL_BASE_URL, else Path under
// http://localhost:$PORT, port 3000 when PORT is unset, and the path of
// baseURL, the app's public URL.
func LocalURL(configured, baseURL string) (string, error) {
	if configured != "" {
		return worlds.NormalizeBaseURL(configured)
	}
	if local := os.Getenv("WORKFLOW_LOCAL_BASE_URL"); local != "" {
		normalized, err := worlds.NormalizeBaseURL(local)
		if err != nil {
			return "", fmt.Errorf("workflow: WORKFLOW_LOCAL_BASE_URL: %w", err)
		}
		return normalized + Path, nil
	}
	var basePath string
	if parsed, err := url.Parse(baseURL); err == nil && baseURL != "" {
		basePath = strings.TrimRight(parsed.EscapedPath(), "/")
	}
	port := os.Getenv("PORT")
	if port == "" {
		port = "3000"
	}
	return "http://localhost:" + port + basePath + Path, nil
}

// NewKey returns a new random queue key: 32 random bytes, base64url without
// padding, as the Workflow SDK's generateQueueAuthKey makes them.
func NewKey() string {
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	return base64.RawURLEncoding.EncodeToString(key)
}

// WellFormedKey reports whether value has the shape of a key NewKey returns.
func WellFormedKey(value string) bool {
	if len(value) != 43 {
		return false
	}
	_, err := base64.RawURLEncoding.DecodeString(value)
	return err == nil
}

// SameKey reports whether presented is key, in time independent of their
// contents. An empty key matches nothing.
func SameKey(presented, key string) bool {
	return key != "" && subtle.ConstantTimeCompare([]byte(presented), []byte(key)) == 1
}

// RequireKey wraps route to serve only deliveries whose AuthHeader verify
// accepts, answering others with the Workflow SDK's marked 401. A request
// that is not a POST reaches route, which refuses it as not a delivery. With
// WORKFLOW_QUEUE_AUTH=off, it returns route unchanged.
func RequireKey(route http.Handler, verify func(presented string) bool) http.Handler {
	if strings.EqualFold(strings.TrimSpace(os.Getenv(authEnv)), "off") {
		return route
	}
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == http.MethodPost && !verify(request.Header.Get(AuthHeader)) {
			writer.Header().Set(refusedHeader, "1")
			respondJSON(writer, http.StatusUnauthorized, map[string]any{"error": "Unauthorized queue delivery", "code": refusedCode})
			return
		}
		route.ServeHTTP(writer, request)
	})
}

// outcome returns the handler result of a flow route's JSON answer.
func outcome(data []byte) worlds.QueueHandlerResult {
	var result struct {
		TimeoutSeconds *float64 `json:"timeoutSeconds"`
	}
	if json.Unmarshal(data, &result) != nil || result.TimeoutSeconds == nil {
		// An answer that is not an object with timeoutSeconds acknowledges.
		return worlds.QueueHandlerResult{}
	}
	seconds := *result.TimeoutSeconds
	if math.IsNaN(seconds) || seconds*float64(time.Second) > float64(MaxRedelivery) {
		return worlds.RedeliverAfter(MaxRedelivery)
	}
	return worlds.RedeliverAfter(time.Duration(seconds * float64(time.Second)))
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
