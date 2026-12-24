package runtime

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/eriicafes/go-workflow/internal/devalue"
	"github.com/eriicafes/go-workflow/worlds"
)

// A webhook's metadata says how it responds: 202 Accepted, a static Response,
// or, with respondWith "manual", the Response a step writes to the request's
// response stream. Each request resumes the webhook's hook with a Request
// whose body is a byte stream of the run, which only steps read.

// WebhookPath is the path, under an app's base URL, that webhook URLs are
// made with: the Workflow SDK's /.well-known/workflow/v1/webhook/ followed by
// the hook token.
const WebhookPath = "/.well-known/workflow/v1/webhook/"

// WebhookURL returns the URL of the webhook with token under baseURL, the
// app's base URL.
func WebhookURL(baseURL, token string) string {
	return strings.TrimRight(baseURL, "/") + WebhookPath + url.PathEscape(token)
}

const (
	// webhookRequestMaxBytes bounds a webhook request body.
	webhookRequestMaxBytes = 128 << 10
	// webhookStreamPollWait is how long one read of a response stream waits.
	webhookStreamPollWait = time.Second
)

// StreamRef refers to a stream of a run, as a payload's ReadableStream and
// WritableStream values do. A ReadableStream made from a body in memory holds
// the body in BodyInit instead of naming a stream.
type StreamRef struct {
	Name string
	// Type is "bytes" for a byte stream, and empty for a stream of values.
	Type string
	// StartIndex is the chunk a ReadableStream starts reading at, when set.
	StartIndex *int
	// Framing is "framed-v1" for a byte stream whose chunks are each
	// prefixed with their big-endian u32 length.
	Framing string
	// BodyInit is the body of a ReadableStream made from it.
	BodyInit []byte
	// RunID is the run of a WritableStream's stream, when it names one.
	RunID string
}

const (
	// ReadableStreamType and WritableStreamType are the devalue types of a
	// stream reference.
	ReadableStreamType = "ReadableStream"
	WritableStreamType = "WritableStream"
	// StreamTypeBytes is the Type of a byte stream.
	StreamTypeBytes = "bytes"
	// ByteStreamFraming names the length-prefixed framing of a byte stream.
	ByteStreamFraming = "framed-v1"
)

// readableRef and writableRef are the Workflow SDK's ReadableStream and
// WritableStream values, in the SDK's field order.
type readableRef struct {
	Name       string `json:"name"`
	Type       string `json:"type,omitempty"`
	StartIndex *int   `json:"startIndex,omitempty"`
	Framing    string `json:"framing,omitempty"`
}

type bodyRef struct {
	BodyInit []byte `json:"bodyInit"`
}

type writableRef struct {
	Name  string `json:"name"`
	RunID string `json:"runId,omitempty"`
}

// Reduce returns the reference as a value of typ, ReadableStreamType or
// WritableStreamType.
func (r StreamRef) Reduce(typ string) devalue.Reduced {
	if typ == WritableStreamType {
		return devalue.Reduced{Type: typ, Value: writableRef{Name: r.Name, RunID: r.RunID}}
	}
	if r.Name == "" {
		return devalue.Reduced{Type: typ, Value: bodyRef{BodyInit: r.BodyInit}}
	}
	return devalue.Reduced{Type: typ, Value: readableRef{Name: r.Name, Type: r.Type, StartIndex: r.StartIndex, Framing: r.Framing}}
}

// ParseStreamRef returns the reference a decoded value of typ holds, or nil
// for a nil value.
func ParseStreamRef(value any, typ string) (*StreamRef, error) {
	reduced, ok := value.(devalue.Reduced)
	if !ok {
		if value == nil {
			return nil, nil
		}
		return nil, fmt.Errorf("%w: stream reference is %T", worlds.ErrPayloadInvalid, value)
	}
	fields, ok := reduced.Value.(map[string]any)
	if reduced.Type != typ || !ok {
		return nil, fmt.Errorf("%w: %s is not a %s", worlds.ErrPayloadInvalid, reduced.Type, typ)
	}
	ref := &StreamRef{}
	ref.Name, _ = fields["name"].(string)
	ref.Type, _ = fields["type"].(string)
	ref.Framing, _ = fields["framing"].(string)
	ref.RunID, _ = fields["runId"].(string)
	if index, ok := fields["startIndex"].(float64); ok {
		start := int(index)
		ref.StartIndex = &start
	}
	_, hasBody := fields["bodyInit"]
	switch body := fields["bodyInit"].(type) {
	case []byte:
		ref.BodyInit = body
	case string:
		ref.BodyInit = []byte(body)
	}
	if ref.Name == "" && (typ == WritableStreamType || !hasBody) {
		return nil, fmt.Errorf("%w: a %s that names no stream", worlds.ErrPayloadInvalid, typ)
	}
	return ref, nil
}

// WebhookRequest is the Request value that resumes a webhook's hook.
type WebhookRequest struct {
	Method string
	URL    string
	Header http.Header
	// Body is the request body's byte stream, or nil for a request without
	// one.
	Body *StreamRef
	// ResponseWritable is the stream a manual webhook's response is written
	// to, or nil for a webhook that does not respond manually.
	ResponseWritable *StreamRef
}

// MarshalPayload encodes the request as a Request value.
func (r WebhookRequest) MarshalPayload() (any, error) {
	value := map[string]any{"method": r.Method, "url": r.URL, "headers": r.Header, "body": nil, "duplex": "half"}
	if value["headers"] == nil {
		value["headers"] = http.Header{}
	}
	if r.Body != nil {
		value["body"] = r.Body.Reduce(ReadableStreamType)
	}
	if r.ResponseWritable != nil {
		value["responseWritable"] = r.ResponseWritable.Reduce(WritableStreamType)
	}
	return devalue.Reduced{Type: "Request", Value: value}, nil
}

// UnmarshalPayload decodes a Request value.
func (r *WebhookRequest) UnmarshalPayload(decode func(any) error) error {
	var reduced devalue.Reduced
	if err := decode(&reduced); err != nil {
		return err
	}
	fields, ok := reduced.Value.(map[string]any)
	if reduced.Type != "Request" || !ok {
		return fmt.Errorf("%w: %s is not a Request", worlds.ErrPayloadInvalid, reduced.Type)
	}
	r.Method, _ = fields["method"].(string)
	r.URL, _ = fields["url"].(string)
	r.Header, _ = fields["headers"].(http.Header)
	var err error
	if r.Body, err = ParseStreamRef(fields["body"], ReadableStreamType); err != nil {
		return err
	}
	r.ResponseWritable, err = ParseStreamRef(fields["responseWritable"], WritableStreamType)
	return err
}

// WebhookResponse is the Response value a webhook answers with. A zero
// Status is sent as 200.
type WebhookResponse struct {
	Status     int
	StatusText string
	Header     http.Header
	// Body is the response body, a ReadableStream made from it or naming a
	// byte stream of the run.
	Body *StreamRef
}

// MarshalPayload encodes the response as a Response value.
func (r WebhookResponse) MarshalPayload() (any, error) {
	status := r.Status
	if status == 0 {
		status = http.StatusOK
	}
	statusText := r.StatusText
	if statusText == "" {
		statusText = http.StatusText(status)
	}
	header := r.Header
	if header == nil {
		header = http.Header{}
	}
	value := map[string]any{"type": "default", "url": "", "status": status, "statusText": statusText, "headers": header, "body": nil, "redirected": false}
	if r.Body != nil {
		value["body"] = r.Body.Reduce(ReadableStreamType)
	}
	return devalue.Reduced{Type: "Response", Value: value}, nil
}

// UnmarshalPayload decodes a Response value.
func (r *WebhookResponse) UnmarshalPayload(decode func(any) error) error {
	var reduced devalue.Reduced
	if err := decode(&reduced); err != nil {
		return err
	}
	fields, ok := reduced.Value.(map[string]any)
	if reduced.Type != "Response" || !ok {
		return fmt.Errorf("%w: %s is not a Response", worlds.ErrPayloadInvalid, reduced.Type)
	}
	if status, ok := fields["status"].(float64); ok {
		r.Status = int(status)
	}
	r.StatusText, _ = fields["statusText"].(string)
	r.Header, _ = fields["headers"].(http.Header)
	var err error
	r.Body, err = ParseStreamRef(fields["body"], ReadableStreamType)
	return err
}

// WebhookMetadata is a webhook's metadata as it is recorded: respondWith is
// "manual" or the static Response.
// A webhook that answers 202 Accepted has no metadata.
type WebhookMetadata struct {
	// Manual holds each request open until a step responds to it.
	Manual bool
	// Response is sent to every request when set.
	Response *WebhookResponse
}

// MarshalPayload encodes the metadata as {respondWith}.
func (m WebhookMetadata) MarshalPayload() (any, error) {
	if m.Manual {
		return map[string]any{"respondWith": "manual"}, nil
	}
	return map[string]any{"respondWith": m.Response}, nil
}

// UnmarshalPayload decodes {respondWith}.
func (m *WebhookMetadata) UnmarshalPayload(decode func(any) error) error {
	var fields struct {
		RespondWith any `json:"respondWith"`
	}
	if err := decode(&fields); err != nil {
		return err
	}
	switch respondWith := fields.RespondWith.(type) {
	case nil:
	case string:
		if respondWith != "manual" {
			return fmt.Errorf("%w: respondWith %q", worlds.ErrPayloadInvalid, respondWith)
		}
		m.Manual = true
	case devalue.Reduced:
		m.Response = &WebhookResponse{}
		return decode(&struct {
			RespondWith *WebhookResponse `json:"respondWith"`
		}{m.Response})
	default:
		return fmt.Errorf("%w: respondWith is %T", worlds.ErrPayloadInvalid, respondWith)
	}
	return nil
}

// WebhookHandler serves a webhook's requests, as core.Webhook documents.
func WebhookHandler(world worlds.World) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token := r.PathValue("token")
		if token == "" {
			if i := strings.LastIndex(r.URL.Path, WebhookPath); i >= 0 {
				token = r.URL.Path[i+len(WebhookPath):]
			}
		}
		if token == "" || token == "." || token == ".." || strings.Contains(token, "/") {
			http.Error(w, (&worlds.HookNotFoundError{}).Error(), http.StatusNotFound)
			return
		}
		ctx, span := StartHookResumeSpan(r.Context(), token)
		var err error
		defer func() { EndHookResumeSpan(span, err) }()
		hook, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenParams{Token: token})
		if errors.As(err, new(*worlds.HookNotFoundError)) || err == nil && !hook.IsWebhook {
			err = &worlds.HookNotFoundError{Token: token}
			http.Error(w, (&worlds.HookNotFoundError{}).Error(), http.StatusNotFound)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		TraceHookResume(span, hook)
		keys, err := worlds.RunKeysFor(ctx, world, hook.RunID, hook.ResumeContext.DeploymentID)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		var metadata WebhookMetadata
		if err := worlds.DecodePayload(hook.Metadata, keys, &metadata); err != nil {
			http.Error(w, fmt.Errorf("workflow: decode webhook metadata: %w", err).Error(), http.StatusInternalServerError)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, webhookRequestMaxBytes))
		if err != nil {
			var maxBytesError *http.MaxBytesError
			if errors.As(err, &maxBytesError) {
				http.Error(w, worlds.ErrWebhookRequestTooLarge.Error(), http.StatusRequestEntityTooLarge)
				return
			}
			http.Error(w, fmt.Errorf("workflow: read webhook body: %w", err).Error(), http.StatusBadRequest)
			return
		}
		request := WebhookRequest{Method: r.Method, URL: requestURL(r), Header: r.Header.Clone()}
		// The body is written before the resume, so a step never waits on a
		// body that is not coming. A resume that is refused leaves the
		// stream unreferenced in the run.
		if len(body) > 0 {
			request.Body = &StreamRef{Name: worlds.NewStreamName(), Type: StreamTypeBytes, Framing: ByteStreamFraming}
			if err := writeByteStream(ctx, world, hook.RunID, request.Body.Name, body); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
		}
		if metadata.Manual {
			request.ResponseWritable = &StreamRef{Name: worlds.NewStreamName()}
		}
		options, err := worlds.HookPayloadOptions(ctx, worlds.NewClient(world), hook)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		payload, err := worlds.EncodePayload(request, options)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if _, err = worlds.ResumeHook(ctx, world, hook, payload, ""); err != nil {
			status := http.StatusInternalServerError
			switch {
			case errors.As(err, new(*worlds.HookForceClaimedError)):
				status = http.StatusServiceUnavailable
			case errors.As(err, new(*worlds.RunExpiredError)), errors.As(err, new(*worlds.HookNotFoundError)), errors.Is(err, worlds.ErrHookNotActive):
				// Another run that took the token over is served by its own
				// requests, so this one is refused rather than redirected.
				status, err = http.StatusNotFound, &worlds.HookNotFoundError{Token: token}
				owner, lookupErr := world.HooksGetByToken(ctx, worlds.HooksGetByTokenParams{Token: token})
				switch {
				case lookupErr == nil && owner.HookID != hook.HookID:
					status, err = http.StatusServiceUnavailable, &worlds.HookForceClaimedError{Token: token, RunID: owner.RunID, HookID: owner.HookID}
				case lookupErr != nil && !errors.As(lookupErr, new(*worlds.HookNotFoundError)):
					status, err = http.StatusInternalServerError, lookupErr
				}
			}
			http.Error(w, err.Error(), status)
			return
		}
		switch {
		case metadata.Manual:
			response, err := readWebhookResponse(ctx, world, hook.RunID, request.ResponseWritable.Name, keys)
			if err != nil {
				status := http.StatusInternalServerError
				if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
					status = http.StatusGatewayTimeout
				}
				http.Error(w, err.Error(), status)
				return
			}
			writeWebhookResponse(ctx, w, world, hook.RunID, response)
		case metadata.Response != nil:
			writeWebhookResponse(ctx, w, world, hook.RunID, *metadata.Response)
		default:
			w.WriteHeader(http.StatusAccepted)
		}
	})
}

// requestURL returns the absolute URL of a request a server received, whose
// URL holds only its path and query: the scheme of its connection, or of
// X-Forwarded-Proto behind a proxy, and its Host.
func requestURL(r *http.Request) string {
	if r.URL.IsAbs() {
		return r.URL.String()
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	if forwarded, _, _ := strings.Cut(r.Header.Get("X-Forwarded-Proto"), ","); forwarded == "http" || forwarded == "https" {
		scheme = forwarded
	}
	absolute := *r.URL
	absolute.Scheme, absolute.Host = scheme, r.Host
	return absolute.String()
}

// writeByteStream writes data to a new byte stream of runID in one framed
// chunk, and closes it.
func writeByteStream(ctx context.Context, world worlds.World, runID worlds.RunID, name string, data []byte) error {
	frame := binary.BigEndian.AppendUint32(make([]byte, 0, 4+len(data)), uint32(len(data)))
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: runID, Name: name, Chunk: append(frame, data...)}); err != nil {
		return err
	}
	return world.StreamsClose(ctx, worlds.StreamsCloseParams{RunID: runID, Name: name})
}

// WriteWebhookResponse writes response as the response to a manual
// webhook's request, to its ResponseWritable stream: the response's body,
// when it has one, as a byte stream of runID, then the Response as the
// stream's frame, encrypted with keys. The request answers with the first
// response written.
func WriteWebhookResponse(ctx context.Context, world worlds.World, runID worlds.RunID, request WebhookRequest, response WebhookResponse, keys *worlds.RunKeys) error {
	if request.ResponseWritable == nil {
		return errors.New("workflow: webhook does not use a manual response")
	}
	frame, err := worlds.EncodeStreamFrame(response, keys, nil)
	if err != nil {
		return err
	}
	name := request.ResponseWritable.Name
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: runID, Name: name, Chunk: frame}); err != nil {
		if errors.Is(err, worlds.ErrStreamClosed) {
			// An earlier attempt responded.
			return nil
		}
		return err
	}
	return world.StreamsClose(ctx, worlds.StreamsCloseParams{RunID: runID, Name: name})
}

// readWebhookResponse waits for the first response written to a manual
// webhook request's response stream.
func readWebhookResponse(ctx context.Context, world worlds.World, runID worlds.RunID, name string, keys *worlds.RunKeys) (WebhookResponse, error) {
	cursor := ""
	for {
		page, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: name, Cursor: cursor, Wait: webhookStreamPollWait})
		if err != nil {
			return WebhookResponse{}, err
		}
		for _, chunk := range page.Data {
			payloads, err := worlds.SplitStreamFrames(chunk.Data)
			if err != nil {
				return WebhookResponse{}, err
			}
			for _, payload := range payloads {
				var response WebhookResponse
				if err := worlds.DecodePayload(payload, keys, &response); err != nil {
					return WebhookResponse{}, fmt.Errorf("workflow: decode webhook response: %w", err)
				}
				return response, nil
			}
		}
		if page.Done && !page.HasMore {
			return WebhookResponse{}, errors.New("workflow: the run did not send a webhook response")
		}
		cursor = page.Cursor
		if page.RetryAfter > 0 {
			timer := time.NewTimer(page.RetryAfter)
			select {
			case <-ctx.Done():
				timer.Stop()
				return WebhookResponse{}, ctx.Err()
			case <-timer.C:
			}
		}
		if err := ctx.Err(); err != nil {
			return WebhookResponse{}, err
		}
	}
}

func writeWebhookResponse(ctx context.Context, w http.ResponseWriter, world worlds.World, runID worlds.RunID, response WebhookResponse) {
	var body []byte
	if response.Body != nil {
		if response.Body.Name == "" {
			body = response.Body.BodyInit
		} else {
			var err error
			if body, err = ReadByteStream(ctx, world, runID, *response.Body); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
		}
	}
	for key, values := range response.Header {
		for _, value := range values {
			w.Header().Add(key, value)
		}
	}
	status := response.Status
	if status == 0 {
		status = http.StatusOK
	}
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

// ReadByteStream returns the whole of a byte stream of runID once it is
// closed, unframing a framed one, or the body of a ReadableStream made from
// one in memory.
func ReadByteStream(ctx context.Context, reader interface {
	StreamsGetChunks(context.Context, worlds.StreamsGetChunksOptions) (worlds.StreamChunksResponse, error)
}, runID worlds.RunID, ref StreamRef) ([]byte, error) {
	if ref.Name == "" {
		return bytes.Clone(ref.BodyInit), nil
	}
	var out []byte
	cursor := ""
	for {
		page, err := reader.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: ref.Name, Cursor: cursor, Wait: webhookStreamPollWait})
		if err != nil {
			return nil, err
		}
		for _, chunk := range page.Data {
			if ref.Framing != ByteStreamFraming {
				out = append(out, chunk.Data...)
				continue
			}
			frames, err := worlds.SplitStreamFrames(chunk.Data)
			if err != nil {
				return nil, err
			}
			for _, frame := range frames {
				out = append(out, frame...)
			}
		}
		if page.Done && !page.HasMore {
			return out, nil
		}
		cursor = page.Cursor
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
}
