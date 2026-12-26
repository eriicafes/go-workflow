// Package webhook holds the values a webhook's requests are recorded as:
// the Request that resumes its hook, the Response it answers with and its
// metadata, and the streams a request's body and a manual response are
// written to.
package webhook

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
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

// Path is the path, under an app's base URL, that webhook URLs are
// made with: the Workflow SDK's /.well-known/workflow/v1/webhook/ followed by
// the hook token.
const Path = "/.well-known/workflow/v1/webhook/"

// URL returns the URL of the webhook with token under baseURL, the
// app's base URL.
func URL(baseURL, token string) string {
	return strings.TrimRight(baseURL, "/") + Path + url.PathEscape(token)
}

// streamPollWait is how long one read of a webhook's stream waits.
const streamPollWait = time.Second

// Request is the Request value that resumes a webhook's hook.
type Request struct {
	Method string
	URL    string
	Header http.Header
	// Body is the request body's byte stream, or nil for a request without
	// one.
	Body *devalue.StreamRef
	// ResponseWritable is the stream a manual webhook's response is written
	// to, or nil for a webhook that does not respond manually.
	ResponseWritable *devalue.StreamRef
}

// MarshalPayload encodes the request as a Request value.
func (r Request) MarshalPayload() (any, error) {
	value := map[string]any{"method": r.Method, "url": r.URL, "headers": r.Header, "body": nil, "duplex": "half"}
	if value["headers"] == nil {
		value["headers"] = http.Header{}
	}
	if r.Body != nil {
		value["body"] = r.Body.Reduce(devalue.ReadableStreamType)
	}
	if r.ResponseWritable != nil {
		value["responseWritable"] = r.ResponseWritable.Reduce(devalue.WritableStreamType)
	}
	return devalue.Reduced{Type: "Request", Value: value}, nil
}

// UnmarshalPayload decodes a Request value.
func (r *Request) UnmarshalPayload(decode func(any) error) error {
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
	if r.Body, err = devalue.ParseStreamRef(fields["body"], devalue.ReadableStreamType); err != nil {
		return err
	}
	r.ResponseWritable, err = devalue.ParseStreamRef(fields["responseWritable"], devalue.WritableStreamType)
	return err
}

// Response is the Response value a webhook answers with. A zero
// Status is sent as 200.
type Response struct {
	Status     int
	StatusText string
	Header     http.Header
	// Body is the response body, a ReadableStream made from it or naming a
	// byte stream of the run.
	Body *devalue.StreamRef
}

// MarshalPayload encodes the response as a Response value.
func (r Response) MarshalPayload() (any, error) {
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
		value["body"] = r.Body.Reduce(devalue.ReadableStreamType)
	}
	return devalue.Reduced{Type: "Response", Value: value}, nil
}

// UnmarshalPayload decodes a Response value.
func (r *Response) UnmarshalPayload(decode func(any) error) error {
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
	r.Body, err = devalue.ParseStreamRef(fields["body"], devalue.ReadableStreamType)
	return err
}

// Metadata is a webhook's metadata as it is recorded: respondWith is
// "manual" or the static Response.
// A webhook that answers 202 Accepted has no metadata.
type Metadata struct {
	// Manual holds each request open until a step responds to it.
	Manual bool
	// Response is sent to every request when set.
	Response *Response
}

// MarshalPayload encodes the metadata as {respondWith}.
func (m Metadata) MarshalPayload() (any, error) {
	if m.Manual {
		return map[string]any{"respondWith": "manual"}, nil
	}
	return map[string]any{"respondWith": m.Response}, nil
}

// UnmarshalPayload decodes {respondWith}.
func (m *Metadata) UnmarshalPayload(decode func(any) error) error {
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
		m.Response = &Response{}
		return decode(&struct {
			RespondWith *Response `json:"respondWith"`
		}{m.Response})
	default:
		return fmt.Errorf("%w: respondWith is %T", worlds.ErrPayloadInvalid, respondWith)
	}
	return nil
}

// WriteByteStream writes data to a new byte stream of runID in one framed
// chunk, and closes it.
func WriteByteStream(ctx context.Context, world worlds.World, runID worlds.RunID, name string, data []byte) error {
	frame := binary.BigEndian.AppendUint32(make([]byte, 0, 4+len(data)), uint32(len(data)))
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: runID, Name: name, Chunk: append(frame, data...)}); err != nil {
		return err
	}
	return world.StreamsClose(ctx, worlds.StreamsCloseParams{RunID: runID, Name: name})
}

// WriteResponse writes response as the response to a manual
// webhook's request, to its ResponseWritable stream: the response's body,
// when it has one, as a byte stream of runID, then the Response as the
// stream's frame, encrypted with keys. The request answers with the first
// response written.
func WriteResponse(ctx context.Context, world worlds.World, runID worlds.RunID, request Request, response Response, keys *worlds.RunKeys) error {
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

// ReadResponse waits for the first response written to a manual
// webhook request's response stream.
func ReadResponse(ctx context.Context, world worlds.World, runID worlds.RunID, name string, keys *worlds.RunKeys) (Response, error) {
	cursor := ""
	for {
		page, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: name, Cursor: cursor, Wait: streamPollWait})
		if err != nil {
			return Response{}, err
		}
		for _, chunk := range page.Data {
			payloads, err := worlds.SplitStreamFrames(chunk.Data)
			if err != nil {
				return Response{}, err
			}
			for _, payload := range payloads {
				var response Response
				if err := worlds.DecodePayload(payload, keys, &response); err != nil {
					return Response{}, fmt.Errorf("workflow: decode webhook response: %w", err)
				}
				return response, nil
			}
		}
		if page.Done && !page.HasMore {
			return Response{}, errors.New("workflow: the run did not send a webhook response")
		}
		cursor = page.Cursor
		if page.RetryAfter > 0 {
			timer := time.NewTimer(page.RetryAfter)
			select {
			case <-ctx.Done():
				timer.Stop()
				return Response{}, ctx.Err()
			case <-timer.C:
			}
		}
		if err := ctx.Err(); err != nil {
			return Response{}, err
		}
	}
}

// ReadByteStream returns the whole of a byte stream of runID once it is
// closed, unframing a framed one, or the body of a ReadableStream made from
// one in memory.
func ReadByteStream(ctx context.Context, reader interface {
	StreamsGetChunks(context.Context, worlds.StreamsGetChunksOptions) (worlds.StreamChunksResponse, error)
}, runID worlds.RunID, ref devalue.StreamRef) ([]byte, error) {
	if ref.Name == "" {
		return bytes.Clone(ref.BodyInit), nil
	}
	var out []byte
	cursor := ""
	for {
		page, err := reader.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: ref.Name, Cursor: cursor, Wait: streamPollWait})
		if err != nil {
			return nil, err
		}
		for _, chunk := range page.Data {
			if ref.Framing != devalue.ByteStreamFraming {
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
