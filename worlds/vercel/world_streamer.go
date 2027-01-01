package vercelworld

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/internal/streamsocket"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/oklog/ulid/v2"
)

const (
	// streamChunksPerWrite is the most chunks one write request carries.
	streamChunksPerWrite = 1000
	// streamPageSize is the default number of chunks one read returns.
	streamPageSize = 100
	streamPollMax  = 500 * time.Millisecond
	// streamCursorCacheSize bounds the backend cursors a World remembers.
	streamCursorCacheSize = 1024
	// streamCloseMaxRetries is how many times a stream's close is sent
	// again after a transient failure, and streamCloseMaxBackoff caps the
	// wait before each retry, a Retry-After included.
	streamCloseMaxRetries = 5
	streamCloseMaxBackoff = 30 * time.Second
	// streamAppendMaxRetries is how many times an append is sent again.
	streamAppendMaxRetries = 5
)

// streamAppendRetryBase is the wait before an append's first retry after a
// connection that was never made, doubling with each retry.
var streamAppendRetryBase = 500 * time.Millisecond

// streamNotFoundBudget is how long a stream append is sent again while the
// backend does not find its run yet.
var streamNotFoundBudget = 5 * time.Second

// streamCloseMinBackoff is the wait before a stream close's first retry,
// doubling with each retry.
var streamCloseMinBackoff = 500 * time.Millisecond

// streamSocketRetryAfter is how long a World writes through HTTP after the
// backend declines a stream socket.
const streamSocketRetryAfter = 5 * time.Minute

func (w *World) StreamsWrite(ctx context.Context, input worlds.StreamsWriteInput) error {
	_, err := w.putStream(ctx, input.RunID, input.Name, input.Chunk, nil)
	return err
}

func (w *World) StreamsWriteMulti(ctx context.Context, input worlds.StreamsWriteMultiInput) error {
	for start := 0; start < len(input.Chunks); start += streamChunksPerWrite {
		chunks := input.Chunks[start:min(start+streamChunksPerWrite, len(input.Chunks))]
		if _, err := w.putChunks(ctx, input.RunID, input.Name, chunks, http.Header{}); err != nil {
			return err
		}
	}
	return nil
}

// StreamsClose closes a stream, sending the close again after a transient
// failure: a close is idempotent, and the backend answers a 503 while it
// reconciles a closing stream, expecting the writer to close it again.
func (w *World) StreamsClose(ctx context.Context, input worlds.StreamsCloseInput) error {
	header := http.Header{}
	header.Set("X-Stream-Done", "true")
	_, err := w.putStreamRetrying(ctx, input.RunID, input.Name, nil, header, streamCloseMaxRetries)
	return err
}

func (w *World) StreamsGetChunks(ctx context.Context, input worlds.StreamsGetChunksInput) (worlds.StreamChunksResponse, error) {
	start, err := worlds.StreamsStartIndex(ctx, w, input)
	if err != nil {
		return worlds.StreamChunksResponse{}, err
	}
	if input.Cursor != "" {
		// A cursor that is not a chunk index reads from the beginning.
		if start, err = strconv.Atoi(input.Cursor); err != nil || start < 0 {
			start = 0
		}
	}
	if !backendRunID(input.RunID) {
		return w.readWhole(ctx, input.RunID, input.Name, start, input.Wait)
	}
	limit := input.Limit
	if limit <= 0 {
		limit = streamPageSize
	}
	deadline := time.Now().Add(input.Wait)
	delay := 50 * time.Millisecond
	for {
		result, err := w.readChunks(ctx, input.RunID, input.Name, start, limit)
		if err != nil || len(result.Data) > 0 || result.Done || time.Until(deadline) <= 0 {
			return result, err
		}
		timer := time.NewTimer(min(delay, time.Until(deadline)))
		select {
		case <-ctx.Done():
			timer.Stop()
			return worlds.StreamChunksResponse{}, ctx.Err()
		case <-timer.C:
		}
		delay = min(2*delay, streamPollMax)
	}
}

func (w *World) StreamsGetInfo(ctx context.Context, input worlds.StreamsGetInfoInput) (worlds.StreamInfoResponse, error) {
	var info struct {
		TailIndex *int `cbor:"tailIndex" json:"tailIndex"`
		Done      bool `cbor:"done" json:"done"`
	}
	err := w.api.do(ctx, http.MethodGet, w.streamsPath(input.RunID, input.Name, "/info"), nil, nil, &info)
	if statusOf(err) == http.StatusNotFound {
		return worlds.StreamInfoResponse{TailIndex: -1}, nil
	}
	if err != nil {
		return worlds.StreamInfoResponse{}, streamReadError(err)
	}
	result := worlds.StreamInfoResponse{TailIndex: -1, Done: info.Done}
	if info.TailIndex != nil {
		result.TailIndex = *info.TailIndex
	}
	return result, nil
}

func (w *World) StreamsList(ctx context.Context, input worlds.StreamsListInput) ([]string, error) {
	header := http.Header{}
	header.Set("Accept", "application/json")
	response, err := w.api.request(ctx, streamRequest, http.MethodGet, "/v2/runs/"+pathEscape(string(input.RunID))+"/streams", nil, nil, header)
	if statusOf(err) == http.StatusNotFound {
		return []string{}, nil
	}
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	data, err := readAll(response.Body)
	if err != nil {
		return nil, err
	}
	var names []string
	if err := json.Unmarshal(data, &names); err != nil {
		var wrapped struct {
			Data []string `json:"data"`
		}
		if json.Unmarshal(data, &wrapped) != nil {
			return nil, errors.New("workflow/vercel: invalid stream list")
		}
		names = wrapped.Data
	}
	if names == nil {
		names = []string{}
	}
	slices.Sort(names)
	return names, nil
}

// StreamsCreateWriteSession returns a writer that sends a stream's writes over the
// backend's stream socket, writing through HTTP while the socket opens and
// when it is declined or fails. The socket is reachable with a deployment's
// OIDC token only, so through the API proxy, or with
// WORKFLOW_STREAMS_TRANSPORT set to http, writes go through HTTP. A writer
// without a writer ID is given one. Unless writes go through HTTP only, the
// writer names itself in each write and sends one whose outcome it lost
// again, as streamWriter does.
func (w *World) StreamsCreateWriteSession(ctx context.Context, input worlds.StreamsCreateWriteSessionInput) (worlds.StreamWriteSession, error) {
	if input.WriterID == "" {
		input.WriterID = worlds.NewWriterID()
	}
	direct, err := worlds.CreateStreamWriteSession(ctx, directStreamer{w}, input)
	if err != nil {
		return nil, err
	}
	w.socketMutex.Lock()
	declined := time.Now().Before(w.socketDeclinedUntil)
	w.socketMutex.Unlock()
	if w.api.proxy || w.streamsOverHTTP {
		return direct, nil
	}
	target, err := streamsocket.URL(w.api.baseURL + "/websockets/v1/runs/" + url.PathEscape(string(input.RunID)) + "/streams/" + url.PathEscape(input.Name) + "?" + url.Values{"writerId": {input.WriterID}}.Encode())
	if err != nil || declined {
		target = ""
	}
	return streamsocket.Open(ctx, streamsocket.Options{
		URL: target,
		Header: func(ctx context.Context) (http.Header, error) {
			header := http.Header{}
			if w.api.userAgent != "" {
				header.Set("User-Agent", w.api.userAgent)
			}
			return header, w.api.authorize(header)
		},
		Client:       w.api.http,
		Fallback:     &streamWriter{StreamWriteSession: direct, world: w, input: input},
		ReplyTimeout: requestTimeout(),
		OnDecline: func() {
			w.socketMutex.Lock()
			w.socketDeclinedUntil = time.Now().Add(streamSocketRetryAfter)
			w.socketMutex.Unlock()
		},
	}), nil
}

// Streams are stored by the backend. Read cursors are chunk indexes, so any
// instance can continue a read.

func (w *World) streamPath(runID worlds.RunID, name string) string {
	return "/v2/runs/" + pathEscape(string(runID)) + "/stream/" + pathEscape(name)
}

func (w *World) streamsPath(runID worlds.RunID, name, suffix string) string {
	return "/v2/runs/" + pathEscape(string(runID)) + "/streams/" + pathEscape(name) + suffix
}

// putStream appends body to a stream. An append is not idempotent, so it is
// sent again only when the backend cannot have stored it: after a connection
// that was never made, each after streamAppendRetryBase doubled per retry,
// and after a rate limit, waited out within the rate limit budget. It is
// sent again at most streamAppendMaxRetries times. An append the backend
// answers with a run it does not find yet, as it can for a run created a
// moment before, is sent again within streamNotFoundBudget. It returns the
// answer's headers.
func (w *World) putStream(ctx context.Context, runID worlds.RunID, name string, body []byte, header http.Header) (http.Header, error) {
	var throttle throttleWaiter
	notFoundUntil := time.Now().Add(streamNotFoundBudget)
	notFoundWait := streamAppendRetryBase
	for retry := 0; ; retry++ {
		answer, err := w.putStreamRetrying(ctx, runID, name, body, header, 0)
		if errors.Is(err, worlds.ErrRunNotFound) && time.Now().Add(notFoundWait).Before(notFoundUntil) {
			if sleep(ctx, notFoundWait) != nil {
				return answer, err
			}
			notFoundWait = min(2*notFoundWait, time.Second)
			retry--
			continue
		}
		if err == nil || retry == streamAppendMaxRetries {
			return answer, err
		}
		if throttled, ok := errors.AsType[*worlds.ThrottleError](err); ok {
			if !throttle.wait(ctx, throttled.After) {
				return answer, err
			}
			continue
		}
		if !connectFailure(ctx, err) || sleep(ctx, streamAppendRetryBase<<retry) != nil {
			return answer, err
		}
	}
}

// putStreamRetrying is a stream PUT sent again up to retries times after a
// transport failure or a 429, 500, 502, 503 or 504: after the answer's
// Retry-After, or a backoff from streamCloseMinBackoff doubling with each
// retry, both capped at streamCloseMaxBackoff.
func (w *World) putStreamRetrying(ctx context.Context, runID worlds.RunID, name string, body []byte, header http.Header, retries int) (http.Header, error) {
	if header == nil {
		header = http.Header{}
	}
	header.Set("Content-Type", "application/octet-stream")
	if body == nil {
		body = []byte{}
	}
	var response *http.Response
	var err error
	for retry := 1; ; retry++ {
		response, err = w.api.request(ctx, streamRequest, http.MethodPut, w.streamPath(runID, name), nil, body, header)
		if err == nil || retry > retries {
			break
		}
		wait, ok := streamCloseRetryDelay(ctx, err, retry)
		if !ok {
			break
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, errors.Join(err, ctx.Err())
		case <-timer.C:
		}
	}
	if err != nil {
		if status := statusOf(err); status == http.StatusConflict || status == http.StatusGone {
			return nil, errors.Join(worlds.ErrStreamClosed, err)
		}
		return nil, notFound(err, worlds.ErrRunNotFound)
	}
	return response.Header, response.Body.Close()
}

// putChunks appends chunks to a stream in one request, with header.
func (w *World) putChunks(ctx context.Context, runID worlds.RunID, name string, chunks [][]byte, header http.Header) (http.Header, error) {
	var body []byte
	for _, chunk := range chunks {
		body = binary.BigEndian.AppendUint32(body, uint32(len(chunk)))
		body = append(body, chunk...)
	}
	header.Set("X-Stream-Multi", "true")
	return w.putStream(ctx, runID, name, body, header)
}

// readChunks returns up to limit chunks from index start. The backend pages
// by its own cursor, so a read starts from the cursor the World remembers for
// the closest index at or before start, and skips the chunks before start.
func (w *World) readChunks(ctx context.Context, runID worlds.RunID, name string, start, limit int) (worlds.StreamChunksResponse, error) {
	result := worlds.StreamChunksResponse{Cursor: strconv.Itoa(start), RetryAfter: streamPollMax}
	index, cursor := w.cursors.near(runID, name, start)
	for {
		query := url.Values{"limit": {itoa(max(limit, streamPageSize))}}
		if cursor != "" {
			query.Set("cursor", cursor)
		}
		var page chunksResponse
		err := w.api.do(ctx, http.MethodGet, w.streamsPath(runID, name, "/chunks"), query, nil, &page)
		if statusOf(err) == http.StatusNotFound {
			return result, nil
		}
		if err != nil {
			return worlds.StreamChunksResponse{}, streamReadError(err)
		}
		for _, chunk := range page.Data {
			index = chunk.Index + 1
			if chunk.Index < start {
				continue
			}
			if len(result.Data) == limit {
				result.HasMore = true
				break
			}
			result.Data = append(result.Data, worlds.StreamChunk{Index: chunk.Index, Data: chunk.Data})
		}
		if page.Cursor != nil && *page.Cursor != "" && len(page.Data) > 0 && !result.HasMore {
			cursor = *page.Cursor
			w.cursors.put(runID, name, index, cursor)
		}
		if result.HasMore || len(result.Data) == limit || !page.HasMore || page.Cursor == nil || *page.Cursor == "" {
			result.HasMore = result.HasMore || page.HasMore
			result.Done = page.Done
			if len(result.Data) > 0 {
				result.Cursor = strconv.Itoa(result.Data[len(result.Data)-1].Index + 1)
			}
			if result.Done || len(result.Data) > 0 {
				result.RetryAfter = 0
			}
			return result, nil
		}
	}
}

// readWhole reads a stream of an ID the chunk routes refuse through the
// stream route, which answers with the stream's bytes from start once it is
// closed. They are one chunk, and the stream is done. A stream not closed
// within wait, or for a second when wait is zero, has nothing to read yet.
func (w *World) readWhole(ctx context.Context, runID worlds.RunID, name string, start int, wait time.Duration) (worlds.StreamChunksResponse, error) {
	result := worlds.StreamChunksResponse{Cursor: strconv.Itoa(start), RetryAfter: streamPollMax}
	ctx, cancel := context.WithTimeout(ctx, max(wait, time.Second))
	defer cancel()
	header := http.Header{}
	header.Set("Accept", "*/*")
	response, err := w.api.request(ctx, streamRequest, http.MethodGet, w.streamPath(runID, name), url.Values{"startIndex": {itoa(start)}}, nil, header)
	if err == nil {
		defer response.Body.Close()
		var data []byte
		if data, err = io.ReadAll(response.Body); err == nil {
			if len(data) > 0 {
				result.Data = []worlds.StreamChunk{{Index: start, Data: data}}
				result.Cursor = strconv.Itoa(start + 1)
			}
			result.Done, result.RetryAfter = true, 0
			return result, nil
		}
	}
	if statusOf(err) == http.StatusNotFound || errors.Is(err, context.DeadlineExceeded) {
		return result, nil
	}
	return worlds.StreamChunksResponse{}, streamReadError(err)
}

// directStreamer hides StreamsCreateWriteSession, so worlds.CreateStreamWriteSession returns
// a writer of the World's HTTP stream writes.
type directStreamer struct{ worlds.Streamer }

// chunksResponse is a page of a stream's chunks.
type chunksResponse struct {
	Data []struct {
		Index int    `cbor:"index" json:"index"`
		Data  []byte `cbor:"data" json:"data"`
	} `cbor:"data" json:"data"`
	Cursor  *string `cbor:"cursor" json:"cursor"`
	HasMore bool    `cbor:"hasMore" json:"hasMore"`
	Done    bool    `cbor:"done" json:"done"`
}

// streamCursors remembers, per stream, the backend cursor that continues a
// read at a chunk index.
type streamCursors struct {
	mu      sync.Mutex
	entries map[streamKey]map[int]string
	order   []streamKey
}

// near returns the remembered index closest to start without passing it and
// its cursor, or 0 and "" to read from the beginning.
func (c *streamCursors) near(runID worlds.RunID, name string, start int) (int, string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	best, cursor := 0, ""
	for index, value := range c.entries[streamKey{runID, name}] {
		if index <= start && index > best {
			best, cursor = index, value
		}
	}
	return best, cursor
}

func (c *streamCursors) put(runID worlds.RunID, name string, index int, cursor string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = map[streamKey]map[int]string{}
	}
	key := streamKey{runID, name}
	if c.entries[key] == nil {
		if len(c.order) == streamCursorCacheSize {
			delete(c.entries, c.order[0])
			c.order = c.order[1:]
		}
		c.order = append(c.order, key)
		c.entries[key] = map[int]string{}
	}
	if len(c.entries[key]) >= 64 {
		clear(c.entries[key])
	}
	c.entries[key][index] = cursor
}

type streamKey struct {
	runID worlds.RunID
	name  string
}

// connectFailure reports whether err is a request whose connection was never
// made: a failed lookup, or a refused or timed out dial.
func connectFailure(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	if _, ok := errors.AsType[*net.DNSError](err); ok {
		return true
	}
	failed, ok := errors.AsType[*net.OpError](err)
	return ok && failed.Op == "dial"
}

// streamCloseRetryDelay returns the wait before the retry-th retry of a
// stream's close after err, and false when err is not retried.
func streamCloseRetryDelay(ctx context.Context, err error, retry int) (time.Duration, bool) {
	var api *apiError
	if !errors.As(err, &api) {
		if !transientTransport(ctx, err) {
			return 0, false
		}
	} else {
		switch api.Status {
		case http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		default:
			return 0, false
		}
		if api.RetryAfter > 0 {
			return min(api.RetryAfter, streamCloseMaxBackoff), true
		}
	}
	backoff := streamCloseMinBackoff
	for range min(retry-1, 16) {
		backoff *= 2
	}
	return min(backoff, streamCloseMaxBackoff), true
}

// streamReadError maps a stream read's 410: the backend's stream-expired to
// a *worlds.StreamExpiredError, with the stream its details name, and any
// other to a *worlds.RunExpiredError.
func streamReadError(err error) error {
	var api *apiError
	if !errors.As(err, &api) || api.Status != http.StatusGone {
		return err
	}
	if api.Code == "stream-expired" {
		expired := &worlds.StreamExpiredError{}
		if details, ok := api.Fields["details"].(map[string]any); ok {
			runID, _ := details["runId"].(string)
			expired.RunID = worlds.RunID(runID)
			expired.StreamID, _ = details["streamId"].(string)
			if at, ok := details["expiredAt"].(string); ok {
				expired.ExpiredAt, _ = time.Parse(time.RFC3339Nano, at)
			}
		}
		return fmt.Errorf("%w: %v", expired, err)
	}
	return fmt.Errorf("%w: %v", &worlds.RunExpiredError{}, err)
}

// backendRunID reports whether runID is one the backend's chunk routes take:
// wrun_ and a ULID. A stream can also belong to an ID that names no run, such
// as a Workflow SDK health check's wrun_hc_<id>.
func backendRunID(runID worlds.RunID) bool {
	id, ok := strings.CutPrefix(string(runID), "wrun_")
	if !ok {
		return false
	}
	_, err := ulid.ParseStrict(id)
	return err == nil
}
