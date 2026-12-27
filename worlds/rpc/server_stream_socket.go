package rpc

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/fxamacker/cbor/v2"
)

// Stream writes can travel over a WebSocket held for a writer's lifetime, in
// the v1 stream socket protocol. Every message is a frame:
//
//	frame := u32_be(meta_len) || cbor(meta) || u32_be(body_len) || body
//
// A write's meta is {type: "write", reqId, chunkSeq, numChunks, writerId}, and
// its body the chunks, each a u32_be length and its bytes. A close's meta is
// {type: "close", reqId} with an empty body. The server answers each request
// with {type: "write_ack" or "close_ack", reqId}, or {type: "error", reqId,
// status, message, retryAfter}, and may send {type: "drain", reason, graceMs}
// before it closes the socket. chunkSeq is the writer's own count of the
// chunks it sent before the write. A write names its writer in writerId when
// its server may store a write sent again once. Such a server adds dedupe to
// the write_ack: "applied", or "duplicate" for a write it already stored.

const (
	// streamSocketRoute is the socket route under an HTTP prefix.
	streamSocketRoute = "/websockets/v1/runs/{runId}/streams/{name...}"
	// streamSocketDialTimeout bounds opening a socket. Writes go through
	// the fallback meanwhile.
	streamSocketDialTimeout = 10 * time.Second
	// streamSocketMessageBytes is the most chunk bytes one write message
	// carries. A larger chunk goes alone.
	streamSocketMessageBytes = 1 << 20
	// streamSocketChunksPerWrite is the most chunks one write message
	// carries.
	streamSocketChunksPerWrite = 1000
	// streamSocketReconnectTimeout bounds opening a socket again after the
	// server drained or closed it, which a write waits for.
	streamSocketReconnectTimeout = 250 * time.Millisecond
	// streamSocketMaxReconnects is how many times in a row a writer opens
	// its socket again without a write acknowledged in between.
	streamSocketMaxReconnects = 3
	// streamSocketReadLimit bounds one message the server reads.
	streamSocketReadLimit = 16 << 20
)

type streamSocketWrite struct {
	Type      string `cbor:"type"`
	ReqID     int    `cbor:"reqId"`
	ChunkSeq  int    `cbor:"chunkSeq"`
	NumChunks int    `cbor:"numChunks"`
	WriterID  string `cbor:"writerId,omitempty"`
}

type streamSocketClose struct {
	Type  string `cbor:"type"`
	ReqID int    `cbor:"reqId"`
}

// streamSocketReply is any message the server sends.
type streamSocketReply struct {
	Type       string `cbor:"type"`
	ReqID      *int   `cbor:"reqId,omitempty"`
	Status     int    `cbor:"status,omitempty"`
	Message    string `cbor:"message,omitempty"`
	RetryAfter string `cbor:"retryAfter,omitempty"`
	Reason     string `cbor:"reason,omitempty"`
	GraceMs    int    `cbor:"graceMs,omitempty"`
	Dedupe     string `cbor:"dedupe,omitempty"`
}

func encodeSocketFrame(meta any, body []byte) ([]byte, error) {
	encoded, err := cbor.Marshal(meta)
	if err != nil {
		return nil, err
	}
	frame := binary.BigEndian.AppendUint32(nil, uint32(len(encoded)))
	frame = append(frame, encoded...)
	frame = binary.BigEndian.AppendUint32(frame, uint32(len(body)))
	return append(frame, body...), nil
}

// decodeSocketFrame splits one whole frame into its meta and body.
func decodeSocketFrame(data []byte) (cbor.RawMessage, []byte, error) {
	if len(data) < 4 {
		return nil, nil, errors.New("workflow: stream socket frame is too short")
	}
	metaEnd := 4 + int(binary.BigEndian.Uint32(data))
	if metaEnd+4 > len(data) || metaEnd < 4 {
		return nil, nil, errors.New("workflow: stream socket frame is too short")
	}
	bodyEnd := metaEnd + 4 + int(binary.BigEndian.Uint32(data[metaEnd:]))
	if bodyEnd != len(data) || bodyEnd < metaEnd+4 {
		return nil, nil, errors.New("workflow: stream socket frame length does not match")
	}
	return cbor.RawMessage(data[4:metaEnd]), data[metaEnd+4 : bodyEnd], nil
}

func encodeSocketChunks(chunks [][]byte) []byte {
	var body []byte
	for _, chunk := range chunks {
		body = binary.BigEndian.AppendUint32(body, uint32(len(chunk)))
		body = append(body, chunk...)
	}
	return body
}

func decodeSocketChunks(body []byte, count int) ([][]byte, error) {
	chunks := make([][]byte, 0, count)
	for len(body) > 0 {
		if len(body) < 4 {
			return nil, errors.New("workflow: stream socket chunk is truncated")
		}
		size := int(binary.BigEndian.Uint32(body))
		if size > len(body)-4 {
			return nil, errors.New("workflow: stream socket chunk is truncated")
		}
		chunks = append(chunks, body[4:4+size])
		body = body[4+size:]
	}
	if len(chunks) != count {
		return nil, fmt.Errorf("workflow: stream socket write declares %d chunks but carries %d", count, len(chunks))
	}
	return chunks, nil
}

// StreamSocketURL returns the URL of the stream socket for a writer of the
// stream name of runID, under base, an http or https URL such as a World's
// BaseURL. The default stream, whose name is empty, ends the path with a
// slash.
func StreamSocketURL(base string, runID worlds.RunID, name, writerID string) (string, error) {
	parsed, err := url.Parse(base)
	if err != nil {
		return "", err
	}
	scheme := map[string]string{"https": "wss", "http": "ws"}[parsed.Scheme]
	if scheme == "" || parsed.Host == "" {
		return "", fmt.Errorf("workflow: invalid stream socket base URL %q", base)
	}
	return scheme + "://" + parsed.Host + strings.TrimRight(parsed.EscapedPath(), "/") +
		"/websockets/v1/runs/" + url.PathEscape(string(runID)) + "/streams/" + url.PathEscape(name) +
		"?" + url.Values{"writerId": {writerID}}.Encode(), nil
}

// StreamSocketOptions configures OpenStreamSocketWriter.
type StreamSocketOptions struct {
	// URL is the stream socket's ws:// or wss:// URL. Without one, every
	// write goes through Fallback.
	URL string
	// Header returns the headers of an upgrade request. It is called for
	// each one, and an error leaves the socket unopened. Nil sends none.
	Header func(context.Context) (http.Header, error)
	// Client sends the upgrade request. Nil uses http.DefaultClient.
	Client *http.Client
	// Fallback writes while the socket opens, when the server declines it
	// or it fails, and after the server drains it. It is required. A
	// ResendingFallback changes how the writer recovers.
	Fallback worlds.StreamWriteSession
	// ReplyTimeout bounds the wait for the reply to one request. Zero waits
	// until the call's context ends.
	ReplyTimeout time.Duration
	// OnDecline is called when the server answers the upgrade with an
	// ordinary HTTP response, so a caller can stop trying for a while.
	OnDecline func()
}

// ResendingFallback is the Fallback of a backend that can store a write sent
// again once. With one, a write names its writer and its position among the
// writer's chunks, a write whose outcome is unknown is settled with Resend, a
// write that fails fails the writer for good, and the writer opens its socket
// again after the server drains it or closes it while idle.
type ResendingFallback interface {
	worlds.StreamWriteSession
	// WriterID identifies the writer in its socket writes.
	WriterID() string
	// WriteAt appends chunks, the first of them the writer's chunkSeq-th
	// from 0. It is called in place of Write.
	WriteAt(ctx context.Context, chunkSeq int, chunks [][]byte) error
	// Acknowledged is told what each acknowledged socket write says of its
	// deduplication, which is empty when it says nothing.
	Acknowledged(dedupe string)
	// Resend settles the write of chunks at chunkSeq, which may or may not
	// be stored because of reason, or returns why the writer can't go on.
	Resend(ctx context.Context, reason error, chunkSeq int, chunks [][]byte) error
}

// OpenStreamSocketWriter returns a writer that opens a stream socket in the
// background and writes through Fallback until it is open. A write whose
// socket fails before the server acknowledges it is settled by a
// ResendingFallback, and otherwise sent again through Fallback, so a chunk
// may be stored twice but is never lost.
func OpenStreamSocketWriter(ctx context.Context, options StreamSocketOptions) worlds.StreamWriteSession {
	if options.Client == nil {
		options.Client = http.DefaultClient
	}
	writer := &socketStreamWriter{options: options, fallback: options.Fallback, base: context.WithoutCancel(ctx)}
	writer.resending, _ = options.Fallback.(ResendingFallback)
	if options.URL != "" {
		writer.dial = writer.open(streamSocketDialTimeout, "")
	}
	return writer
}

type socketStreamWriter struct {
	options   StreamSocketOptions
	fallback  worlds.StreamWriteSession
	resending ResendingFallback
	// base is the context of the writer's sockets.
	base context.Context
	// mu serializes the writer's calls. dial is the socket or the attempt to
	// open it, and nil once the writer has given it up.
	mu       sync.Mutex
	dial     *streamSocketDial
	reqID    int
	chunkSeq int
	// reconnects counts the sockets opened again since the last write a
	// socket acknowledged.
	reconnects int
	// failed is why a resending writer can't go on.
	failed error
	done   bool
}

// streamSocketDial is one attempt to open a socket. Its other fields are set
// before done closes, conn only when the socket opened.
type streamSocketDial struct {
	done          chan struct{}
	cancel        context.CancelFunc
	reconnect     bool
	conn          *streamSocketConn
	authorization string
}

// open opens a socket in the background, within timeout. It does not when its
// upgrade request would carry the authorization expired.
func (w *socketStreamWriter) open(timeout time.Duration, expired string) *streamSocketDial {
	ctx, cancel := context.WithTimeout(w.base, timeout)
	dial := &streamSocketDial{done: make(chan struct{}), cancel: cancel}
	go func() {
		defer close(dial.done)
		defer cancel()
		var header http.Header
		if w.options.Header != nil {
			var err error
			if header, err = w.options.Header(ctx); err != nil {
				return
			}
		}
		dial.authorization = header.Get("Authorization")
		if expired != "" && dial.authorization == expired {
			return
		}
		conn, response, err := websocket.Dial(ctx, w.options.URL, &websocket.DialOptions{HTTPClient: w.options.Client, HTTPHeader: header})
		if err != nil {
			if response != nil && response.StatusCode != http.StatusSwitchingProtocols && w.options.OnDecline != nil {
				w.options.OnDecline()
			}
			return
		}
		dial.conn = &streamSocketConn{conn: conn, replies: make(chan streamSocketReply, 1), ended: make(chan struct{})}
		go dial.conn.read()
	}()
	return dial
}

// streamSocketConn is an open socket. Its messages are read as they arrive,
// so the writer knows when the server ends it, and answers its pings, while
// no request waits.
type streamSocketConn struct {
	conn    *websocket.Conn
	replies chan streamSocketReply
	// ended closes when the socket ends, after err is set.
	ended chan struct{}
	err   error
	// drain is the reason of the server's drain notice, once it sent one.
	drain atomic.Pointer[string]
}

func (c *streamSocketConn) read() {
	defer close(c.ended)
	defer c.conn.CloseNow()
	for {
		_, data, err := c.conn.Read(context.Background())
		if err != nil {
			c.err = err
			return
		}
		meta, _, err := decodeSocketFrame(data)
		if err != nil {
			c.err = err
			return
		}
		var reply streamSocketReply
		if err := cbor.Unmarshal(meta, &reply); err != nil {
			c.err = err
			return
		}
		switch {
		case reply.Type == "drain":
			c.drain.Store(&reply.Reason)
			continue
		case reply.ReqID == nil:
			c.err = fmt.Errorf("server failed the socket with %d: %s", reply.Status, reply.Message)
			return
		}
		select {
		case c.replies <- reply:
		default:
			c.err = errors.New("reply to no request")
			return
		}
	}
}

func (c *streamSocketConn) draining() bool { return c.drain.Load() != nil }

// socket returns the open socket, or nil when writes go through the fallback:
// while it first opens, and after it was given up. A resending writer whose
// socket the server drained or closed waits for a new one.
func (w *socketStreamWriter) socket() *streamSocketConn {
	for w.dial != nil {
		if w.dial.reconnect {
			<-w.dial.done
		}
		select {
		case <-w.dial.done:
		default:
			return nil
		}
		conn := w.dial.conn
		if conn == nil {
			w.dial = nil
			return nil
		}
		select {
		case <-conn.ended:
		default:
			if !conn.draining() {
				return conn
			}
		}
		w.reconnect()
	}
	return nil
}

// reconnect gives up a socket no request waits on, and opens another for a
// resending writer, at most streamSocketMaxReconnects times in a row. A
// server that drained the socket for its authorization gets a new one or
// none.
func (w *socketStreamWriter) reconnect() {
	expired := ""
	if w.dial != nil && w.dial.conn != nil {
		if drain := w.dial.conn.drain.Load(); drain != nil && *drain == "auth_expiry" {
			expired = w.dial.authorization
		}
	}
	w.giveUp(websocket.StatusNormalClosure, "drained")
	if w.resending == nil || w.reconnects >= streamSocketMaxReconnects {
		return
	}
	w.reconnects++
	w.dial = w.open(streamSocketReconnectTimeout, expired)
	w.dial.reconnect = true
}

func (w *socketStreamWriter) Write(ctx context.Context, chunks [][]byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return worlds.ErrStreamWriterDone
	}
	if w.failed != nil {
		return w.failed
	}
	for start := 0; start < len(chunks); {
		end := start + 1
		size := len(chunks[start])
		for end < len(chunks) && end-start < streamSocketChunksPerWrite && size+len(chunks[end]) <= streamSocketMessageBytes {
			size += len(chunks[end])
			end++
		}
		if err := w.writeBatch(ctx, chunks[start:end]); err != nil {
			if w.resending != nil {
				w.failed = err
				w.giveUp(websocket.StatusInternalError, "stream write failed")
			}
			return err
		}
		start = end
	}
	return nil
}

func (w *socketStreamWriter) writeBatch(ctx context.Context, chunks [][]byte) error {
	defer func() { w.chunkSeq += len(chunks) }()
	conn := w.socket()
	if conn == nil {
		return w.writeFallback(ctx, chunks)
	}
	write := streamSocketWrite{Type: "write", ChunkSeq: w.chunkSeq, NumChunks: len(chunks)}
	if w.resending != nil {
		write.WriterID = w.resending.WriterID()
	}
	body := encodeSocketChunks(chunks)
	reply, err := w.requestRetrying(ctx, conn, "write_ack", func(reqID int) ([]byte, error) {
		write.ReqID = reqID
		return encodeSocketFrame(write, body)
	})
	refusal, refused := errors.AsType[streamSocketRefusal](err)
	switch {
	case w.resending != nil && errors.Is(err, worlds.ErrStreamClosed):
		// The stream takes no more chunks, so retrying the step can't help.
		return worlds.FatalError{Cause: err}
	case errors.Is(err, errStreamSocketNotSent):
		// The server refused the write without applying it, so it and the
		// writes after it go through the fallback.
		w.giveUp(websocket.StatusNormalClosure, "throttled")
		return w.writeFallback(ctx, chunks)
	case w.resending != nil && err != nil && (errors.Is(err, errStreamSocketFailed) || refused && refusal.status >= http.StatusInternalServerError || ctx.Err() != nil):
		// The write may or may not have landed.
		w.drop()
		if err := w.resending.Resend(ctx, err, w.chunkSeq, chunks); err != nil {
			return err
		}
		w.reconnect()
		return nil
	case errors.Is(err, errStreamSocketFailed):
		// The write may or may not have landed. Storing it again keeps
		// the chunks, at the cost of a possible duplicate.
		w.drop()
		return w.writeFallback(ctx, chunks)
	case err != nil:
		return err
	}
	w.reconnects = 0
	if w.resending != nil {
		w.resending.Acknowledged(reply.Dedupe)
	}
	return nil
}

// writeFallback writes chunks, the writer's next, through the fallback.
func (w *socketStreamWriter) writeFallback(ctx context.Context, chunks [][]byte) error {
	if w.resending != nil {
		return w.resending.WriteAt(ctx, w.chunkSeq, chunks)
	}
	return w.fallback.Write(ctx, chunks)
}

var (
	errStreamSocketFailed = errors.New("workflow: stream socket failed")
	// errStreamSocketNotSent is a request the server refused with 429,
	// without applying it, that is not sent on the socket again.
	errStreamSocketNotSent = errors.New("workflow: stream socket request not applied")
)

// streamSocketRetry is a request the server refused with 429.
type streamSocketRetry struct{ after time.Duration }

func (r streamSocketRetry) Error() string { return "workflow: stream socket throttled" }

// streamSocketRefusal is a request the server refused with a status that
// has no error of its own.
type streamSocketRefusal struct {
	status  int
	message string
}

func (r streamSocketRefusal) Error() string {
	return fmt.Sprintf("workflow: stream socket request refused with %d: %s", r.status, r.message)
}

// requestRetrying sends the request frame encodes for a request ID and
// waits for ack, its acknowledgment. A request refused with 429 is sent again
// under a new ID after the wait the refusal asks for. Once the waits of the
// request would pass their budget or run into the reserve before ctx's
// deadline, or when the server is draining or ended the socket, it returns
// errStreamSocketNotSent instead: the request did not apply.
func (w *socketStreamWriter) requestRetrying(ctx context.Context, conn *streamSocketConn, ack string, frame func(reqID int) ([]byte, error)) (streamSocketReply, error) {
	var throttle streamSocketThrottle
	for {
		w.reqID++
		encoded, err := frame(w.reqID)
		if err != nil {
			return streamSocketReply{}, err
		}
		reply, err := w.request(ctx, conn, encoded, ack)
		retry, throttled := errors.AsType[streamSocketRetry](err)
		if !throttled {
			return reply, err
		}
		wait, again := throttle.next(ctx, retry.after)
		if conn.draining() || !again {
			return streamSocketReply{}, errStreamSocketNotSent
		}
		if err := sleepContext(ctx, wait); err != nil {
			return streamSocketReply{}, err
		}
		select {
		case <-conn.ended:
			return streamSocketReply{}, errStreamSocketNotSent
		default:
		}
	}
}

// request sends frame and waits for the reply to it.
func (w *socketStreamWriter) request(ctx context.Context, conn *streamSocketConn, frame []byte, ack string) (streamSocketReply, error) {
	waitCtx := ctx
	if w.options.ReplyTimeout > 0 {
		var cancel context.CancelFunc
		waitCtx, cancel = context.WithTimeout(ctx, w.options.ReplyTimeout)
		defer cancel()
	}
	if err := conn.conn.Write(waitCtx, websocket.MessageBinary, frame); err != nil {
		if ctx.Err() != nil {
			return streamSocketReply{}, ctx.Err()
		}
		return streamSocketReply{}, fmt.Errorf("%w: %v", errStreamSocketFailed, err)
	}
	var reply streamSocketReply
	select {
	case reply = <-conn.replies:
	case <-conn.ended:
		// The server may end the socket right behind its reply.
		select {
		case reply = <-conn.replies:
		default:
			return streamSocketReply{}, fmt.Errorf("%w before its reply: %v", errStreamSocketFailed, conn.err)
		}
	case <-waitCtx.Done():
		if ctx.Err() != nil {
			// The reply may still come, and would answer a later request.
			w.drop()
			return streamSocketReply{}, ctx.Err()
		}
		return streamSocketReply{}, fmt.Errorf("%w: no reply within %s", errStreamSocketFailed, w.options.ReplyTimeout)
	}
	switch {
	case *reply.ReqID != w.reqID:
		return streamSocketReply{}, fmt.Errorf("%w: reply to no request", errStreamSocketFailed)
	case reply.Type == ack:
		return reply, nil
	case reply.Type == "error" && reply.Status == http.StatusTooManyRequests:
		return streamSocketReply{}, streamSocketRetry{after: socketRetryAfter(reply.RetryAfter)}
	case reply.Type == "error":
		return streamSocketReply{}, streamSocketError(reply.Status, reply.Message)
	}
	return streamSocketReply{}, fmt.Errorf("%w: unexpected %s reply", errStreamSocketFailed, reply.Type)
}

// streamSocketError maps a refused request to the contract's errors.
func streamSocketError(status int, message string) error {
	switch status {
	case http.StatusConflict, http.StatusGone:
		return fmt.Errorf("%w: %s", worlds.ErrStreamClosed, message)
	case http.StatusNotFound:
		return fmt.Errorf("%w: %s", worlds.ErrRunNotFound, message)
	}
	return streamSocketRefusal{status: status, message: message}
}

// giveUp stops opening the socket or closes it, and writes through the
// fallback from then on.
func (w *socketStreamWriter) giveUp(code websocket.StatusCode, reason string) {
	if w.dial == nil {
		return
	}
	w.dial.cancel()
	<-w.dial.done
	if w.dial.conn != nil {
		_ = w.dial.conn.conn.Close(code, reason)
	}
	w.dial = nil
}

// drop is giveUp for a socket that failed, without a closing handshake.
func (w *socketStreamWriter) drop() {
	if w.dial != nil && w.dial.conn != nil {
		_ = w.dial.conn.conn.CloseNow()
	}
	w.dial = nil
}

func (w *socketStreamWriter) Release(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return nil
	}
	w.done = true
	w.giveUp(websocket.StatusNormalClosure, "released")
	return w.fallback.Release(ctx)
}

func (w *socketStreamWriter) Dispose(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return nil
	}
	w.done = true
	w.giveUp(websocket.StatusGoingAway, "disposed")
	return w.fallback.Dispose(ctx)
}

func (w *socketStreamWriter) Close(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return worlds.ErrStreamWriterDone
	}
	if w.failed != nil {
		return w.failed
	}
	if conn := w.socket(); conn != nil {
		_, err := w.requestRetrying(ctx, conn, "close_ack", func(reqID int) ([]byte, error) {
			return encodeSocketFrame(streamSocketClose{Type: "close", ReqID: reqID}, nil)
		})
		refusal, refused := errors.AsType[streamSocketRefusal](err)
		switch {
		case err == nil:
			w.done = true
			w.giveUp(websocket.StatusNormalClosure, "closed")
			return w.fallback.Release(ctx)
		case errors.Is(err, errStreamSocketFailed):
			// A close is idempotent, so closing again through the fallback
			// is harmless if the close landed.
			w.drop()
		case errors.Is(err, errStreamSocketNotSent), refused && refusal.status >= http.StatusInternalServerError:
			// The close the server failed, or kept refusing for its rate
			// limit, is sent again through the fallback.
		default:
			return err
		}
	}
	w.giveUp(websocket.StatusNormalClosure, "closed")
	if err := w.fallback.Close(ctx); err != nil {
		return err
	}
	w.done = true
	return nil
}

func sleepContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// streamSocketHandler returns the stream socket endpoint for world. Each
// socket is one writer, which writes through world's own StreamWriteSessionCreator
// when it has them.
func streamSocketHandler(world worlds.World) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writerID := r.URL.Query().Get("writerId")
		if writerID == "" {
			http.Error(w, "workflow: writerId is required", http.StatusBadRequest)
			return
		}
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		conn.SetReadLimit(streamSocketReadLimit)
		ctx := r.Context()
		input := worlds.StreamsCreateWriteSessionOptions{RunID: worlds.RunID(r.PathValue("runId")), Name: r.PathValue("name"), WriterID: writerID}
		writer, err := worlds.CreateStreamWriteSession(ctx, world, input)
		if err != nil {
			_ = conn.Close(websocket.StatusInternalError, "open stream writer")
			return
		}
		closed := false
		defer func() {
			if !closed {
				_ = writer.Release(context.WithoutCancel(ctx))
			}
		}()
		for {
			_, data, err := conn.Read(ctx)
			if err != nil {
				return
			}
			reply, end := serveStreamSocketMessage(ctx, writer, data)
			if reply != nil {
				if err := conn.Write(ctx, websocket.MessageBinary, reply); err != nil {
					return
				}
			}
			if end {
				closed = true
				_ = conn.Close(websocket.StatusNormalClosure, "closed")
				return
			}
		}
	})
}

// serveStreamSocketMessage applies one request and returns its reply, and
// whether the stream was closed.
func serveStreamSocketMessage(ctx context.Context, writer worlds.StreamWriteSession, data []byte) ([]byte, bool) {
	meta, body, err := decodeSocketFrame(data)
	var request struct {
		Type      string `cbor:"type"`
		ReqID     *int   `cbor:"reqId"`
		NumChunks int    `cbor:"numChunks"`
	}
	if err == nil {
		err = cbor.Unmarshal(meta, &request)
	}
	if err != nil || request.ReqID == nil {
		reply, _ := encodeSocketFrame(streamSocketReply{Type: "error", Status: http.StatusBadRequest, Message: "invalid request"}, nil)
		return reply, false
	}
	refuse := func(err error) []byte {
		status, retryAfter := http.StatusInternalServerError, ""
		throttled, isThrottled := errors.AsType[*worlds.ThrottleError](err)
		switch {
		case errors.Is(err, worlds.ErrStreamClosed):
			status = http.StatusConflict
		case errors.Is(err, worlds.ErrRunNotFound):
			status = http.StatusNotFound
		case errors.Is(err, worlds.ErrStreamWriterDone):
			status = http.StatusGone
		case isThrottled:
			// The World refused the request for its rate limit, without
			// applying it, so the writer may send it again.
			status = http.StatusTooManyRequests
			if throttled.After > 0 {
				retryAfter = strconv.Itoa(int((throttled.After + time.Second - 1) / time.Second))
			}
		}
		if status == http.StatusInternalServerError {
			slog.Warn("workflow: stream socket request failed", "type", request.Type, "error", err)
		}
		reply, _ := encodeSocketFrame(streamSocketReply{Type: "error", ReqID: request.ReqID, Status: status, Message: err.Error(), RetryAfter: retryAfter}, nil)
		return reply
	}
	switch request.Type {
	case "write":
		chunks, err := decodeSocketChunks(body, request.NumChunks)
		if err != nil {
			reply, _ := encodeSocketFrame(streamSocketReply{Type: "error", ReqID: request.ReqID, Status: http.StatusBadRequest, Message: err.Error()}, nil)
			return reply, false
		}
		if err := writer.Write(ctx, chunks); err != nil {
			return refuse(err), false
		}
		reply, _ := encodeSocketFrame(streamSocketReply{Type: "write_ack", ReqID: request.ReqID}, nil)
		return reply, false
	case "close":
		if err := writer.Close(ctx); err != nil {
			return refuse(err), false
		}
		reply, _ := encodeSocketFrame(streamSocketReply{Type: "close_ack", ReqID: request.ReqID}, nil)
		return reply, true
	}
	reply, _ := encodeSocketFrame(streamSocketReply{Type: "error", ReqID: request.ReqID, Status: http.StatusBadRequest, Message: "unknown request type " + request.Type}, nil)
	return reply, false
}
