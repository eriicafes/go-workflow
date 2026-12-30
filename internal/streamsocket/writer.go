// Package streamsocket writes streams over a WebSocket held for a writer's
// lifetime, in the Workflow SDK's v1 stream socket protocol. Every message is a
// frame:
//
//	frame := u32_be(meta_len) || cbor(meta) || u32_be(body_len) || body
//
// A write's meta is {type: "write", reqId, chunkSeq, numChunks, writerId}, and
// its body the chunks, each a u32_be length and its bytes. A close's meta is
// {type: "close", reqId} with an empty body. The server answers each request
// with {type: "write_ack" or "close_ack", reqId}, or {type: "error", reqId,
// status, message, retryAfter}, and may send {type: "drain", reason, graceMs}
// before it closes the socket. chunkSeq is the writer's position of the
// write's first chunk. A write names its writer in writerId when
// its server may store a write sent again once. Such a server adds dedupe to
// the write_ack: "applied", or "duplicate" for a write it already stored.
package streamsocket

import (
	"context"
	"errors"
	"fmt"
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

const (
	// dialTimeout bounds opening a socket. Writes go through
	// the fallback meanwhile.
	dialTimeout = 10 * time.Second
	// messageBytes is the most chunk bytes one write message
	// carries. A larger chunk goes alone.
	messageBytes = 1 << 20
	// chunksPerWrite is the most chunks one write message
	// carries.
	chunksPerWrite = 1000
	// maxReconnects is how many times in a row a writer opens
	// its socket again without a write acknowledged in between.
	maxReconnects = 3
)

// ReconnectTimeout bounds opening a socket again after the server drained or
// closed it, which a write waits for. Only tests change it.
var ReconnectTimeout = 250 * time.Millisecond

// URL returns target, an http or https URL, with the scheme of a
// WebSocket.
func URL(target string) (string, error) {
	parsed, err := url.Parse(target)
	if err != nil {
		return "", err
	}
	scheme := map[string]string{"https": "wss", "http": "ws"}[parsed.Scheme]
	if scheme == "" || parsed.Host == "" {
		return "", fmt.Errorf("workflow: invalid stream socket URL %q", target)
	}
	parsed.Scheme = scheme
	return parsed.String(), nil
}

// Options configures Open.
type Options struct {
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
	// Acknowledged is told what each acknowledged socket write says of its
	// deduplication, which is empty when it says nothing.
	Acknowledged(dedupe string)
	// Resend settles the write of chunks at chunkSeq, which may or may not
	// be stored because of reason, or returns why the writer can't go on.
	Resend(ctx context.Context, reason error, chunkSeq int, chunks [][]byte) error
}

// Open returns a writer that opens a stream socket in the
// background and writes through Fallback until it is open. A write whose
// socket fails before the server acknowledges it is settled by a
// ResendingFallback, and otherwise sent again through Fallback, so a chunk
// may be stored twice but is never lost.
func Open(ctx context.Context, options Options) worlds.StreamWriteSession {
	if options.Client == nil {
		options.Client = http.DefaultClient
	}
	writer := &writer{options: options, fallback: options.Fallback, base: context.WithoutCancel(ctx)}
	writer.resending, _ = options.Fallback.(ResendingFallback)
	if options.URL != "" {
		writer.dial = writer.open(dialTimeout, "")
	}
	return writer
}

type writeRequest struct {
	Type      string `cbor:"type"`
	ReqID     int    `cbor:"reqId"`
	ChunkSeq  int    `cbor:"chunkSeq"`
	NumChunks int    `cbor:"numChunks"`
	WriterID  string `cbor:"writerId,omitempty"`
}

type closeRequest struct {
	Type  string `cbor:"type"`
	ReqID int    `cbor:"reqId"`
}

// Reply is any message the server sends.
type Reply struct {
	Type       string `cbor:"type"`
	ReqID      *int   `cbor:"reqId,omitempty"`
	Status     int    `cbor:"status,omitempty"`
	Message    string `cbor:"message,omitempty"`
	RetryAfter string `cbor:"retryAfter,omitempty"`
	Reason     string `cbor:"reason,omitempty"`
	GraceMs    int    `cbor:"graceMs,omitempty"`
	Dedupe     string `cbor:"dedupe,omitempty"`
}

type writer struct {
	options   Options
	fallback  worlds.StreamWriteSession
	resending ResendingFallback
	// base is the context of the writer's sockets.
	base context.Context
	// mu serializes the writer's calls.
	mu sync.Mutex
	// dial is the socket or the attempt to open it, and nil once the writer
	// has given it up.
	dial  *dialing
	reqID int
	// reconnects counts the sockets opened again since the last write a
	// socket acknowledged.
	reconnects int
	// failed is why a resending writer can't go on.
	failed error
	done   bool
}

// dialing is one attempt to open a socket. Its other fields are set
// before done closes, conn only when the socket opened.
type dialing struct {
	done          chan struct{}
	cancel        context.CancelFunc
	reconnect     bool
	conn          *connection
	authorization string
}

// open opens a socket in the background, within timeout. It does not when its
// upgrade request would carry the authorization expired.
func (w *writer) open(timeout time.Duration, expired string) *dialing {
	ctx, cancel := context.WithTimeout(w.base, timeout)
	dial := &dialing{done: make(chan struct{}), cancel: cancel}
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
		dial.conn = &connection{conn: conn, replies: make(chan Reply, 1), ended: make(chan struct{})}
		go dial.conn.read()
	}()
	return dial
}

// connection is an open socket. Its messages are read as they arrive,
// so the writer knows when the server ends it, and answers its pings, while
// no request waits.
type connection struct {
	conn    *websocket.Conn
	replies chan Reply
	// ended closes when the socket ends, after err is set.
	ended chan struct{}
	err   error
	// drain is the reason of the server's drain notice, once it sent one.
	drain atomic.Pointer[string]
}

func (c *connection) read() {
	defer close(c.ended)
	defer c.conn.CloseNow()
	for {
		_, data, err := c.conn.Read(context.Background())
		if err != nil {
			c.err = err
			return
		}
		meta, _, err := DecodeFrame(data)
		if err != nil {
			c.err = err
			return
		}
		var reply Reply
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

func (c *connection) draining() bool { return c.drain.Load() != nil }

// socket returns the open socket, or nil when writes go through the fallback:
// while it first opens, and after it was given up. A resending writer whose
// socket the server drained or closed waits for a new one.
func (w *writer) socket() *connection {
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
// resending writer, at most maxReconnects times in a row. A
// server that drained the socket for its authorization gets a new one or
// none.
func (w *writer) reconnect() {
	expired := ""
	if w.dial != nil && w.dial.conn != nil {
		if drain := w.dial.conn.drain.Load(); drain != nil && *drain == "auth_expiry" {
			expired = w.dial.authorization
		}
	}
	w.giveUp(websocket.StatusNormalClosure, "drained")
	if w.resending == nil || w.reconnects >= maxReconnects {
		return
	}
	w.reconnects++
	w.dial = w.open(ReconnectTimeout, expired)
	w.dial.reconnect = true
}

func (w *writer) Write(ctx context.Context, chunkSeq int, chunks [][]byte) error {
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
		for end < len(chunks) && end-start < chunksPerWrite && size+len(chunks[end]) <= messageBytes {
			size += len(chunks[end])
			end++
		}
		if err := w.writeBatch(ctx, chunkSeq+start, chunks[start:end]); err != nil {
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

func (w *writer) writeBatch(ctx context.Context, chunkSeq int, chunks [][]byte) error {
	conn := w.socket()
	if conn == nil {
		return w.fallback.Write(ctx, chunkSeq, chunks)
	}
	write := writeRequest{Type: "write", ChunkSeq: chunkSeq, NumChunks: len(chunks)}
	if w.resending != nil {
		write.WriterID = w.resending.WriterID()
	}
	body := EncodeChunks(chunks)
	reply, err := w.requestRetrying(ctx, conn, "write_ack", func(reqID int) ([]byte, error) {
		write.ReqID = reqID
		return EncodeFrame(write, body)
	})
	failure, refused := errors.AsType[refusedError](err)
	switch {
	case w.resending != nil && errors.Is(err, worlds.ErrStreamClosed):
		// The stream takes no more chunks, so retrying the step can't help.
		return worlds.FatalError{Cause: err}
	case errors.Is(err, errNotSent):
		// The server refused the write without applying it, so it and the
		// writes after it go through the fallback.
		w.giveUp(websocket.StatusNormalClosure, "throttled")
		return w.fallback.Write(ctx, chunkSeq, chunks)
	case w.resending != nil && err != nil && (errors.Is(err, errFailed) || refused && failure.status >= http.StatusInternalServerError || ctx.Err() != nil):
		// The write may or may not have landed.
		w.drop()
		if err := w.resending.Resend(ctx, err, chunkSeq, chunks); err != nil {
			return err
		}
		w.reconnect()
		return nil
	case errors.Is(err, errFailed):
		// The write may or may not have landed. Storing it again keeps
		// the chunks, at the cost of a possible duplicate.
		w.drop()
		return w.fallback.Write(ctx, chunkSeq, chunks)
	case err != nil:
		return err
	}
	w.reconnects = 0
	if w.resending != nil {
		w.resending.Acknowledged(reply.Dedupe)
	}
	return nil
}

var (
	errFailed = errors.New("workflow: stream socket failed")
	// errNotSent is a request the server refused with 429,
	// without applying it, that is not sent on the socket again.
	errNotSent = errors.New("workflow: stream socket request not applied")
)

// throttledError is a request the server refused with 429.
type throttledError struct{ after time.Duration }

func (r throttledError) Error() string { return "workflow: stream socket throttled" }

// refusedError is a request the server refused with a status that
// has no error of its own.
type refusedError struct {
	status  int
	message string
}

func (r refusedError) Error() string {
	return fmt.Sprintf("workflow: stream socket request refused with %d: %s", r.status, r.message)
}

// requestRetrying sends the request frame encodes for a request ID and
// waits for ack, its acknowledgment. A request refused with 429 is sent again
// under a new ID after the wait the refusal asks for. Once the waits of the
// request would pass their budget or run into the reserve before ctx's
// deadline, or when the server is draining or ended the socket, it returns
// errNotSent instead: the request did not apply.
func (w *writer) requestRetrying(ctx context.Context, conn *connection, ack string, frame func(reqID int) ([]byte, error)) (Reply, error) {
	var throttle throttleWaits
	for {
		w.reqID++
		encoded, err := frame(w.reqID)
		if err != nil {
			return Reply{}, err
		}
		reply, err := w.request(ctx, conn, encoded, ack)
		retry, throttled := errors.AsType[throttledError](err)
		if !throttled {
			return reply, err
		}
		wait, again := throttle.next(ctx, retry.after)
		if conn.draining() || !again {
			return Reply{}, errNotSent
		}
		if err := sleepContext(ctx, wait); err != nil {
			return Reply{}, err
		}
		select {
		case <-conn.ended:
			return Reply{}, errNotSent
		default:
		}
	}
}

// request sends frame and waits for the reply to it.
func (w *writer) request(ctx context.Context, conn *connection, frame []byte, ack string) (Reply, error) {
	waitCtx := ctx
	if w.options.ReplyTimeout > 0 {
		var cancel context.CancelFunc
		waitCtx, cancel = context.WithTimeout(ctx, w.options.ReplyTimeout)
		defer cancel()
	}
	if err := conn.conn.Write(waitCtx, websocket.MessageBinary, frame); err != nil {
		if ctx.Err() != nil {
			return Reply{}, ctx.Err()
		}
		return Reply{}, fmt.Errorf("%w: %v", errFailed, err)
	}
	var reply Reply
	select {
	case reply = <-conn.replies:
	case <-conn.ended:
		// The server may end the socket right behind its reply.
		select {
		case reply = <-conn.replies:
		default:
			return Reply{}, fmt.Errorf("%w before its reply: %v", errFailed, conn.err)
		}
	case <-waitCtx.Done():
		if ctx.Err() != nil {
			// The reply may still come, and would answer a later request.
			w.drop()
			return Reply{}, ctx.Err()
		}
		return Reply{}, fmt.Errorf("%w: no reply within %s", errFailed, w.options.ReplyTimeout)
	}
	switch {
	case *reply.ReqID != w.reqID:
		return Reply{}, fmt.Errorf("%w: reply to no request", errFailed)
	case reply.Type == ack:
		return reply, nil
	case reply.Type == "error" && reply.Status == http.StatusTooManyRequests:
		return Reply{}, throttledError{after: retryAfter(reply.RetryAfter)}
	case reply.Type == "error":
		return Reply{}, refusal(reply.Status, reply.Message)
	}
	return Reply{}, fmt.Errorf("%w: unexpected %s reply", errFailed, reply.Type)
}

// refusal maps a refused request to the contract's errors.
func refusal(status int, message string) error {
	switch status {
	case http.StatusConflict, http.StatusGone:
		return fmt.Errorf("%w: %s", worlds.ErrStreamClosed, message)
	case http.StatusNotFound:
		return fmt.Errorf("%w: %s", worlds.ErrRunNotFound, message)
	}
	return refusedError{status: status, message: message}
}

// giveUp stops opening the socket or closes it, and writes through the
// fallback from then on.
func (w *writer) giveUp(code websocket.StatusCode, reason string) {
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
func (w *writer) drop() {
	if w.dial != nil && w.dial.conn != nil {
		_ = w.dial.conn.conn.CloseNow()
	}
	w.dial = nil
}

func (w *writer) Release(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return nil
	}
	w.giveUp(websocket.StatusNormalClosure, "released")
	return w.fallback.Release(ctx)
}

func (w *writer) Dispose(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return nil
	}
	w.done = true
	w.giveUp(websocket.StatusGoingAway, "disposed")
	return w.fallback.Dispose(ctx)
}

func (w *writer) Close(ctx context.Context) error {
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
			return EncodeFrame(closeRequest{Type: "close", ReqID: reqID}, nil)
		})
		failure, refused := errors.AsType[refusedError](err)
		switch {
		case err == nil:
			w.done = true
			w.giveUp(websocket.StatusNormalClosure, "closed")
			return w.fallback.Release(ctx)
		case errors.Is(err, errFailed):
			// A close is idempotent, so closing again through the fallback
			// is harmless if the close landed.
			w.drop()
		case errors.Is(err, errNotSent), refused && failure.status >= http.StatusInternalServerError:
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

// A stream socket request the server refuses with 429 did not apply, so it is
// sent again under a new request ID after the wait the refusal names: at
// least throttleMinWait, which is also the wait for a refusal
// that names none. One request waits throttleBudget in all, and
// never into the last deadlineReserve before its context's
// deadline. Past either, the socket is given up and the request goes through
// the writer's fallback.
var (
	throttleMinWait = time.Second
	throttleBudget  = 30 * time.Second
	deadlineReserve = 15 * time.Second
)

// throttleWaits accounts the waits of one stream socket request for
// the server's rate limit to pass.
type throttleWaits struct{ waited time.Duration }

// next returns the wait before the request is sent again after a refusal
// that asks for after, and false when the request is not to be sent on the
// socket again: the wait would take the request's waits past
// throttleBudget, or run into the reserve before ctx's deadline.
func (t *throttleWaits) next(ctx context.Context, after time.Duration) (time.Duration, bool) {
	wait := max(after, throttleMinWait)
	deadline, bounded := ctx.Deadline()
	if t.waited+wait > throttleBudget || bounded && time.Until(deadline)-wait < deadlineReserve {
		return 0, false
	}
	t.waited += wait
	return wait, true
}

// retryAfter reads a 429's retryAfter, a Retry-After header's value:
// seconds, or an HTTP date. It is zero when the refusal names no wait.
func retryAfter(value string) time.Duration {
	value = strings.TrimSpace(value)
	if seconds, err := strconv.Atoi(value); err == nil {
		return time.Duration(max(seconds, 0)) * time.Second
	}
	if at, err := http.ParseTime(value); err == nil {
		return max(time.Until(at), 0)
	}
	return 0
}
