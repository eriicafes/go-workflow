package streamsocket

import (
	"context"
	"encoding/binary"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/fxamacker/cbor/v2"
)

func TestURL(t *testing.T) {
	for target, want := range map[string]string{
		"https://example.com/v1/rpc/streams.writeSession?name=a%20b%2Fc": "wss://example.com/v1/rpc/streams.writeSession?name=a%20b%2Fc",
		"http://localhost:8080/rpc/streams.writeSession?name=":           "ws://localhost:8080/rpc/streams.writeSession?name=",
	} {
		if got, err := URL(target); err != nil || got != want {
			t.Errorf("url = %q err=%v, want %q", got, err, want)
		}
	}
	if _, err := URL("ftp://example.com"); err == nil {
		t.Fatal("ftp target accepted")
	}
}

func TestAWriterFallsBackWhenItsSocketFails(t *testing.T) {
	ctx := context.Background()
	world := testsupport.New(t, nil, testsupport.HoldQueue())
	defer world.Close()
	// The server acknowledges the first write, then drops the socket.
	var messages atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		for {
			_, data, err := conn.Read(r.Context())
			if err != nil || messages.Add(1) > 1 {
				_ = conn.CloseNow()
				return
			}
			_ = data
			_ = conn.Write(r.Context(), websocket.MessageBinary, ackFrame(t, 1))
		}
	}))
	t.Cleanup(server.Close)
	input := worlds.StreamsCreateWriteSessionOptions{RunID: "wrun_failed", Name: "failed", WriterID: worlds.NewWriterID()}
	direct, _ := worlds.CreateStreamWriteSession(ctx, world, input)
	fallback := &countingWriter{StreamWriteSession: direct}
	target, err := URL(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	writer := Open(ctx, Options{URL: target, Fallback: fallback})
	for deadline := time.Now().Add(5 * time.Second); messages.Load() == 0; time.Sleep(10 * time.Millisecond) {
		if err := writer.Write(ctx, 0, [][]byte{[]byte("x")}); err != nil {
			t.Fatal(err)
		}
		if time.Now().After(deadline) {
			t.Fatal("socket never opened")
		}
	}
	// A write on the failed socket is stored through the fallback.
	before := fallback.writes.Load()
	if err := writer.Write(ctx, 0, [][]byte{[]byte("after")}); err != nil {
		t.Fatal(err)
	}
	if fallback.writes.Load() != before+1 {
		t.Fatal("write on a failed socket did not reach the fallback")
	}
	chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: input.RunID, Name: input.Name})
	if err != nil || len(chunks.Data) == 0 || string(chunks.Data[len(chunks.Data)-1].Data) != "after" {
		t.Fatalf("stream after a failed socket = %#v err=%v", chunks, err)
	}
}

func TestAWriterWaitsOutARateLimit(t *testing.T) {
	defer setThrottle(time.Millisecond, 20*time.Millisecond)()
	ctx := context.Background()
	world := testsupport.New(t, nil, testsupport.HoldQueue())
	defer world.Close()
	ack := func(kind string) map[string]any { return map[string]any{"type": kind + "_ack"} }
	throttled := func(retryAfter string) map[string]any {
		reply := map[string]any{"type": "error", "status": http.StatusTooManyRequests, "message": "busy"}
		if retryAfter != "" {
			reply["retryAfter"] = retryAfter
		}
		return reply
	}

	t.Run("Resent", func(t *testing.T) {
		// The second and third requests are refused for the rate limit: the
		// write is sent again under a new request ID each time, and never
		// through the fallback.
		socket := &scriptedSocket{answer: func(kind string, _ int, seen int) map[string]any {
			if seen == 2 || seen == 3 {
				return throttled("0")
			}
			return ack(kind)
		}}
		writer, fallback := socket.open(t, world, "wrun_throttled")
		before, sent := fallback.writes.Load(), len(socket.seen())
		if err := writer.Write(ctx, 0, [][]byte{[]byte("x")}); err != nil {
			t.Fatal(err)
		}
		if got := socket.seen()[sent:]; len(got) != 3 || got[0] == got[1] || got[1] == got[2] || fallback.writes.Load() != before {
			t.Fatalf("requests = %v with %d fallback writes, want three sends with their own IDs and none through the fallback", got, fallback.writes.Load()-before)
		}
		// A close is waited out the same way.
		var closes atomic.Int32
		socket.script(func(kind string, _ int, _ int) map[string]any {
			if closes.Add(1) == 1 && kind == "close" {
				return throttled("")
			}
			return ack(kind)
		})
		if err := writer.Close(ctx); err != nil || fallback.closes.Load() != 0 || closes.Load() != 2 {
			t.Fatalf("close = %v after %d requests and %d fallback closes, want it sent again on the socket", err, closes.Load(), fallback.closes.Load())
		}
	})

	t.Run("PastTheBudget", func(t *testing.T) {
		// A server that keeps refusing is given up once the waits pass the
		// budget: the write, which never applied, goes through the fallback,
		// and so does everything after it.
		var opened atomic.Bool
		socket := &scriptedSocket{answer: func(kind string, _ int, _ int) map[string]any {
			if !opened.Load() {
				return ack(kind)
			}
			return throttled("")
		}}
		writer, fallback := socket.open(t, world, "wrun_budget")
		opened.Store(true)
		before, sent := fallback.writes.Load(), len(socket.seen())
		if err := writer.Write(ctx, 0, [][]byte{[]byte("kept")}); err != nil {
			t.Fatal(err)
		}
		refused := len(socket.seen()) - sent
		if refused < 2 || refused > 21 || fallback.writes.Load() != before+1 {
			t.Fatalf("%d sends and %d fallback writes, want the write resent within the budget and then stored through the fallback", refused, fallback.writes.Load()-before)
		}
		if err := writer.Write(ctx, 0, [][]byte{[]byte("after")}); err != nil || len(socket.seen()) != sent+refused || fallback.writes.Load() != before+2 {
			t.Fatalf("write after the socket was given up = %v, with %d more sends", err, len(socket.seen())-sent-refused)
		}
		if err := writer.Close(ctx); err != nil || fallback.closes.Load() != 1 {
			t.Fatalf("close = %v with %d fallback closes, want it through the fallback", err, fallback.closes.Load())
		}
		chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: "wrun_budget", Name: "out"})
		if err != nil || !chunks.Done || len(chunks.Data) < 2 || string(chunks.Data[len(chunks.Data)-2].Data) != "kept" || string(chunks.Data[len(chunks.Data)-1].Data) != "after" {
			t.Fatalf("stream = %#v err=%v, want both writes stored once, in order", chunks, err)
		}
	})

	t.Run("BeforeTheDeadline", func(t *testing.T) {
		// A wait that would run into the reserve before the context's
		// deadline is not made.
		var opened atomic.Bool
		socket := &scriptedSocket{answer: func(kind string, _ int, _ int) map[string]any {
			if !opened.Load() {
				return ack(kind)
			}
			return throttled("")
		}}
		writer, fallback := socket.open(t, world, "wrun_deadline")
		opened.Store(true)
		near, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		before, sent := fallback.writes.Load(), len(socket.seen())
		if err := writer.Write(near, 0, [][]byte{[]byte("x")}); err != nil || len(socket.seen()) != sent+1 || fallback.writes.Load() != before+1 {
			t.Fatalf("write = %v after %d sends and %d fallback writes, want one send and the fallback", err, len(socket.seen())-sent, fallback.writes.Load()-before)
		}
	})

	t.Run("FailedClose", func(t *testing.T) {
		// A close the server fails is closed again through the fallback,
		// which is harmless if it landed.
		socket := &scriptedSocket{answer: func(kind string, _ int, _ int) map[string]any {
			if kind == "close" {
				return map[string]any{"type": "error", "status": http.StatusServiceUnavailable, "message": "reconciling"}
			}
			return ack(kind)
		}}
		writer, fallback := socket.open(t, world, "wrun_close")
		if err := writer.Close(ctx); err != nil || fallback.closes.Load() != 1 {
			t.Fatalf("close = %v with %d fallback closes, want it closed through the fallback", err, fallback.closes.Load())
		}
	})
}

func TestRetryAfterReadsSecondsAndDates(t *testing.T) {
	if got := retryAfter(" 3 "); got != 3*time.Second {
		t.Errorf("seconds = %s, want 3s", got)
	}
	if got := retryAfter(time.Now().Add(time.Minute).UTC().Format(http.TimeFormat)); got < 50*time.Second || got > time.Minute {
		t.Errorf("an HTTP date a minute away = %s", got)
	}
	// No wait, an unreadable one, a negative one and a date that has passed
	// name none.
	for _, value := range []string{"", "soon", "-5", time.Now().Add(-time.Minute).UTC().Format(http.TimeFormat)} {
		if got := retryAfter(value); got != 0 {
			t.Errorf("retryAfter %q = %s, want 0", value, got)
		}
	}
}

func TestThrottleBoundsARequestsWaits(t *testing.T) {
	ctx := context.Background()
	// A refusal waits what it asks for, and at least the shortest wait.
	var throttle throttleWaits
	if wait, ok := throttle.next(ctx, 0); !ok || wait != throttleMinWait {
		t.Fatalf("wait for a refusal that names none = %s, %t", wait, ok)
	}
	if wait, ok := throttle.next(ctx, 5*time.Second); !ok || wait != 5*time.Second {
		t.Fatalf("wait for a refusal asking for 5s = %s, %t", wait, ok)
	}
	// The waits of one request stay within the budget.
	left := throttleBudget - throttleMinWait - 5*time.Second
	if _, ok := throttle.next(ctx, left+time.Second); ok {
		t.Fatal("a wait past the budget was allowed")
	}
	if _, ok := throttle.next(ctx, left); !ok {
		t.Fatal("a wait that fills the budget was refused")
	}
	// No wait runs into the reserve before the context's deadline.
	near, cancel := context.WithTimeout(ctx, deadlineReserve+throttleMinWait/2)
	defer cancel()
	if _, ok := (&throttleWaits{}).next(near, 0); ok {
		t.Fatal("a wait into the deadline's reserve was allowed")
	}
	far, cancel := context.WithTimeout(ctx, deadlineReserve+time.Minute)
	defer cancel()
	if _, ok := (&throttleWaits{}).next(far, 0); !ok {
		t.Fatal("a wait well before the deadline was refused")
	}
}

// countingWriter records the writes that reach the fallback.
type countingWriter struct {
	worlds.StreamWriteSession
	writes, closes atomic.Int32
}

func (w *countingWriter) Write(ctx context.Context, chunkSeq int, chunks [][]byte) error {
	w.writes.Add(1)
	return w.StreamWriteSession.Write(ctx, chunkSeq, chunks)
}

func (w *countingWriter) Close(ctx context.Context) error {
	w.closes.Add(1)
	return w.StreamWriteSession.Close(ctx)
}

// scriptedSocket serves a stream socket that answers each request with the
// meta answer returns for it, and records the requests' types and IDs.
type scriptedSocket struct {
	mu       sync.Mutex
	requests []string
	answer   func(kind string, reqID int, seen int) map[string]any
}

func (s *scriptedSocket) seen() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.requests...)
}

// script replaces the socket's answers.
func (s *scriptedSocket) script(answer func(kind string, reqID int, seen int) map[string]any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.answer = answer
}

// open serves the socket and returns a writer on it, once its writes go
// through the socket, with the fallback it writes through otherwise.
func (s *scriptedSocket) open(t *testing.T, world worlds.World, runID worlds.RunID) (worlds.StreamWriteSession, *countingWriter) {
	t.Helper()
	ctx := context.Background()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		for {
			_, data, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			var request struct {
				Type  string `cbor:"type"`
				ReqID int    `cbor:"reqId"`
			}
			if err := cbor.Unmarshal(data[4:4+binary.BigEndian.Uint32(data)], &request); err != nil {
				return
			}
			s.mu.Lock()
			s.requests = append(s.requests, request.Type+" "+strconv.Itoa(request.ReqID))
			reply := s.answer(request.Type, request.ReqID, len(s.requests))
			s.mu.Unlock()
			reply["reqId"] = request.ReqID
			meta, _ := cbor.Marshal(reply)
			frame := append(binary.BigEndian.AppendUint32(nil, uint32(len(meta))), meta...)
			if err := conn.Write(r.Context(), websocket.MessageBinary, binary.BigEndian.AppendUint32(frame, 0)); err != nil {
				return
			}
		}
	}))
	t.Cleanup(server.Close)
	input := worlds.StreamsCreateWriteSessionOptions{RunID: runID, Name: "out", WriterID: worlds.NewWriterID()}
	direct, err := worlds.CreateStreamWriteSession(ctx, world, input)
	if err != nil {
		t.Fatal(err)
	}
	fallback := &countingWriter{StreamWriteSession: direct}
	target, err := URL(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	writer := Open(ctx, Options{URL: target, Fallback: fallback})
	for deadline := time.Now().Add(5 * time.Second); len(s.seen()) == 0; time.Sleep(5 * time.Millisecond) {
		if err := writer.Write(ctx, 0, [][]byte{[]byte("opening")}); err != nil {
			t.Fatal(err)
		}
		if time.Now().After(deadline) {
			t.Fatal("socket never opened")
		}
	}
	return writer, fallback
}

// setThrottle sets the shortest wait for a stream socket's rate
// limit and the budget of one request's waits, and returns a function that
// restores them.
func setThrottle(minWait, budget time.Duration) (restore func()) {
	previousWait, previousBudget := throttleMinWait, throttleBudget
	throttleMinWait, throttleBudget = minWait, budget
	return func() { throttleMinWait, throttleBudget = previousWait, previousBudget }
}

// ackFrame encodes a write_ack for reqID.
func ackFrame(t *testing.T, reqID int) []byte {
	t.Helper()
	meta, err := cbor.Marshal(map[string]any{"type": "write_ack", "reqId": reqID})
	if err != nil {
		t.Fatal(err)
	}
	frame := binary.BigEndian.AppendUint32(nil, uint32(len(meta)))
	frame = append(frame, meta...)
	return binary.BigEndian.AppendUint32(frame, 0)
}
