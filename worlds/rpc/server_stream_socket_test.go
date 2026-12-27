package rpc_test

import (
	"context"
	"encoding/binary"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds/rpc"

	"github.com/coder/websocket"
	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/fxamacker/cbor/v2"
)

// countingWriter records the writes that reach the fallback.
type countingWriter struct {
	worlds.StreamWriteSession
	writes, closes atomic.Int32
}

func (w *countingWriter) Write(ctx context.Context, chunks [][]byte) error {
	w.writes.Add(1)
	return w.StreamWriteSession.Write(ctx, chunks)
}

func (w *countingWriter) Close(ctx context.Context) error {
	w.closes.Add(1)
	return w.StreamWriteSession.Close(ctx)
}

// socketServer serves world's HTTP handler, counting socket upgrades.
func socketServer(t *testing.T, world worlds.World, options ...rpc.Option) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	upgrades := &atomic.Int32{}
	handler := rpc.Handler(world, "", options...)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			upgrades.Add(1)
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	return server, upgrades
}

// openSocketWriter opens a socket writer for the stream name of runID and
// waits until its writes go through the socket.
func openSocketWriter(t *testing.T, world worlds.World, server *httptest.Server, runID worlds.RunID, name string, header http.Header) (worlds.StreamWriteSession, *countingWriter) {
	t.Helper()
	ctx := context.Background()
	input := worlds.StreamsCreateWriteSessionOptions{RunID: runID, Name: name, WriterID: worlds.NewWriterID()}
	direct, err := worlds.CreateStreamWriteSession(ctx, world, input)
	if err != nil {
		t.Fatal(err)
	}
	fallback := &countingWriter{StreamWriteSession: direct}
	target, err := rpc.StreamSocketURL(server.URL+"/v1/workflow", runID, name, input.WriterID)
	if err != nil {
		t.Fatal(err)
	}
	writer := rpc.OpenStreamSocketWriter(ctx, rpc.StreamSocketOptions{URL: target, Header: func(context.Context) (http.Header, error) { return header, nil }, Fallback: fallback})
	return writer, fallback
}

func TestStreamSocketURL(t *testing.T) {
	got, err := rpc.StreamSocketURL("https://example.com/v1/workflow/", "wrun_1", "a b/c", "wrtr_1")
	if err != nil || got != "wss://example.com/v1/workflow/websockets/v1/runs/wrun_1/streams/a%20b%2Fc?writerId=wrtr_1" {
		t.Fatalf("url = %q err=%v", got, err)
	}
	got, err = rpc.StreamSocketURL("http://localhost:8080/v1/workflow", "wrun_1", "", "wrtr_1")
	if err != nil || got != "ws://localhost:8080/v1/workflow/websockets/v1/runs/wrun_1/streams/?writerId=wrtr_1" {
		t.Fatalf("default stream url = %q err=%v", got, err)
	}
	if _, err := rpc.StreamSocketURL("ftp://example.com", "wrun_1", "", "wrtr_1"); err == nil {
		t.Fatal("ftp base accepted")
	}
}

func TestStreamSocketWritesAndCloses(t *testing.T) {
	ctx := context.Background()
	world := testsupport.New(t, nil, testsupport.HoldQueue())
	defer world.Close()
	server, upgrades := socketServer(t, world)
	for _, name := range []string{"out", ""} {
		writer, fallback := openSocketWriter(t, world, server, "wrun_socket", name, nil)
		// Writes go through the fallback until the socket opens.
		var written []string
		for deadline := time.Now().Add(5 * time.Second); ; {
			before := fallback.writes.Load()
			chunk := string(rune('a' + len(written)))
			if err := writer.Write(ctx, [][]byte{[]byte(chunk)}); err != nil {
				t.Fatal(err)
			}
			written = append(written, chunk)
			if fallback.writes.Load() == before {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("socket never opened")
			}
			time.Sleep(10 * time.Millisecond)
		}
		if err := writer.Write(ctx, [][]byte{[]byte("y"), []byte("z")}); err != nil {
			t.Fatal(err)
		}
		written = append(written, "y", "z")
		if err := writer.Close(ctx); err != nil {
			t.Fatal(err)
		}
		if fallback.closes.Load() != 0 {
			t.Fatal("close went through the fallback")
		}
		chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: "wrun_socket", Name: name})
		if err != nil || !chunks.Done || len(chunks.Data) != len(written) {
			t.Fatalf("stream %q = %#v err=%v, want %v", name, chunks, err, written)
		}
		for index, chunk := range chunks.Data {
			if string(chunk.Data) != written[index] {
				t.Fatalf("stream %q chunk %d = %q, want %q", name, index, chunk.Data, written[index])
			}
		}
		if err := writer.Write(ctx, [][]byte{[]byte("late")}); err == nil {
			t.Fatal("closed writer accepted a write")
		}
	}
	if upgrades.Load() != 2 {
		t.Fatalf("upgrades = %d, want 2", upgrades.Load())
	}
}

func TestStreamSocketReportsAClosedStream(t *testing.T) {
	ctx := context.Background()
	world := testsupport.New(t, nil, testsupport.HoldQueue())
	defer world.Close()
	server, _ := socketServer(t, world)
	if err := world.StreamsClose(ctx, worlds.StreamsCloseParams{RunID: "wrun_closed", Name: "out"}); err != nil {
		t.Fatal(err)
	}
	writer, fallback := openSocketWriter(t, world, server, "wrun_closed", "out", nil)
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		before := fallback.writes.Load()
		// A closed stream drops the write.
		err := writer.Write(ctx, [][]byte{[]byte("late")})
		if err != nil && !errors.Is(err, worlds.ErrStreamClosed) {
			t.Fatalf("write to a closed stream = %v", err)
		}
		if fallback.writes.Load() == before {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("socket never opened")
		}
	}
}

func TestStreamSocketFallsBack(t *testing.T) {
	ctx := context.Background()
	// Each subtest writes its own stream: a stream's name is unique across
	// runs, as the SDK names streams.
	world := testsupport.New(t, nil, testsupport.HoldQueue())
	defer world.Close()

	t.Run("Declined", func(t *testing.T) {
		// The RPC protection guards the socket too.
		server, upgrades := socketServer(t, world, rpc.WithClientToken("secret"))
		var declined sync.WaitGroup
		declined.Add(1)
		input := worlds.StreamsCreateWriteSessionOptions{RunID: "wrun_declined", Name: "declined", WriterID: worlds.NewWriterID()}
		direct, _ := worlds.CreateStreamWriteSession(ctx, world, input)
		target, _ := rpc.StreamSocketURL(server.URL+"/v1/workflow", input.RunID, input.Name, input.WriterID)
		writer := rpc.OpenStreamSocketWriter(ctx, rpc.StreamSocketOptions{URL: target, Fallback: direct, OnDecline: declined.Done})
		declined.Wait()
		if err := writer.Write(ctx, [][]byte{[]byte("via fallback")}); err != nil {
			t.Fatal(err)
		}
		if err := writer.Close(ctx); err != nil {
			t.Fatal(err)
		}
		chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: input.RunID, Name: input.Name})
		if err != nil || len(chunks.Data) != 1 || !chunks.Done || upgrades.Load() != 1 {
			t.Fatalf("declined stream = %#v err=%v upgrades=%d", chunks, err, upgrades.Load())
		}

		// With the token, the socket opens.
		header := http.Header{"Authorization": {"Bearer secret"}}
		writer, fallback := openSocketWriter(t, world, server, "wrun_authorized", "authorized", header)
		for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
			before := fallback.writes.Load()
			if err := writer.Write(ctx, [][]byte{[]byte("x")}); err != nil {
				t.Fatal(err)
			}
			if fallback.writes.Load() == before {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("authorized socket never opened")
			}
		}
		_ = writer.Release(ctx)
	})

	t.Run("Failed", func(t *testing.T) {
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
		target, _ := rpc.StreamSocketURL(server.URL, input.RunID, input.Name, input.WriterID)
		writer := rpc.OpenStreamSocketWriter(ctx, rpc.StreamSocketOptions{URL: target, Fallback: fallback})
		for deadline := time.Now().Add(5 * time.Second); messages.Load() == 0; time.Sleep(10 * time.Millisecond) {
			if err := writer.Write(ctx, [][]byte{[]byte("x")}); err != nil {
				t.Fatal(err)
			}
			if time.Now().After(deadline) {
				t.Fatal("socket never opened")
			}
		}
		// A write on the failed socket is stored through the fallback.
		before := fallback.writes.Load()
		if err := writer.Write(ctx, [][]byte{[]byte("after")}); err != nil {
			t.Fatal(err)
		}
		if fallback.writes.Load() != before+1 {
			t.Fatal("write on a failed socket did not reach the fallback")
		}
		chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: input.RunID, Name: input.Name})
		if err != nil || len(chunks.Data) == 0 || string(chunks.Data[len(chunks.Data)-1].Data) != "after" {
			t.Fatalf("stream after a failed socket = %#v err=%v", chunks, err)
		}
	})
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

type socketClientInput struct{}
type socketClientOutput struct{}

func (socketClientInput) Workflow(socketClientOutput) {}

// TestHTTPClientWritesStreamsOverTheSocket checks that a remote client's
// writer reaches the server's stream through its socket.
func TestHTTPClientWritesStreamsOverTheSocket(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(context.Context, socketClientInput) (socketClientOutput, error) {
		return socketClientOutput{}, nil
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	server, upgrades := socketServer(t, world)
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewHTTPClient(server.URL+"/v1/workflow")), 5*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, socketClientInput{})
	if err != nil {
		t.Fatal(err)
	}
	writer, err := run.Writer(ctx, workflow.WriterOptions{Name: "remote"})
	if err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(5 * time.Second); upgrades.Load() == 0; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("client never opened a socket")
		}
	}
	for _, chunk := range []string{"one", "two", "three"} {
		if _, err := writer.Write([]byte(chunk)); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.CloseStream(); err != nil {
		t.Fatal(err)
	}
	chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: worlds.RunID(run.ID()), Name: worlds.MustUserStreamName(worlds.RunID(run.ID()), "remote")})
	var last [][]byte
	if err == nil && len(chunks.Data) == 3 {
		last, err = worlds.DecodeStreamFrames(chunks.Data[2].Data, nil)
	}
	if err != nil || !chunks.Done || len(last) != 1 || string(last[0]) != "three" {
		t.Fatalf("remote stream = %#v err=%v", chunks, err)
	}
}

func TestClientWritesThroughRPCWithoutAStreamSocket(t *testing.T) {
	world := testsupport.New(t, nil)
	defer world.Close()
	ctx := context.Background()
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "test"}); err != nil {
		t.Fatal(err)
	}
	upgrades := &atomic.Int32{}
	handler := rpc.RPCOnlyHandler(world)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			upgrades.Add(1)
		}
		handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	client := rpc.NewClient(server.URL)
	if _, err := client.Spec(ctx); err != nil {
		t.Fatal(err)
	}
	writer, err := client.StreamsCreateWriteSession(ctx, worlds.StreamsCreateWriteSessionOptions{RunID: runID, Name: "out", WriterID: worlds.NewWriterID()})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if err := writer.Write(ctx, [][]byte{[]byte("a")}); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if got := upgrades.Load(); got != 0 {
		t.Fatalf("client asked for %d sockets", got)
	}
	chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: "out"})
	if err != nil || len(chunks.Data) != 1 || !chunks.Done {
		t.Fatalf("stream = %#v err=%v", chunks, err)
	}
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
	target, _ := rpc.StreamSocketURL(server.URL, input.RunID, input.Name, input.WriterID)
	writer := rpc.OpenStreamSocketWriter(ctx, rpc.StreamSocketOptions{URL: target, Fallback: fallback})
	for deadline := time.Now().Add(5 * time.Second); len(s.seen()) == 0; time.Sleep(5 * time.Millisecond) {
		if err := writer.Write(ctx, [][]byte{[]byte("opening")}); err != nil {
			t.Fatal(err)
		}
		if time.Now().After(deadline) {
			t.Fatal("socket never opened")
		}
	}
	return writer, fallback
}

func TestStreamSocketWriterWaitsOutARateLimit(t *testing.T) {
	defer rpc.SetStreamSocketThrottle(time.Millisecond, 20*time.Millisecond)()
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
		if err := writer.Write(ctx, [][]byte{[]byte("x")}); err != nil {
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
		if err := writer.Write(ctx, [][]byte{[]byte("kept")}); err != nil {
			t.Fatal(err)
		}
		refused := len(socket.seen()) - sent
		if refused < 2 || refused > 21 || fallback.writes.Load() != before+1 {
			t.Fatalf("%d sends and %d fallback writes, want the write resent within the budget and then stored through the fallback", refused, fallback.writes.Load()-before)
		}
		if err := writer.Write(ctx, [][]byte{[]byte("after")}); err != nil || len(socket.seen()) != sent+refused || fallback.writes.Load() != before+2 {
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
		if err := writer.Write(near, [][]byte{[]byte("x")}); err != nil || len(socket.seen()) != sent+1 || fallback.writes.Load() != before+1 {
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

// throttledStreamWorld refuses its first stream write for its rate limit.
type throttledStreamWorld struct {
	*testsupport.AppendOnlyWorld
	refused atomic.Int32
}

func (w *throttledStreamWorld) StreamsWriteMulti(ctx context.Context, input worlds.StreamsWriteMultiParams) error {
	if string(input.Chunks[0]) == "limited" && w.refused.Add(1) == 1 {
		return &worlds.ThrottleError{After: 1500 * time.Millisecond}
	}
	return w.AppendOnlyWorld.StreamsWriteMulti(ctx, input)
}

func TestStreamSocketServerRefusesAThrottledWriteAsRetryable(t *testing.T) {
	defer rpc.SetStreamSocketThrottle(time.Millisecond, time.Hour)()
	ctx := context.Background()
	manual := testsupport.New(t, nil, testsupport.HoldQueue())
	defer manual.Close()
	world := &throttledStreamWorld{AppendOnlyWorld: manual}
	server, _ := socketServer(t, world)

	// The server answers the World's rate limit with a 429 naming the wait
	// in whole seconds, which a writer waits out and sends again.
	target, _ := rpc.StreamSocketURL(server.URL+"/v1/workflow", "wrun_limited", "out", worlds.NewWriterID())
	conn, _, err := websocket.Dial(ctx, target, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	meta, _ := cbor.Marshal(map[string]any{"type": "write", "reqId": 1, "chunkSeq": 0, "numChunks": 1})
	frame := append(binary.BigEndian.AppendUint32(nil, uint32(len(meta))), meta...)
	frame = binary.BigEndian.AppendUint32(frame, uint32(4+len("limited")))
	frame = append(binary.BigEndian.AppendUint32(frame, uint32(len("limited"))), "limited"...)
	if err := conn.Write(ctx, websocket.MessageBinary, frame); err != nil {
		t.Fatal(err)
	}
	_, data, err := conn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var reply struct {
		Type       string `cbor:"type"`
		ReqID      int    `cbor:"reqId"`
		Status     int    `cbor:"status"`
		RetryAfter string `cbor:"retryAfter"`
	}
	if err := cbor.Unmarshal(data[4:4+binary.BigEndian.Uint32(data)], &reply); err != nil || reply.Type != "error" || reply.ReqID != 1 || reply.Status != http.StatusTooManyRequests || reply.RetryAfter != "2" {
		t.Fatalf("reply = %+v, %v, want a 429 that asks for 2 seconds", reply, err)
	}
	// The refused write stored nothing, and the socket still takes writes.
	if err := conn.Write(ctx, websocket.MessageBinary, frame); err != nil {
		t.Fatal(err)
	}
	if _, data, err = conn.Read(ctx); err != nil || cbor.Unmarshal(data[4:4+binary.BigEndian.Uint32(data)], &reply) != nil || reply.Type != "write_ack" {
		t.Fatalf("second write = %+v, %v, want it acknowledged", reply, err)
	}
	chunks, err := manual.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: "wrun_limited", Name: "out"})
	if err != nil || len(chunks.Data) != 1 || string(chunks.Data[0].Data) != "limited" {
		t.Fatalf("stream = %#v err=%v, want the write stored once", chunks, err)
	}
}
