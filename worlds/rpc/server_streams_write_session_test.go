package rpc

import (
	"context"
	"encoding/binary"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/eriicafes/go-workflow/internal/streamsocket"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/fxamacker/cbor/v2"
)

func TestStreamSocketWritesAndCloses(t *testing.T) {
	ctx := context.Background()
	world := testsupport.New(t, nil, testsupport.HoldQueue())
	defer world.Close()
	server, upgrades := socketServer(t, world, "")
	for _, name := range []string{"out", ""} {
		writer, fallback := openSocketWriter(t, world, server, "wrun_socket", name, nil)
		// Writes go through the fallback until the socket opens.
		var written []string
		for deadline := time.Now().Add(5 * time.Second); ; {
			before := fallback.writes.Load()
			chunk := string(rune('a' + len(written)))
			if err := writer.Write(ctx, 0, [][]byte{[]byte(chunk)}); err != nil {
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
		if err := writer.Write(ctx, 0, [][]byte{[]byte("y"), []byte("z")}); err != nil {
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
		if err := writer.Write(ctx, 0, [][]byte{[]byte("late")}); err == nil {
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
	server, _ := socketServer(t, world, "")
	if err := world.StreamsClose(ctx, worlds.StreamsCloseParams{RunID: "wrun_closed", Name: "out"}); err != nil {
		t.Fatal(err)
	}
	writer, fallback := openSocketWriter(t, world, server, "wrun_closed", "out", nil)
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		before := fallback.writes.Load()
		// A closed stream drops the write.
		err := writer.Write(ctx, 0, [][]byte{[]byte("late")})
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

func TestAStreamSocketTheServerDeclinesFallsBack(t *testing.T) {
	ctx := context.Background()
	world := testsupport.New(t, nil, testsupport.HoldQueue())
	defer world.Close()
	// The RPC protection guards the socket too.
	server, upgrades := socketServer(t, world, "secret")
	var declined sync.WaitGroup
	declined.Add(1)
	input := worlds.StreamsCreateWriteSessionOptions{RunID: "wrun_declined", Name: "declined", WriterID: worlds.NewWriterID()}
	direct, _ := worlds.CreateStreamWriteSession(ctx, world, input)
	target := socketTarget(t, server, input)
	writer := streamsocket.Open(ctx, streamsocket.Options{URL: target, Fallback: direct, OnDecline: declined.Done})
	declined.Wait()
	if err := writer.Write(ctx, 0, [][]byte{[]byte("via fallback")}); err != nil {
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
		if err := writer.Write(ctx, 0, [][]byte{[]byte("x")}); err != nil {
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
}

func TestStreamSocketServerRefusesAThrottledWriteAsRetryable(t *testing.T) {
	ctx := context.Background()
	manual := testsupport.New(t, nil, testsupport.HoldQueue())
	defer manual.Close()
	world := &throttledStreamWorld{AppendOnlyWorld: manual}
	server, _ := socketServer(t, world, "")

	// The server answers the World's rate limit with a 429 naming the wait
	// in whole seconds, which a writer waits out and sends again.
	target := socketTarget(t, server, worlds.StreamsCreateWriteSessionOptions{RunID: "wrun_limited", Name: "out", WriterID: worlds.NewWriterID()})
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

// socketServer serves world's RPC, counting socket upgrades. It refuses
// requests without token when there is one.
func socketServer(t *testing.T, world worlds.World, token string) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	upgrades := &atomic.Int32{}
	handler := NewServer(world)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			upgrades.Add(1)
		}
		if token != "" && r.Header.Get("Authorization") != "Bearer "+token {
			w.WriteHeader(http.StatusUnauthorized)
			return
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
	target := socketTarget(t, server, input)
	writer := streamsocket.Open(ctx, streamsocket.Options{URL: target, Header: func(context.Context) (http.Header, error) { return header, nil }, Fallback: fallback})
	return writer, fallback
}

// socketTarget returns the URL of the server's socket for input's stream.
func socketTarget(t *testing.T, server *httptest.Server, input worlds.StreamsCreateWriteSessionOptions) string {
	t.Helper()
	query := url.Values{"runId": {string(input.RunID)}, "name": {input.Name}, "writerId": {input.WriterID}}
	target, err := streamsocket.URL(server.URL + httpPrefix + "/rpc/streams.writeSession?" + query.Encode())
	if err != nil {
		t.Fatal(err)
	}
	return target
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
