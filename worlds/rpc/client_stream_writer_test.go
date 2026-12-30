package rpc

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/internal/streamsocket"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
)

// lossyWorld is a World whose write sessions are worlds.StreamWriteDedupers.
// It stores a write and then fails it, for the next lose writes, and counts
// the writes that reach it.
type lossyWorld struct {
	*testsupport.AppendOnlyWorld
	lose, writes atomic.Int32
	mu           sync.Mutex
	// stored counts the chunks each writer has stored.
	stored map[string]int
}

func newLossyWorld(t *testing.T) *lossyWorld {
	t.Helper()
	world := testsupport.New(t, nil, testsupport.HoldQueue())
	t.Cleanup(func() { _ = world.Close() })
	return &lossyWorld{AppendOnlyWorld: world, stored: map[string]int{}}
}

func (w *lossyWorld) StreamsCreateWriteSession(_ context.Context, input worlds.StreamsCreateWriteSessionInput) (worlds.StreamWriteSession, error) {
	return &lossySession{StreamWriteSession: worlds.NewDirectStreamWriteSession(w, input), world: w, writerID: input.WriterID}, nil
}

type lossySession struct {
	worlds.StreamWriteSession
	world    *lossyWorld
	writerID string
}

func (s *lossySession) WriteDedupe(ctx context.Context, chunkSeq int, chunks [][]byte) (bool, error) {
	w := s.world
	w.writes.Add(1)
	w.mu.Lock()
	defer w.mu.Unlock()
	duplicate := w.stored[s.writerID] >= chunkSeq+len(chunks)
	if !duplicate {
		if err := s.Write(ctx, chunkSeq, chunks); err != nil {
			return false, err
		}
		w.stored[s.writerID] = chunkSeq + len(chunks)
	}
	if w.lose.Add(-1) >= 0 {
		return false, errors.New("connection lost after the write")
	}
	return duplicate, nil
}

// openLossyWriter returns a remote writer of world, whose writes travel over
// the socket when sockets is set. The server drops the answers to the next
// drop RPC writes it has served.
func openLossyWriter(t *testing.T, world worlds.World, sockets bool, drop *atomic.Int32) worlds.StreamWriteSession {
	t.Helper()
	base := streamResendBase
	streamResendBase = time.Millisecond
	t.Cleanup(func() { streamResendBase = base })
	handler := NewServer(world)
	opened := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/streams.writeSession") {
			if !sockets {
				http.Error(w, "no sockets", http.StatusNotFound)
				return
			}
			select {
			case opened <- struct{}{}:
			default:
			}
		}
		if strings.HasSuffix(r.URL.Path, "/streams.writeMulti") && drop.Add(-1) >= 0 {
			handler.ServeHTTP(httptest.NewRecorder(), r)
			panic(http.ErrAbortHandler)
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	client := NewClient(server.URL)
	writer, err := client.StreamsCreateWriteSession(context.Background(), worlds.StreamsCreateWriteSessionInput{RunID: "wrun_lossy", Name: "out", WriterID: worlds.NewWriterID()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.Release(context.Background()) })
	if sockets {
		<-opened
		streamsocket.WaitOpen(writer)
	}
	return writer
}

func expectStream(t *testing.T, world worlds.World, want string) {
	t.Helper()
	chunks, err := world.StreamsGetChunks(context.Background(), worlds.StreamsGetChunksInput{RunID: "wrun_lossy", Name: "out"})
	if err != nil {
		t.Fatal(err)
	}
	var stored strings.Builder
	for _, chunk := range chunks.Data {
		stored.Write(chunk.Data)
	}
	if stored.String() != want {
		t.Fatalf("stream = %q, want %q", stored.String(), want)
	}
}

func TestStreamWriterStoresALostWriteOnce(t *testing.T) {
	ctx := context.Background()
	for name, sockets := range map[string]bool{"socket": true, "rpc": false} {
		t.Run(name, func(t *testing.T) {
			world := newLossyWorld(t)
			var drop atomic.Int32
			writer := openLossyWriter(t, world, sockets, &drop)
			if err := writer.Write(ctx, 0, [][]byte{[]byte("a"), []byte("b")}); err != nil {
				t.Fatal(err)
			}
			world.lose.Store(1)
			drop.Store(2)
			if err := writer.Write(ctx, 2, [][]byte{[]byte("c")}); err != nil {
				t.Fatal(err)
			}
			if err := writer.Write(ctx, 3, [][]byte{[]byte("d")}); err != nil {
				t.Fatal(err)
			}
			expectStream(t, world, "abcd")
		})
	}
}

func TestStreamWriterGivesUpOnAWriteItCannotSettle(t *testing.T) {
	ctx := context.Background()
	world := newLossyWorld(t)
	writer := openLossyWriter(t, world, false, &atomic.Int32{})
	if err := writer.Write(ctx, 0, [][]byte{[]byte("a")}); err != nil {
		t.Fatal(err)
	}
	world.lose.Store(100)
	err := writer.Write(ctx, 1, [][]byte{[]byte("b")})
	unknown, ok := errors.AsType[*worlds.StreamWriteOutcomeUnknownError](err)
	if !ok || unknown.Resends != streamResendAttempts || world.writes.Load() != 2+streamResendAttempts {
		t.Fatalf("error = %#v after %d writes", err, world.writes.Load())
	}
	// The writer can't tell its position any more.
	if later := writer.Write(ctx, 2, [][]byte{[]byte("c")}); !errors.Is(later, err) {
		t.Fatalf("later write = %v, want %v", later, err)
	}
	expectStream(t, world, "ab")
}

// A server that has not answered a dedupe may store a write sent again twice.
func TestStreamWriterFailsALostWriteWithoutADedupe(t *testing.T) {
	ctx := context.Background()
	plain := testsupport.New(t, nil, testsupport.HoldQueue())
	defer plain.Close()
	for name, world := range map[string]worlds.World{"first write": newLossyWorld(t), "plain World": plain} {
		t.Run(name, func(t *testing.T) {
			var drop atomic.Int32
			writer := openLossyWriter(t, world, false, &drop)
			stored, chunkSeq := "a", 0
			if name == "plain World" {
				if err := writer.Write(ctx, 0, [][]byte{[]byte("a")}); err != nil {
					t.Fatal(err)
				}
				stored, chunkSeq = "aa", 1
			}
			drop.Store(1)
			err := writer.Write(ctx, chunkSeq, [][]byte{[]byte("a")})
			if unknown, ok := errors.AsType[*worlds.StreamWriteOutcomeUnknownError](err); !ok || unknown.Resends != 0 {
				t.Fatalf("error = %#v, want an unknown outcome without a resend", err)
			}
			expectStream(t, world, stored)
		})
	}
}

func TestWritersOpenNoSocketForAWhileAfterOneIsDeclined(t *testing.T) {
	world := testsupport.New(t, nil, testsupport.HoldQueue())
	defer world.Close()
	served := NewServer(world)
	upgrades := make(chan struct{}, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/streams.writeSession") {
			upgrades <- struct{}{}
			http.NotFound(w, r)
			return
		}
		served.ServeHTTP(w, r)
	}))
	defer server.Close()
	client := NewClient(server.URL)
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(t.Context(), worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "declined"}); err != nil {
		t.Fatal(err)
	}
	write := func() worlds.StreamWriteSession {
		t.Helper()
		writer, err := client.StreamsCreateWriteSession(t.Context(), worlds.StreamsCreateWriteSessionInput{RunID: runID, Name: "out", WriterID: worlds.NewWriterID()})
		if err != nil {
			t.Fatal(err)
		}
		if err := writer.Write(t.Context(), 0, [][]byte{[]byte("a")}); err != nil {
			t.Fatal(err)
		}
		return writer
	}
	paused := func() bool {
		client.mutex.Lock()
		defer client.mutex.Unlock()
		return time.Now().Before(client.socketDeclinedUntil)
	}
	defer write().Release(t.Context())
	for deadline := time.Now().Add(30 * time.Second); !paused(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the declined socket was not noted")
		}
	}
	defer write().Release(t.Context())
	if len(upgrades) != 1 {
		t.Fatalf("%d sockets were opened, want 1", len(upgrades))
	}
}
