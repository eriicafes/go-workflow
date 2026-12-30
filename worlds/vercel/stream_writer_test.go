package vercelworld

import (
	"context"
	"encoding/binary"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/eriicafes/go-workflow/internal/streamsocket"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/fxamacker/cbor/v2"
)

// dedupeBackend stores one stream and deduplicates its writes per writer. It
// answers each write as script says, in turn, and applies it otherwise.
type dedupeBackend struct {
	t *testing.T
	// silent is a backend that stores writes without deduplicating them.
	silent bool

	mu      sync.Mutex
	script  []string
	stored  []string
	applied map[string]int
	// writes are the writes received: transport, position and whether it
	// is a resend.
	writes  []string
	sockets int
}

// answer replaces the script.
func (b *dedupeBackend) answer(script ...string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.script = script
}

// endsSocket reports whether the next write's answer ends its socket.
func (b *dedupeBackend) endsSocket() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.script) > 0 && strings.HasPrefix(b.script[0], "ack-then-")
}

// received returns the writes received, the chunks stored and the sockets
// opened.
func (b *dedupeBackend) received() (writes, stored []string, sockets int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.writes), slices.Clone(b.stored), b.sockets
}

func (b *dedupeBackend) next(write string) string {
	b.writes = append(b.writes, write)
	if len(b.script) == 0 {
		return "ack"
	}
	step := b.script[0]
	b.script = b.script[1:]
	return step
}

// apply stores a write once per writer and position.
func (b *dedupeBackend) apply(writerID string, seq int, body []byte) string {
	if b.silent || writerID == "" {
		b.stored = append(b.stored, splitChunks(b.t, body)...)
		return ""
	}
	if seq < b.applied[writerID] {
		return "duplicate"
	}
	chunks := splitChunks(b.t, body)
	b.stored = append(b.stored, chunks...)
	b.applied[writerID] = seq + len(chunks)
	return "applied"
}

func splitChunks(t *testing.T, body []byte) []string {
	var chunks []string
	for len(body) > 0 {
		size := binary.BigEndian.Uint32(body)
		chunks = append(chunks, string(body[4:4+size]))
		body = body[4+size:]
	}
	return chunks
}

func (b *dedupeBackend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.Contains(r.URL.Path, "/websockets/") {
		b.socket(w, r)
		return
	}
	body := make([]byte, r.ContentLength)
	_, _ = r.Body.Read(body)
	b.mu.Lock()
	defer b.mu.Unlock()
	if r.Header.Get("X-Stream-Done") != "" {
		b.writes = append(b.writes, "http close")
		return
	}
	write := "http " + r.Header.Get("X-Stream-Chunk-Seq")
	if r.Header.Get("X-Stream-Write-Resend") == "true" {
		write += " resend"
	}
	step := b.next(write)
	seq, _ := strconv.Atoi(r.Header.Get("X-Stream-Chunk-Seq"))
	if status, err := strconv.Atoi(step); err == nil {
		w.WriteHeader(status)
		return
	}
	if step == "lost" {
		panic(http.ErrAbortHandler)
	}
	dedupe := b.apply(r.Header.Get("X-Stream-Writer-Id"), seq, body)
	if step == "applied-lost" {
		panic(http.ErrAbortHandler)
	}
	if dedupe != "" {
		w.Header().Set("X-Stream-Write-Dedupe", dedupe)
	}
}

func (b *dedupeBackend) socket(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	declined := len(b.script) > 0 && b.script[0] == "decline"
	b.sockets++
	b.mu.Unlock()
	if declined {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer conn.CloseNow()
	send := func(meta map[string]any) {
		encoded, _ := cbor.Marshal(meta)
		frame := binary.BigEndian.AppendUint32(nil, uint32(len(encoded)))
		frame = append(frame, encoded...)
		_ = conn.Write(r.Context(), websocket.MessageBinary, binary.BigEndian.AppendUint32(frame, 0))
	}
	for {
		_, data, err := conn.Read(r.Context())
		if err != nil {
			return
		}
		size := binary.BigEndian.Uint32(data)
		var meta struct {
			Type     string `cbor:"type"`
			ReqID    int    `cbor:"reqId"`
			ChunkSeq int    `cbor:"chunkSeq"`
			WriterID string `cbor:"writerId"`
		}
		if err := cbor.Unmarshal(data[4:4+size], &meta); err != nil {
			b.t.Error(err)
			return
		}
		if meta.Type == "close" {
			send(map[string]any{"type": "close_ack", "reqId": meta.ReqID})
			continue
		}
		b.mu.Lock()
		step := b.next("ws " + strconv.Itoa(meta.ChunkSeq))
		status, statusErr := strconv.Atoi(step)
		dedupe := ""
		if statusErr != nil && step != "lost" {
			dedupe = b.apply(meta.WriterID, meta.ChunkSeq, data[8+size:])
		}
		b.mu.Unlock()
		switch {
		case statusErr == nil:
			send(map[string]any{"type": "error", "reqId": meta.ReqID, "status": status, "message": "refused"})
			continue
		case step == "lost", step == "applied-lost":
			return
		}
		ack := map[string]any{"type": "write_ack", "reqId": meta.ReqID}
		if dedupe != "" {
			ack["dedupe"] = dedupe
		}
		send(ack)
		switch step {
		case "ack-then-close":
			_ = conn.Close(websocket.StatusNormalClosure, "idle")
			return
		case "ack-then-drain", "ack-then-drain-auth":
			reason := "max_duration"
			if step == "ack-then-drain-auth" {
				reason = "auth_expiry"
			}
			send(map[string]any{"type": "drain", "reason": reason, "graceMs": 1000})
		}
	}
}

// openDedupeWriter returns a writer whose first write the backend answered as
// first says, over the socket unless first declines it.
func openDedupeWriter(t *testing.T, backend *dedupeBackend) worlds.StreamWriteSession {
	t.Helper()
	shorten(t, &streamResendBase, time.Millisecond)
	shorten(t, &streamsocket.ReconnectTimeout, 30*time.Second)
	backend.t, backend.applied = t, map[string]int{}
	world := newBackendWorld(t, backend.ServeHTTP)
	writer, err := world.StreamsCreateWriteSession(context.Background(), worlds.StreamsCreateWriteSessionInput{RunID: "wrun_1", Name: "out"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.Release(context.Background()) })
	streamsocket.WaitOpen(writer)
	return writer
}

// writeEach writes each text as one chunk of its own write, from the writer's
// first position. When the backend's script ends the socket behind an
// acknowledgment, it waits for that before the next write.
func writeEach(backend *dedupeBackend, writer worlds.StreamWriteSession, texts ...string) error {
	for chunkSeq, text := range texts {
		ending := backend.endsSocket()
		if err := writer.Write(context.Background(), chunkSeq, [][]byte{[]byte(text)}); err != nil {
			return err
		}
		if ending {
			streamsocket.WaitEnding(writer)
		}
	}
	return nil
}

func TestStreamWriterSettlesALostWrite(t *testing.T) {
	for _, test := range []struct {
		name    string
		script  []string
		writes  []string
		sockets int
	}{
		{"stored before the socket closed", []string{"ack", "applied-lost"}, []string{"ws 0", "ws 1", "http 1 resend", "ws 2"}, 2},
		{"never stored", []string{"ack", "lost"}, []string{"ws 0", "ws 1", "http 1 resend", "ws 2"}, 2},
		{"answered with a 503", []string{"ack", "503"}, []string{"ws 0", "ws 1", "http 1 resend", "ws 2"}, 2},
		{"resent until the backend answers", []string{"ack", "applied-lost", "503", "lost"}, []string{"ws 0", "ws 1", "http 1 resend", "http 1 resend", "http 1 resend", "ws 2"}, 2},
		{"over HTTP", []string{"decline"}, nil, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			backend := &dedupeBackend{script: test.script}
			writer := openDedupeWriter(t, backend)
			if test.writes == nil {
				backend.answer("ack", "applied-lost")
				test.writes = []string{"http 0", "http 1", "http 1 resend", "http 2"}
			}
			if err := writeEach(backend, writer, "a", "b", "c"); err != nil {
				t.Fatal(err)
			}
			writes, stored, sockets := backend.received()
			if !slices.Equal(stored, []string{"a", "b", "c"}) {
				t.Errorf("stored = %q, want each chunk once", stored)
			}
			if !slices.Equal(writes, test.writes) || sockets != test.sockets {
				t.Errorf("writes = %q over %d sockets, want %q over %d", writes, sockets, test.writes, test.sockets)
			}
		})
	}
}

func TestStreamWriterFailsOnAWriteItCannotSettle(t *testing.T) {
	for _, test := range []struct {
		name    string
		silent  bool
		script  []string
		resends int
	}{
		{"the backend does not deduplicate", true, []string{"ack", "applied-lost"}, 0},
		{"every resend is lost", false, []string{"ack", "lost", "lost", "503", "lost", "lost"}, 4},
		{"the backend can't check the resend", false, []string{"ack", "lost", "412"}, 1},
		{"the backend refuses the resend", false, []string{"ack", "lost", "400"}, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			backend := &dedupeBackend{silent: test.silent, script: test.script}
			writer := openDedupeWriter(t, backend)
			err := writeEach(backend, writer, "a", "b")
			unknown, ok := errors.AsType[*worlds.StreamWriteOutcomeUnknownError](err)
			if !ok || unknown.Resends != test.resends || worlds.IsFatal(err) {
				t.Fatalf("write = %v, want an unknown outcome after %d resends", err, test.resends)
			}
			// The writer takes no write that could land ahead of the lost one.
			before, _, _ := backend.received()
			if later := writeEach(backend, writer, "c"); later != err {
				t.Errorf("later write = %v, want %v", later, err)
			}
			closed := writer.Close(context.Background())
			if after, _, _ := backend.received(); closed != err || len(after) != len(before) {
				t.Errorf("close = %v with %q, want %v and no request", closed, after[len(before):], err)
			}
		})
	}
}

func TestStreamWriterStartsNoResendPastTheDeadline(t *testing.T) {
	backend := &dedupeBackend{script: []string{"ack", "lost", "503"}}
	writer := openDedupeWriter(t, backend)
	shorten(t, &streamResendDeadline, 0)
	err := writeEach(backend, writer, "a", "b")
	if unknown, ok := errors.AsType[*worlds.StreamWriteOutcomeUnknownError](err); !ok || unknown.Resends != 1 {
		t.Fatalf("write = %v, want an unknown outcome after the first resend", err)
	}
}

func TestStreamWriterReportsAStreamThatTakesNoMoreChunks(t *testing.T) {
	for _, script := range [][]string{{"ack", "409"}, {"ack", "lost", "409"}} {
		backend := &dedupeBackend{script: script}
		writer := openDedupeWriter(t, backend)
		if err := writeEach(backend, writer, "a", "b"); !errors.Is(err, worlds.ErrStreamClosed) || !worlds.IsFatal(err) {
			t.Errorf("%q: write = %v, want a fatal closed stream", script, err)
		}
	}
}

func TestStreamWriterOpensAnIdleSocketAgain(t *testing.T) {
	for _, test := range []struct {
		script  []string
		writes  []string
		sockets int
	}{
		{[]string{"ack-then-close"}, []string{"ws 0", "ws 1", "ws 2"}, 2},
		{[]string{"ack-then-drain"}, []string{"ws 0", "ws 1", "ws 2"}, 2},
		// The World's token is the one the server drained the socket for.
		{[]string{"ack-then-drain-auth"}, []string{"ws 0", "http 1", "http 2"}, 1},
	} {
		// Without deduplication, a lost write would fail the writer.
		backend := &dedupeBackend{silent: true, script: test.script}
		writer := openDedupeWriter(t, backend)
		if err := writeEach(backend, writer, "a", "b", "c"); err != nil {
			t.Fatalf("%q: %v", test.script, err)
		}
		if writes, _, sockets := backend.received(); !slices.Equal(writes, test.writes) || sockets != test.sockets {
			t.Errorf("%q: writes = %q over %d sockets, want %q over %d", test.script, writes, sockets, test.writes, test.sockets)
		}
	}
}

func TestStreamWriterNamesTheRangeOfEachHTTPRequest(t *testing.T) {
	backend := &dedupeBackend{script: []string{"decline"}}
	openDedupeWriter(t, backend)
	backend.answer()
	world := newBackendWorld(t, backend.ServeHTTP)
	input := worlds.StreamsCreateWriteSessionInput{RunID: "wrun_1", Name: "out", WriterID: worlds.NewWriterID()}
	writer := &streamWriter{world: world, input: input}
	if err := writer.Write(context.Background(), 5, make([][]byte, streamChunksPerWrite+1)); err != nil {
		t.Fatal(err)
	}
	writes, _, _ := backend.received()
	if want := []string{"http 5", "http " + strconv.Itoa(5+streamChunksPerWrite)}; !slices.Equal(writes, want) {
		t.Errorf("writes = %q, want %q", writes, want)
	}
}
