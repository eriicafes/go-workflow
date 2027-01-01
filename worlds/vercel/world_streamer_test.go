package vercelworld

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/internal/streamsocket"
	"github.com/eriicafes/go-workflow/worlds"
)

// newBackendWorld returns a World whose backend is handler.
func newBackendWorld(t *testing.T, handler http.HandlerFunc) *World {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	world, err := New(Config{PublicURL: "https://app.example.com/v1/workflow"})
	if err != nil {
		t.Fatal(err)
	}
	world.api.baseURL = server.URL
	useOIDCToken(world, "static-token")
	return world
}

// newPipedBackendWorld returns a World whose backend is handler, reached over
// in-memory connections, so a test on a fake clock can wait on its requests.
func newPipedBackendWorld(t *testing.T, handler http.HandlerFunc) *World {
	t.Helper()
	listener := &pipeListener{conns: make(chan net.Conn), closed: make(chan struct{})}
	server := &http.Server{Handler: handler}
	go server.Serve(listener)
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		client, server := net.Pipe()
		select {
		case listener.conns <- server:
			return client, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
	t.Cleanup(func() {
		transport.CloseIdleConnections()
		_ = server.Close()
	})
	world, err := New(Config{PublicURL: "https://app.example.com/v1/workflow", HTTPClient: &http.Client{Transport: transport}})
	if err != nil {
		t.Fatal(err)
	}
	world.api.baseURL = "http://backend.test"
	useOIDCToken(world, "static-token")
	return world
}

// pipeListener accepts the server's end of in-memory connections.
type pipeListener struct {
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.conns:
		return conn, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *pipeListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *pipeListener) Addr() net.Addr { return &net.UnixAddr{Name: "backend", Net: "pipe"} }

func TestStreamsCloseRetriesTransientFailures(t *testing.T) {
	backoff := streamCloseMinBackoff
	streamCloseMinBackoff = time.Millisecond
	t.Cleanup(func() { streamCloseMinBackoff = backoff })
	ctx := context.Background()
	var requests atomic.Int32
	answers := []int{}
	world := newBackendWorld(t, func(writer http.ResponseWriter, request *http.Request) {
		count := int(requests.Add(1))
		status := http.StatusOK
		if count <= len(answers) {
			status = answers[count-1]
		}
		if status == http.StatusTooManyRequests {
			writer.Header().Set("Retry-After", "1")
		}
		writer.WriteHeader(status)
	})
	closeStream := func(statuses ...int) error {
		t.Helper()
		requests.Store(0)
		answers = statuses
		return world.StreamsClose(ctx, worlds.StreamsCloseInput{RunID: "wrun_1", Name: "out"})
	}

	// A close is sent again after a 429, 500, 502, 503, or 504.
	if err := closeStream(http.StatusServiceUnavailable, http.StatusInternalServerError, http.StatusBadGateway, http.StatusGatewayTimeout); err != nil || requests.Load() != 5 {
		t.Fatalf("close = %v after %d requests, want success after 5", err, requests.Load())
	}
	// A 429's Retry-After is waited out.
	started := time.Now()
	if err := closeStream(http.StatusTooManyRequests); err != nil || requests.Load() != 2 || time.Since(started) < time.Second {
		t.Fatalf("throttled close = %v after %d requests in %s", err, requests.Load(), time.Since(started))
	}
	// It gives up after five retries.
	failing := make([]int, 10)
	for index := range failing {
		failing[index] = http.StatusServiceUnavailable
	}
	if err := closeStream(failing...); statusOf(err) != http.StatusServiceUnavailable || requests.Load() != 6 {
		t.Fatalf("failing close = %v after %d requests, want a 503 after 6", err, requests.Load())
	}
	// Any other refusal is not retried.
	if err := closeStream(http.StatusBadRequest); err == nil || requests.Load() != 1 {
		t.Fatalf("refused close = %v after %d requests, want an error after 1", err, requests.Load())
	}
	// A chunk write is not retried.
	requests.Store(0)
	answers = []int{http.StatusServiceUnavailable}
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteInput{RunID: "wrun_1", Name: "out", Chunk: []byte("x")}); err == nil || requests.Load() != 1 {
		t.Fatalf("write = %v after %d requests, want an error after 1", err, requests.Load())
	}
}

func TestStreamWritesRetryAFailedConnect(t *testing.T) {
	shorten(t, &streamAppendRetryBase, time.Millisecond)
	var requests, dials atomic.Int32
	status := http.StatusOK
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		writer.WriteHeader(status)
	}))
	t.Cleanup(server.Close)
	refused := int32(2)
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true, DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
		if dials.Add(1) <= refused {
			return nil, &net.OpError{Op: "dial", Net: network, Err: syscall.ECONNREFUSED}
		}
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}}}
	world, err := New(Config{PublicURL: "https://app.example.com/v1/workflow", HTTPClient: client})
	if err != nil {
		t.Fatal(err)
	}
	world.api.baseURL = server.URL
	useOIDCToken(world, "static-token")
	ctx := context.Background()
	// A write whose connection was never made cannot have been stored, so it
	// is sent again.
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteInput{RunID: "wrun_1", Name: "out", Chunk: []byte("a")}); err != nil || dials.Load() != 3 || requests.Load() != 1 {
		t.Fatalf("write over a refused connection = %v after %d dials and %d requests, want one stored write", err, dials.Load(), requests.Load())
	}
	dials.Store(0)
	if err := world.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiInput{RunID: "wrun_1", Name: "out", Chunks: [][]byte{[]byte("a"), []byte("b")}}); err != nil || dials.Load() != 3 {
		t.Fatalf("multi write over a refused connection = %v after %d dials", err, dials.Load())
	}
	// And no more than streamAppendMaxRetries times.
	dials.Store(0)
	refused = 100
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteInput{RunID: "wrun_1", Name: "out", Chunk: []byte("a")}); err == nil || dials.Load() != streamAppendMaxRetries+1 {
		t.Fatalf("write that never connects = %v after %d dials, want %d", err, dials.Load(), streamAppendMaxRetries+1)
	}
	// A write that reached the backend may have been stored, and is not.
	refused, status = 0, http.StatusBadGateway
	requests.Store(0)
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteInput{RunID: "wrun_1", Name: "out", Chunk: []byte("a")}); statusOf(err) != http.StatusBadGateway || requests.Load() != 1 {
		t.Fatalf("write answered 502 = %v after %d requests, want one", err, requests.Load())
	}
}

func TestStreamWritesWaitOutARateLimit(t *testing.T) {
	shorten(t, &throttleMinWait, time.Millisecond)
	var requests atomic.Int32
	limited, challenge := int32(2), false
	world := newBackendWorld(t, func(writer http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) <= limited {
			if challenge {
				writer.Header().Set("X-Vercel-Mitigated", "challenge")
			}
			writer.WriteHeader(http.StatusTooManyRequests)
		}
	})
	ctx := context.Background()
	write := func() error {
		requests.Store(0)
		return world.StreamsWrite(ctx, worlds.StreamsWriteInput{RunID: "wrun_1", Name: "out", Chunk: []byte("a")})
	}
	// A rate limit refuses the write before it is stored.
	if err := write(); err != nil || requests.Load() != 3 {
		t.Fatalf("rate limited write = %v after %d requests, want success on the third", err, requests.Load())
	}
	// It is sent again streamAppendMaxRetries times at most.
	limited = 100
	var throttled *worlds.ThrottleError
	if err := write(); !errors.As(err, &throttled) || requests.Load() != streamAppendMaxRetries+1 {
		t.Fatalf("write rate limited every time = %v after %d requests", err, requests.Load())
	}
	// A firewall challenge is not a rate limit to wait out.
	challenge = true
	if err := write(); err == nil || errors.As(err, &throttled) || requests.Load() != 1 {
		t.Fatalf("challenged write = %v after %d requests, want one", err, requests.Load())
	}
}

// An append the backend answers with a run it does not find yet is sent
// again for a while, and then fails as the run's absence.
func TestStreamWritesRetryARunNotFoundYet(t *testing.T) {
	shorten(t, &streamAppendRetryBase, time.Millisecond)
	var requests atomic.Int32
	missing := int32(2)
	world := newBackendWorld(t, func(writer http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) <= missing {
			writeError(writer, http.StatusNotFound, "not-found", "workflow run not found")
		}
	})
	ctx := context.Background()
	write := func() error {
		requests.Store(0)
		return world.StreamsWrite(ctx, worlds.StreamsWriteInput{RunID: worlds.NewRunID(), Name: "out", Chunk: []byte("a")})
	}
	if err := write(); err != nil || requests.Load() != 3 {
		t.Fatalf("write = %v after %d requests, want success on the third", err, requests.Load())
	}
	missing = 1000
	shorten(t, &streamNotFoundBudget, 50*time.Millisecond)
	if err := write(); !errors.Is(err, worlds.ErrRunNotFound) || requests.Load() < 2 {
		t.Fatalf("write to a missing run = %v after %d requests, want ErrRunNotFound after retries", err, requests.Load())
	}
}

func TestStreamReadsReportExpiry(t *testing.T) {
	ctx := context.Background()
	code := "run-expired"
	world := newBackendWorld(t, func(writer http.ResponseWriter, request *http.Request) {
		writeError(writer, http.StatusGone, code, "expired")
	})
	runID := worlds.NewRunID()
	_, chunksErr := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksInput{RunID: runID, Name: "out", Cursor: "0"})
	_, infoErr := world.StreamsGetInfo(ctx, worlds.StreamsGetInfoInput{RunID: runID, Name: "out"})
	for _, err := range []error{chunksErr, infoErr} {
		if _, ok := errors.AsType[*worlds.RunExpiredError](err); !ok {
			t.Fatalf("read of an expired run = %v, want &RunExpiredError{}", err)
		}
	}
	// A stream that expired on its own is reported as a *StreamExpiredError.
	code = "stream-expired"
	_, chunksErr = world.StreamsGetChunks(ctx, worlds.StreamsGetChunksInput{RunID: runID, Name: "out", Cursor: "0"})
	_, infoErr = world.StreamsGetInfo(ctx, worlds.StreamsGetInfoInput{RunID: runID, Name: "out"})
	for _, err := range []error{chunksErr, infoErr} {
		if is[*worlds.RunExpiredError](err) || !is[*worlds.StreamExpiredError](err) {
			t.Fatalf("read of an expired stream = %v, want &StreamExpiredError{}", err)
		}
	}
}

func TestStreamReadsFromTheBeginningOnAnInvalidCursor(t *testing.T) {
	world := newBackendWorld(t, func(writer http.ResponseWriter, request *http.Request) {
		writeCBOR(writer, map[string]any{
			"data":    []map[string]any{{"index": 0, "data": []byte("a")}, {"index": 1, "data": []byte("b")}},
			"cursor":  nil,
			"hasMore": false,
			"done":    true,
		})
	})
	result, err := world.StreamsGetChunks(context.Background(), worlds.StreamsGetChunksInput{RunID: worlds.NewRunID(), Name: "out", Cursor: "not-a-cursor"})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Data) != 2 || result.Data[0].Index != 0 || result.Cursor != "2" || !result.Done {
		t.Fatalf("read = %+v, want both chunks from the beginning", result)
	}
}

// TestStreamsGetChunksFetchesEachPageOnce checks that a page that fills the
// limit reports whether more chunks follow from the answer that filled it.
func TestStreamsGetChunksFetchesEachPageOnce(t *testing.T) {
	all, _, backend := newWorlds(t, 1)
	world, ctx := all[0], context.Background()
	chunks := make([][]byte, 300)
	for index := range chunks {
		chunks[index] = []byte(strconv.Itoa(index))
	}
	for _, test := range []struct {
		count, limit, requests int
		done                   bool
	}{
		{250, 0, 3, true}, {300, 0, 3, true}, {300, 0, 3, false}, {300, 150, 2, true}, {300, 7, 45, true},
	} {
		runID := worlds.NewRunID()
		name := worlds.MustUserStreamName(runID, "")
		if err := worlds.StartRun(ctx, world, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "wf", Input: runInput(t)}); err != nil {
			t.Fatal(err)
		}
		if err := world.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiInput{RunID: runID, Name: name, Chunks: chunks[:test.count]}); err != nil {
			t.Fatal(err)
		}
		if test.done {
			if err := world.StreamsClose(ctx, worlds.StreamsCloseInput{RunID: runID, Name: name}); err != nil {
				t.Fatal(err)
			}
		}
		before := backend.count("GET v2/runs/:id/streams/:id/chunks")
		read, cursor := 0, ""
		for {
			page, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksInput{RunID: runID, Name: name, Cursor: cursor, Limit: test.limit})
			if err != nil {
				t.Fatal(err)
			}
			for _, chunk := range page.Data {
				if chunk.Index != read || string(chunk.Data) != strconv.Itoa(read) {
					t.Fatalf("%+v: chunk %d = %q, want chunk %d", test, chunk.Index, chunk.Data, read)
				}
				read++
			}
			if page.HasMore != (read < test.count) {
				t.Fatalf("%+v: HasMore = %v after %d chunks", test, page.HasMore, read)
			}
			if cursor = page.Cursor; !page.HasMore {
				if page.Done != test.done {
					t.Fatalf("%+v: Done = %v", test, page.Done)
				}
				break
			}
		}
		if requests := backend.count("GET v2/runs/:id/streams/:id/chunks") - before; read != test.count || requests != test.requests {
			t.Fatalf("%+v: read %d chunks with %d requests", test, read, requests)
		}
	}
}

// writeThroughWriter writes two chunks to the default stream of a new run,
// closes the stream and returns what the World reads back.
func writeThroughWriter(t *testing.T, world *World) []string {
	t.Helper()
	ctx := context.Background()
	runID := worlds.NewRunID()
	if err := worlds.StartRun(ctx, world, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "wf", Input: runInput(t)}); err != nil {
		t.Fatal(err)
	}
	writer, err := world.StreamsCreateWriteSession(ctx, worlds.StreamsCreateWriteSessionInput{RunID: runID, Name: worlds.MustUserStreamName(runID, "")})
	if err != nil {
		t.Fatal(err)
	}
	// The writes travel over the socket when the backend accepts it.
	streamsocket.WaitOpen(writer)
	if err := writer.Write(ctx, 0, [][]byte{[]byte("a"), []byte("b")}); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(ctx); err != nil {
		t.Fatal(err)
	}
	result, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksInput{RunID: runID, Name: worlds.MustUserStreamName(runID, "")})
	if err != nil {
		t.Fatal(err)
	}
	var chunks []string
	for _, chunk := range result.Data {
		chunks = append(chunks, string(chunk.Data))
	}
	if !result.Done {
		t.Fatalf("stream not closed: %+v", result)
	}
	return chunks
}

func TestStreamWritersUseTheBackendSocket(t *testing.T) {
	all, _, backend := newWorlds(t, 1)
	backend.sockets = true
	if chunks := writeThroughWriter(t, all[0]); len(chunks) != 2 || chunks[0] != "a" || chunks[1] != "b" {
		t.Fatalf("chunks = %q", chunks)
	}
	if got := backend.count("GET websockets/v1/runs/:id/streams/:id"); got != 1 {
		t.Fatalf("socket requests = %d, want 1", got)
	}
	if got := backend.count("PUT v2/runs/:id/stream/:id"); got != 0 {
		t.Fatalf("HTTP stream writes = %d, want none", got)
	}
}

func TestStreamWritersFallBackToHTTP(t *testing.T) {
	all, _, backend := newWorlds(t, 1)
	if chunks := writeThroughWriter(t, all[0]); len(chunks) != 2 {
		t.Fatalf("chunks = %q", chunks)
	}
	if got := backend.count("PUT v2/runs/:id/stream/:id"); got != 2 {
		t.Fatalf("HTTP stream writes = %d, want 2", got)
	}
	// After a declined socket, writers stop asking for a while.
	writeThroughWriter(t, all[0])
	if got := backend.count("GET websockets/v1/runs/:id/streams/:id"); got != 1 {
		t.Fatalf("socket requests = %d, want 1", got)
	}
}

func TestStreamWritersSkipTheSocketOverHTTPTransport(t *testing.T) {
	t.Setenv("WORKFLOW_STREAMS_TRANSPORT", "http")
	all, _, backend := newWorlds(t, 1)
	backend.sockets = true
	writeThroughWriter(t, all[0])
	if got := backend.count("GET websockets/v1/runs/:id/streams/:id"); got != 0 {
		t.Fatalf("socket requests = %d, want none", got)
	}
}

// A stream of an ID the chunk routes refuse, such as a Workflow SDK health
// check's wrun_hc_<id>, is read whole once it is closed.
func TestStreamsGetChunksReadsAHealthCheckStreamWhole(t *testing.T) {
	all, _, _ := newWorlds(t, 1)
	world := all[0]
	ctx := context.Background()
	id := strings.TrimPrefix(string(worlds.NewRunID()), "wrun_")
	runID, name := worlds.RunID("wrun_hc_"+id), "__health_check__"+id
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteInput{RunID: runID, Name: name, Chunk: []byte(`{"healthy":`)}); err != nil {
		t.Fatal(err)
	}
	open, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksInput{RunID: runID, Name: name, Wait: 50 * time.Millisecond})
	if err != nil || len(open.Data) != 0 || open.Done {
		t.Fatalf("open stream = %+v err=%v, want nothing yet", open, err)
	}
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteInput{RunID: runID, Name: name, Chunk: []byte(`true}`)}); err != nil {
		t.Fatal(err)
	}
	if err := world.StreamsClose(ctx, worlds.StreamsCloseInput{RunID: runID, Name: name}); err != nil {
		t.Fatal(err)
	}
	closed, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksInput{RunID: runID, Name: name, Wait: time.Second})
	if err != nil || len(closed.Data) != 1 || string(closed.Data[0].Data) != `{"healthy":true}` || !closed.Done {
		t.Fatalf("closed stream = %+v err=%v, want its bytes as one chunk, done", closed, err)
	}
}
