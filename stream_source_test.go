package workflow_test

import (
	"context"
	"errors"
	"io"
	"iter"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/devalue"
	"github.com/eriicafes/go-workflow/internal/envelope"
	"github.com/eriicafes/go-workflow/internal/localtest"
	"github.com/eriicafes/go-workflow/worlds"
)

type sumStreamed struct {
	workflow.Struct[int]
	Numbers workflow.StreamReader
}

type sumsNested struct {
	workflow.Struct[[]int]
	Groups workflow.StreamReader
}

type joinsStreamed struct {
	workflow.Struct[string]
	Body workflow.StreamReader
}

// holdsStreamed holds a stream it never reads, until the hook Token is
// resumed when Token is set, and returns it.
type holdsStreamed struct {
	workflow.Struct[workflow.StreamReader]
	Numbers workflow.StreamReader
	Token   string
}

// sumGroups sums each stream of a stream of streams.
func sumGroups(ctx context.Context, groups workflow.StreamReader) ([]int, error) {
	var sums []int
	for group, err := range workflow.Values[workflow.StreamReader](groups) {
		if err != nil {
			return nil, err
		}
		sum, err := sumNumbers(ctx, group)
		if err != nil {
			return nil, err
		}
		sums = append(sums, sum)
	}
	return sums, nil
}

func joinBytes(_ context.Context, body workflow.StreamReader) (string, error) {
	data, err := io.ReadAll(body)
	return string(data), err
}

func streamedRegistry() *workflow.Registry {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input sumStreamed) (int, error) {
		return workflow.Step(ctx, sumNumbers, input.Numbers)
	})
	workflow.Register(registry, func(ctx context.Context, input sumsNested) ([]int, error) {
		return workflow.Step(ctx, sumGroups, input.Groups)
	})
	workflow.Register(registry, func(ctx context.Context, input joinsStreamed) (string, error) {
		return workflow.Step(ctx, joinBytes, input.Body)
	})
	workflow.Register(registry, func(ctx context.Context, input holdsStreamed) (workflow.StreamReader, error) {
		if input.Token != "" {
			if _, err := workflow.CreateHook[bool](ctx, workflow.HookOptions{Token: input.Token}).Next(ctx); err != nil {
				return nil, err
			}
		}
		return input.Numbers, nil
	})
	workflow.RegisterStep(registry, sumNumbers)
	workflow.RegisterStep(registry, sumGroups)
	workflow.RegisterStep(registry, joinBytes)
	return registry
}

// slowly yields values, waiting between them.
func slowly[T any](values ...T) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		for _, value := range values {
			time.Sleep(10 * time.Millisecond)
			if !yield(value, nil) {
				return
			}
		}
	}
}

func TestStreamsPassInStartArguments(t *testing.T) {
	for name, world := range map[string]workflow.World{"plain": localtest.New(t, streamedRegistry()), "encrypted": keyedWorld(t, streamedRegistry())} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 5*time.Second)
			defer cancel()
			numbers := workflow.ReaderFrom(slowly(1, 2, 3, 4, 5))
			run, err := workflow.Start(ctx, sumStreamed{Numbers: numbers})
			if err != nil {
				t.Fatal(err)
			}
			if sum, err := run.Value(ctx); err != nil || sum != 15 {
				t.Fatalf("sum = %d, %v", sum, err)
			}
			if err := workflow.Piped(ctx, numbers); err != nil {
				t.Fatal(err)
			}
			// Chunks written from outside the run are sealed to its public
			// key.
			chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: worlds.RunID(run.ID()), Name: argumentStream(t, ctx, world, run.ID())})
			if err != nil || len(chunks.Data) != 5 {
				t.Fatalf("chunks = %+v, %v", chunks, err)
			}
			frames, _ := worlds.SplitStreamFrames(chunks.Data[0].Data)
			want := envelope.PrefixDevalue
			if name == "encrypted" {
				want = envelope.PrefixSealed
			}
			if prefix := envelope.Peek(frames[0]); prefix != want {
				t.Fatalf("stored frame = %q, want %q", prefix, want)
			}
			// A source is piped into one run only.
			if _, err := workflow.Start(ctx, sumStreamed{Numbers: numbers}); err == nil || !strings.Contains(err.Error(), "one Start only") {
				t.Fatalf("second start = %v", err)
			}
		})
	}
}

func TestStreamsInStreamedValuesArePipedToo(t *testing.T) {
	world := localtest.New(t, streamedRegistry())
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 5*time.Second)
	defer cancel()
	groups := workflow.ReaderFrom(slowly(
		workflow.ReaderFrom(slowly(1, 2)),
		workflow.ReaderFrom(slowly(10, 20, 30)),
	))
	run, err := workflow.Start(ctx, sumsNested{Groups: groups})
	if err != nil {
		t.Fatal(err)
	}
	if sums, err := run.Value(ctx); err != nil || !slices.Equal(sums, []int{3, 60}) {
		t.Fatalf("sums = %v, %v", sums, err)
	}
}

func TestByteStreamsPassInStartArguments(t *testing.T) {
	world := localtest.New(t, streamedRegistry())
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 5*time.Second)
	defer cancel()
	body := workflow.ReaderFromBytes(iotest.OneByteReader(strings.NewReader("hello world")))
	run, err := workflow.Start(ctx, joinsStreamed{Body: body})
	if err != nil {
		t.Fatal(err)
	}
	if joined, err := run.Value(ctx); err != nil || joined != "hello world" {
		t.Fatalf("joined = %q, %v", joined, err)
	}
	// Each read is one chunk, unencrypted, in the framed-v1 framing.
	chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: worlds.RunID(run.ID()), Name: argumentStream(t, ctx, world, run.ID())})
	if err != nil || len(chunks.Data) != len("hello world") {
		t.Fatalf("chunks = %+v, %v", chunks, err)
	}
	if frames, err := worlds.SplitStreamFrames(chunks.Data[0].Data); err != nil || len(frames) != 1 || string(frames[0]) != "h" {
		t.Fatalf("first chunk = %q, %v", chunks.Data[0].Data, err)
	}
}

// watched yields values and records whether it was read.
func watched(read *atomic.Bool, values ...int) iter.Seq2[int, error] {
	return func(yield func(int, error) bool) {
		read.Store(true)
		for _, value := range values {
			if !yield(value, nil) {
				return
			}
		}
	}
}

func TestARefusedHookedStartLeavesItsSourceUnread(t *testing.T) {
	world := localtest.New(t, streamedRegistry())
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 5*time.Second)
	defer cancel()
	var firstRead, refusedRead atomic.Bool
	first := workflow.ReaderFrom(watched(&firstRead, 1))
	holder, err := workflow.Start(ctx, holdsStreamed{Numbers: first, Token: "streams:one"}, workflow.StartOptions{Hook: &workflow.StartHook{Token: "streams:one"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := workflow.Piped(ctx, first); err != nil || !firstRead.Load() {
		t.Fatalf("first pipe = %v, read %v", err, firstRead.Load())
	}

	refused := workflow.ReaderFrom(watched(&refusedRead, 2))
	_, err = workflow.Start(ctx, sumStreamed{Numbers: refused}, workflow.StartOptions{Hook: &workflow.StartHook{Token: "streams:one"}})
	var conflict *worlds.HookConflictError
	if !errors.As(err, &conflict) {
		t.Fatalf("refused start = %v, want a HookConflictError", err)
	}
	if err := workflow.Piped(ctx, refused); !errors.Is(err, workflow.ErrStreamNotPiped) {
		t.Fatalf("refused pipe = %v, want ErrStreamNotPiped", err)
	}
	if refusedRead.Load() {
		t.Fatal("the refused start read its source")
	}

	if err := workflow.ResumeHookWithRetries(ctx, "streams:one", true, 100, 10*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	// The run holds the stream, and its client reads it.
	held, err := holder.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if values, err := collect[int](held); err != nil || !slices.Equal(values, []int{1}) {
		t.Fatalf("held stream = %v, %v", values, err)
	}
}

func TestAFailingSourceAbortsItsStream(t *testing.T) {
	world := localtest.New(t, streamedRegistry())
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 5*time.Second)
	defer cancel()
	broke := errors.New("the source broke")
	numbers := workflow.ReaderFrom(func(yield func(int, error) bool) {
		_ = yield(1, nil) && yield(2, nil) && yield(0, broke) && yield(3, nil)
	})
	run, err := workflow.Start(ctx, holdsStreamed{Numbers: numbers})
	if err != nil {
		t.Fatal(err)
	}
	if err := workflow.Piped(ctx, numbers); !errors.Is(err, broke) {
		t.Fatalf("pipe = %v, want the source's error", err)
	}
	// What was written before the error is stored, and the stream stays
	// open, as the Workflow SDK aborts it.
	info, err := world.StreamsGetInfo(ctx, worlds.StreamsGetInfoParams{RunID: worlds.RunID(run.ID()), Name: argumentStream(t, ctx, world, run.ID())})
	if err != nil || info.TailIndex != 1 || info.Done {
		t.Fatalf("stream info = %+v, %v", info, err)
	}
	reader, err := run.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var values []int
	for value, err := range workflow.Values[int](reader) {
		if err != nil {
			t.Fatal(err)
		}
		values = append(values, value)
		if len(values) == 2 {
			break
		}
	}
	if !slices.Equal(values, []int{1, 2}) {
		t.Fatalf("values = %v", values)
	}
}

func TestSourceReadersEncodeOnlyInStartArguments(t *testing.T) {
	numbers := workflow.ReaderFrom(slowly(1))
	if _, err := devalue.Marshal(numbers); err == nil || !strings.Contains(err.Error(), "Start") {
		t.Fatalf("encode outside a start = %v", err)
	}
	if _, err := numbers.Next(); err == nil {
		t.Fatal("read a source reader")
	}
	// A start that fails before its run is created leaves the source unread.
	world := localtest.New(t, streamedRegistry())
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 5*time.Second)
	defer cancel()
	var read atomic.Bool
	failing := workflow.ReaderFrom(watched(&read, 1))
	if _, err := workflow.Start(ctx, sumStreamed{Numbers: failing}, workflow.StartOptions{Attributes: map[string]string{"$reserved": "x"}}); err == nil {
		t.Fatal("started with a reserved attribute")
	}
	if _, err := workflow.Start(ctx, sumStreamed{Numbers: failing}, workflow.StartOptions{SpecVersion: 1, Retention: workflow.RetainNone}); err == nil {
		t.Fatal("started with a retention below its spec version")
	}
	if err := workflow.Piped(ctx, failing); !errors.Is(err, workflow.ErrStreamNotPiped) || read.Load() {
		t.Fatalf("pipe = %v, read %v", err, read.Load())
	}
}

// argumentStream returns the name of the one stream of run runID that is
// not a user stream: the stream a Start argument was piped into.
func argumentStream(t *testing.T, ctx context.Context, world workflow.World, runID string) string {
	t.Helper()
	names, err := world.StreamsList(ctx, worlds.StreamsListParams{RunID: worlds.RunID(runID)})
	if err != nil {
		t.Fatal(err)
	}
	var found []string
	for _, name := range names {
		if strings.HasPrefix(name, "strm_") && !strings.Contains(name, "_user") {
			found = append(found, name)
		}
	}
	if len(found) != 1 {
		t.Fatalf("streams = %q", names)
	}
	return found[0]
}
