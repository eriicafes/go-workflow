package workflow_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/devalue"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

type streamInput struct{ Value int }
type streamOutput struct{ Value int }
type streamStepInput struct{}
type streamStepOutput struct{ Data string }

func (streamInput) Workflow(streamOutput)         {}
func (streamStepInput) Workflow(streamStepOutput) {}

func TestRunStreamsReadFromAChunkIndex(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(_ context.Context, input streamInput) (streamOutput, error) {
		return streamOutput{Value: input.Value}, nil
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, streamInput{Value: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err != nil {
		t.Fatal(err)
	}
	writer, err := run.Writer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write([]byte(" world")); err != nil {
		t.Fatal(err)
	}
	if err := writer.CloseStream(); err != nil {
		t.Fatal(err)
	}
	reader, err := run.Reader(ctx, workflow.ReaderOptions{StartIndex: 1})
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(reader)
	if err != nil || string(data) != " world" {
		t.Fatalf("stream from chunk 1 = %q, %v", data, err)
	}
	if tail, err := reader.TailIndex(); err != nil || tail != 1 {
		t.Fatalf("tail index = %d, %v", tail, err)
	}

	// Next returns whole chunks with their indexes, and the rest of a chunk
	// after a partial Read.
	reader, err = run.Reader(ctx)
	if err != nil {
		t.Fatal(err)
	}
	part := make([]byte, 2)
	if n, err := reader.Read(part); err != nil || string(part[:n]) != "he" {
		t.Fatalf("partial read = %q, %v", part[:n], err)
	}
	for _, want := range []workflow.StreamChunk{{Index: 0, Data: []byte("llo")}, {Index: 1, Data: []byte(" world")}} {
		chunk, err := reader.Next()
		if err != nil || chunk.Index != want.Index || string(chunk.Data) != string(want.Data) {
			t.Fatalf("chunk = %d %q, %v, want %d %q", chunk.Index, chunk.Data, err, want.Index, want.Data)
		}
	}
	if _, err := reader.Next(); err != io.EOF {
		t.Fatalf("Next after the last chunk = %v, want io.EOF", err)
	}
}

func TestWriteValueWritesAValueChunk(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(_ context.Context, input streamInput) (streamOutput, error) {
		return streamOutput{Value: input.Value}, nil
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, streamInput{Value: 1})
	if err != nil {
		t.Fatal(err)
	}
	writer, err := run.Writer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range []any{map[string]string{"foo": "bar"}, "text", []byte("bytes")} {
		if err := writer.WriteValue(value); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.CloseStream(); err != nil {
		t.Fatal(err)
	}
	reader, err := run.Reader(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`{"foo":"bar"}`, "text", "bytes"} {
		if chunk, err := reader.Next(); err != nil || string(chunk.Data) != want {
			t.Fatalf("chunk = %q, %v, want %q", chunk.Data, err, want)
		}
	}
	if _, err := reader.Next(); err != io.EOF {
		t.Fatalf("Next after the last chunk = %v, want io.EOF", err)
	}
}

func TestNamedStreamReadsLastChunksAndClosedWritersRejectWrites(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(_ context.Context, input streamInput) (streamOutput, error) {
		return streamOutput{Value: input.Value}, nil
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, streamInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err != nil {
		t.Fatal(err)
	}
	name := "audit"
	writer, err := run.Writer(ctx, workflow.WriterOptions{Name: name})
	if err != nil {
		t.Fatal(err)
	}
	for _, chunk := range []string{"abc", "def", "ghi"} {
		if _, err := writer.Write([]byte(chunk)); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.CloseStream(); err != nil {
		t.Fatal(err)
	}
	if err := writer.CloseStream(); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write([]byte("later")); err == nil {
		t.Fatal("closed writer accepted another write")
	}
	reader, err := run.Reader(ctx, workflow.ReaderOptions{Name: name, StartIndex: -2})
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(reader)
	if err != nil || string(data) != "defghi" {
		t.Fatalf("last two chunks = %q, %v", data, err)
	}
}

// flakyStreamWorld fails the stream reads that failures reports an error for,
// given how many were made before, and records when each was made.
type flakyStreamWorld struct {
	*testsupport.AppendOnlyWorld
	failures func(read int) error
	reads    []time.Time
}

func (w *flakyStreamWorld) StreamsGetChunks(ctx context.Context, input worlds.StreamsGetChunksInput) (worlds.StreamChunksResponse, error) {
	w.reads = append(w.reads, time.Now())
	if err := w.failures(len(w.reads) - 1); err != nil {
		return worlds.StreamChunksResponse{}, err
	}
	// One chunk a page, so a failure falls between chunks.
	input.Limit = 1
	return w.AppendOnlyWorld.StreamsGetChunks(ctx, input)
}

func TestStreamReadersReconnectAfterTransientErrors(t *testing.T) {
	lost := &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}
	refused := errors.New("refused")
	for name, test := range map[string]struct {
		failures func(read int) error
		want     string
		err      error
		// took is the time spent waiting between reads.
		took time.Duration
	}{
		"between chunks": {want: "abcdef", failures: func(read int) error {
			if read%2 == 0 {
				return lost
			}
			return nil
		}},
		"response cut off": {want: "abcdef", failures: func(read int) error {
			if read == 1 {
				return fmt.Errorf("read chunks: %w", io.ErrUnexpectedEOF)
			}
			return nil
		}},
		"waits from the second in a row": {want: "abcdef", took: 2 * time.Second, failures: func(read int) error {
			if read >= 1 && read <= 3 {
				return lost
			}
			return nil
		}},
		"rate limit": {want: "abcdef", took: 5 * time.Second, failures: func(read int) error {
			if read == 1 {
				return &worlds.ThrottleError{After: 5 * time.Second}
			}
			return nil
		}},
		"gives up": {want: "abc", err: lost, took: 49 * time.Second, failures: func(read int) error {
			if read >= 1 {
				return lost
			}
			return nil
		}},
		"other error": {want: "abc", err: refused, failures: func(read int) error {
			if read == 1 {
				return refused
			}
			return nil
		}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				inner := testsupport.New(t, nil, testsupport.HoldQueue())
				world := &flakyStreamWorld{AppendOnlyWorld: inner, failures: test.failures}
				ctx := workflow.NewContext(context.Background(), world)
				run, err := workflow.Start(ctx, streamInput{})
				if err != nil {
					t.Fatal(err)
				}
				writer, err := run.Writer(ctx)
				if err != nil {
					t.Fatal(err)
				}
				for _, chunk := range []string{"abc", "def"} {
					if _, err := writer.Write([]byte(chunk)); err != nil {
						t.Fatal(err)
					}
				}
				if err := writer.CloseStream(); err != nil {
					t.Fatal(err)
				}
				reader, err := run.Reader(ctx)
				if err != nil {
					t.Fatal(err)
				}
				data, err := io.ReadAll(reader)
				if string(data) != test.want || !errors.Is(err, test.err) {
					t.Fatalf("read %q, %v; want %q, %v", data, err, test.want, test.err)
				}
				if took := world.reads[len(world.reads)-1].Sub(world.reads[0]); took != test.took {
					t.Fatalf("waited %v between reads, want %v", took, test.took)
				}
			})
		})
	}
}

func TestStepStreamReaderAndWriterUseTheActiveStep(t *testing.T) {
	readOwnStream := func(ctx context.Context, _ struct{}) (streamStepOutput, error) {
		writer, err := workflow.Writer(ctx)
		if err != nil {
			return streamStepOutput{}, err
		}
		if _, err := writer.Write([]byte("step stream")); err != nil {
			return streamStepOutput{}, err
		}
		if err := writer.CloseStream(); err != nil {
			return streamStepOutput{}, err
		}
		reader, err := workflow.Reader(ctx)
		if err != nil {
			return streamStepOutput{}, err
		}
		data, err := io.ReadAll(reader)
		return streamStepOutput{Data: string(data)}, err
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ streamStepInput) (streamStepOutput, error) {
		return workflow.Step(ctx, readOwnStream, struct{}{})
	})
	workflow.RegisterStep(registry, readOwnStream)
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, streamStepInput{})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil || output.Data != "step stream" {
		t.Fatalf("step stream output = %#v, %v", output, err)
	}
}

type interleaveInput struct{}
type interleaveOutput struct{ Data string }

func (interleaveInput) Workflow(interleaveOutput) {}

// TestWritersDoNotWaitForEachOther checks that writers of one stream write at
// once, that Close leaves the stream open for the others, and that a step
// stores what it wrote when it returns without closing its writer.
func TestWritersDoNotWaitForEachOther(t *testing.T) {
	interleave := func(ctx context.Context, _ struct{}) (struct{}, error) {
		first, err := workflow.Writer(ctx)
		if err != nil {
			return struct{}{}, err
		}
		second, err := workflow.Writer(ctx)
		if err != nil {
			return struct{}{}, err
		}
		if _, err := first.Write([]byte("a")); err != nil {
			return struct{}{}, err
		}
		if err := first.Flush(); err != nil {
			return struct{}{}, err
		}
		if _, err := second.Write([]byte("b")); err != nil {
			return struct{}{}, err
		}
		if err := first.Close(); err != nil {
			return struct{}{}, err
		}
		// second is still open: the step stores its chunk on return.
		return struct{}{}, nil
	}
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ interleaveInput) (interleaveOutput, error) {
		_, err := workflow.Step(ctx, interleave, struct{}{})
		return interleaveOutput{}, err
	})
	workflow.RegisterStep(registry, interleave)
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, interleaveInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err != nil {
		t.Fatal(err)
	}
	// The stream is still open, so another writer can continue it.
	writer, err := run.Writer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write([]byte("c")); err != nil {
		t.Fatal(err)
	}
	if err := writer.CloseStream(); err != nil {
		t.Fatal(err)
	}
	reader, err := run.Reader(ctx)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(reader)
	if err != nil || string(data) != "abc" {
		t.Fatalf("stream = %q, %v", data, err)
	}

	// A closed stream drops a late writer's writes.
	late, err := run.Writer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := late.Write([]byte("late")); err != nil {
		t.Fatal(err)
	}
	if err := late.Flush(); err != nil {
		t.Fatalf("flush to a closed stream = %v", err)
	}
	again, err := run.Reader(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if data, err := io.ReadAll(again); err != nil || string(data) != "abc" {
		t.Fatalf("stream after a late write = %q, %v", data, err)
	}
}

func TestWriterOfAMissingRunIsAFatalKeyLookupError(t *testing.T) {
	world := testsupport.New(t, nil)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.GetRun[streamOutput](ctx, string(worlds.NewRunID()))
	if err != nil {
		t.Fatal(err)
	}
	_, err = run.Writer(ctx)
	var lookup *workflow.EncryptionKeyLookupError
	if !errors.As(err, &lookup) || lookup.RunID != worlds.RunID(run.ID()) || !errors.Is(err, worlds.ErrRunNotFound) || !workflow.IsFatal(err) {
		t.Fatalf("writer error = %v, want a fatal EncryptionKeyLookupError wrapping ErrRunNotFound", err)
	}
}

func TestStreamWritesAndReadsRecordClientSpans(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter)))
	defer otel.SetTracerProvider(previous)
	registry := new(workflow.Registry)
	workflow.Register(registry, func(_ context.Context, input streamInput) (streamOutput, error) {
		return streamOutput{Value: input.Value}, nil
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, streamInput{})
	if err != nil {
		t.Fatal(err)
	}
	writer, err := run.Writer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, chunk := range []string{"ab", "cd"} {
		if _, err := writer.Write([]byte(chunk)); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.CloseStream(); err != nil {
		t.Fatal(err)
	}
	reader, err := run.Reader(ctx, workflow.ReaderOptions{StartIndex: 1})
	if err != nil {
		t.Fatal(err)
	}
	if data, err := io.ReadAll(reader); err != nil || string(data) != "cd" {
		t.Fatalf("read %q, %v", data, err)
	}

	spans := map[string]map[attribute.Key]attribute.Value{}
	chunks := int64(0)
	for _, span := range exporter.GetSpans() {
		if span.SpanKind != trace.SpanKindClient {
			continue
		}
		attributes := map[attribute.Key]attribute.Value{}
		for _, kv := range span.Attributes {
			attributes[kv.Key] = kv.Value
		}
		if attributes["workflow.run.id"].AsString() != run.ID() || attributes["workflow.stream.name"].AsString() == "" {
			t.Fatalf("%s attributes = %v", span.Name, span.Attributes)
		}
		if span.Name == "workflow.stream.flush" {
			chunks += attributes["workflow.stream.flush.chunks"].AsInt64()
		}
		spans[span.Name] = attributes
	}
	if chunks != 2 {
		t.Fatalf("flushed %d chunks, want 2", chunks)
	}
	if spans["workflow.stream.close"]["workflow.stream.operation"].AsString() != "close" {
		t.Fatalf("workflow.stream.close = %v", spans["workflow.stream.close"])
	}
	if read := spans["workflow.stream.read"]; read["workflow.stream.operation"].AsString() != "read" || read["workflow.stream.start_index"].AsInt64() != 1 {
		t.Fatalf("workflow.stream.read = %v", read)
	}
	if complete := spans["workflow.stream.read.complete"]; complete["workflow.stream.read.chunks"].AsInt64() != 1 {
		t.Fatalf("workflow.stream.read.complete = %v", complete)
	}
}

type tick struct{ N int }

type ticksInput struct{ workflow.Struct[struct{}] }

// startTicks starts a run that returns at once in world, which runs a
// registry of ticksRegistry, and returns it and a context with the
// World.
func startTicks(t *testing.T, world workflow.World) (context.Context, *workflow.Run[struct{}]) {
	t.Helper()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	t.Cleanup(cancel)
	run, err := workflow.Start(ctx, ticksInput{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Value(ctx); err != nil {
		t.Fatal(err)
	}
	return ctx, run
}

// ticksRegistry returns registry, or a new Registry, with the workflow
// startTicks starts.
func ticksRegistry(registries ...*workflow.Registry) *workflow.Registry {
	registry := new(workflow.Registry)
	if len(registries) > 0 {
		registry = registries[0]
	}
	workflow.Register(registry, func(context.Context, ticksInput) (struct{}, error) { return struct{}{}, nil })
	return registry
}

func TestValuesDecodesEachWrittenValue(t *testing.T) {
	world := testsupport.New(t, ticksRegistry())
	ctx, run := startTicks(t, world)
	writer, err := run.Writer(ctx, workflow.WriterOptions{Name: "ticks"})
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for n := range 4 {
			time.Sleep(20 * time.Millisecond)
			_ = writer.WriteValue(tick{N: n})
			_ = writer.Flush()
		}
		_ = writer.CloseStream()
	}()
	reader, err := run.Reader(ctx, workflow.ReaderOptions{Name: "ticks"})
	if err != nil {
		t.Fatal(err)
	}
	ticks, err := collect[tick](reader)
	if want := []tick{{0}, {1}, {2}, {3}}; err != nil || !slices.Equal(ticks, want) {
		t.Fatalf("ticks = %v, %v, want %v", ticks, err, want)
	}
	if tail, err := reader.TailIndex(); err != nil || tail != 3 {
		t.Fatalf("tail index = %d, %v", tail, err)
	}
	// A start index skips chunks, and a negative one counts from the end.
	last, err := run.Reader(ctx, workflow.ReaderOptions{Name: "ticks", StartIndex: -1})
	if err != nil {
		t.Fatal(err)
	}
	if values, err := collect[any](last); err != nil || len(values) != 1 || values[0].(map[string]any)["N"] != float64(3) {
		t.Fatalf("last value = %v, %v", values, err)
	}
	// A reader not of this package has no values to decode.
	for _, err := range workflow.Values[int](otherReader{}) {
		if err == nil {
			t.Fatal("Values read another StreamReader")
		}
	}
}

type numbersInput struct {
	workflow.Struct[producedNumbers]
	Count int
}

type producedNumbers struct {
	Total   int
	Numbers workflow.StreamReader
	// Refusals are the errors workflow code got reading and writing
	// streams.
	Refusals []string
}

func produceNumbers(ctx context.Context, count int) (workflow.StreamReader, error) {
	writer, numbers, err := workflow.NewStream(ctx)
	if err != nil {
		return nil, err
	}
	for n := 1; n <= count; n++ {
		if err := writer.WriteValue(n); err != nil {
			return nil, err
		}
	}
	// The stream is closed when the step returns.
	return numbers, nil
}

func sumNumbers(ctx context.Context, numbers workflow.StreamReader) (int, error) {
	total := 0
	for n, err := range workflow.Values[int](numbers) {
		if err != nil {
			return 0, err
		}
		total += n
	}
	return total, nil
}

func numbersRegistry() *workflow.Registry {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input numbersInput) (producedNumbers, error) {
		numbers, err := workflow.Step(ctx, produceNumbers, input.Count)
		if err != nil {
			return producedNumbers{}, err
		}
		total, err := workflow.Step(ctx, sumNumbers, numbers)
		if err != nil {
			return producedNumbers{}, err
		}
		var refusals []string
		if _, err := numbers.Next(); err != nil {
			refusals = append(refusals, refusal(err))
		}
		if _, err := workflow.Reader(ctx); err != nil {
			refusals = append(refusals, refusal(err))
		}
		if _, _, err := workflow.NewStream(ctx); err != nil {
			refusals = append(refusals, refusal(err))
		}
		writer, err := workflow.Writer(ctx)
		if err != nil {
			return producedNumbers{}, err
		}
		if err := writer.WriteValue(1); err != nil {
			refusals = append(refusals, refusal(err))
		}
		return producedNumbers{Total: total, Numbers: numbers, Refusals: refusals}, nil
	})
	workflow.RegisterStep(registry, produceNumbers)
	workflow.RegisterStep(registry, sumNumbers)
	return registry
}

func TestReadersPassBetweenWorkflowCodeStepsAndClients(t *testing.T) {
	world := testsupport.New(t, numbersRegistry())
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, numbersInput{Count: 3})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if output.Total != 6 {
		t.Fatalf("total = %d", output.Total)
	}
	// Workflow code reads and writes streams only through its steps.
	if len(output.Refusals) != 4 {
		t.Fatalf("refusals = %q", output.Refusals)
	}
	for _, refusal := range output.Refusals {
		if !strings.HasPrefix(refusal, "refused: ") {
			t.Fatalf("refusal = %q, want an error matching ErrNotInStep", refusal)
		}
	}
	// The client reads the stream the run returned, from its first chunk.
	if numbers, err := collect[int](output.Numbers); err != nil || !slices.Equal(numbers, []int{1, 2, 3}) {
		t.Fatalf("numbers = %v, %v", numbers, err)
	}
	if tail, err := output.Numbers.TailIndex(); err != nil || tail != 2 {
		t.Fatalf("tail index = %d, %v", tail, err)
	}
}

type writerInput struct {
	workflow.Struct[string]
	// Child starts a child run that writes the stream, when set.
	Child bool
}

type childWritesInput struct {
	workflow.Struct[struct{}]
	Out workflow.StreamWriter
}

func writeTo(ctx context.Context, out workflow.StreamWriter) (struct{}, error) {
	if err := out.WriteValue("written by " + workflow.GetWorkflowMetadata(ctx).RunID); err != nil {
		return struct{}{}, err
	}
	return struct{}{}, out.CloseStream()
}

func writerRegistry() *workflow.Registry {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input writerInput) (string, error) {
		out, err := workflow.Writer(ctx, workflow.WriterOptions{Name: "progress"})
		if err != nil {
			return "", err
		}
		if !input.Child {
			_, err = workflow.Step(ctx, writeTo, out)
			return workflow.GetWorkflowMetadata(ctx).RunID, err
		}
		child, err := workflow.Start(ctx, childWritesInput{Out: out})
		if err != nil {
			return "", err
		}
		_, err = child.Value(ctx)
		return child.ID(), err
	})
	workflow.Register(registry, func(ctx context.Context, input childWritesInput) (struct{}, error) {
		return workflow.Step(ctx, writeTo, input.Out)
	})
	workflow.RegisterStep(registry, writeTo)
	return registry
}

// keyedWorld returns a Local World whose runs are encrypted.
func keyedWorld(t *testing.T, registry *workflow.Registry) *testsupport.AppendOnlyWorld {
	return testsupport.New(t, registry, testsupport.WithRunKeys(func(_ context.Context, runID worlds.RunID, _ string) ([]byte, error) {
		return worlds.DeriveRunKey(bytes.Repeat([]byte{7}, 32), "streams", runID)
	}))
}

func TestWritersPassToStepsAndChildRuns(t *testing.T) {
	for name, world := range map[string]workflow.World{"plain": testsupport.New(t, writerRegistry()), "encrypted": keyedWorld(t, writerRegistry())} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
			defer cancel()
			for _, child := range []bool{false, true} {
				run, err := workflow.Start(ctx, writerInput{Child: child})
				if err != nil {
					t.Fatal(err)
				}
				writer, err := run.Value(ctx)
				if err != nil {
					t.Fatal(err)
				}
				reader, err := run.Reader(ctx, workflow.ReaderOptions{Name: "progress"})
				if err != nil {
					t.Fatal(err)
				}
				if values, err := collect[string](reader); err != nil || !slices.Equal(values, []string{"written by " + writer}) {
					t.Fatalf("child %v: stream = %q, %v", child, values, err)
				}
				// Another run's step seals its chunks to the run's public key.
				want := worlds.PayloadPrefixDevalue
				if name == "encrypted" {
					want = worlds.PayloadPrefixEncrypted
					if child {
						want = worlds.PayloadPrefixSealed
					}
				}
				if prefix := storedPrefix(t, ctx, world, run.ID(), worlds.MustUserStreamName(worlds.RunID(run.ID()), "progress")); prefix != want {
					t.Fatalf("child %v: stored frame = %q, want %q", child, prefix, want)
				}
			}
		})
	}
}

func TestRunWritersPassToOtherRuns(t *testing.T) {
	world := keyedWorld(t, ticksRegistry(writerRegistry()))
	ctx, target := startTicks(t, world)
	out, err := target.Writer(ctx, workflow.WriterOptions{Name: "progress"})
	if err != nil {
		t.Fatal(err)
	}
	writer, err := workflow.Start(ctx, childWritesInput{Out: out})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Value(ctx); err != nil {
		t.Fatal(err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	reader, err := target.Reader(ctx, workflow.ReaderOptions{Name: "progress"})
	if err != nil {
		t.Fatal(err)
	}
	if values, err := collect[string](reader); err != nil || !slices.Equal(values, []string{"written by " + writer.ID()}) {
		t.Fatalf("stream = %q, %v", values, err)
	}
	if prefix := storedPrefix(t, ctx, world, target.ID(), worlds.MustUserStreamName(worlds.RunID(target.ID()), "progress")); prefix != worlds.PayloadPrefixSealed {
		t.Fatalf("stored frame = %q, want sealed", prefix)
	}
}

type bytesInput struct {
	workflow.Struct[workflow.StreamReader]
}

func writeBytes(ctx context.Context, parts []string) (workflow.StreamReader, error) {
	writer, body, err := workflow.NewStream(ctx, workflow.NewStreamOptions{Bytes: true})
	if err != nil {
		return nil, err
	}
	for _, part := range parts {
		if _, err := writer.Write([]byte(part)); err != nil {
			return nil, err
		}
	}
	if err := writer.WriteValue("text"); err == nil {
		return nil, errors.New("a byte stream took a string")
	}
	if _, err := devalue.Marshal(writer); err == nil {
		return nil, errors.New("encoded the writer of a byte stream")
	}
	return body, nil
}

// readerHolder holds a reader decoded from a payload.
type readerHolder struct{ Reader workflow.StreamReader }

type passReaderInput struct {
	workflow.Struct[workflow.StreamReader]
	// Text is a reader the Workflow SDK encoded, as devalue text.
	Text string
}

// passReader decodes the reader its input holds in workflow code, where it
// names a stream of the run, and returns it.
func passReader(ctx context.Context, input passReaderInput) (workflow.StreamReader, error) {
	var holder readerHolder
	err := devalue.UnmarshalContext(ctx, []byte(input.Text), &holder)
	return holder.Reader, err
}

func TestByteStreamsAndBodiesReadAsBytes(t *testing.T) {
	registry := ticksRegistry()
	workflow.Register(registry, func(ctx context.Context, _ bytesInput) (workflow.StreamReader, error) {
		return workflow.Step(ctx, writeBytes, []string{"made ", "in a step"})
	})
	workflow.Register(registry, passReader)
	workflow.RegisterStep(registry, writeBytes)
	world := testsupport.New(t, registry)
	ctx, _ := startTicks(t, world)

	// pass has a run decode a reader the Workflow SDK encoded and return it,
	// writes chunks to the stream of the run it names, and returns the
	// reader as the run's result holds it.
	pass := func(text, name string, chunks ...[]byte) workflow.StreamReader {
		t.Helper()
		run, err := workflow.Start(ctx, passReaderInput{Text: text})
		if err != nil {
			t.Fatal(err)
		}
		if name != "" {
			runID := worlds.RunID(run.ID())
			if err := world.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiInput{RunID: runID, Name: name, Chunks: chunks}); err != nil {
				t.Fatal(err)
			}
			if err := world.StreamsClose(ctx, worlds.StreamsCloseInput{RunID: runID, Name: name}); err != nil {
				t.Fatal(err)
			}
		}
		reader, err := run.Value(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return reader
	}
	framed := pass(`[{"Reader":1},["ReadableStream",2],{"name":3,"type":4,"framing":5},"strm_framed","bytes","framed-v1"]`, "strm_framed",
		worlds.AppendByteFrame(worlds.AppendByteFrame(nil, []byte("hello ")), []byte("world")))
	if parts, err := collect[[]byte](framed); err != nil || !slices.Equal(stringsOf(parts), []string{"hello ", "world"}) {
		t.Fatalf("framed parts = %q, %v", parts, err)
	}
	raw := pass(`[{"Reader":1},["ReadableStream",2],{"name":3,"type":4},"strm_raw","bytes"]`, "strm_raw", []byte("raw "), []byte("bytes"))
	if data, err := io.ReadAll(raw); err != nil || string(data) != "raw bytes" {
		t.Fatalf("raw stream = %q, %v", data, err)
	}
	body := pass(`[{"Reader":1},["ReadableStream",2],{"bodyInit":3},"in memory"]`, "")
	if chunk, err := body.Next(); err != nil || string(chunk.Data) != "in memory" {
		t.Fatalf("body = %q, %v", chunk.Data, err)
	}
	if _, err := body.Next(); err != io.EOF {
		t.Fatalf("Next after the body = %v, want io.EOF", err)
	}
	// A reader decoded without a run to read refuses, as in workflow code.
	var unbound readerHolder
	if err := devalue.Unmarshal([]byte(`[{"Reader":1},["ReadableStream",2],{"name":3},"strm_raw"]`), &unbound); err != nil {
		t.Fatal(err)
	}
	if _, err := unbound.Reader.Next(); !errors.Is(err, workflow.ErrNotInStep) {
		t.Fatalf("unbound reader = %v, want ErrNotInStep", err)
	}

	// A step writes a byte stream in the framed-v1 framing.
	stepRun, err := workflow.Start(ctx, bytesInput{})
	if err != nil {
		t.Fatal(err)
	}
	made, err := stepRun.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if data, err := io.ReadAll(made); err != nil || string(data) != "made in a step" {
		t.Fatalf("step byte stream = %q, %v", data, err)
	}
	if text, err := devalue.Marshal(made); err != nil || !strings.Contains(string(text), `"bytes","framed-v1"`) {
		t.Fatalf("step byte stream encodes as %s, %v", text, err)
	}
}

func TestStreamReadersAndWritersSerializeAsTheWorkflowSDKDoes(t *testing.T) {
	roundTrip := func(text, want string) {
		t.Helper()
		var holder struct {
			In  workflow.StreamReader
			Out workflow.StreamWriter
		}
		if err := devalue.Unmarshal([]byte(text), &holder); err != nil {
			t.Fatal(err)
		}
		if encoded, err := devalue.Marshal(holder); err != nil || string(encoded) != want {
			t.Fatalf("%s encodes as %s, %v, want %s", text, encoded, err, want)
		}
	}
	// The same values as another SDK encodes them.
	roundTrip(`[{"In":1,"Out":6},["ReadableStream",2],{"name":3,"type":4,"framing":5},"strm_x","bytes","framed-v1",null]`,
		`[{"In":1,"Out":6},["ReadableStream",2],{"name":3,"type":4,"framing":5},"strm_x","bytes","framed-v1",null]`)
	roundTrip(`[{"In":1,"Out":5},["ReadableStream",2],{"name":3,"startIndex":4},"strm_y",-2,null]`,
		`[{"In":1,"Out":5},["ReadableStream",2],{"name":3,"startIndex":4},"strm_y",-2,null]`)
	// A writer keeps its stream's name and run.
	roundTrip(`[{"In":1,"Out":2},null,["WritableStream",3],{"name":4,"runId":5,"encryptionPublicKey":6},"strm_wrun_1_user","wrun_1","AAAA"]`,
		`[{"In":1,"Out":2},null,["WritableStream",3],{"name":4,"runId":5},"strm_wrun_1_user","wrun_1"]`)
	roundTrip(`[{"In":1,"Out":1},null]`, `[{"In":1,"Out":1},null]`)

	// A reference needs a stream to name, and of its own type.
	for _, text := range []string{
		`[{"In":1},["ReadableStream",2],{}]`,
		`[{"Out":1},["WritableStream",2],{"name":3},""]`,
		`[{"In":1},["WritableStream",2],{"name":3},"strm_x"]`,
	} {
		var holder struct {
			In  workflow.StreamReader
			Out workflow.StreamWriter
		}
		if err := devalue.Unmarshal([]byte(text), &holder); err == nil {
			t.Fatalf("decoded %s", text)
		}
	}
}

// collect reads every value of reader.
func collect[T any](reader workflow.StreamReader) ([]T, error) {
	var values []T
	for value, err := range workflow.Values[T](reader) {
		if err != nil {
			return values, err
		}
		values = append(values, value)
	}
	return values, nil
}

// stringsOf returns parts as strings.
func stringsOf(parts [][]byte) []string {
	out := make([]string, len(parts))
	for i, part := range parts {
		out[i] = string(part)
	}
	return out
}

// storedPrefix returns the format prefix of the first frame stored in the
// stream name of run runID.
func storedPrefix(t *testing.T, ctx context.Context, world workflow.World, runID, name string) worlds.PayloadPrefix {
	t.Helper()
	chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksInput{RunID: worlds.RunID(runID), Name: name})
	if err != nil || len(chunks.Data) == 0 {
		t.Fatalf("stream = %+v, %v", chunks, err)
	}
	frames, err := worlds.SplitStreamFrames(chunks.Data[0].Data)
	if err != nil || len(frames) == 0 {
		t.Fatalf("frames = %v, %v", frames, err)
	}
	return worlds.PeekPayload(frames[0])
}

// otherReader is a StreamReader of another package.
type otherReader struct{}

func (otherReader) Read([]byte) (int, error)            { return 0, io.EOF }
func (otherReader) Next() (workflow.StreamChunk, error) { return workflow.StreamChunk{}, io.EOF }
func (otherReader) TailIndex() (int, error)             { return -1, nil }

// refusal describes err, marked refused when it matches ErrNotInStep.
func refusal(err error) string {
	if errors.Is(err, workflow.ErrNotInStep) {
		return "refused: " + err.Error()
	}
	return err.Error()
}
