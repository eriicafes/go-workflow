package workflow_test

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/localtest"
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
	world := localtest.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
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
	world := localtest.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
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
	world := localtest.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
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
	world := localtest.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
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
	world := localtest.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 2*time.Second)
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
	world := localtest.New(t, nil)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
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
	world := localtest.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), time.Second)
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
