package workflow_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/devalue"
	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
)

// copiesInput starts a child run with a reader of a stream a step of the
// run made: from workflow code, or from a step when FromStep is set.
type copiesInput struct {
	workflow.Struct[copiesOutput]
	FromStep bool
}

type copiesOutput struct {
	Sum     int
	Child   string
	Numbers workflow.StreamReader
}

// startSum starts a run that sums numbers and returns its ID.
func startSum(ctx context.Context, numbers workflow.StreamReader) (string, error) {
	run, err := workflow.Start(ctx, sumStreamed{Numbers: numbers})
	if err != nil {
		return "", err
	}
	return run.ID(), nil
}

// produceGroups returns a stream of streams of numbers, each made by the step.
func produceGroups(ctx context.Context, groups [][]int) (workflow.StreamReader, error) {
	writer, out, err := workflow.NewStream(ctx)
	if err != nil {
		return nil, err
	}
	for _, numbers := range groups {
		group, reader, err := workflow.NewStream(ctx)
		if err != nil {
			return nil, err
		}
		for _, n := range numbers {
			if err := group.WriteValue(n); err != nil {
				return nil, err
			}
		}
		if err := writer.WriteValue(reader); err != nil {
			return nil, err
		}
	}
	return out, nil
}

type groupsInput struct {
	workflow.Struct[workflow.StreamReader]
}

// childWriterInput has a step start a child that writes the run's stream
// progress with a writer the step decodes, which names no run when Unnamed
// is set, as a Workflow SDK writer of the run's own stream does.
type childWriterInput struct {
	workflow.Struct[string]
	Unnamed bool
}

// startWriter starts a run that writes out and waits for it.
func startWriter(ctx context.Context, out workflow.StreamWriter) (string, error) {
	run, err := workflow.Start(ctx, childWritesInput{Out: out})
	if err != nil {
		return "", err
	}
	_, err = run.Value(ctx)
	return run.ID(), err
}

// startUnnamedWriter decodes a writer of the run's stream progress that
// names no run, and passes it to startWriter.
func startUnnamedWriter(ctx context.Context, _ struct{}) (string, error) {
	name := worlds.MustUserStreamName(worlds.RunID(workflow.GetWorkflowMetadata(ctx).RunID), "progress")
	var holder struct{ Out workflow.StreamWriter }
	if err := devalue.UnmarshalContext(ctx, []byte(`[{"Out":1},["WritableStream",2],{"name":3},"`+name+`"]`), &holder); err != nil {
		return "", err
	}
	return startWriter(ctx, holder.Out)
}

func copiesRegistry() *workflow.Registry {
	registry := streamedRegistry()
	workflow.Register(registry, func(ctx context.Context, input copiesInput) (copiesOutput, error) {
		numbers, err := workflow.Step(ctx, produceNumbers, 3)
		if err != nil {
			return copiesOutput{}, err
		}
		var child string
		if input.FromStep {
			child, err = workflow.Step(ctx, startSum, numbers)
		} else {
			var run *workflow.Run[int]
			if run, err = workflow.Start(ctx, sumStreamed{Numbers: numbers}); err == nil {
				child = run.ID()
			}
		}
		if err != nil {
			return copiesOutput{}, err
		}
		run, err := workflow.GetRun[int](ctx, child)
		if err != nil {
			return copiesOutput{}, err
		}
		sum, err := run.Value(ctx)
		return copiesOutput{Sum: sum, Child: child, Numbers: numbers}, err
	})
	workflow.Register(registry, func(ctx context.Context, _ groupsInput) (workflow.StreamReader, error) {
		return workflow.Step(ctx, produceGroups, [][]int{{1, 2}, {10, 20, 30}})
	})
	workflow.Register(registry, func(ctx context.Context, input childWriterInput) (string, error) {
		if input.Unnamed {
			return workflow.Step(ctx, startUnnamedWriter, struct{}{})
		}
		out, err := workflow.Writer(ctx, workflow.WriterOptions{Name: "progress"})
		if err != nil {
			return "", err
		}
		return workflow.Step(ctx, startWriter, out)
	})
	workflow.Register(registry, func(ctx context.Context, input childWritesInput) (struct{}, error) {
		return workflow.Step(ctx, writeTo, input.Out)
	})
	workflow.Register(registry, func(ctx context.Context, _ bytesInput) (workflow.StreamReader, error) {
		return workflow.Step(ctx, writeBytes, []string{"made ", "in a step"})
	})
	workflow.RegisterStep(registry, produceNumbers)
	workflow.RegisterStep(registry, startSum)
	workflow.RegisterStep(registry, produceGroups)
	workflow.RegisterStep(registry, startWriter)
	workflow.RegisterStep(registry, startUnnamedWriter)
	workflow.RegisterStep(registry, writeTo)
	workflow.RegisterStep(registry, writeBytes)
	return registry
}

func TestChildRunsReadCopiesOfTheirParentsStreams(t *testing.T) {
	for name, world := range map[string]workflow.World{"plain": testsupport.New(t, copiesRegistry()), "encrypted": keyedWorld(t, copiesRegistry())} {
		for _, fromStep := range []bool{false, true} {
			label := name + "/from workflow code"
			if fromStep {
				label = name + "/from a step"
			}
			t.Run(label, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 5*time.Second)
				defer cancel()
				run, err := workflow.Start(ctx, copiesInput{FromStep: fromStep})
				if err != nil {
					t.Fatal(err)
				}
				output, err := run.Value(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if output.Sum != 6 {
					t.Fatalf("from step %v: child sum = %d", fromStep, output.Sum)
				}
				// The child reads a copy in its own run, and the parent's
				// stream is left as it was.
				copied := argumentStream(t, ctx, world, output.Child)
				if values, err := collect[int](output.Numbers); err != nil || !slices.Equal(values, []int{1, 2, 3}) {
					t.Fatalf("from step %v: parent stream = %v, %v", fromStep, values, err)
				}
				if parent := argumentStream(t, ctx, world, run.ID()); parent == copied {
					t.Fatalf("from step %v: the child reads the parent's stream %s", fromStep, parent)
				}
				// The copy is sealed to the child's public key.
				want := worlds.PayloadPrefixDevalue
				if name == "encrypted" {
					want = worlds.PayloadPrefixSealed
				}
				if prefix := storedPrefix(t, ctx, world, output.Child, copied); prefix != want {
					t.Fatalf("from step %v: copied frame = %q, want %q", fromStep, prefix, want)
				}
			})
		}
	}
}

func TestAnotherRunsReaderPassedToStartIsCopiedWhileItIsWritten(t *testing.T) {
	world := keyedWorld(t, ticksRegistry(copiesRegistry()))
	ctx, source := startTicks(t, world)
	writer, err := source.Writer(ctx, workflow.WriterOptions{Name: "numbers"})
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{1, 2} {
		if err := writer.WriteValue(n); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Flush(); err != nil {
		t.Fatal(err)
	}
	numbers, err := source.Reader(ctx, workflow.ReaderOptions{Name: "numbers"})
	if err != nil {
		t.Fatal(err)
	}
	run, err := workflow.Start(ctx, sumStreamed{Numbers: numbers})
	if err != nil {
		t.Fatal(err)
	}
	// The copy waits for the rest of the stream.
	waitFor(t, ctx, func() bool {
		names, err := world.StreamsList(ctx, worlds.StreamsListParams{RunID: worlds.RunID(run.ID())})
		if err != nil || len(names) != 1 {
			return false
		}
		info, err := world.StreamsGetInfo(ctx, worlds.StreamsGetInfoParams{RunID: worlds.RunID(run.ID()), Name: names[0]})
		return err == nil && info.TailIndex == 1
	})
	short, cancelShort := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancelShort()
	if err := workflow.Piped(short, numbers); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("pipe of an open stream = %v", err)
	}
	if err := writer.WriteValue(3); err != nil {
		t.Fatal(err)
	}
	if err := writer.CloseStream(); err != nil {
		t.Fatal(err)
	}
	if sum, err := run.Value(ctx); err != nil || sum != 6 {
		t.Fatalf("sum = %d, %v", sum, err)
	}
	if err := workflow.Piped(ctx, numbers); err != nil {
		t.Fatal(err)
	}
	if prefix := storedPrefix(t, ctx, world, run.ID(), argumentStream(t, ctx, world, run.ID())); prefix != worlds.PayloadPrefixSealed {
		t.Fatalf("copied frame = %q, want sealed", prefix)
	}
	// The source's own reader still reads its stream.
	if values, err := collect[int](numbers); err != nil || !slices.Equal(values, []int{1, 2, 3}) {
		t.Fatalf("source stream = %v, %v", values, err)
	}
}

func TestCopiedStreamsCopyTheReadersTheyHold(t *testing.T) {
	world := testsupport.New(t, copiesRegistry())
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 5*time.Second)
	defer cancel()
	source, err := workflow.Start(ctx, groupsInput{})
	if err != nil {
		t.Fatal(err)
	}
	groups, err := source.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	run, err := workflow.Start(ctx, sumsNested{Groups: groups})
	if err != nil {
		t.Fatal(err)
	}
	if sums, err := run.Value(ctx); err != nil || !slices.Equal(sums, []int{3, 60}) {
		t.Fatalf("sums = %v, %v", sums, err)
	}
	// The group stream and each of its streams are copied into the run.
	names, err := world.StreamsList(ctx, worlds.StreamsListParams{RunID: worlds.RunID(run.ID())})
	if err != nil || len(names) != 3 {
		t.Fatalf("copied streams = %q, %v", names, err)
	}
}

func TestByteStreamsAreCopiedAsTheyAre(t *testing.T) {
	world := testsupport.New(t, copiesRegistry())
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 5*time.Second)
	defer cancel()
	source, err := workflow.Start(ctx, bytesInput{})
	if err != nil {
		t.Fatal(err)
	}
	body, err := source.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	run, err := workflow.Start(ctx, joinsStreamed{Body: body})
	if err != nil {
		t.Fatal(err)
	}
	if joined, err := run.Value(ctx); err != nil || joined != "made in a step" {
		t.Fatalf("joined = %q, %v", joined, err)
	}
	chunks := func(runID string) [][]byte {
		t.Helper()
		result, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: worlds.RunID(runID), Name: argumentStream(t, ctx, world, runID)})
		if err != nil {
			t.Fatal(err)
		}
		var data [][]byte
		for _, chunk := range result.Data {
			data = append(data, chunk.Data)
		}
		return data
	}
	if copied, original := chunks(run.ID()), chunks(source.ID()); !slices.EqualFunc(copied, original, func(a, b []byte) bool { return string(a) == string(b) }) {
		t.Fatalf("copied chunks = %q, want %q", copied, original)
	}
}

func TestARefusedHookedStartCopiesNothing(t *testing.T) {
	world := testsupport.New(t, ticksRegistry(copiesRegistry()))
	ctx, source := startTicks(t, world)
	held := workflow.ReaderFrom(slowly(1))
	holder, err := workflow.Start(ctx, holdsStreamed{Numbers: held, Token: "copies:one"}, workflow.StartOptions{Hook: &workflow.StartHook{Token: "copies:one"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := workflow.Piped(ctx, held); err != nil {
		t.Fatal(err)
	}
	numbers, err := source.Reader(ctx, workflow.ReaderOptions{Name: "numbers"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = workflow.Start(ctx, sumStreamed{Numbers: numbers}, workflow.StartOptions{Hook: &workflow.StartHook{Token: "copies:one"}})
	var conflict *worlds.HookConflictError
	if !errors.As(err, &conflict) {
		t.Fatalf("refused start = %v, want a HookConflictError", err)
	}
	if err := workflow.Piped(ctx, numbers); !errors.Is(err, workflow.ErrStreamNotPiped) {
		t.Fatalf("refused copy = %v, want ErrStreamNotPiped", err)
	}
	if err := workflow.ResumeHookWithRetries(ctx, "copies:one", true, 100, 10*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if _, err := holder.Value(ctx); err != nil {
		t.Fatal(err)
	}
	// A reader decoded where no run's stream can be read cannot be copied.
	var unbound readerHolder
	if err := devalue.Unmarshal([]byte(`[{"Reader":1},["ReadableStream",2],{"name":3},"strm_unbound"]`), &unbound); err != nil {
		t.Fatal(err)
	}
	if _, err := workflow.Start(ctx, sumStreamed{Numbers: unbound.Reader}); err == nil || !strings.Contains(err.Error(), "copies") {
		t.Fatalf("start with an unbound reader = %v", err)
	}
}

func TestWritersPassedToChildRunsWriteTheirOwnStream(t *testing.T) {
	world := keyedWorld(t, copiesRegistry())
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 5*time.Second)
	defer cancel()
	for _, unnamed := range []bool{false, true} {
		run, err := workflow.Start(ctx, childWriterInput{Unnamed: unnamed})
		if err != nil {
			t.Fatal(err)
		}
		child, err := run.Value(ctx)
		if err != nil {
			t.Fatal(err)
		}
		reader, err := run.Reader(ctx, workflow.ReaderOptions{Name: "progress"})
		if err != nil {
			t.Fatal(err)
		}
		if values, err := collect[string](reader); err != nil || !slices.Equal(values, []string{"written by " + child}) {
			t.Fatalf("unnamed %v: stream = %q, %v", unnamed, values, err)
		}
		// The child writes no stream of its own.
		if names, err := world.StreamsList(ctx, worlds.StreamsListParams{RunID: worlds.RunID(child)}); err != nil || len(names) != 0 {
			t.Fatalf("unnamed %v: child streams = %q, %v", unnamed, names, err)
		}
	}
}

// waitFor waits until done reports true.
func waitFor(t *testing.T, ctx context.Context, done func() bool) {
	t.Helper()
	for !done() {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// relayInput has a step return a reader of the stream numbers of run
// Source, or of the run's own stream numbers when Own is set, and passes it
// to a step that sums it.
type relayInput struct {
	workflow.Struct[relayOutput]
	Source string
	Own    bool
	// FailOnce fails the step's first attempt once it has returned.
	FailOnce bool
}

type relayOutput struct {
	Sum     int
	Numbers workflow.StreamReader
}

type readerOfRunInput struct {
	Source   string
	FailOnce bool
}

// readerOfRun returns a reader of the stream numbers of run Source.
func readerOfRun(ctx context.Context, input readerOfRunInput) (workflow.StreamReader, error) {
	run, err := workflow.GetRun[struct{}](ctx, input.Source)
	if err != nil {
		return nil, err
	}
	reader, err := run.Reader(ctx, workflow.ReaderOptions{Name: "numbers"})
	if err != nil {
		return nil, err
	}
	if input.FailOnce && workflow.GetStepMetadata(ctx).Attempt == 1 {
		runtime.OnStepReturn(ctx, func() error { return errors.New("the first attempt fails once it has returned") })
	}
	return reader, nil
}

// ownNumbers writes 1 to count to the run's stream numbers and returns a
// reader of it.
func ownNumbers(ctx context.Context, count int) (workflow.StreamReader, error) {
	writer, err := workflow.Writer(ctx, workflow.WriterOptions{Name: "numbers"})
	if err != nil {
		return nil, err
	}
	for n := 1; n <= count; n++ {
		if err := writer.WriteValue(n); err != nil {
			return nil, err
		}
	}
	if err := writer.CloseStream(); err != nil {
		return nil, err
	}
	return workflow.Reader(ctx, workflow.ReaderOptions{Name: "numbers"})
}

// numbersFrom returns a reader of a source of 1 to count.
func numbersFrom(_ context.Context, count int) (workflow.StreamReader, error) {
	return workflow.ReaderFrom(func(yield func(int, error) bool) {
		for n := 1; n <= count; n++ {
			if !yield(n, nil) {
				return
			}
		}
	}), nil
}

type relayBytesInput struct {
	workflow.Struct[string]
	Source string
}

// bodyOfRun returns the byte stream run source returned.
func bodyOfRun(ctx context.Context, source string) (workflow.StreamReader, error) {
	run, err := workflow.GetRun[workflow.StreamReader](ctx, source)
	if err != nil {
		return nil, err
	}
	return run.Value(ctx)
}

// sumFromStep sums a stream a step makes of a source.
type sumFromStep struct{ workflow.Struct[int] }

// hookedSum sums the stream sent to the hook Token.
type hookedSum struct {
	workflow.Struct[int]
	Token string
}

// childNumbers returns a reader of a stream of 1, 2 and 3 its step made.
type childNumbers struct {
	workflow.Struct[workflow.StreamReader]
}

// sumsChild sums the stream a child run returns.
type sumsChild struct{ workflow.Struct[int] }

func relayRegistry() *workflow.Registry {
	registry := ticksRegistry(copiesRegistry())
	workflow.Register(registry, func(ctx context.Context, input relayInput) (relayOutput, error) {
		var numbers workflow.StreamReader
		var err error
		if input.Own {
			numbers, err = workflow.Step(ctx, ownNumbers, 3)
		} else {
			numbers, err = workflow.Step(ctx, readerOfRun, readerOfRunInput{Source: input.Source, FailOnce: input.FailOnce})
		}
		if err != nil {
			return relayOutput{}, err
		}
		sum, err := workflow.Step(ctx, sumNumbers, numbers)
		return relayOutput{Sum: sum, Numbers: numbers}, err
	})
	workflow.Register(registry, func(ctx context.Context, input relayBytesInput) (string, error) {
		body, err := workflow.Step(ctx, bodyOfRun, input.Source)
		if err != nil {
			return "", err
		}
		return workflow.Step(ctx, joinBytes, body)
	})
	workflow.Register(registry, func(ctx context.Context, _ sumFromStep) (int, error) {
		numbers, err := workflow.Step(ctx, numbersFrom, 3)
		if err != nil {
			return 0, err
		}
		return workflow.Step(ctx, sumNumbers, numbers)
	})
	workflow.Register(registry, func(ctx context.Context, input hookedSum) (int, error) {
		numbers, err := workflow.CreateHook[workflow.StreamReader](ctx, workflow.HookOptions{Token: input.Token}).Next(ctx)
		if err != nil {
			return 0, err
		}
		return workflow.Step(ctx, sumNumbers, numbers)
	})
	workflow.Register(registry, func(ctx context.Context, _ childNumbers) (workflow.StreamReader, error) {
		return workflow.Step(ctx, produceNumbers, 3)
	})
	workflow.Register(registry, func(ctx context.Context, _ sumsChild) (int, error) {
		child, err := workflow.Start(ctx, childNumbers{})
		if err != nil {
			return 0, err
		}
		numbers, err := child.Value(ctx)
		if err != nil {
			return 0, err
		}
		return workflow.Step(ctx, sumNumbers, numbers)
	})
	workflow.RegisterStep(registry, readerOfRun)
	workflow.RegisterStep(registry, ownNumbers)
	workflow.RegisterStep(registry, numbersFrom)
	workflow.RegisterStep(registry, bodyOfRun)
	return registry
}

// writeNumbers writes values to the stream numbers of run and flushes them.
func writeNumbers(t *testing.T, ctx context.Context, run *workflow.Run[struct{}], values ...int) workflow.StreamWriter {
	t.Helper()
	writer, err := run.Writer(ctx, workflow.WriterOptions{Name: "numbers"})
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range values {
		if err := writer.WriteValue(n); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Flush(); err != nil {
		t.Fatal(err)
	}
	return writer
}

// copiesOf returns the names of the streams of run runID that are not user
// streams: the copies and pipes of streams passed to it.
func copiesOf(t *testing.T, ctx context.Context, world workflow.World, runID string) []string {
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
	return found
}

func TestAStepReturningAnotherRunsReaderCopiesTheStream(t *testing.T) {
	for _, mode := range []string{"inline", "queued"} {
		for name, newWorld := range map[string]func(*testing.T) workflow.World{
			"plain":     func(t *testing.T) workflow.World { return testsupport.New(t, relayRegistry()) },
			"encrypted": func(t *testing.T) workflow.World { return keyedWorld(t, relayRegistry()) },
		} {
			for _, failOnce := range []bool{false, true} {
				label := mode + "/" + name
				if failOnce {
					label += "/retried"
				}
				t.Run(label, func(t *testing.T) {
					if mode == "queued" {
						t.Setenv("WORKFLOW_MAX_INLINE_STEPS", "0")
					}
					world := newWorld(t)
					ctx, source := startTicks(t, world)
					writer := writeNumbers(t, ctx, source, 1, 2)
					run, err := workflow.Start(ctx, relayInput{Source: source.ID(), FailOnce: failOnce})
					if err != nil {
						t.Fatal(err)
					}
					// The copy waits for the rest of the stream, which is
					// still being written.
					waitFor(t, ctx, func() bool {
						for _, copied := range copiesOf(t, ctx, world, run.ID()) {
							info, err := world.StreamsGetInfo(ctx, worlds.StreamsGetInfoParams{RunID: worlds.RunID(run.ID()), Name: copied})
							if err == nil && info.TailIndex == 1 {
								return true
							}
						}
						return false
					})
					if err := writer.WriteValue(3); err != nil {
						t.Fatal(err)
					}
					if err := writer.CloseStream(); err != nil {
						t.Fatal(err)
					}
					output, err := run.Value(ctx)
					if err != nil {
						t.Fatal(err)
					}
					if output.Sum != 6 {
						t.Fatalf("sum = %d", output.Sum)
					}
					// The run reads a copy in its own run, each attempt's
					// in a stream of its own.
					if values, err := collect[int](output.Numbers); err != nil || !slices.Equal(values, []int{1, 2, 3}) {
						t.Fatalf("copied stream = %v, %v", values, err)
					}
					copies := copiesOf(t, ctx, world, run.ID())
					if want := map[bool]int{false: 1, true: 2}[failOnce]; len(copies) != want {
						t.Fatalf("copies = %q, want %d", copies, want)
					}
					want := worlds.PayloadPrefixDevalue
					if name == "encrypted" {
						want = worlds.PayloadPrefixSealed
					}
					for _, copied := range copies {
						if prefix := storedPrefix(t, ctx, world, run.ID(), copied); prefix != want {
							t.Fatalf("copied frame = %q, want %q", prefix, want)
						}
					}
					// The source's stream is left as it was.
					numbers, err := source.Reader(ctx, workflow.ReaderOptions{Name: "numbers"})
					if err != nil {
						t.Fatal(err)
					}
					if values, err := collect[int](numbers); err != nil || !slices.Equal(values, []int{1, 2, 3}) {
						t.Fatalf("source stream = %v, %v", values, err)
					}
					if copies := copiesOf(t, ctx, world, source.ID()); len(copies) != 0 {
						t.Fatalf("source copies = %q", copies)
					}
				})
			}
		}
	}
}

func TestAStepReturningItsRunsReaderKeepsTheName(t *testing.T) {
	for _, mode := range []string{"inline", "queued"} {
		t.Run(mode, func(t *testing.T) {
			if mode == "queued" {
				t.Setenv("WORKFLOW_MAX_INLINE_STEPS", "0")
			}
			world := keyedWorld(t, relayRegistry())
			ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 5*time.Second)
			defer cancel()
			run, err := workflow.Start(ctx, relayInput{Own: true})
			if err != nil {
				t.Fatal(err)
			}
			output, err := run.Value(ctx)
			if err != nil || output.Sum != 6 {
				t.Fatalf("sum = %d, %v", output.Sum, err)
			}
			if copies := copiesOf(t, ctx, world, run.ID()); len(copies) != 0 {
				t.Fatalf("copies = %q", copies)
			}
			encoded, err := devalue.Marshal(output.Numbers)
			if err != nil {
				t.Fatal(err)
			}
			if name := worlds.MustUserStreamName(worlds.RunID(run.ID()), "numbers"); !strings.Contains(string(encoded), name) {
				t.Fatalf("reader = %s, want the stream %s", encoded, name)
			}
		})
	}
}

func TestAStepReturningAnotherRunsByteStreamCopiesItAsItIs(t *testing.T) {
	for _, mode := range []string{"inline", "queued"} {
		t.Run(mode, func(t *testing.T) {
			if mode == "queued" {
				t.Setenv("WORKFLOW_MAX_INLINE_STEPS", "0")
			}
			world := keyedWorld(t, relayRegistry())
			ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 5*time.Second)
			defer cancel()
			source, err := workflow.Start(ctx, bytesInput{})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := source.Value(ctx); err != nil {
				t.Fatal(err)
			}
			run, err := workflow.Start(ctx, relayBytesInput{Source: source.ID()})
			if err != nil {
				t.Fatal(err)
			}
			if joined, err := run.Value(ctx); err != nil || joined != "made in a step" {
				t.Fatalf("joined = %q, %v", joined, err)
			}
			chunks := func(runID string) []string {
				t.Helper()
				result, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: worlds.RunID(runID), Name: argumentStream(t, ctx, world, runID)})
				if err != nil {
					t.Fatal(err)
				}
				var data []string
				for _, chunk := range result.Data {
					data = append(data, string(chunk.Data))
				}
				return data
			}
			if copied, original := chunks(run.ID()), chunks(source.ID()); !slices.Equal(copied, original) {
				t.Fatalf("copied chunks = %q, want %q", copied, original)
			}
		})
	}
}

func TestAStepReturningASourceReaderPipesItIntoItsRun(t *testing.T) {
	world := keyedWorld(t, relayRegistry())
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 5*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, sumFromStep{})
	if err != nil {
		t.Fatal(err)
	}
	if sum, err := run.Value(ctx); err != nil || sum != 6 {
		t.Fatalf("sum = %d, %v", sum, err)
	}
	if prefix := storedPrefix(t, ctx, world, run.ID(), argumentStream(t, ctx, world, run.ID())); prefix != worlds.PayloadPrefixSealed {
		t.Fatalf("piped frame = %q, want sealed", prefix)
	}
}

func TestAWorkflowReadingAChildsReaderReadsACopy(t *testing.T) {
	for name, world := range map[string]workflow.World{"plain": testsupport.New(t, relayRegistry()), "encrypted": keyedWorld(t, relayRegistry())} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 5*time.Second)
			defer cancel()
			run, err := workflow.Start(ctx, sumsChild{})
			if err != nil {
				t.Fatal(err)
			}
			if sum, err := run.Value(ctx); err != nil || sum != 6 {
				t.Fatalf("sum = %d, %v", sum, err)
			}
			if copies := copiesOf(t, ctx, world, run.ID()); len(copies) != 1 {
				t.Fatalf("copies = %q", copies)
			}
		})
	}
}

func TestHookPayloadsCopyTheStreamsTheyHold(t *testing.T) {
	world := keyedWorld(t, relayRegistry())
	ctx, source := startTicks(t, world)
	writer := writeNumbers(t, ctx, source, 1, 2, 3)
	if err := writer.CloseStream(); err != nil {
		t.Fatal(err)
	}
	numbers, err := source.Reader(ctx, workflow.ReaderOptions{Name: "numbers"})
	if err != nil {
		t.Fatal(err)
	}
	for name, payload := range map[string]workflow.StreamReader{"another run's reader": numbers, "a source": workflow.ReaderFrom(slowly(1, 2, 3))} {
		t.Run(name, func(t *testing.T) {
			token := "relay:" + strings.ReplaceAll(name, " ", "-")
			run, err := workflow.Start(ctx, hookedSum{Token: token})
			if err != nil {
				t.Fatal(err)
			}
			if err := workflow.ResumeHookWithRetries(ctx, token, payload, 100, 10*time.Millisecond); err != nil {
				t.Fatal(err)
			}
			// The stream is piped and closed before the payload is sent.
			info, err := world.StreamsGetInfo(ctx, worlds.StreamsGetInfoParams{RunID: worlds.RunID(run.ID()), Name: argumentStream(t, ctx, world, run.ID())})
			if err != nil || !info.Done {
				t.Fatalf("piped stream = %+v, %v", info, err)
			}
			if err := workflow.Piped(ctx, payload); err != nil {
				t.Fatalf("piped = %v", err)
			}
			if sum, err := run.Value(ctx); err != nil || sum != 6 {
				t.Fatalf("sum = %d, %v", sum, err)
			}
			if prefix := storedPrefix(t, ctx, world, run.ID(), argumentStream(t, ctx, world, run.ID())); prefix != worlds.PayloadPrefixSealed {
				t.Fatalf("copied frame = %q, want sealed", prefix)
			}
		})
	}
	if values, err := collect[int](numbers); err != nil || !slices.Equal(values, []int{1, 2, 3}) {
		t.Fatalf("source stream = %v, %v", values, err)
	}
}
