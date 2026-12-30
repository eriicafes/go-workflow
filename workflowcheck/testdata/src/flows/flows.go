package flows

import (
	"context"
	"crypto/rand"
	"io"
	mathrand "math/rand/v2"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/google/uuid"
)

type Input struct{ Name string }
type Output struct{ Name string }

func (Input) Workflow(Output) {}

func init() { workflow.Register(nil, Report) }

// Embedding workflow.Struct declares the output.
type Embedded struct {
	workflow.Struct[Output]
	Name string
}

func init() { workflow.Register(nil, RunEmbedded) }

func RunEmbedded(ctx context.Context, in Embedded) (Output, error) { return Output{Name: in.Name}, nil }

// Embedding a Struct of another output type is reported.
type Mismatched struct {
	workflow.Struct[Input]
}

func init() { workflow.Register(nil, RunMismatched) } // want `flows.Mismatched must declare Workflow\(flows.Output\)`

func RunMismatched(ctx context.Context, in Mismatched) (Output, error) { return Output{}, nil }

func Report(ctx context.Context, in Input) (Output, error) {
	// A local helper runs in workflow context.
	now := func() int64 { return time.Now().Unix() } // want `workflow body calls time.Now, use workflow.Now instead`
	_ = now()
	_ = mathrand.IntN(3)   // want `workflow body calls math/rand/v2.IntN, use workflow.RandReader instead`
	_, _ = rand.Read(nil)  // want `workflow body calls crypto/rand.Read, use workflow.RandReader instead`
	_, _ = io.ReadAll(nil) // want `workflow body calls io.ReadAll, use workflow.Step or workflow.Background instead`

	// Reading from workflow.RandReader is allowed.
	buffer := make([]byte, 4)
	_, _ = io.ReadFull(workflow.RandReader(ctx), buffer)
	random := workflow.RandReader(ctx)
	_, _ = io.ReadFull(random, buffer)
	// Only the functions that generate a UUID break replay.
	id := uuid.New()    // want `workflow body calls github.com/google/uuid.New, use workflow.RandomUUID instead`
	_, _ = uuid.NewV7() // want `workflow body calls github.com/google/uuid.NewV7, use workflow.RandomUUID instead`
	id, _ = uuid.Parse("")
	_ = uuid.NewSHA1(id, nil).String()
	_, _ = uuid.NewRandomFromReader(workflow.RandReader(ctx))
	_ = time.Since(time.Time{})  // want `workflow body calls time.Since, use workflow.Now instead`
	time.Sleep(time.Millisecond) // want `workflow body calls time.Sleep, use workflow.Sleep instead`

	// A step closure may read fields of its input and name its results.
	out, err := workflow.Step(ctx, func(ctx context.Context, in Input) (out Output, err error) {
		out = Output{Name: in.Name}
		_ = time.Now()
		return out, nil
	}, in)
	if err != nil {
		return Output{}, err
	}

	// A step closure still may not capture workflow variables.
	_, _ = workflow.Step(ctx, func(ctx context.Context, _ struct{}) (string, error) {
		return out.Name, nil // want `durable closure captures out, pass workflow-relevant state through its explicit input instead`
	}, struct{}{})

	// A Then callback runs in workflow context.
	source := workflow.Background(ctx, func(ctx context.Context, in Input) (Output, error) { return Output{}, nil }, in)
	workflow.Then(ctx, source, func(Output, error) *workflow.Result[int] {
		time.Now() // want `workflow body calls time.Now, use workflow.Now instead`
		return nil
	})

	// Workflow code passes stream readers and writers to steps, which read
	// and write them.
	writer, _ := workflow.Writer(ctx)
	_ = writer.WriteValue(1)                 // want `workflow stream access and webhook responses require a durable step`
	_, _ = workflow.Reader(ctx)              // want `workflow stream access and webhook responses require a durable step`
	_, numbers, _ := workflow.NewStream(ctx) // want `workflow stream access and webhook responses require a durable step`
	_, _ = numbers.TailIndex()               // want `workflow stream access and webhook responses require a durable step`
	_ = workflow.Values[int](numbers)        // want `workflow stream access and webhook responses require a durable step`
	return out, nil
}

// A method workflow function's body is checked like a function's.
type Flows struct{ Prefix string }

func init() { workflow.Register(nil, (&Flows{}).Run) }

func (f *Flows) Run(ctx context.Context, in Input) (Output, error) {
	_ = time.Now() // want `workflow body calls time.Now, use workflow.Now instead`
	return workflow.Step(ctx, f.step, in)
}

func (f *Flows) step(ctx context.Context, in Input) (Output, error) {
	return Output{Name: f.Prefix + in.Name}, nil
}

// A closure is not a named workflow function.
func init() {
	workflow.Register(nil, func(ctx context.Context, in Input) (Output, error) { return Output{}, nil }) // want `workflow.Register requires a named workflow function or method`
}
