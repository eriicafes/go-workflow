package workflow

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
)

type resumeInput struct{ Struct[struct{}] }

// A retried start copies into the stream an earlier attempt named, so its
// copy continues after the chunks the stream holds, and stops once it is
// closed.
func TestAResumedCopyContinuesTheStream(t *testing.T) {
	registry := new(Registry)
	Register(registry, func(context.Context, resumeInput) (struct{}, error) { return struct{}{}, nil })
	world := testsupport.New(t, registry)
	client := NewClient(world)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	write := func(runID worlds.RunID, name string, values ...int) {
		t.Helper()
		var chunks [][]byte
		for _, value := range values {
			frame, err := worlds.EncodeStreamFrame(value, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			chunks = append(chunks, frame)
		}
		if err := world.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiParams{RunID: runID, Name: name, Chunks: chunks}); err != nil {
			t.Fatal(err)
		}
	}
	source, target := worlds.RunID("wrun_source"), worlds.RunID("wrun_target")
	write(source, "strm_source", 1, 2, 3)
	if err := world.StreamsClose(ctx, worlds.StreamsCloseParams{RunID: source, Name: "strm_source"}); err != nil {
		t.Fatal(err)
	}
	// The earlier attempt copied the first chunk.
	write(target, "strm_copy", 1)
	copy := streamSource{stream: &runStream{client: client, runID: source, name: "strm_source", resume: true}}
	for range 2 {
		if err := pipeSource(ctx, client, target, "strm_copy", copy, nil); err != nil {
			t.Fatal(err)
		}
	}
	reader := &streamReader{ctx: ctx, client: client, runID: target, name: "strm_copy"}
	var values []int
	for value, err := range Values[int](reader) {
		if err != nil {
			t.Fatal(err)
		}
		values = append(values, value)
	}
	if !slices.Equal(values, []int{1, 2, 3}) {
		t.Fatalf("copy = %v", values)
	}
}
