package testworld_test

import (
	"context"
	"testing"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/testworld"
)

func TestStreamCursorsOutOfRangeDoNotPanic(t *testing.T) {
	ctx := context.Background()
	world := testworld.NewManual(nil)
	defer world.Close()
	runID := runCursors
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "w"}); err != nil {
		t.Fatal(err)
	}
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: runID, Name: "s", Chunk: []byte("a")}); err != nil {
		t.Fatal(err)
	}
	for _, cursor := range []string{"-3", "5", "x"} {
		if _, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksOptions{RunID: runID, Name: "s", Cursor: cursor}); err != nil {
			t.Fatalf("cursor %q: %v", cursor, err)
		}
	}
}
