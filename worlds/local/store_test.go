package localworld

import (
	"fmt"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// TestRunEndReleasesTheRestThroughReclaims checks a run that ends holding
// more lock calls and hooks than Config.MaxRunEndRecords lets its end
// release has them released right after, and its end answers with every
// slot that handed on.
func TestRunEndReleasesTheRestThroughReclaims(t *testing.T) {
	t.Parallel()
	world := storageWorld(t, Config{MaxRunEndRecords: 2})
	holder, waiter := startedRun(t, world), startedRun(t, world)
	for index := range 5 {
		if _, err := writeInBand(t, world, holder, lockCreated(t, fmt.Sprintf("lock_%d", index), fmt.Sprintf("key_%d", index), time.Hour)); err != nil {
			t.Fatal(err)
		}
		if _, err := claimToken(world, holder, fmt.Sprintf("hook_%d", index), fmt.Sprintf("token_%d", index), protocol.HookCreatedData{}, worlds.EventsCreateInput{}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := writeInBand(t, world, waiter, lockCreated(t, "lock_w", "key_4", time.Hour)); err != nil {
		t.Fatal(err)
	}
	ended := appendEvent(t, world, holder, worlds.EventTypeRunCompleted, "", protocol.RunCompletedData{})
	if len(ended.LockHandoffs) != 1 || ended.LockHandoffs[0].RunID != waiter || ended.LockHandoffs[0].CorrelationID != "lock_w" {
		t.Fatalf("run end handoffs = %+v, want lock_w alone", ended.LockHandoffs)
	}
	if open := scalar[int](t, world, "SELECT count(*) FROM lock_calls WHERE run_id = ? AND closed_reason IS NULL", string(holder)); open != 0 {
		t.Fatalf("%d calls of the ended run left open", open)
	}
	if hooks := scalar[int](t, world, "SELECT count(*) FROM hooks WHERE run_id = ?", string(holder)); hooks != 0 {
		t.Fatalf("%d hooks of the ended run left", hooks)
	}
	if tokens := scalar[int](t, world, "SELECT count(*) FROM hook_tokens WHERE run_id = ?", string(holder)); tokens != 0 {
		t.Fatalf("%d tokens of the ended run left", tokens)
	}
}
