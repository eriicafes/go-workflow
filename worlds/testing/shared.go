package testingworld

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

func conformConcurrentAppends(t *testing.T, a, b worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, a, "concurrent")
	const writers, perWriter = 4, 10
	var group sync.WaitGroup
	errs := make(chan error, writers*perWriter)
	for writer := range writers {
		world := a
		if writer%2 == 1 {
			world = b
		}
		group.Go(func() {
			for i := range perWriter {
				correlation := fmt.Sprintf("wait_%d_%d", writer, i)
				if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCreated, CorrelationID: correlation, Data: conformWaitData}}); err != nil {
					errs <- err
				}
			}
		})
	}
	group.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	for _, world := range []worlds.World{a, b} {
		events := conformAllEvents(t, world, runID)
		if len(events) != writers*perWriter+1 {
			t.Fatalf("events = %d, want %d", len(events), writers*perWriter+1)
		}
		seen := map[string]bool{}
		for index, event := range events {
			if event.EventID != worlds.EventIDForSlot(uint64(index+1)) {
				t.Fatalf("event %d has ID %s", index, event.EventID)
			}
			if seen[event.CorrelationID] {
				t.Fatalf("duplicate event %s", event.CorrelationID)
			}
			seen[event.CorrelationID] = true
		}
	}
	run, err := b.RunsGet(ctx, worlds.RunsGetInput{RunID: runID})
	if err != nil || run.RunID != runID {
		t.Fatalf("run from second instance = %#v err=%v", run, err)
	}
}

func conformConcurrentHookClaims(t *testing.T, a, b worlds.World) {
	token := fmt.Sprintf("race-%d", time.Now().UnixNano())
	const claimants = 6
	runs := make([]worlds.RunID, claimants)
	for i := range runs {
		runs[i] = conformCreateRun(t, a, "race")
	}
	var group sync.WaitGroup
	var mu sync.Mutex
	winners := 0
	for i := range claimants {
		world := a
		if i%2 == 1 {
			world = b
		}
		group.Go(func() {
			result, err := conformClaim(world, runs[i], worlds.HookID(fmt.Sprintf("hook_race_%d", i)), token, false)
			if err == nil && result.EventType == worlds.EventTypeHookCreated {
				mu.Lock()
				winners++
				mu.Unlock()
			} else if err != nil {
				t.Errorf("claim error = %v", err)
			}
		})
	}
	group.Wait()
	if winners != 1 {
		t.Fatalf("winners = %d, want 1", winners)
	}
	hook, err := b.HooksGetByToken(context.Background(), worlds.HooksGetByTokenInput{Token: token})
	if err != nil {
		t.Fatal(err)
	}
	created := 0
	for _, runID := range runs {
		for _, event := range conformAllEvents(t, a, runID) {
			if event.EventType == worlds.EventTypeHookCreated {
				created++
				if event.RunID != hook.RunID {
					t.Fatalf("hook_created in losing run %s", runID)
				}
			}
		}
	}
	if created != 1 {
		t.Fatalf("hook_created events = %d, want 1", created)
	}
}

func conformSharedStreams(t *testing.T, a, b worlds.World) {
	ctx := context.Background()
	runID := conformCreateRun(t, a, "shared_stream")
	input := worlds.StreamsCreateWriteSessionInput{RunID: runID, Name: "out", WriterID: worlds.NewWriterID()}
	first, err := worlds.CreateStreamWriteSession(ctx, a, input)
	if err != nil {
		t.Fatal(err)
	}
	// Writers on different instances do not wait for each other.
	input.WriterID = worlds.NewWriterID()
	second, err := worlds.CreateStreamWriteSession(ctx, b, input)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Write(ctx, 0, [][]byte{[]byte("x")}); err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(100 * time.Millisecond)
		_ = second.Write(context.Background(), 0, [][]byte{[]byte("y")})
	}()
	chunks, err := a.StreamsGetChunks(ctx, worlds.StreamsGetChunksInput{RunID: runID, Name: "out", Cursor: "1", Wait: 10 * time.Second})
	if err != nil || len(chunks.Data) != 1 || string(chunks.Data[0].Data) != "y" {
		t.Fatalf("chunks of the second instance's writer = %#v err=%v", chunks, err)
	}
	if err := first.Close(ctx); err != nil {
		t.Fatal(err)
	}
	conformExpectDropped(t, second.Write(ctx, 1, [][]byte{[]byte("z")}), "write after another instance closed the stream")
	info, err := b.StreamsGetInfo(ctx, worlds.StreamsGetInfoInput{RunID: runID, Name: "out"})
	if err != nil || !info.Done || info.TailIndex != 1 {
		t.Fatalf("stream info from second instance = %#v err=%v", info, err)
	}
}

// SDK: packages/world-local/src/storage/delete-data-many.test.ts > runs.deleteDataMany (world-local) > does not expose the original writer cache after another instance writes %s and deletes data
func conformSDKSharedDeleteData(t *testing.T, a, b worlds.World) {
	if !b.Features().DeleteData {
		t.Skip("the World does not delete data on demand")
	}
	ctx := context.Background()
	for _, end := range []worlds.EventType{worlds.EventTypeRunCompleted, worlds.EventTypeRunCancelled} {
		t.Run(string(end), func(t *testing.T) {
			runID := sdkRetentionRun(t, a, nil, nil)
			correlated := func(t *testing.T) []worlds.Event {
				t.Helper()
				page, err := a.EventsListByCorrelationID(ctx, worlds.EventsListByCorrelationIDInput{RunID: runID, CorrelationID: sdkRunStep("step_001", runID)})
				if err != nil || len(page.Data) != 2 {
					t.Fatalf("step events = %+v err = %v", page.Data, err)
				}
				return page.Data
			}
			correlated(t)
			if len(sdkPayloads(t, a, runID)) == 0 {
				t.Fatal("the run holds no payloads to delete")
			}
			var data any
			if end == worlds.EventTypeRunCompleted {
				data = protocol.RunCompletedData{Output: sdkRunOutput}
			}
			conformAppend(t, b, runID, end, "", data)
			deleted, err := b.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyInput{RunIDs: []worlds.RunID{runID}})
			if err != nil || deleted.Results[0].Outcome != worlds.DeleteDataDeleted {
				t.Fatalf("deletion = %+v err = %v", deleted, err)
			}
			for range 2 {
				events := correlated(t)
				var created protocol.StepCreatedData
				var completed protocol.StepResultData
				_ = protocol.Unmarshal(events[0].Data, &created)
				_ = protocol.Unmarshal(events[1].Data, &completed)
				if created.Input != nil || completed.Result != nil {
					t.Fatalf("step events after the deletion = %s and %s", events[0].Data, events[1].Data)
				}
				if payloads := sdkPayloads(t, a, runID); len(payloads) != 0 {
					t.Fatalf("payloads left = %v", payloads)
				}
			}
		})
	}
}

// SDK: packages/world-local/src/storage/hook-resume-dedup.test.ts > world-local hook_received resume dedup > when another instance takes the position the claim named > still commits the resume, at the position actually free
// SDK: packages/world-local/src/storage/hook-resume-dedup.test.ts > world-local hook_received resume dedup > when another instance takes the position the claim named > converges the redelivery on the committed event, not on the occupant
func conformSDKSharedResumes(t *testing.T, a, b worlds.World) {
	ctx := context.Background()
	setup := func(t *testing.T) worlds.RunID {
		t.Helper()
		runID := sdkRun(t, a, "test-workflow", []byte(`[]`))
		token := "order:1:" + string(runID)
		sdkClaim(t, a, runID, sdkHookID("hook_1", runID), token, 0)
		sdkRequireResumeDedup(t, a, token)
		// The other instance writes, then this one writes past it.
		attr := func(world worlds.World, key string) {
			x := "x"
			conformAppend(t, world, runID, worlds.EventTypeAttrSet, "attr_"+key, protocol.AttrSetData{Changes: []protocol.AttributeChange{{Key: key, Value: &x}}, Writer: protocol.AttributeWriter{Type: worlds.AttributeWriterWorkflow}})
		}
		attr(b, "seed")
		attr(a, "ahead_1")
		attr(a, "ahead_2")
		return runID
	}
	payload := []byte(`[1,2,3]`)
	resume := func(world worlds.World, runID worlds.RunID) (worlds.EventResult, error) {
		data, _ := worlds.EncodeHookReceived(payload, "test-workflow")
		return world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookReceived, CorrelationID: sdkHookID("hook_1", runID), Data: data}, ResumeID: "resume_1", ResumePayloadDigest: worlds.ResumeDigest(payload)})
	}
	t.Run("the resume's own position", func(t *testing.T) {
		runID := setup(t)
		result, err := resume(b, runID)
		if err != nil {
			t.Fatal(err)
		}
		event, err := b.EventsGet(ctx, worlds.EventsGetInput{RunID: runID, EventID: result.EventID})
		if err != nil || result.EventType != worlds.EventTypeHookReceived || event.EventType != worlds.EventTypeHookReceived || event.ResumeID != "resume_1" {
			t.Fatalf("resume = %+v, stored %+v err = %v", result, event, err)
		}
		if count := sdkCount(t, a, runID, worlds.EventTypeHookReceived); count != 1 {
			t.Fatalf("hook_received events = %d, want 1", count)
		}
	})
	t.Run("redelivery", func(t *testing.T) {
		runID := setup(t)
		first, err := resume(b, runID)
		if err != nil {
			t.Fatal(err)
		}
		second, err := resume(a, runID)
		if err != nil || second.EventID != first.EventID {
			t.Fatalf("redelivery = %+v err = %v, want %s", second, err, first.EventID)
		}
		if count := sdkCount(t, a, runID, worlds.EventTypeHookReceived); count != 1 {
			t.Fatalf("hook_received events = %d, want 1", count)
		}
	})
}

// SDK: packages/world-local/src/storage/in-band-fence.test.ts > in-band fence (world-local) > keeps the count in the database: another storage instance reads it
// SDK: packages/world-local/src/storage/in-band-fence.test.ts > in-band fence (world-local) > across OS processes on one data directory > a stale writer in this process is refused after another process wrote in-band
// SDK: packages/world-local/src/storage/in-band-fence.test.ts > in-band fence (world-local) > across OS processes on one data directory > of writers in several processes holding the same count, exactly one is accepted
func conformSDKSharedInBandFence(t *testing.T, a, b worlds.World) {
	ctx := context.Background()
	attrSet := func(world worlds.World, runID worlds.RunID, value string, count int) error {
		data, _ := protocol.Marshal(protocol.AttrSetData{Changes: []protocol.AttributeChange{{Key: "k", Value: &value}}, Writer: protocol.AttributeWriter{Type: worlds.AttributeWriterWorkflow}})
		_, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeAttrSet, Data: data}, InBand: true, ExpectedSeqInBand: new(count)})
		return err
	}
	superseded := func(t *testing.T, err error, count int) {
		t.Helper()
		refusal, ok := errors.AsType[*worlds.InBandSupersededError](err)
		if !ok || refusal.SeqInBand != count {
			t.Fatalf("stale write = %v, want a refusal reporting SeqInBand %d", err, count)
		}
	}
	t.Run("another instance reads the count", func(t *testing.T) {
		runID := sdkRun(t, a, "fenceWorkflow", []byte(`[]`))
		if err := attrSet(a, runID, "one", 1); err != nil {
			t.Fatal(err)
		}
		if page, err := b.EventsList(ctx, worlds.EventsListInput{RunID: runID}); err != nil || page.Snapshot.SeqInBand != 2 {
			t.Fatalf("snapshot from the other instance = %+v err = %v", page.Snapshot, err)
		}
		superseded(t, attrSet(b, runID, "stale", 1), 2)
	})
	t.Run("a stale writer", func(t *testing.T) {
		runID := sdkRun(t, a, "fenceWorkflow", []byte(`[]`))
		loaded := conformSnapshot(t, a, runID).SeqInBand
		if err := attrSet(b, runID, "there", loaded); err != nil {
			t.Fatal(err)
		}
		superseded(t, attrSet(a, runID, "stale", loaded), loaded+1)
		if snapshot := conformSnapshot(t, a, runID); snapshot.SeqInBand != loaded+1 {
			t.Fatalf("snapshot = %+v, want SeqInBand %d", snapshot, loaded+1)
		}
		if slots := sdkSlots(t, conformAllEvents(t, a, runID)); !slices.Equal(slots, []uint64{1, 2}) {
			t.Fatalf("slots = %v", slots)
		}
	})
	t.Run("writers holding the same count", func(t *testing.T) {
		runID := sdkRun(t, a, "fenceWorkflow", []byte(`[]`))
		loaded := conformSnapshot(t, a, runID).SeqInBand
		const writers = 4
		errs := make([]error, writers)
		var group sync.WaitGroup
		for index := range writers {
			world := a
			if index%2 == 1 {
				world = b
			}
			group.Go(func() { errs[index] = attrSet(world, runID, fmt.Sprintf("writer-%d", index), loaded) })
		}
		group.Wait()
		accepted, refused := 0, 0
		for _, err := range errs {
			switch {
			case err == nil:
				accepted++
			case is[*worlds.InBandSupersededError](err):
				refused++
			default:
				t.Fatalf("writer error = %v", err)
			}
		}
		if accepted != 1 || refused != writers-1 {
			t.Fatalf("accepted %d, refused %d: %v", accepted, refused, errs)
		}
		if snapshot := conformSnapshot(t, a, runID); snapshot.SeqInBand != loaded+1 {
			t.Fatalf("snapshot = %+v, want SeqInBand %d", snapshot, loaded+1)
		}
		if slots := sdkSlots(t, conformAllEvents(t, a, runID)); !slices.Equal(slots, []uint64{1, 2}) {
			t.Fatalf("slots = %v", slots)
		}
	})
}

// SDK: packages/world-local/src/storage.test.ts > Storage > hooks > create > admits one replacement across storage instances after retention ends
func conformSDKSharedHookRetention(t *testing.T, a, b worlds.World) {
	owner := sdkRun(t, a, "test-workflow", []byte(`[]`))
	token := "concurrent-expired-retention-token:" + string(owner)
	until := time.Now().Add(500 * time.Millisecond).UTC()
	conformAppend(t, a, owner, worlds.EventTypeHookCreated, "hook_expiring_owner", protocol.HookCreatedData{Token: token, TokenRetentionUntil: new(protocol.Timestamp(until.UnixMilli()))})
	conformAppend(t, a, owner, worlds.EventTypeRunStarted, "", nil)
	conformAppend(t, a, owner, worlds.EventTypeRunCompleted, "", protocol.RunCompletedData{Output: []byte(`[]`)})
	const contenders = 10
	instance := func(index int) worlds.World {
		if index%2 == 1 {
			return b
		}
		return a
	}
	runs := make([]worlds.RunID, contenders)
	for index := range runs {
		runs[index] = sdkRun(t, instance(index), "retention-contender", []byte(`[]`))
	}
	time.Sleep(time.Until(until) + time.Millisecond)
	results := make([]worlds.EventResult, contenders)
	errs := make([]error, contenders)
	var group sync.WaitGroup
	for index := range contenders {
		group.Go(func() {
			results[index], errs[index] = sdkTry(instance(index), runs[index], worlds.EventTypeHookCreated, fmt.Sprintf("hook_contender_%d", index), protocol.HookCreatedData{Token: token})
		})
	}
	group.Wait()
	if err := errors.Join(errs...); err != nil {
		t.Fatal(err)
	}
	created, conflicts := 0, 0
	for _, result := range results {
		switch result.EventType {
		case worlds.EventTypeHookCreated:
			created++
		case worlds.EventTypeHookConflict:
			conflicts++
		}
	}
	if created != 1 || conflicts != contenders-1 {
		t.Fatalf("created %d, conflicts %d", created, conflicts)
	}
}
