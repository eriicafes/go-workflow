package testworld

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

func TestRateEventsInABatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := NewManual(nil)
		defer w.Close()
		runID := newCallRun(t, w)
		first, second, duplicate := rateCreated(nil), rateCreated(nil), rateCreated(nil)
		duplicate.CorrelationID = first.CorrelationID
		result := writeBatch(t, w, runID, first, second, duplicate)
		// Each is decided as its single write would be, in order.
		if result.Results[0].Err != nil || result.Results[0].EventType != worlds.EventTypeRateAcquired {
			t.Fatalf("first = %+v", result.Results[0])
		}
		if result.Results[1].Err != nil || result.Results[1].EventType != worlds.EventTypeRateCreated {
			t.Fatalf("second = %+v", result.Results[1])
		}
		if !errors.Is(result.Results[2].Err, worlds.ErrEntityConflict) || result.AllocatedEventCount != 2 {
			t.Fatalf("duplicate = %+v, allocated %d", result.Results[2], result.AllocatedEventCount)
		}
		// An out-of-band batch reserves nothing.
		out, err := w.EventsCreateBatch(context.Background(), worlds.EventsCreateBatchParams{RunID: runID, Events: []worlds.EventsCreateRequest{rateCreated(nil)}})
		if err != nil {
			t.Fatal(err)
		}
		expectRefusal(t, out.Results[0].Err, worlds.ErrEventInvalid, "in band")
		// Lock writes are not batched.
		_, err = w.EventsCreateBatch(context.Background(), worlds.EventsCreateBatchParams{RunID: runID, Events: []worlds.EventsCreateRequest{lockCreated("db", 1, time.Hour)}})
		expectRefusal(t, err, worlds.ErrEventInvalid, "cannot be batched")
	})
}

// lateTwice takes one call through two late wakes, each reserved again
// behind another call, and returns its run and its third rate_created.
func lateTwice(t *testing.T, w *World, expiresAt time.Time) (worlds.RunID, worlds.EventResult) {
	t.Helper()
	runID := newCallRun(t, w)
	commit(t, w, runID, rateCreated(nil))
	waiting := commit(t, w, runID, rateCreated(map[string]any{"expiresAt": expiresAt}))
	for _, lateWakes := range []uint32{1, 2} {
		time.Sleep(time.Until(acquireAtOf(t, waiting).Add(worlds.RateGrace(time.Minute, lateWakes-1) + time.Millisecond)))
		commit(t, w, runID, rateCreated(nil))
		waiting = commit(t, w, runID, rateAcquired(t, w, runID, waiting))
		if waiting.EventType != worlds.EventTypeRateCreated || decode[rateData](t, waiting.Data).LateWakes != lateWakes {
			t.Fatalf("wake %d committed %s %s", lateWakes, waiting.EventType, waiting.Data)
		}
	}
	return runID, waiting
}

// rateCreated returns a new rate limit call's rate_created: one per minute
// on the key openai, waiting up to 10 minutes, with fields set in its Data.
func rateCreated(fields map[string]any) worlds.EventsCreateRequest {
	data, _ := json.Marshal(merge(map[string]any{"key": "openai", "limit": 1, "periodMs": 60_000, "expiresAt": time.Now().Add(10 * time.Minute), "creatorMessageId": "msg_1"}, fields))
	return worlds.EventsCreateRequest{EventType: worlds.EventTypeRateCreated, CorrelationID: nextCall("rate"), Data: data, SpecVersion: worlds.SpecVersionRateLimits}
}

// rateAcquired returns the rate_acquired a waiting call writes once woken.
func rateAcquired(t *testing.T, w *World, runID worlds.RunID, waiting worlds.EventResult) worlds.EventsCreateRequest {
	t.Helper()
	slot := slotOf(t, waiting)
	data, _ := json.Marshal(worlds.DataRateAcquired{CreatedSlot: &slot})
	return worlds.EventsCreateRequest{EventType: worlds.EventTypeRateAcquired, CorrelationID: correlationOf(t, w, runID, waiting), Data: data, SpecVersion: worlds.SpecVersionRateLimits}
}

// acquireAtOf returns the slot a committed rate event records.
func acquireAtOf(t *testing.T, result worlds.EventResult) time.Time {
	t.Helper()
	data := decode[rateData](t, result.Data)
	if data.AcquireAt == nil {
		t.Fatalf("%s %s has no acquireAt", result.EventType, result.Data)
	}
	return *data.AcquireAt
}

// writeBatch writes events to the run as one in-band batch.
func writeBatch(t *testing.T, w *World, runID worlds.RunID, events ...worlds.EventsCreateRequest) worlds.EventBatchResult {
	t.Helper()
	page, err := w.EventsList(context.Background(), worlds.EventsListParams{RunID: runID})
	if err != nil {
		t.Fatal(err)
	}
	count := page.Snapshot.InBandCount
	result, err := w.EventsCreateBatch(context.Background(), worlds.EventsCreateBatchParams{RunID: runID, InBandCount: &count, Events: events})
	if err != nil {
		t.Fatal(err)
	}
	return result
}

// merge returns base with fields set.
func merge(base, fields map[string]any) map[string]any {
	merged := make(map[string]any, len(base)+len(fields))
	for key, value := range base {
		merged[key] = value
	}
	for key, value := range fields {
		merged[key] = value
	}
	return merged
}
