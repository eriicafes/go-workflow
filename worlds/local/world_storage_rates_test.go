package localworld

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// TestRateCreatedReservesSlots checks a rate_created commits rate_acquired
// when its key's slot is now and rate_created with the slot when it is
// later, one interval after the slot before, and stores the key's next free
// slot.
func TestRateCreatedReservesSlots(t *testing.T) {
	t.Parallel()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	first, err := writeInBand(t, world, runID, rateCreated(t, "rate_a", "key", time.Hour))
	if err != nil || first.EventType != worlds.EventTypeRateAcquired {
		t.Fatalf("first call = %+v err=%v, want rate_acquired", first, err)
	}
	var acquired worlds.DataRateAcquired
	if err := worlds.UnmarshalEventData(first.EventType, first.Data, &acquired); err != nil || acquired.AcquireAt == nil || acquired.AcquireAt.After(first.CreatedAt) || acquired.CreatedSlot != nil {
		t.Fatalf("first call data = %s err=%v", first.Data, err)
	}
	second, err := writeInBand(t, world, runID, rateCreated(t, "rate_b", "key", time.Hour))
	if err != nil || second.EventType != worlds.EventTypeRateCreated {
		t.Fatalf("second call = %+v err=%v, want rate_created", second, err)
	}
	var created worlds.DataRateCreated
	if err := worlds.UnmarshalEventData(second.EventType, second.Data, &created); err != nil || created.AcquireAt == nil || created.AllowReservedKey || created.CreatorMessageID != "msg" {
		t.Fatalf("second call data = %s err=%v", second.Data, err)
	}
	if wait := created.AcquireAt.Sub(*acquired.AcquireAt); wait < time.Hour-time.Millisecond || wait > time.Hour+time.Second {
		t.Fatalf("second slot %s after the first, want an hour", wait)
	}
	tat := scalar[int64](t, world, "SELECT tat_us FROM rate_limits WHERE tag = '' AND key = 'key'")
	if want := created.AcquireAt.Add(time.Hour); time.UnixMicro(tat).Sub(want).Abs() > time.Millisecond {
		t.Fatalf("stored tat = %s, want %s", time.UnixMicro(tat).UTC(), want)
	}
}

// TestRateCreatedPastItsDeadlineReservesNothing checks a call whose slot
// comes after its deadline commits rate_failed and leaves the key's next
// free slot alone.
func TestRateCreatedPastItsDeadlineReservesNothing(t *testing.T) {
	t.Parallel()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	if _, err := writeInBand(t, world, runID, rateCreated(t, "rate_a", "key", time.Hour)); err != nil {
		t.Fatal(err)
	}
	tat := scalar[int64](t, world, "SELECT tat_us FROM rate_limits WHERE key = 'key'")
	call := rateCall("key", time.Hour)
	call.ExpiresAt = time.Now().Add(time.Minute)
	failed, err := writeInBand(t, world, runID, callEvent(t, worlds.EventTypeRateCreated, "rate_b", call))
	if err != nil || failed.EventType != worlds.EventTypeRateFailed {
		t.Fatalf("late call = %+v err=%v, want rate_failed", failed, err)
	}
	var data worlds.DataRateFailed
	if err := worlds.UnmarshalEventData(failed.EventType, failed.Data, &data); err != nil || data.Reason != "max_wait" || data.AcquireAt == nil {
		t.Fatalf("rate_failed data = %s err=%v", failed.Data, err)
	}
	if after := scalar[int64](t, world, "SELECT tat_us FROM rate_limits WHERE key = 'key'"); after != tat {
		t.Fatalf("tat moved from %d to %d", tat, after)
	}
}

// TestRateWritesAreRefused checks the rate writes a World refuses, and that
// a refused write reserves nothing.
func TestRateWritesAreRefused(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	if _, err := writeInBand(t, world, runID, rateCreated(t, "rate_taken", "key", time.Second)); err != nil {
		t.Fatal(err)
	}
	reserved := rateCall("$key", time.Second)
	unlimited := rateCall("other", time.Second)
	unlimited.Limit = 0
	finished := startedRun(t, world)
	appendEvent(t, world, finished, worlds.EventTypeRunCancelled, "", nil)
	for name, refusal := range map[string]struct {
		runID   worlds.RunID
		event   worlds.EventsCreateRequest
		inBand  bool
		matches error
	}{
		"out of band":     {runID, rateCreated(t, "rate_a", "other", time.Second), false, worlds.ErrEventInvalid},
		"reserved key":    {runID, callEvent(t, worlds.EventTypeRateCreated, "rate_b", reserved), true, worlds.ErrRateLimitCallInvalid},
		"invalid limit":   {runID, callEvent(t, worlds.EventTypeRateCreated, "rate_c", unlimited), true, worlds.ErrRateLimitCallInvalid},
		"repeated call":   {runID, rateCreated(t, "rate_taken", "other", time.Second), true, worlds.ErrEntityConflict},
		"rate_failed":     {runID, callEvent(t, worlds.EventTypeRateFailed, "rate_d", worlds.DataRateFailed{Reason: "max_wait"}), true, worlds.ErrEventInvalid},
		"no created slot": {runID, callEvent(t, worlds.EventTypeRateAcquired, "rate_taken", worlds.DataRateAcquired{}), true, worlds.ErrEventInvalid},
		"finished run":    {finished, rateCreated(t, "rate_e", "other", time.Second), true, worlds.ErrEntityConflict},
	} {
		var err error
		if refusal.inBand {
			_, err = writeInBand(t, world, refusal.runID, refusal.event)
		} else {
			_, err = world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: refusal.runID, Event: refusal.event})
		}
		if !errors.Is(err, refusal.matches) || !errors.Is(err, worlds.ErrEventInvalid) && !errors.Is(err, worlds.ErrEntityConflict) {
			t.Errorf("%s = %v, want %v", name, err, refusal.matches)
		}
	}
	allowed := rateCall("$key", time.Second)
	allowed.AllowReservedKey = true
	if result, err := writeInBand(t, world, runID, callEvent(t, worlds.EventTypeRateCreated, "rate_f", allowed)); err != nil || result.EventType != worlds.EventTypeRateAcquired {
		t.Fatalf("reserved key allowed = %+v err=%v", result, err)
	}
	if keys := scalar[int](t, world, "SELECT count(*) FROM rate_limits"); keys != 2 {
		t.Fatalf("%d keys reserved, want the two calls admitted", keys)
	}
}

// TestRateAcquiredTakesTheRecordedSlot checks a rate_acquired is refused
// before its call's slot and commits the recorded slot once it comes, once.
func TestRateAcquiredTakesTheRecordedSlot(t *testing.T) {
	t.Parallel()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	if _, err := writeInBand(t, world, runID, rateCreated(t, "rate_a", "key", 300*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	waiting, err := writeInBand(t, world, runID, rateCreated(t, "rate_b", "key", 300*time.Millisecond))
	if err != nil || waiting.EventType != worlds.EventTypeRateCreated {
		t.Fatalf("waiting call = %+v err=%v", waiting, err)
	}
	slot, _ := worlds.EventSlot(waiting.EventID)
	claim := callEvent(t, worlds.EventTypeRateAcquired, "rate_b", worlds.DataRateAcquired{CreatedSlot: &slot})
	_, err = writeInBand(t, world, runID, claim)
	if early, ok := errors.AsType[*worlds.TooEarlyError](err); !ok || early.RetryAfter != time.Second {
		t.Fatalf("early claim = %v, want too early by a second", err)
	}
	wrongSlot := slot - 1
	if _, err := writeInBand(t, world, runID, callEvent(t, worlds.EventTypeRateAcquired, "rate_b", worlds.DataRateAcquired{CreatedSlot: &wrongSlot})); !errors.Is(err, worlds.ErrEntityConflict) {
		t.Fatalf("claim of another slot = %v, want ErrEntityConflict", err)
	}
	time.Sleep(350 * time.Millisecond)
	acquired, err := writeInBand(t, world, runID, claim)
	if err != nil || acquired.EventType != worlds.EventTypeRateAcquired {
		t.Fatalf("claim = %+v err=%v", acquired, err)
	}
	var created, data worlds.DataRateAcquired
	_ = worlds.UnmarshalEventData(waiting.EventType, waiting.Data, &created)
	if err := worlds.UnmarshalEventData(acquired.EventType, acquired.Data, &data); err != nil || data.CreatedSlot == nil || *data.CreatedSlot != slot || !data.AcquireAt.Equal(*created.AcquireAt) || *data.Key != "key" {
		t.Fatalf("claim data = %s err=%v", acquired.Data, err)
	}
	if _, err := writeInBand(t, world, runID, claim); !errors.Is(err, worlds.ErrEntityConflict) {
		t.Fatalf("second claim = %v, want ErrEntityConflict", err)
	}
}

// TestLateRateAcquiredReservesAgain checks a call woken past its grace is
// reserved again, with one more late wake, and what that decided committed
// in its place.
func TestLateRateAcquiredReservesAgain(t *testing.T) {
	t.Parallel()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	if _, err := writeInBand(t, world, runID, rateCreated(t, "rate_a", "key", time.Hour)); err != nil {
		t.Fatal(err)
	}
	waiting, err := writeInBand(t, world, runID, rateCreated(t, "rate_b", "key", time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	// The slot came ten minutes ago, past its grace of a minute.
	var data worlds.DataRateCreated
	_ = worlds.UnmarshalEventData(waiting.EventType, waiting.Data, &data)
	past := world.clock().Add(-10 * time.Minute)
	data.AcquireAt = &past
	rewriteEvent(t, world, runID, waiting.EventID, data)
	slot, _ := worlds.EventSlot(waiting.EventID)
	again, err := writeInBand(t, world, runID, callEvent(t, worlds.EventTypeRateAcquired, "rate_b", worlds.DataRateAcquired{CreatedSlot: &slot}))
	if err != nil || again.EventType != worlds.EventTypeRateCreated {
		t.Fatalf("late claim = %+v err=%v, want rate_created", again, err)
	}
	var reserved worlds.DataRateCreated
	if err := worlds.UnmarshalEventData(again.EventType, again.Data, &reserved); err != nil || reserved.LateWakes == nil || *reserved.LateWakes != 1 || reserved.CreatorMessageID != "msg" || !reserved.AcquireAt.After(world.clock()) {
		t.Fatalf("reserved again = %s err=%v", again.Data, err)
	}
}

// TestRateEventsInBatch checks an in-band batch decides each rate write as
// the single write does, in order, and an out-of-band batch refuses them.
func TestRateEventsInBatch(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	events := []worlds.EventsCreateRequest{rateCreated(t, "rate_a", "key", time.Hour), rateCreated(t, "rate_b", "key", time.Hour)}
	batch, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchParams{RunID: runID, InBand: true, ExpectedSeqInBand: seqInBand(t, world, runID), Events: events})
	if err != nil || batch.Allocated != 2 || batch.Results[0].EventType != worlds.EventTypeRateAcquired || batch.Results[1].EventType != worlds.EventTypeRateCreated {
		t.Fatalf("in-band batch = %+v err=%v", batch, err)
	}
	events = []worlds.EventsCreateRequest{rateCreated(t, "rate_c", "key", time.Hour)}
	unfenced, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchParams{RunID: runID, Events: events})
	if err != nil || !errors.Is(unfenced.Results[0].Err, worlds.ErrEventInvalid) {
		t.Fatalf("out-of-band batch = %+v err=%v", unfenced, err)
	}
}

// rateCall returns a call of one slot per period on key, with a day to
// wait.
func rateCall(key string, period time.Duration) worlds.DataRateCreated {
	return worlds.DataRateCreated{Key: key, Limit: 1, PeriodMs: uint64(period.Milliseconds()), ExpiresAt: time.Now().Add(24 * time.Hour), CreatorMessageID: "msg"}
}

// rateCreated returns the rate_created of rateCall.
func rateCreated(t *testing.T, correlationID, key string, period time.Duration) worlds.EventsCreateRequest {
	t.Helper()
	return callEvent(t, worlds.EventTypeRateCreated, correlationID, rateCall(key, period))
}

// rewriteEvent replaces the Data of the run's event eventID with value.
func rewriteEvent(t *testing.T, world *World, runID worlds.RunID, eventID worlds.EventID, value any) {
	t.Helper()
	if err := world.write(context.Background(), func(s *store) error {
		event, ok, err := s.readEvent(runID, eventSlot(worlds.Event{EventID: eventID}))
		if err != nil || !ok {
			return errors.Join(err, worlds.ErrEventNotFound)
		}
		event.Data = eventData(t, event.EventType, value)
		return s.updateEventData(event)
	}); err != nil {
		t.Fatal(err)
	}
}

func TestRateEventsInABatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		first, second, duplicate := newRateCall(nil), newRateCall(nil), newRateCall(nil)
		duplicate.CorrelationID = first.CorrelationID
		result := writeBatch(t, w, runID, first, second, duplicate)
		// Each is decided as its single write would be, in order.
		if result.Results[0].Err != nil || result.Results[0].EventType != worlds.EventTypeRateAcquired {
			t.Fatalf("first = %+v", result.Results[0])
		}
		if result.Results[1].Err != nil || result.Results[1].EventType != worlds.EventTypeRateCreated {
			t.Fatalf("second = %+v", result.Results[1])
		}
		if !errors.Is(result.Results[2].Err, worlds.ErrEntityConflict) || result.Allocated != 2 {
			t.Fatalf("duplicate = %+v, allocated %d", result.Results[2], result.Allocated)
		}
		// An out-of-band batch reserves nothing.
		out, err := w.EventsCreateBatch(context.Background(), worlds.EventsCreateBatchParams{RunID: runID, Events: []worlds.EventsCreateRequest{newRateCall(nil)}})
		if err != nil {
			t.Fatal(err)
		}
		expectRefusal(t, out.Results[0].Err, worlds.ErrEventInvalid, "(in-band)")
		// Lock writes are not batched.
		_, err = w.EventsCreateBatch(context.Background(), worlds.EventsCreateBatchParams{RunID: runID, Events: []worlds.EventsCreateRequest{newLockCall("db", 1, time.Hour)}})
		expectRefusal(t, err, worlds.ErrEventInvalid, "cannot be written in a batch")
	})
}

// lateTwice takes one call through two late wakes, each reserved again
// behind another call, and returns its run and its third rate_created.
func lateTwice(t *testing.T, w *World, expiresAt time.Time) (worlds.RunID, worlds.EventResult) {
	t.Helper()
	runID := newCallRun(t, w)
	commitCall(t, w, runID, newRateCall(nil))
	waiting := commitCall(t, w, runID, newRateCall(map[string]any{"expiresAt": expiresAt}))
	for _, lateWakes := range []uint32{1, 2} {
		time.Sleep(time.Until(acquireAtOf(t, waiting).Add(rateGrace(time.Minute, lateWakes-1) + time.Millisecond)))
		commitCall(t, w, runID, newRateCall(nil))
		waiting = commitCall(t, w, runID, rateAcquired(t, w, runID, waiting))
		if waiting.EventType != worlds.EventTypeRateCreated || decode[rateData](t, waiting.EventType, waiting.Data).LateWakes != lateWakes {
			t.Fatalf("wake %d committed %s %s", lateWakes, waiting.EventType, waiting.Data)
		}
	}
	return runID, waiting
}

// rateCreated returns a new rate limit call's rate_created: one per minute
// on the key openai, waiting up to 10 minutes, with fields set in its Data.
func newRateCall(fields map[string]any) worlds.EventsCreateRequest {
	data, _ := worlds.MarshalEventData(worlds.EventTypeRateCreated, merge(map[string]any{"key": "openai", "limit": 1, "periodMs": 60_000, "expiresAt": time.Now().Add(10 * time.Minute), "creatorMessageId": "msg_1"}, fields))
	return worlds.EventsCreateRequest{EventType: worlds.EventTypeRateCreated, CorrelationID: nextCall("rate"), Data: data, SpecVersion: worlds.SpecVersionRateLimits}
}

// rateAcquired returns the rate_acquired a waiting call writes once woken.
func rateAcquired(t *testing.T, w *World, runID worlds.RunID, waiting worlds.EventResult) worlds.EventsCreateRequest {
	t.Helper()
	slot := slotOf(t, waiting)
	data, _ := worlds.MarshalEventData(worlds.EventTypeRateAcquired, worlds.DataRateAcquired{CreatedSlot: &slot})
	return worlds.EventsCreateRequest{EventType: worlds.EventTypeRateAcquired, CorrelationID: correlationOf(t, w, runID, waiting), Data: data, SpecVersion: worlds.SpecVersionRateLimits}
}

// acquireAtOf returns the slot a committed rate event records.
func acquireAtOf(t *testing.T, result worlds.EventResult) time.Time {
	t.Helper()
	data := decode[rateData](t, result.EventType, result.Data)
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
	count := page.Snapshot.SeqInBand
	result, err := w.EventsCreateBatch(context.Background(), worlds.EventsCreateBatchParams{RunID: runID, InBand: true, ExpectedSeqInBand: count, Events: events})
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

// rateData is the Data of a rate_created, rate_acquired or rate_failed: the
// call a request asks for, or the one the World commits.
type rateData struct {
	Key              string     `json:"key"`
	Limit            uint64     `json:"limit"`
	PeriodMs         uint64     `json:"periodMs"`
	Burst            *uint64    `json:"burst,omitempty"`
	ExpiresAt        time.Time  `json:"expiresAt"`
	AcquireAt        *time.Time `json:"acquireAt,omitempty"`
	LateWakes        uint32     `json:"lateWakes,omitempty"`
	Reason           string     `json:"reason,omitempty"`
	CreatedSlot      *uint64    `json:"createdSlot,omitempty"`
	CreatorMessageID string     `json:"creatorMessageId,omitempty"`
}
