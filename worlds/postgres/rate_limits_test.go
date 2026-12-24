package postgresworld

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// TestRateLimitReservesSlots reserves a key's slots one period apart: the
// first call goes at once, the second waits for its slot and is refused
// before it, and a call whose slot comes after its deadline fails and
// reserves nothing.
func TestRateLimitReservesSlots(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	runID := startRun(t, world, "")

	first, err := writeInBand(t, world, runID, worlds.EventTypeRateCreated, "rate_a", rateCreated("key", time.Hour, time.Now().Add(24*time.Hour)))
	if err != nil {
		t.Fatal(err)
	}
	var acquired worlds.DataRateAcquired
	if first.EventType != worlds.EventTypeRateAcquired || worlds.UnmarshalEventData(first.EventType, first.Data, &acquired) != nil || acquired.AcquireAt == nil || acquired.AcquireAt.After(first.CreatedAt) || *acquired.Key != "key" {
		t.Fatalf("idle key's answer = %s %s at %v", first.EventType, first.Data, first.CreatedAt)
	}

	second, err := writeInBand(t, world, runID, worlds.EventTypeRateCreated, "rate_b", rateCreated("key", time.Hour, time.Now().Add(24*time.Hour)))
	if err != nil {
		t.Fatal(err)
	}
	var created worlds.DataRateCreated
	if second.EventType != worlds.EventTypeRateCreated || worlds.UnmarshalEventData(second.EventType, second.Data, &created) != nil || created.AcquireAt == nil ||
		created.AcquireAt.Sub(*acquired.AcquireAt) < time.Hour-time.Millisecond || created.AllowReservedKey || created.CreatorMessageID != "msg_creator" {
		t.Fatalf("busy key's answer = %s %s", second.EventType, second.Data)
	}
	slot := slotOfResult(t, second)
	_, err = writeInBand(t, world, runID, worlds.EventTypeRateAcquired, "rate_b", worlds.DataRateAcquired{CreatedSlot: &slot})
	if early, ok := errors.AsType[*worlds.TooEarlyError](err); !ok || early.RetryAfter < 59*time.Minute || early.RetryAfter%time.Second != 0 {
		t.Fatalf("early claim = %v", err)
	}
	tat := rateTat(t, world, "key")

	failed, err := writeInBand(t, world, runID, worlds.EventTypeRateCreated, "rate_c", rateCreated("key", time.Hour, time.Now().Add(time.Minute)))
	if err != nil {
		t.Fatal(err)
	}
	var failure worlds.DataRateFailed
	if failed.EventType != worlds.EventTypeRateFailed || worlds.UnmarshalEventData(failed.EventType, failed.Data, &failure) != nil || failure.Reason != "max_wait" || failure.AcquireAt == nil {
		t.Fatalf("call past its deadline = %s %s", failed.EventType, failed.Data)
	}
	if got := rateTat(t, world, "key"); got != tat {
		t.Fatalf("a failed call moved the key's tat from %d to %d", tat, got)
	}
}

// TestRateAcquiredTakesItsRecordedSlot claims a slot once it is due, and
// refuses a second claim.
func TestRateAcquiredTakesItsRecordedSlot(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	runID := startRun(t, world, "")
	deadline := time.Now().Add(time.Hour)
	if _, err := writeInBand(t, world, runID, worlds.EventTypeRateCreated, "rate_a", rateCreated("key", 200*time.Millisecond, deadline)); err != nil {
		t.Fatal(err)
	}
	waiting, err := writeInBand(t, world, runID, worlds.EventTypeRateCreated, "rate_b", rateCreated("key", 200*time.Millisecond, deadline))
	if err != nil || waiting.EventType != worlds.EventTypeRateCreated {
		t.Fatalf("second call = %s err=%v", waiting.EventType, err)
	}
	var created worlds.DataRateCreated
	if err := worlds.UnmarshalEventData(waiting.EventType, waiting.Data, &created); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Until(*created.AcquireAt) + 10*time.Millisecond)
	slot := slotOfResult(t, waiting)
	claimed, err := writeInBand(t, world, runID, worlds.EventTypeRateAcquired, "rate_b", worlds.DataRateAcquired{CreatedSlot: &slot})
	if err != nil {
		t.Fatal(err)
	}
	var acquired worlds.DataRateAcquired
	if claimed.EventType != worlds.EventTypeRateAcquired || worlds.UnmarshalEventData(claimed.EventType, claimed.Data, &acquired) != nil || *acquired.CreatedSlot != slot || !acquired.AcquireAt.Equal(*created.AcquireAt) {
		t.Fatalf("claim = %s %s", claimed.EventType, claimed.Data)
	}
	if _, err := writeInBand(t, world, runID, worlds.EventTypeRateAcquired, "rate_b", worlds.DataRateAcquired{CreatedSlot: &slot}); !errors.Is(err, worlds.ErrEntityConflict) {
		t.Fatalf("second claim = %v", err)
	}
	other := uint64(1)
	if _, err := writeInBand(t, world, runID, worlds.EventTypeRateAcquired, "rate_c", worlds.DataRateAcquired{CreatedSlot: &other}); !errors.Is(err, worlds.ErrEntityConflict) {
		t.Fatalf("claim of another event = %v", err)
	}
}

// TestRateWritesAreRefused checks the rate limit writes refused before any
// key is touched.
func TestRateWritesAreRefused(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	runID := startRun(t, world, "")
	deadline := time.Now().Add(time.Hour)
	data, _ := worlds.MarshalEventData(worlds.EventTypeRateCreated, rateCreated("key", time.Second, deadline))
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRateCreated, CorrelationID: "rate", Data: data}}); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("out-of-band rate_created = %v", err)
	}
	if _, err := writeInBand(t, world, runID, worlds.EventTypeRateCreated, "rate", rateCreated("$reserved", time.Second, deadline)); !errors.Is(err, worlds.ErrRateLimitCallInvalid) {
		t.Fatalf("reserved key = %v", err)
	}
	reserved := rateCreated("$reserved", time.Second, deadline)
	reserved.AllowReservedKey = true
	committed, err := writeInBand(t, world, runID, worlds.EventTypeRateCreated, "rate_reserved", reserved)
	var fields map[string]any
	if err != nil || worlds.UnmarshalEventData(committed.EventType, committed.Data, &fields) != nil || fields["allowReservedKey"] != nil {
		t.Fatalf("allowed reserved key = %s err=%v, want a committed event without the opt-in", committed.Data, err)
	}
	invalid := rateCreated("key", time.Second, deadline)
	invalid.Limit = 0
	if _, err := writeInBand(t, world, runID, worlds.EventTypeRateCreated, "rate", invalid); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("limit 0 = %v", err)
	}
	if _, err := writeInBand(t, world, runID, worlds.EventTypeRateFailed, "rate", worlds.DataRateFailed{Reason: "max_wait"}); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("rate_failed = %v", err)
	}
	older := startRun(t, world, "")
	if _, err := world.pool.Exec(ctx, `UPDATE workflow_runs SET spec_version = $2 WHERE id = $1`, older, worlds.SpecVersion); err != nil {
		t.Fatal(err)
	}
	if _, err := writeInBand(t, world, older, worlds.EventTypeRateCreated, "rate", rateCreated("key", time.Second, deadline)); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("rate_created on a spec 9 run = %v", err)
	}
	if keys := count(t, world, `SELECT count(*) FROM workflow_rate_limits WHERE key = 'key'`); keys != 0 {
		t.Fatal("a refused write reserved a slot")
	}
}

// TestRateEventsInBatch decides a batch's rate limit writes in order, as
// single writes, and reserves nothing behind a refused outcome.
func TestRateEventsInBatch(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	runID := startRun(t, world, "")
	deadline := time.Now().Add(24 * time.Hour)
	result, err := batchInBand(t, world, runID,
		batchEvent(t, worlds.EventTypeRateCreated, "rate_a", rateCreated("key", time.Hour, deadline)),
		batchEvent(t, worlds.EventTypeRateCreated, "rate_b", rateCreated("key", time.Hour, deadline)),
	)
	if err != nil {
		t.Fatal(err)
	}
	if result.Results[0].Err != nil || result.Results[0].EventType != worlds.EventTypeRateAcquired || result.Results[1].Err != nil || result.Results[1].EventType != worlds.EventTypeRateCreated || result.Allocated != 2 {
		t.Fatalf("batch = %+v", result)
	}
	tat := rateTat(t, world, "key")
	// A refused outcome bars the rate limit write behind it.
	result, err = batchInBand(t, world, runID,
		batchEvent(t, worlds.EventTypeStepCompleted, "step_missing", worlds.DataStepResult{}),
		batchEvent(t, worlds.EventTypeRateCreated, "rate_c", rateCreated("key", time.Hour, deadline)),
	)
	if err != nil {
		t.Fatal(err)
	}
	if !errors.Is(result.Results[0].Err, worlds.ErrStepNotFound) || !errors.Is(result.Results[1].Err, worlds.ErrStepNotStartable) || result.Allocated != 0 {
		t.Fatalf("barred batch = %+v", result)
	}
	if got := rateTat(t, world, "key"); got != tat {
		t.Fatal("a barred write reserved a slot")
	}
}

// rateCreated returns a rate_created request on key of one call per period.
func rateCreated(key string, period time.Duration, deadline time.Time) worlds.DataRateCreated {
	return worlds.DataRateCreated{Key: key, Limit: 1, PeriodMs: uint64(period.Milliseconds()), ExpiresAt: deadline.UTC(), CreatorMessageID: "msg_creator"}
}

// rateTat returns key's stored tat in microseconds.
func rateTat(t *testing.T, world *World, key string) int64 {
	t.Helper()
	var tat int64
	if err := world.pool.QueryRow(context.Background(), `SELECT tat_us FROM workflow_rate_limits WHERE key = $1`, key).Scan(&tat); err != nil {
		t.Fatal(err)
	}
	return tat
}

// batchInBand appends events as an in-band batch.
func batchInBand(t *testing.T, world *World, runID worlds.RunID, events ...worlds.EventsCreateRequest) (worlds.EventBatchResult, error) {
	t.Helper()
	count := seqInBand(t, world, runID)
	return world.EventsCreateBatch(context.Background(), worlds.EventsCreateBatchParams{RunID: runID, InBand: true, ExpectedSeqInBand: count, Events: events})
}

// batchEvent returns an event of data to append in a batch.
func batchEvent(t *testing.T, eventType worlds.EventType, correlationID string, data any) worlds.EventsCreateRequest {
	t.Helper()
	encoded, err := worlds.MarshalEventData(eventType, data)
	if err != nil {
		t.Fatal(err)
	}
	return worlds.EventsCreateRequest{EventType: eventType, CorrelationID: correlationID, Data: encoded}
}
