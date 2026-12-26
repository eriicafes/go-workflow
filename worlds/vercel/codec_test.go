package vercelworld

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

func TestStepStartedNamesTheInstance(t *testing.T) {
	data, _ := worlds.MarshalEventData(worlds.EventTypeStepStarted, worlds.DataStepStarted{StepName: "step", Attempt: 1})
	meta, _, err := encodeEvent(worlds.EventsCreateRequest{EventType: worlds.EventTypeStepStarted, CorrelationID: "step_1", Data: data})
	if err != nil {
		t.Fatal(err)
	}
	if id, _ := meta["computeInstanceId"].(string); !strings.HasPrefix(id, "cinst_") || id != computeInstanceID() {
		t.Fatalf("step_started instance = %v, want this process's", meta["computeInstanceId"])
	}
	if meta["stepName"] != "step" || meta["attempt"] != 1 {
		t.Fatalf("step_started meta = %v", meta)
	}
}

func TestHookEventsCarryTheirToken(t *testing.T) {
	data, _ := worlds.MarshalEventData(worlds.EventTypeHookDisposed, worlds.DataHookDisposed{Token: "tok"})
	meta, _, err := encodeEvent(worlds.EventsCreateRequest{EventType: worlds.EventTypeHookDisposed, CorrelationID: "hook_1", Data: data})
	if err != nil || meta["hookToken"] != "tok" {
		t.Fatalf("hook_disposed meta = %v, %v, want its token as hookToken", meta, err)
	}
	// A payload names the token it was sent to the same way.
	received, _ := worlds.MarshalEventData(worlds.EventTypeHookReceived, worlds.DataHookReceived{Payload: []byte(`"x"`), Token: "tok"})
	meta, _, err = encodeEvent(worlds.EventsCreateRequest{EventType: worlds.EventTypeHookReceived, CorrelationID: "hook_1", Data: received})
	if err != nil || meta["hookToken"] != "tok" {
		t.Fatalf("hook_received meta = %v, %v, want its token as hookToken", meta, err)
	}
	back, err := eventData(wireEvent{EventType: string(worlds.EventTypeHookReceived), Data: map[string]any{"token": "tok", "payload": []byte(`"x"`)}})
	var payload worlds.DataHookReceived
	if err != nil || worlds.UnmarshalEventData(worlds.EventTypeHookReceived, back, &payload) != nil || payload.Token != "tok" {
		t.Fatalf("stored hook_received = %s, %v", back, err)
	}
	// One written without data names none.
	meta, _, err = encodeEvent(worlds.EventsCreateRequest{EventType: worlds.EventTypeHookDisposed, CorrelationID: "hook_1"})
	if _, named := meta["hookToken"]; err != nil || named {
		t.Fatalf("hook_disposed without data = %v, %v", meta, err)
	}
	// The backend returns the token it stored as the event's.
	stored, err := eventData(wireEvent{EventType: string(worlds.EventTypeHookDisposed), Data: map[string]any{"token": "tok"}})
	var disposed worlds.DataHookDisposed
	if err != nil || worlds.UnmarshalEventData(worlds.EventTypeHookDisposed, stored, &disposed) != nil || disposed.Token != "tok" {
		t.Fatalf("stored hook_disposed = %s, %v", stored, err)
	}
}

func TestStepResultCarriesItsLatencies(t *testing.T) {
	ttfs, stso := int64(12), int64(3)
	data, _ := worlds.MarshalEventData(worlds.EventTypeStepCompleted, worlds.DataStepResult{StepName: "step", Attempt: 1, TTFS: &ttfs, STSO: &stso, StepCount: 2, EventCount: 9, Optimizations: []string{"preclaimedStart"}})
	meta, _, err := encodeEvent(worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCompleted, CorrelationID: "step_1", Data: data})
	if err != nil {
		t.Fatal(err)
	}
	if meta["ttfs"] != ttfs || meta["stso"] != stso || meta["stepCount"] != 2 || meta["eventCount"] != 9 || len(meta["optimizations"].([]string)) != 1 {
		t.Fatalf("step_completed meta = %v, want its latencies", meta)
	}
	// They are read back from an event that carries them.
	stored, err := eventData(wireEvent{EventType: string(worlds.EventTypeStepCompleted), Data: map[string]any{"stepName": "step", "ttfs": uint64(12), "stso": 3.0, "stepCount": uint64(2), "eventCount": uint64(9), "optimizations": []any{"preclaimedStart"}}})
	var back worlds.DataStepResult
	if err != nil || worlds.UnmarshalEventData(worlds.EventTypeStepCompleted, stored, &back) != nil || back.TTFS == nil || *back.TTFS != ttfs || back.STSO == nil || *back.STSO != stso || back.StepCount != 2 || back.EventCount != 9 || len(back.Optimizations) != 1 || back.RSFS != nil {
		t.Fatalf("stored step_completed = %s, %v", stored, err)
	}
	// Measurements made under no optimization name an empty list, as the
	// SDK's do.
	none, _ := worlds.MarshalEventData(worlds.EventTypeStepCompleted, worlds.DataStepResult{StepName: "step", Attempt: 1, TTFS: &ttfs, Optimizations: []string{}})
	meta, _, _ = encodeEvent(worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCompleted, CorrelationID: "step_1", Data: none})
	if optimizations, ok := meta["optimizations"].([]string); !ok || len(optimizations) != 0 {
		t.Fatalf("step_completed meta = %v, want an empty optimizations list", meta)
	}
	// One without them names none.
	plain, _ := worlds.MarshalEventData(worlds.EventTypeStepCompleted, worlds.DataStepResult{StepName: "step", Attempt: 1})
	meta, _, _ = encodeEvent(worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCompleted, CorrelationID: "step_1", Data: plain})
	for _, key := range []string{"ttfs", "stso", "rsfs", "stepCount", "eventCount", "finalSchedulingReplay", "optimizations"} {
		if _, set := meta[key]; set {
			t.Errorf("step_completed without latencies has %s", key)
		}
	}
}

func TestRunCancelledCarriesItsReason(t *testing.T) {
	data, err := worlds.EncodeRunCancelled("superseded")
	if err != nil {
		t.Fatal(err)
	}
	meta, _, err := encodeEvent(worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCancelled, Data: data})
	if err != nil || meta["cancelReason"] != "superseded" {
		t.Fatalf("run_cancelled meta = %v, %v, want its reason", meta, err)
	}
	stored, err := eventData(wireEvent{EventType: string(worlds.EventTypeRunCancelled), Data: map[string]any{"cancelReason": "superseded"}})
	if err != nil || worlds.RunCancelReason(stored) != "superseded" {
		t.Fatalf("stored run_cancelled = %s, %v", stored, err)
	}
	// A cancellation without a reason has no data either way.
	meta, _, _ = encodeEvent(worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCancelled})
	stored, _ = eventData(wireEvent{EventType: string(worlds.EventTypeRunCancelled), Data: map[string]any{}})
	if _, set := meta["cancelReason"]; set || stored != nil {
		t.Fatalf("run_cancelled without a reason = %v, %s", meta, stored)
	}
}

func TestRateAndLockEventsCarryTheirMeta(t *testing.T) {
	burst := uint64(3)
	slot := uint64(4)
	expires := time.UnixMilli(1_700_000_000_000).UTC()
	for _, test := range []struct {
		event worlds.EventType
		data  any
		want  map[string]any
		none  []string
	}{
		{worlds.EventTypeRateCreated, worlds.DataRateCreated{Key: "api", Limit: 2, PeriodMs: 1000, Burst: &burst, AllowReservedKey: true, ExpiresAt: expires, CreatorMessageID: "msg_1"},
			map[string]any{"rateKey": "api", "rateLimit": uint64(2), "ratePeriodMs": uint64(1000), "rateBurst": uint64(3), "rateAllowReservedKey": true, "rateExpiresAt": expires, "creatorMessageId": "msg_1"}, nil},
		{worlds.EventTypeRateCreated, worlds.DataRateCreated{Key: "api", Limit: 2, PeriodMs: 1000},
			map[string]any{"rateKey": "api"}, []string{"rateBurst", "rateAllowReservedKey", "rateExpiresAt"}},
		{worlds.EventTypeRateAcquired, worlds.DataRateAcquired{CreatedSlot: &slot},
			map[string]any{"rateCreatedSlot": uint64(4)}, nil},
		{worlds.EventTypeLockCreated, worlds.DataLockCreated{Key: "db", Concurrency: 1, LeaseTTLMs: 60_000, LockTicks: true, AllowReservedKey: true, CreatorMessageID: "msg_1"},
			map[string]any{"lockKey": "db", "lockConcurrency": uint64(1), "lockLeaseTtlMs": uint64(60_000), "lockTicks": true, "lockAllowReservedKey": true, "creatorMessageId": "msg_1"}, nil},
		{worlds.EventTypeLockAcquired, worlds.DataLockAcquired{CreatedSlot: &slot, LockTicks: true},
			map[string]any{"lockCreatedSlot": uint64(4), "lockTicks": true}, nil},
		// A claim names no ticks without the call it claims for.
		{worlds.EventTypeLockAcquired, worlds.DataLockAcquired{LockTicks: true},
			map[string]any{}, []string{"lockCreatedSlot", "lockTicks"}},
		{worlds.EventTypeLockReleased, worlds.DataLockReleased{FencingToken: 2, AcquiredSlot: &slot},
			map[string]any{"lockFencingToken": uint64(2), "lockAcquiredSlot": uint64(4)}, nil},
	} {
		data, _ := worlds.MarshalEventData(test.event, test.data)
		meta, _, err := encodeEvent(worlds.EventsCreateRequest{EventType: test.event, CorrelationID: "call_1", Data: data})
		if err != nil {
			t.Fatalf("%s: %v", test.event, err)
		}
		for key, want := range test.want {
			if got := meta[key]; !reflect.DeepEqual(normalizeMeta(got), normalizeMeta(want)) {
				t.Errorf("%s %s = %#v, want %#v", test.event, key, got, want)
			}
		}
		for _, key := range test.none {
			if _, sent := meta[key]; sent {
				t.Errorf("%s sends %s: %v", test.event, key, meta)
			}
		}
	}
}

func TestDecidedRateAndLockEventsReadTheirTimes(t *testing.T) {
	at := time.UnixMilli(1_700_000_000_123).UTC()
	stored, err := eventData(wireEvent{EventType: string(worlds.EventTypeLockAcquired), Data: map[string]any{"key": "db", "concurrency": uint64(1), "leaseTtlMs": uint64(60_000), "fencingToken": uint64(2), "heldAt": at, "leaseExpiresAt": at.Format(time.RFC3339Nano)}})
	var held worlds.DataLockAcquired
	if err != nil || worlds.UnmarshalEventData(worlds.EventTypeLockAcquired, stored, &held) != nil {
		t.Fatalf("stored lock_acquired = %s, %v", stored, err)
	}
	if *held.Key != "db" || *held.FencingToken != 2 || !held.HeldAt.Equal(at) || !held.LeaseExpiresAt.Equal(at) {
		t.Fatalf("lock_acquired = %+v", held)
	}
	stored, err = eventData(wireEvent{EventType: string(worlds.EventTypeRateCreated), Data: map[string]any{"key": "api", "limit": uint64(1), "periodMs": uint64(1000), "expiresAt": float64(at.UnixMilli()), "acquireAt": at}})
	var waiting worlds.DataRateCreated
	if err != nil || worlds.UnmarshalEventData(worlds.EventTypeRateCreated, stored, &waiting) != nil {
		t.Fatalf("stored rate_created = %s, %v", stored, err)
	}
	if waiting.Key != "api" || !waiting.ExpiresAt.Equal(at) || waiting.AcquireAt == nil || !waiting.AcquireAt.Equal(at) {
		t.Fatalf("rate_created = %+v", waiting)
	}
	// An event without data has none.
	if stored, err := eventData(wireEvent{EventType: string(worlds.EventTypeLockFailed)}); err != nil || stored != nil {
		t.Fatalf("lock_failed without data = %s, %v", stored, err)
	}
}

func TestConsumedThroughIsSentAndRead(t *testing.T) {
	through := uint64(7)
	meta, _, err := encodeEvent(worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCancelled, ConsumedThrough: &through})
	if err != nil || meta["consumedThrough"] != through {
		t.Fatalf("meta = %v, %v, want consumedThrough 7", meta, err)
	}
	if meta, _, _ := encodeEvent(worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCancelled}); meta["consumedThrough"] != nil {
		t.Fatalf("meta = %v, want no consumedThrough", meta)
	}
	for name, value := range map[string]map[string]any{
		"at the top level":   {"consumedThrough": uint64(7)},
		"in the event data":  {"eventData": map[string]any{"consumedThrough": uint64(7)}},
		"top level and data": {"consumedThrough": uint64(7), "eventData": map[string]any{"consumedThrough": uint64(1)}},
	} {
		wire := wireEventFromMap(value)
		if wire.ConsumedThrough == nil || *wire.ConsumedThrough != 7 {
			t.Errorf("%s: consumedThrough = %v, want 7", name, wire.ConsumedThrough)
		}
	}
	if wire := wireEventFromMap(map[string]any{"consumedThrough": int64(-1)}); wire.ConsumedThrough != nil {
		t.Errorf("negative consumedThrough = %d, want none", *wire.ConsumedThrough)
	}
}

// normalizeMeta returns a meta value with its integers as uint64, so meta
// built from different integer types compares equal.
func normalizeMeta(value any) any {
	switch value := value.(type) {
	case int:
		return uint64(value)
	case int64:
		return uint64(value)
	case time.Time:
		return value.UTC()
	}
	return value
}
