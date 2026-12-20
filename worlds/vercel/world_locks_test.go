package vercelworld

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

func TestLocksTickSendsTheTickAndReadsItsAnswer(t *testing.T) {
	next := time.UnixMilli(1_700_000_005_000).UTC()
	var sent map[string]any
	world := newBackendWorld(t, func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodPost || request.URL.Path != "/v5/lock-ticks" {
			t.Errorf("tick sent to %s %s", request.Method, request.URL.Path)
		}
		body, _ := io.ReadAll(request.Body)
		if err := cborDecode.Unmarshal(body, &sent); err != nil {
			t.Error(err)
		}
		writeCBOR(writer, map[string]any{
			"lockHandoffs": []any{
				map[string]any{"runId": "wrun_b", "correlationId": "lock_b", "fencingToken": 2, "workflowName": "flow", "deploymentId": "dpl_1"},
				// Malformed handoffs are dropped.
				map[string]any{"correlationId": "lock_c", "fencingToken": 3},
				map[string]any{"runId": "wrun_d", "correlationId": "lock_d", "fencingToken": 0},
				map[string]any{"runId": "wrun_e", "correlationId": "lock_e", "fencingToken": 1.5},
				map[string]any{"runId": "wrun_f", "correlationId": "lock_f", "fencingToken": uint64(1 << 53)},
				"lock_g",
			},
			"next": map[string]any{"at": next.UnixMilli()},
		})
	})
	result, err := world.LocksTick(context.Background(), worlds.LocksTickInput{ID: "tick_1", DeploymentID: "dpl_1"})
	if err != nil {
		t.Fatal(err)
	}
	if sent["id"] != "tick_1" || sent["deploymentId"] != "dpl_1" {
		t.Fatalf("tick body = %v, want its id and deployment", sent)
	}
	want := []worlds.LockHandoff{{RunID: "wrun_b", CorrelationID: "lock_b", FencingToken: 2, WorkflowName: "flow", DeploymentID: "dpl_1"}}
	if !reflect.DeepEqual(result.LockHandoffs, want) {
		t.Fatalf("handoffs = %+v, want %+v", result.LockHandoffs, want)
	}
	// The next tick is the same tick, run again later.
	if result.Next == nil || result.Next.ID != "tick_1" || !result.Next.At.Equal(next) {
		t.Fatalf("next = %+v, want tick_1 at %s", result.Next, next)
	}
}

func TestLocksTickWithoutANextTime(t *testing.T) {
	for name, answer := range map[string]map[string]any{
		"no next":         {"lockHandoffs": []any{}},
		"a null time":     {"lockHandoffs": []any{}, "next": map[string]any{"at": nil}},
		"a negative time": {"lockHandoffs": []any{}, "next": map[string]any{"at": -1}},
	} {
		world := newBackendWorld(t, func(writer http.ResponseWriter, request *http.Request) {
			writeCBOR(writer, answer)
		})
		result, err := world.LocksTick(context.Background(), worlds.LocksTickInput{ID: "tick_1"})
		if err != nil || result.Next != nil || len(result.LockHandoffs) != 0 {
			t.Errorf("%s = %+v, %v, want no next tick", name, result, err)
		}
	}
}

func TestLocksTickRefusedIsInvalid(t *testing.T) {
	world := newBackendWorld(t, func(writer http.ResponseWriter, request *http.Request) {
		writeError(writer, http.StatusBadRequest, "validation-error", "invalid lock tick")
	})
	if _, err := world.LocksTick(context.Background(), worlds.LocksTickInput{ID: "tick_1"}); !errors.Is(err, worlds.ErrEventInvalid) {
		t.Fatalf("refused tick = %v, want ErrEventInvalid", err)
	}
}

func TestLocksTickRunsTheTickAWaitingCallWasNamed(t *testing.T) {
	all, _, backend := newWorlds(t, 1)
	a, b := newCallRun(t, all[0]), newCallRun(t, all[0])
	a.commit(t, lockCreated("db", time.Minute))
	waiting := b.commit(t, lockCreated("db", time.Minute))
	if waiting.LockTick == nil {
		t.Fatal("the waiting call was named no tick")
	}
	// The holder's lease has not run out, so nothing is handed on and the
	// tick runs again.
	result, err := all[0].LocksTick(context.Background(), worlds.LocksTickInput{ID: waiting.LockTick.ID, DeploymentID: "dpl_lock"})
	if err != nil || len(result.LockHandoffs) != 0 || result.Next == nil || result.Next.ID != waiting.LockTick.ID {
		t.Fatalf("tick = %+v, %v, want no handoff and the same tick next", result, err)
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if !reflect.DeepEqual(backend.ticks, []string{waiting.LockTick.ID}) {
		t.Fatalf("ticks run = %v", backend.ticks)
	}
}

func TestLockNotGrantedCarriesTheCallsRetry(t *testing.T) {
	retryAt := time.UnixMilli(1_700_000_002_000).UTC()
	world := newBackendWorld(t, func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		writer.Header().Set("Retry-After", "2")
		writer.WriteHeader(http.StatusTooEarly)
		_ = json.NewEncoder(writer).Encode(map[string]any{
			"error":        "lock-not-granted",
			"message":      "the call still waits",
			"details":      map[string]any{"retryAt": retryAt.Format(time.RFC3339Nano)},
			"lockHandoffs": []any{map[string]any{"runId": "wrun_b", "correlationId": "lock_b", "fencingToken": 2}},
			"lockTick":     map[string]any{"id": "tick_1", "at": retryAt.UnixMilli()},
		})
	})
	count := 3
	_, err := world.EventsCreate(context.Background(), worlds.EventsCreateInput{RunID: "wrun_1", Event: lockAcquired(t, "lock_a", worlds.EventResult{EventID: worlds.EventIDForSlot(2)}), Options: worlds.EventsCreateOptions{InBandCount: &count}})
	early, ok := errors.AsType[*worlds.TooEarlyError](err)
	if !ok {
		t.Fatalf("claim = %v, want a TooEarlyError", err)
	}
	want := &worlds.TooEarlyError{
		RetryAfter:   2 * time.Second,
		RetryAt:      &retryAt,
		LockTick:     &worlds.LockTickRef{ID: "tick_1", At: retryAt},
		LockHandoffs: []worlds.LockHandoff{{RunID: "wrun_b", CorrelationID: "lock_b", FencingToken: 2}},
	}
	if !reflect.DeepEqual(early, want) {
		t.Fatalf("too early = %+v, want %+v", early, want)
	}
}

func TestTooEarlyReadsTheLockFieldsOfALockRefusalOnly(t *testing.T) {
	// The tick may be in the details, and retryAt in epoch milliseconds.
	api := decodeAPIError(http.StatusTooEarly, "application/json", []byte(`{"error":"lock-not-granted","details":{"retryAt":1700000002000,"lockTick":{"id":"tick_1","at":1700000002000}}}`))
	early := tooEarly(api)
	at := time.UnixMilli(1_700_000_002_000).UTC()
	if early.RetryAt == nil || !early.RetryAt.Equal(at) || early.LockTick == nil || early.LockTick.ID != "tick_1" || early.LockHandoffs != nil {
		t.Fatalf("too early = %+v", early)
	}
	// Another 425 carries no lock fields, whatever its body holds.
	api = decodeAPIError(http.StatusTooEarly, "application/json", []byte(`{"error":"too-early","details":{"retryAt":1700000002000},"lockTick":{"id":"tick_1","at":1700000002000}}`))
	if early := tooEarly(api); early.RetryAt != nil || early.LockTick != nil {
		t.Fatalf("too early = %+v, want no lock fields", early)
	}
}
