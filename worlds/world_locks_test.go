package worlds_test

import (
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// SDK: packages/world/src/lock-ticks.test.ts > lock tick grid > rounds up to the 5 s grid
func TestSDKLockTickGridTimeRoundsUpToTheGrid(t *testing.T) {
	if worlds.LockTickGrid != 5*time.Second {
		t.Fatalf("LockTickGrid = %v, want 5s", worlds.LockTickGrid)
	}
	for _, test := range []struct{ at, want time.Duration }{
		{0, 0},
		{time.Millisecond, 5 * time.Second},
		{4_999 * time.Millisecond, 5 * time.Second},
		{-time.Millisecond, 0},
		{time.Microsecond, 5 * time.Second},
	} {
		if got := worlds.LockTickGridTime(lockTickT.Add(test.at)); !got.Equal(lockTickT.Add(test.want)) {
			t.Errorf("LockTickGridTime(T%+v) = %v, want T%+v", test.at, got, test.want)
		}
	}
}

// SDK: packages/world/src/lock-ticks.test.ts > lock tick grid > re-arms at the World’s next time when it is ahead of the clock
func TestSDKLockTickRearmAtTakesTheWorldsNextTimeAheadOfTheClock(t *testing.T) {
	if got := worlds.LockTickRearmAt(lockTickT.Add(20*time.Second), lockTickT); !got.Equal(lockTickT.Add(20 * time.Second)) {
		t.Fatalf("rearm = %v, want T+20s", got)
	}
	if got := worlds.LockTickRearmAt(lockTickT.Add(20*time.Second+time.Millisecond), lockTickT); !got.Equal(lockTickT.Add(25 * time.Second)) {
		t.Fatalf("rearm = %v, want T+25s", got)
	}
}

// SDK: packages/world/src/lock-ticks.test.ts > lock tick grid > re-arms past the clock, never at the running tick’s own point
func TestSDKLockTickRearmAtGoesPastTheClockNeverAtTheRunningTicksPoint(t *testing.T) {
	// Delivered a little before its own point T by this clock.
	if got := worlds.LockTickRearmAt(lockTickT, lockTickT.Add(-5*time.Millisecond)); !got.Equal(lockTickT.Add(5 * time.Second)) {
		t.Fatalf("early rearm = %v, want T+5s", got)
	}
	// A rerun after the next tick was coalesced into the delivery: past it.
	if got := worlds.LockTickRearmAt(lockTickT.Add(5*time.Second), lockTickT.Add(5200*time.Millisecond)); !got.Equal(lockTickT.Add(10 * time.Second)) {
		t.Fatalf("coalesced rearm = %v, want T+10s", got)
	}
	// Always at least the margin ahead.
	for _, offset := range []time.Duration{0, time.Millisecond, 3_999 * time.Millisecond, 4_000 * time.Millisecond, 4_999 * time.Millisecond} {
		now := lockTickT.Add(offset)
		got := worlds.LockTickRearmAt(time.UnixMilli(0), now)
		if got.Before(now.Add(worlds.LockTickRearmMargin)) || got.UnixMilli()%worlds.LockTickGrid.Milliseconds() != 0 {
			t.Errorf("LockTickRearmAt(0, T+%v) = %v, want a grid point past the margin", offset, got)
		}
	}
}

// SDK: packages/world/src/lock-ticks.test.ts > lock tick refs > accepts the safe id characters only
func TestSDKIsLockTickIDAcceptsTheSafeCharactersOnly(t *testing.T) {
	if !worlds.IsLockTickID("lt:p_1-2:AB") {
		t.Fatal("IsLockTickID(lt:p_1-2:AB) = false, want true")
	}
	for _, bad := range []string{"", "a b", "a/b", "a.b", strings.Repeat("x", 257)} {
		if worlds.IsLockTickID(bad) {
			t.Errorf("IsLockTickID(%q) = true, want false", bad)
		}
	}
}

// SDK: packages/world/src/lock-ticks.test.ts > lock tick refs > decodes a well-formed tick and drops anything else
func TestSDKDecodeLockTickRefDecodesAWellFormedTickAndDropsAnythingElse(t *testing.T) {
	got := worlds.DecodeLockTickRef([]byte(`{"id":"lt:1","at":1900000000000,"extra":1}`))
	if got == nil || got.ID != "lt:1" || !got.At.Equal(lockTickT) {
		t.Fatalf("DecodeLockTickRef = %+v, want lt:1 at T", got)
	}
	for _, bad := range []string{
		``,
		`null`,
		`"lt:1"`,
		`{"id":"lt:1"}`,
		`{"at":1900000000000}`,
		`{"id":"lt 1","at":1900000000000}`,
		`{"id":"lt:1","at":"2026-01-01"}`,
		`{"id":"lt:1","at":null}`,
		`{"id":"lt:1","at":-1}`,
	} {
		if got := worlds.DecodeLockTickRef([]byte(bad)); got != nil {
			t.Errorf("DecodeLockTickRef(%s) = %+v, want nil", bad, got)
		}
	}
}

// SDK: packages/world/src/lock-ticks.test.ts > lock tick queue > keys a tick by its id and grid point
func TestSDKLockTickMessageKeysKeyATickByItsIDAndGridPoint(t *testing.T) {
	idempotencyKey, concurrencyKey := worlds.LockTickMessageKeys("lt:1", lockTickT)
	if idempotencyKey != "lock-tick:lt:1:1900000000000" || concurrencyKey != "lock-tick:lt:1" {
		t.Fatalf("keys = %q, %q, want the tick's id and grid point", idempotencyKey, concurrencyKey)
	}
	if got := worlds.LockTickConcurrencyKey("lt:1"); got != concurrencyKey {
		t.Fatalf("LockTickConcurrencyKey = %q, want %q", got, concurrencyKey)
	}
}

// lockTickT is a point of the tick grid.
var lockTickT = lockAt(1_900_000_000_000)
