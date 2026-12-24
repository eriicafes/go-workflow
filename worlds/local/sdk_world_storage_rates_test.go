package localworld

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// Ported from world-local's rate-limits.test.ts: a rate_created reserves
// its call's slot in the write and commits the decision in its place, and a
// rate_acquired is checked against the rate_created it names. The clock is
// synctest's, so it stands still between writes.

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > commits rate_acquired in place of a call whose slot is now
func TestSDKRateCreatedAcquiresANowSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		event := commitCall(t, w, runID, newRateCall(nil))
		data := decode[rateData](t, event.EventType, event.Data)
		if event.EventType != worlds.EventTypeRateAcquired || data.Key != "openai" || data.Limit != 1 || data.AcquireAt.After(event.CreatedAt) {
			t.Fatalf("committed %s %s at %s", event.EventType, event.Data, event.CreatedAt)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > commits rate_created with acquireAt for a call that has to wait
func TestSDKRateCreatedWaitsWithAcquireAt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		first := commitCall(t, w, runID, newRateCall(nil))
		second := commitCall(t, w, runID, newRateCall(nil))
		if second.EventType != worlds.EventTypeRateCreated {
			t.Fatalf("committed %s, want rate_created", second.EventType)
		}
		// One per minute: exactly one interval after the first slot.
		if gap := acquireAtOf(t, second).Sub(acquireAtOf(t, first)); gap != time.Minute {
			t.Fatalf("gap = %s, want 1m", gap)
		}
		// Kept, so the creating message arms the wait's timer.
		if data := decode[rateData](t, second.EventType, second.Data); data.CreatorMessageID != "msg_1" {
			t.Fatalf("creatorMessageId = %q", data.CreatorMessageID)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > commits rate_failed past the deadline, and reserves nothing
func TestSDKRateCreatedFailsPastItsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		commitCall(t, w, runID, newRateCall(nil))
		failed := commitCall(t, w, runID, newRateCall(map[string]any{"expiresAt": time.Now().Add(30 * time.Second)}))
		if failed.EventType != worlds.EventTypeRateFailed || decode[rateData](t, failed.EventType, failed.Data).Reason != "max_wait" {
			t.Fatalf("committed %s %s", failed.EventType, failed.Data)
		}
		// Nothing was reserved: the next call gets the slot the failed one
		// would have had.
		next := commitCall(t, w, runID, newRateCall(nil))
		if !acquireAtOf(t, next).Equal(acquireAtOf(t, failed)) {
			t.Fatalf("next slot %s, failed call's %s", acquireAtOf(t, next), acquireAtOf(t, failed))
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > caps a far-future deadline at 30 days, and records the capped one
func TestSDKRateCreatedCapsAFarDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		event := commitCall(t, w, runID, newRateCall(map[string]any{"expiresAt": time.Now().Add(100 * 365 * 24 * time.Hour)}))
		if expiresAt := decode[rateData](t, event.EventType, event.Data).ExpiresAt; !expiresAt.Equal(time.Now().Add(maxRateWait)) {
			t.Fatalf("expiresAt = %s, want 30 days from now", expiresAt)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > shares a key across runs
func TestSDKRateKeysAreSharedAcrossRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		a, b := newCallRun(t, w), newCallRun(t, w)
		if event := commitCall(t, w, a, newRateCall(nil)); event.EventType != worlds.EventTypeRateAcquired {
			t.Fatalf("a committed %s", event.EventType)
		}
		if event := commitCall(t, w, b, newRateCall(nil)); event.EventType != worlds.EventTypeRateCreated {
			t.Fatalf("b committed %s", event.EventType)
		}
		// Another key is not affected.
		if event := commitCall(t, w, b, newRateCall(map[string]any{"key": "anthropic"})); event.EventType != worlds.EventTypeRateAcquired {
			t.Fatalf("another key committed %s", event.EventType)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > records a call made early but granted late at its slot, not at its occurredAt
func TestSDKRateCreatedGrantedLateRecordsItsSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		call := map[string]any{"key": "late", "limit": 10, "periodMs": 1000}
		interval := 100 * time.Millisecond
		a, b := newCallRun(t, w), newCallRun(t, w)
		first := commitCall(t, w, a, newRateCall(call))
		// b's orchestrator makes its call a moment later, its occurredAt and
		// the event's createdAt, but the write reaches the World only once
		// the key's next slot has passed.
		occurredAt := time.Now().Add(time.Millisecond)
		time.Sleep(time.Until(acquireAtOf(t, first).Add(interval)))
		created := newRateCall(call)
		created.OccurredAt = occurredAt
		second := commitCall(t, w, b, created)
		if second.EventType != worlds.EventTypeRateAcquired {
			t.Fatalf("committed %s", second.EventType)
		}
		// Its slot is one interval after the first call's, not its createdAt.
		if gap := acquireAtOf(t, second).Sub(acquireAtOf(t, first)); gap < interval {
			t.Fatalf("gap = %s, want at least %s", gap, interval)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > accepts rate_acquired once, after acquireAt, for its own rate_created
func TestSDKRateAcquiredOnceAfterItsSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		commitCall(t, w, runID, newRateCall(nil))
		waiting := commitCall(t, w, runID, newRateCall(nil))
		acquired := rateAcquired(t, w, runID, waiting)

		_, err := writeCall(w, runID, acquired)
		if _, ok := errors.AsType[*worlds.TooEarlyError](err); !ok {
			t.Fatalf("early claim = %v, want a *TooEarlyError", err)
		}
		other := acquired
		other.CorrelationID = "rate_other"
		_, err = writeCall(w, runID, other)
		expectRefusal(t, err, worlds.ErrEntityConflict, "does not hold")
		_, err = writeCall(w, runID, withCallData(t, acquired, map[string]any{"createdSlot": 1}))
		expectRefusal(t, err, worlds.ErrEntityConflict, "does not hold")

		time.Sleep(time.Until(acquireAtOf(t, waiting)))
		done := commitCall(t, w, runID, acquired)
		data := decode[rateData](t, done.EventType, done.Data)
		// The recorded acquireAt, never one the request carried.
		if done.EventType != worlds.EventTypeRateAcquired || !data.AcquireAt.Equal(acquireAtOf(t, waiting)) || *data.CreatedSlot != slotOf(t, waiting) {
			t.Fatalf("committed %s %s", done.EventType, done.Data)
		}
		_, err = writeCall(w, runID, acquired)
		expectRefusal(t, err, worlds.ErrEntityConflict, "already acquired")
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > admits a burst at once on an idle key, then one per interval
func TestSDKRateCreatedAdmitsABurstThenOnePerInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		// 3 per minute with a full burst: three at once, then 20 s apart.
		call := map[string]any{"key": "bursty", "limit": 3, "burst": 3}
		var events []worlds.EventResult
		for range 4 {
			events = append(events, commitCall(t, w, runID, newRateCall(call)))
		}
		for index, want := range []worlds.EventType{worlds.EventTypeRateAcquired, worlds.EventTypeRateAcquired, worlds.EventTypeRateAcquired, worlds.EventTypeRateCreated} {
			if events[index].EventType != want {
				t.Fatalf("call %d committed %s, want %s", index, events[index].EventType, want)
			}
		}
		// Recorded, so a reservation made again allows the same burst.
		if burst := decode[rateData](t, events[0].EventType, events[0].Data).Burst; burst == nil || *burst != 3 {
			t.Fatalf("burst = %v", burst)
		}
		if gap := acquireAtOf(t, events[3]).Sub(acquireAtOf(t, events[0])); gap != 20*time.Second {
			t.Fatalf("gap = %s, want 20s", gap)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > admits a burst larger than the limit, and refuses one past a day
func TestSDKRateCreatedAdmitsABurstOverTheLimitUpToADay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		// 1 per minute, a burst of 5: five at once, then one per minute.
		for index := range 6 {
			event := commitCall(t, w, runID, newRateCall(map[string]any{"key": "saved", "burst": 5}))
			if want := index < 5; (event.EventType == worlds.EventTypeRateAcquired) != want {
				t.Fatalf("call %d committed %s", index, event.EventType)
			}
		}
		_, err := writeCall(w, runID, newRateCall(map[string]any{"burst": 0}))
		expectRefusal(t, err, worlds.ErrRateLimitCallInvalid, "burst must be a whole number")
		// 1 per minute saves up at most a day: a burst of 1 + 24 * 60.
		_, err = writeCall(w, runID, newRateCall(map[string]any{"burst": 1 + 24*60 + 1}))
		expectRefusal(t, err, worlds.ErrRateLimitCallInvalid, "more than 24 hours")
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > keeps the burst when it reserves a late wake again
func TestSDKRateAcquiredLateKeepsTheBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		// 2 per minute with a burst of 2: two at once, then 30 s apart.
		call := map[string]any{"key": "bursty-late", "limit": 2, "burst": 2}
		commitCall(t, w, runID, newRateCall(call))
		commitCall(t, w, runID, newRateCall(call))
		waiting := commitCall(t, w, runID, newRateCall(call))
		time.Sleep(time.Until(acquireAtOf(t, waiting).Add(rateGrace(time.Minute, 0) + time.Millisecond)))
		late := commitCall(t, w, runID, rateAcquired(t, w, runID, waiting))
		if data := decode[rateData](t, late.EventType, late.Data); data.Burst == nil || *data.Burst != 2 || data.LateWakes != 1 {
			t.Fatalf("committed %s", late.Data)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > reserves a call again when it wakes past its grace window
func TestSDKRateAcquiredPastItsGraceIsReservedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		commitCall(t, w, runID, newRateCall(nil))
		waiting := commitCall(t, w, runID, newRateCall(nil))
		acquired := rateAcquired(t, w, runID, waiting)

		// Overslept, and meanwhile a third call took the key's next slot.
		time.Sleep(time.Until(acquireAtOf(t, waiting).Add(rateGrace(time.Minute, 0) + time.Millisecond)))
		third := commitCall(t, w, runID, newRateCall(nil))
		if third.EventType != worlds.EventTypeRateCreated {
			t.Fatalf("third committed %s", third.EventType)
		}
		late := commitCall(t, w, runID, acquired)
		if late.EventType != worlds.EventTypeRateCreated || correlationOf(t, w, runID, late) != acquired.CorrelationID {
			t.Fatalf("late claim committed %s", late.EventType)
		}
		// Behind the third call, not next to it.
		if !acquireAtOf(t, late).Equal(acquireAtOf(t, third).Add(time.Minute)) {
			t.Fatalf("slot %s, third call's %s", acquireAtOf(t, late), acquireAtOf(t, third))
		}
		// The old rate_created is settled; the new one is the call's.
		_, err := writeCall(w, runID, acquired)
		expectRefusal(t, err, worlds.ErrEntityConflict, "already acquired")
		if data := decode[rateData](t, late.EventType, late.Data); data.LateWakes != 1 {
			t.Fatalf("lateWakes = %d, want 1", data.LateWakes)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > lets a call late on every wake through at its largest grace
func TestSDKRateAcquiredLateOnEveryWakeGoesAheadAtItsLargestGrace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID, waiting := lateTwice(t, w, time.Now().Add(time.Hour))
		slot := acquireAtOf(t, waiting)
		time.Sleep(time.Until(slot.Add(rateGrace(time.Minute, 2) + time.Millisecond)))
		through := commitCall(t, w, runID, rateAcquired(t, w, runID, waiting))
		if through.EventType != worlds.EventTypeRateAcquired || !acquireAtOf(t, through).Equal(slot) {
			t.Fatalf("committed %s %s", through.EventType, through.Data)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > reserves it again past the ceiling, keeping the count at its largest
func TestSDKRateAcquiredPastTheCeilingIsReservedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID, waiting := lateTwice(t, w, time.Now().Add(time.Hour))
		time.Sleep(time.Until(acquireAtOf(t, waiting).Add(rateLateAdmitMax(time.Minute) + time.Millisecond)))
		// Another call takes the key's slot, so the call waits behind it.
		commitCall(t, w, runID, newRateCall(nil))
		again := commitCall(t, w, runID, rateAcquired(t, w, runID, waiting))
		if again.EventType != worlds.EventTypeRateCreated || decode[rateData](t, again.EventType, again.Data).LateWakes != 2 {
			t.Fatalf("committed %s %s", again.EventType, again.Data)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > fails a late admission past the call deadline
func TestSDKRateAcquiredLateFailsPastItsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		// The two reservations made again put its slot about 300 s out; the
		// third wake is 24 s after that. A deadline in between lets it be
		// reserved, but not go ahead.
		runID, waiting := lateTwice(t, w, time.Now().Add(310*time.Second))
		slot := acquireAtOf(t, waiting)
		if expiresAt := decode[rateData](t, waiting.EventType, waiting.Data).ExpiresAt; slot.After(expiresAt) {
			t.Fatalf("slot %s after the deadline %s", slot, expiresAt)
		}
		time.Sleep(time.Until(slot.Add(rateGrace(time.Minute, 2) + time.Millisecond)))
		if failed := commitCall(t, w, runID, rateAcquired(t, w, runID, waiting)); failed.EventType != worlds.EventTypeRateFailed {
			t.Fatalf("committed %s", failed.EventType)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > refuses rate events it may not decide
func TestSDKRateEventsTheWorldMayNotDecide(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		older := newCallRun(t, w)
		setSpecVersion(t, w, older, worlds.SpecVersion)
		_, err := writeCall(w, older, newRateCall(nil))
		expectRefusal(t, err, worlds.ErrEventInvalid, "spec version")

		runID := newCallRun(t, w)
		_, err = w.EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: runID, Event: newRateCall(nil)})
		expectRefusal(t, err, worlds.ErrEventInvalid, "(in-band)")
		_, err = writeCall(w, runID, worlds.EventsCreateRequest{EventType: worlds.EventTypeRateFailed, CorrelationID: "rate_x", Data: jsonData(worlds.EventTypeRateFailed, `{}`)})
		expectRefusal(t, err, worlds.ErrEventInvalid, "only by the World")
		_, err = writeCall(w, runID, newRateCall(map[string]any{"key": ""}))
		expectRefusal(t, err, worlds.ErrRateLimitCallInvalid, "non-empty")
		// None of those reserved anything.
		if event := commitCall(t, w, runID, newRateCall(nil)); event.EventType != worlds.EventTypeRateAcquired {
			t.Fatalf("committed %s", event.EventType)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > reserves nothing for a finished run
func TestSDKRateCreatedReservesNothingForAFinishedRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		complete(t, w, runID)
		_, err := writeCall(w, runID, newRateCall(nil))
		expectRefusal(t, err, worlds.ErrEntityConflict, "terminal state")
		other := newCallRun(t, w)
		if event := commitCall(t, w, other, newRateCall(nil)); event.EventType != worlds.EventTypeRateAcquired {
			t.Fatalf("committed %s", event.EventType)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > refuses a second rate_created for a call, reserving nothing
func TestSDKRateCreatedTwiceReservesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		call := newRateCall(nil)
		first := commitCall(t, w, runID, call)
		_, err := writeCall(w, runID, call)
		expectRefusal(t, err, worlds.ErrEntityConflict, "already exists")
		// The key's next slot is one interval after the first call's, not
		// two.
		next := commitCall(t, w, runID, newRateCall(nil))
		if gap := acquireAtOf(t, next).Sub(acquireAtOf(t, first)); gap != time.Minute {
			t.Fatalf("gap = %s, want 1m", gap)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > refuses a late rate_acquired on a cancelled run, reserving nothing
func TestSDKRateAcquiredOnACancelledRunReservesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		commitCall(t, w, runID, newRateCall(nil))
		waiting := commitCall(t, w, runID, newRateCall(nil))
		slot := acquireAtOf(t, waiting)
		// Cancelled out of band, so the in-band fence does not stop the
		// wake.
		if _, err := w.EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCancelled}}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Until(slot.Add(rateGrace(time.Minute, 0) + time.Millisecond)))
		_, err := writeCall(w, runID, rateAcquired(t, w, runID, waiting))
		expectRefusal(t, err, worlds.ErrEntityConflict, "terminal state")
		// Another run gets the slot right after the cancelled call's, which
		// it still holds, not one more interval later.
		other := newCallRun(t, w)
		if next := commitCall(t, w, other, newRateCall(nil)); !acquireAtOf(t, next).Equal(slot.Add(time.Minute)) {
			t.Fatalf("slot %s, want %s", acquireAtOf(t, next), slot.Add(time.Minute))
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > refuses a reserved $ key unless the call opts in
func TestSDKRateCreatedRefusesAReservedKeyUnlessAllowed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		_, err := writeCall(w, runID, newRateCall(map[string]any{"key": "$sdk.internal"}))
		expectRefusal(t, err, worlds.ErrRateLimitCallInvalid, "reserved prefix")
		allowed := commitCall(t, w, runID, newRateCall(map[string]any{"key": "$sdk.internal", "allowReservedKey": true}))
		if allowed.EventType != worlds.EventTypeRateAcquired || strings.Contains(string(allowed.Data), "allowReservedKey") {
			t.Fatalf("committed %s %s", allowed.EventType, allowed.Data)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > one key used with different settings > a new limit applies after the slots already reserved at the old one
func TestSDKRateKeyUsedWithANewLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		// The old deployment: one per minute. Two calls hold the next minute.
		a := commitCall(t, w, runID, newRateCall(map[string]any{"key": "changed"}))
		b := commitCall(t, w, runID, newRateCall(map[string]any{"key": "changed"}))
		if gap := acquireAtOf(t, b).Sub(acquireAtOf(t, a)); gap != time.Minute {
			t.Fatalf("gap = %s", gap)
		}
		// The new deployment raises it to one per second. Its first call
		// still waits behind the old call's interval; after that, one per
		// second.
		c := commitCall(t, w, runID, newRateCall(map[string]any{"key": "changed", "limit": 60}))
		d := commitCall(t, w, runID, newRateCall(map[string]any{"key": "changed", "limit": 60}))
		if acquireAtOf(t, c).Sub(acquireAtOf(t, a)) != 2*time.Minute || acquireAtOf(t, d).Sub(acquireAtOf(t, c)) != time.Second {
			t.Fatalf("slots %s %s %s", acquireAtOf(t, a), acquireAtOf(t, c), acquireAtOf(t, d))
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > one key used with different settings > a call with a longer interval holds the key for every call after it
func TestSDKRateKeyHeldByACallWithALongerInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		// Two call sites share a key: one at 60 per minute, one at 1 per day.
		fast := map[string]any{"key": "shared", "limit": 60, "periodMs": 60_000}
		daily := map[string]any{"key": "shared", "limit": 1, "periodMs": 24 * 60 * 60_000}
		x := commitCall(t, w, runID, newRateCall(fast))
		// The daily call only waits out the fast call's 1-second interval...
		y := commitCall(t, w, runID, newRateCall(daily))
		if gap := acquireAtOf(t, y).Sub(acquireAtOf(t, x)); gap != time.Second {
			t.Fatalf("gap = %s, want 1s", gap)
		}
		// ...but takes a whole day of the key: the next fast call waits a day.
		z := commitCall(t, w, runID, newRateCall(merge(fast, map[string]any{"expiresAt": time.Now().Add(48 * time.Hour)})))
		if gap := acquireAtOf(t, z).Sub(acquireAtOf(t, y)); gap != 24*time.Hour {
			t.Fatalf("gap = %s, want 24h", gap)
		}
		// With a deadline before that, it fails instead, reserving nothing.
		impatient := commitCall(t, w, runID, newRateCall(merge(fast, map[string]any{"expiresAt": time.Now().Add(time.Minute)})))
		if impatient.EventType != worlds.EventTypeRateFailed {
			t.Fatalf("committed %s", impatient.EventType)
		}
	})
}

// SDK: packages/world-local/src/storage/rate-limits.test.ts > rate limits on the Local World > one key used with different settings > a bursting call can go ahead of calls already waiting without one
func TestSDKRateKeyLetsABurstingCallGoAhead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := callWorld(t)
		runID := newCallRun(t, w)
		plain := map[string]any{"key": "mixed", "limit": 10, "periodMs": 1000}
		// Five calls without a burst: one now, four waiting 100 ms apart.
		var queued []worlds.EventResult
		for range 5 {
			queued = append(queued, commitCall(t, w, runID, newRateCall(plain)))
		}
		if queued[4].EventType != worlds.EventTypeRateCreated {
			t.Fatalf("fifth call committed %s", queued[4].EventType)
		}
		// A call with a burst of 10 on the same key goes ahead at once.
		bursting := commitCall(t, w, runID, newRateCall(merge(plain, map[string]any{"burst": 10})))
		if bursting.EventType != worlds.EventTypeRateAcquired || !acquireAtOf(t, bursting).Before(acquireAtOf(t, queued[4])) {
			t.Fatalf("committed %s %s", bursting.EventType, bursting.Data)
		}
	})
}

// maxRateWait is the longest a rate limit call may wait for its slot: the
// World rules cap a later deadline to this long after they decide the call.
const maxRateWait = 30 * 24 * time.Hour

// rateGrace is how late a rate limit call of period may wake and still go
// ahead, as the World rules allow: a tenth of the period, between 5 seconds
// and a minute, doubled for each of its first two late wakes.
func rateGrace(period time.Duration, lateWakes uint32) time.Duration {
	first := min(max(5*time.Second, period/10), time.Minute)
	return first << min(lateWakes, 2)
}

// rateLateAdmitMax is the latest past its slot a call of period that woke
// late at the largest grace is still let through.
func rateLateAdmitMax(period time.Duration) time.Duration {
	return rateGrace(period, 2) + period
}
