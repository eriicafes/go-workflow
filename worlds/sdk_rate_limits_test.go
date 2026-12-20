package worlds_test

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// SDK: packages/world/src/rate-limits.test.ts > validateRateLimitCall > accepts a well-formed call
func TestSDKValidateRateLimitCallAcceptsAWellFormedCall(t *testing.T) {
	ok := worlds.RateLimitCall{Key: "openai", Limit: 10, Period: time.Second}
	if err := worlds.ValidateRateLimitCall(ok); err != nil {
		t.Fatalf("ValidateRateLimitCall(%+v) = %v, want nil", ok, err)
	}
	ok.Period = worlds.MaxRatePeriod
	if err := worlds.ValidateRateLimitCall(ok); err != nil {
		t.Fatalf("ValidateRateLimitCall(%+v) = %v, want nil", ok, err)
	}
}

// SDK: packages/world/src/rate-limits.test.ts > validateRateLimitCall > refuses %o
func TestSDKValidateRateLimitCallRefusesABadField(t *testing.T) {
	for _, test := range []struct {
		change  func(*worlds.RateLimitCall)
		message string
	}{
		{func(c *worlds.RateLimitCall) { c.Key = "" }, "non-empty"},
		{func(c *worlds.RateLimitCall) { c.Key = strings.Repeat("x", 513) }, "513 bytes"},
		// Counted in UTF-8 bytes, not characters.
		{func(c *worlds.RateLimitCall) { c.Key = strings.Repeat("€", 171) }, "513 bytes"},
		// A lone surrogate would be U+FFFD, so two such keys are one.
		{func(c *worlds.RateLimitCall) { c.Key = "x\xed\xa0\x80y" }, "well-formed"},
		{func(c *worlds.RateLimitCall) { c.Key = "a😀"[:2] }, "well-formed"},
		{func(c *worlds.RateLimitCall) { c.Limit = 0 }, "positive integer, got 0"},
		{func(c *worlds.RateLimitCall) { c.Limit = 1 << 53 }, "positive integer, got 9007199254740992"},
		{func(c *worlds.RateLimitCall) { c.Period = 0 }, "positive whole number"},
		{func(c *worlds.RateLimitCall) { c.Period = 500 * time.Microsecond }, "milliseconds, got 0.5"},
		{func(c *worlds.RateLimitCall) { c.Period = worlds.MaxRatePeriod + time.Millisecond }, "24 hours"},
		{func(c *worlds.RateLimitCall) { c.Burst = rateBurst(0) }, "burst must be a whole number of at least 1"},
		// 10 per second saves up at most a day: 1 + 24 * 3600 * 10 calls.
		{func(c *worlds.RateLimitCall) { c.Burst = rateBurst(864_002) }, "more than 24 hours"},
	} {
		bad := worlds.RateLimitCall{Key: "openai", Limit: 10, Period: time.Second}
		test.change(&bad)
		err := worlds.ValidateRateLimitCall(bad)
		if !errors.Is(err, worlds.ErrRateLimitCallInvalid) || !strings.Contains(err.Error(), test.message) || !strings.HasPrefix(err.Error(), "workflow: ") {
			t.Errorf("ValidateRateLimitCall(%+v) = %v, want a refusal with %q", bad, err, test.message)
		}
	}
	burst := worlds.RateLimitCall{Key: "openai", Limit: 10, Period: time.Second, Burst: rateBurst(864_001)}
	if err := worlds.ValidateRateLimitCall(burst); err != nil {
		t.Fatalf("ValidateRateLimitCall(a day of burst) = %v, want nil", err)
	}
}

// SDK: packages/world/src/rate-limits.test.ts > assertRateLimitKeyAllowed > reserves the $ namespace unless the call opts in
func TestSDKCheckRateLimitKeyAllowedReservesTheDollarNamespace(t *testing.T) {
	if err := worlds.CheckRateLimitKeyAllowed("$workflow.agent", false); !errors.Is(err, worlds.ErrRateLimitCallInvalid) || !strings.Contains(err.Error(), `reserved prefix "$"`) {
		t.Fatalf("CheckRateLimitKeyAllowed($workflow.agent) = %v, want the reserved refusal", err)
	}
	if err := worlds.CheckRateLimitKeyAllowed("$x", true); err != nil {
		t.Fatalf("CheckRateLimitKeyAllowed($x, true) = %v, want nil", err)
	}
	// Only a leading $ is reserved.
	for _, key := range []string{"openai$", "openai"} {
		if err := worlds.CheckRateLimitKeyAllowed(key, false); err != nil {
			t.Errorf("CheckRateLimitKeyAllowed(%q) = %v, want nil", key, err)
		}
	}
	if worlds.ReservedRateLimitKeyPrefix != "$" {
		t.Fatalf("ReservedRateLimitKeyPrefix = %q, want $", worlds.ReservedRateLimitKeyPrefix)
	}
}

// SDK: packages/world/src/rate-limits.test.ts > rateLimitIntervalUs > rounds up, so a period never holds more than the limit
// SDK: packages/world/src/rate-limits.test.ts > rateLimitIntervalUs > is never 0
func TestSDKRateLimitIntervalRoundsUpAndIsNeverZero(t *testing.T) {
	for _, test := range []struct {
		limit  uint64
		period time.Duration
		want   time.Duration
	}{
		{400, time.Second, 2_500 * time.Microsecond},
		{3, time.Second, 333_334 * time.Microsecond},
		{10_000_000, time.Millisecond, time.Microsecond},
	} {
		if got := worlds.RateLimitInterval(worlds.RateLimitCall{Key: "k", Limit: test.limit, Period: test.period}); got != test.want {
			t.Errorf("RateLimitInterval(%d per %v) = %v, want %v", test.limit, test.period, got, test.want)
		}
	}
}

// SDK: packages/world/src/rate-limits.test.ts > decideRateLimit > admits an idle key at once
func TestSDKDecideRateLimitAdmitsAnIdleKeyAtOnce(t *testing.T) {
	got := worlds.DecideRateLimit(worlds.RateLimitRequest{Interval: 100 * time.Microsecond, Now: rateAt(1_000), Deadline: rateAt(1_000)})
	want := worlds.RateLimitDecision{Status: worlds.RateLimitReserved, AcquireAt: rateAt(1_000), Tat: rateAt(1_100)}
	if got != want {
		t.Fatalf("idle key = %+v, want %+v", got, want)
	}
	// A tat in the past is an idle key too.
	got = worlds.DecideRateLimit(worlds.RateLimitRequest{Tat: rateAt(500), Interval: 100 * time.Microsecond, Now: rateAt(1_000), Deadline: rateAt(0)})
	if got.Status != worlds.RateLimitDeadlineExceeded {
		t.Fatalf("past tat = %+v, want deadline_exceeded", got)
	}
}

// SDK: packages/world/src/rate-limits.test.ts > decideRateLimit > spaces a burst exactly T apart
func TestSDKDecideRateLimitSpacesABurstExactlyAnIntervalApart(t *testing.T) {
	var tat time.Time
	var slots []time.Time
	for range 5 {
		decision := worlds.DecideRateLimit(worlds.RateLimitRequest{Tat: tat, Interval: 100 * time.Microsecond, Now: rateAt(1_000), Deadline: rateAt(10_000)})
		if decision.Status != worlds.RateLimitReserved {
			t.Fatalf("decision = %+v, want reserved", decision)
		}
		slots = append(slots, decision.AcquireAt)
		tat = decision.Tat
	}
	if want := []time.Time{rateAt(1_000), rateAt(1_100), rateAt(1_200), rateAt(1_300), rateAt(1_400)}; !slices.Equal(slots, want) {
		t.Fatalf("slots = %v, want %v", slots, want)
	}
}

// SDK: packages/world/src/rate-limits.test.ts > decideRateLimit > refuses past the deadline and reserves nothing
func TestSDKDecideRateLimitRefusesPastTheDeadline(t *testing.T) {
	got := worlds.DecideRateLimit(worlds.RateLimitRequest{Tat: rateAt(2_000), Interval: 100 * time.Microsecond, Now: rateAt(1_000), Deadline: rateAt(1_999)})
	if want := (worlds.RateLimitDecision{Status: worlds.RateLimitDeadlineExceeded, WouldAcquireAt: rateAt(2_000)}); got != want {
		t.Fatalf("past the deadline = %+v, want %+v", got, want)
	}
}

// SDK: packages/world/src/rate-limits.test.ts > decideRateLimit > narrows a far-future deadline so tat stays a safe integer
func TestSDKDecideRateLimitNarrowsAFarFutureDeadline(t *testing.T) {
	got := worlds.DecideRateLimit(worlds.RateLimitRequest{
		Tat:      rateAt(1<<53 - 1 - 10),
		Interval: time.Millisecond,
		Now:      rateAt(0),
		Deadline: rateAt(8_640_000_000_000_000_000),
	})
	if got.Status != worlds.RateLimitDeadlineExceeded {
		t.Fatalf("far-future deadline = %+v, want deadline_exceeded", got)
	}
}

// SDK: packages/world/src/rate-limits.test.ts > rateGraceMs > is a tenth of the period, between the floor and the max
func TestSDKRateGraceIsATenthOfThePeriodBetweenTheFloorAndTheMax(t *testing.T) {
	for _, test := range []struct {
		period time.Duration
		want   time.Duration
	}{
		{time.Minute, 6 * time.Second},
		{time.Second, worlds.RateGraceFloor},
		{24 * time.Hour, worlds.RateGraceMax},
	} {
		if got := worlds.RateGrace(test.period, 0); got != test.want {
			t.Errorf("RateGrace(%v) = %v, want %v", test.period, got, test.want)
		}
	}
}

// SDK: packages/world/src/rate-limits.test.ts > rateGraceMs > doubles on each late wake, up to four times the first
func TestSDKRateGraceDoublesOnEachLateWakeUpToFourTimesTheFirst(t *testing.T) {
	var graces []time.Duration
	for _, lateWakes := range []uint32{0, 1, 2, 3, 10} {
		graces = append(graces, worlds.RateGrace(time.Minute, lateWakes))
	}
	if want := []time.Duration{6 * time.Second, 12 * time.Second, 24 * time.Second, 24 * time.Second, 24 * time.Second}; !slices.Equal(graces, want) {
		t.Fatalf("graces = %v, want %v", graces, want)
	}
	// The max bounds the first grace, not the doubled ones.
	if got := worlds.RateGrace(24*time.Hour, 2); got != 4*worlds.RateGraceMax {
		t.Fatalf("RateGrace(24h, 2) = %v, want %v", got, 4*worlds.RateGraceMax)
	}
}

// SDK: packages/world/src/rate-limits.test.ts > decideRateWake > goes ahead within its grace, at any count
func TestSDKDecideRateWakeGoesAheadWithinItsGraceAtAnyCount(t *testing.T) {
	if worlds.RateMaxLateWakes != 2 {
		t.Fatalf("RateMaxLateWakes = %d, want 2", worlds.RateMaxLateWakes)
	}
	// A minute's graces are 6, 12 and 24 s, and its ceiling 84 s.
	if got := worlds.RateLateAdmitMax(time.Minute); got != 84*time.Second {
		t.Fatalf("RateLateAdmitMax(1m) = %v, want 84s", got)
	}
	rateWakes(t, []rateWakeCase{
		{0, 6 * time.Second, worlds.RateWakeAcquire},
		{1, 12 * time.Second, worlds.RateWakeAcquire},
		{2, 24 * time.Second, worlds.RateWakeAcquire},
	}, 30*24*time.Hour)
}

// SDK: packages/world/src/rate-limits.test.ts > decideRateWake > is reserved again past its grace while the grace can still grow
func TestSDKDecideRateWakeReservesAgainPastItsGraceWhileItCanGrow(t *testing.T) {
	rateWakes(t, []rateWakeCase{
		{0, 6*time.Second + time.Millisecond, worlds.RateWakeReserveAgain},
		{1, 24 * time.Hour, worlds.RateWakeReserveAgain},
	}, 30*24*time.Hour)
}

// SDK: packages/world/src/rate-limits.test.ts > decideRateWake > goes ahead late at the largest grace, up to the ceiling
func TestSDKDecideRateWakeGoesAheadLateAtTheLargestGraceUpToTheCeiling(t *testing.T) {
	ceiling := worlds.RateLateAdmitMax(time.Minute)
	rateWakes(t, []rateWakeCase{
		{2, 24*time.Second + time.Millisecond, worlds.RateWakeAcquireLate},
		{2, ceiling, worlds.RateWakeAcquireLate},
		{2, ceiling + time.Millisecond, worlds.RateWakeReserveAgain},
	}, 30*24*time.Hour)
}

// SDK: packages/world/src/rate-limits.test.ts > decideRateWake > fails a late admission past the deadline rather than going ahead
func TestSDKDecideRateWakeFailsALateAdmissionPastTheDeadline(t *testing.T) {
	rateWakes(t, []rateWakeCase{
		{2, 24*time.Second + time.Millisecond, worlds.RateWakeFail},
		{2, 24 * time.Second, worlds.RateWakeAcquire},
	}, 10*time.Second)
}

// SDK: packages/world/src/rate-limits.test.ts > burst > is (burst - 1) intervals, 0 without one
func TestSDKRateLimitToleranceIsBurstLessOneIntervals(t *testing.T) {
	call := worlds.RateLimitCall{Key: "k", Limit: 10, Period: time.Minute}
	interval := 6 * time.Second
	for _, test := range []struct {
		burst *uint64
		want  time.Duration
	}{
		{nil, 0},
		{rateBurst(1), 0},
		{rateBurst(10), 9 * interval},
		{rateBurst(25), 24 * interval},
	} {
		call.Burst = test.burst
		if got := worlds.RateLimitTolerance(call); got != test.want {
			t.Errorf("RateLimitTolerance(burst %v) = %v, want %v", test.burst, got, test.want)
		}
	}
}

// SDK: packages/world/src/rate-limits.test.ts > burst > is never more than the period, even when T rounds up
func TestSDKRateLimitToleranceIsNeverMoreThanThePeriodWhenTheIntervalRoundsUp(t *testing.T) {
	huge := worlds.RateLimitCall{Key: "k", Limit: 1<<53 - 1, Period: time.Millisecond}
	if got := worlds.RateLimitInterval(huge); got != time.Microsecond {
		t.Fatalf("RateLimitInterval(huge) = %v, want 1µs", got)
	}
	huge.Burst = rateBurst(1<<53 - 1)
	if got := worlds.RateLimitTolerance(huge); got != time.Millisecond {
		t.Fatalf("RateLimitTolerance(huge) = %v, want 1ms", got)
	}
}

// SDK: packages/world/src/rate-limits.test.ts > burst > may be larger than the limit, saving up to a day of the rate
func TestSDKRateLimitBurstMayBeLargerThanTheLimit(t *testing.T) {
	call := worlds.RateLimitCall{Key: "k", Limit: 10, Period: time.Minute, Burst: rateBurst(11)}
	if err := worlds.ValidateRateLimitCall(call); err != nil {
		t.Fatalf("ValidateRateLimitCall(burst 11) = %v, want nil", err)
	}
	call.Burst = rateBurst(1 + 24*60*10)
	if err := worlds.ValidateRateLimitCall(call); err != nil {
		t.Fatalf("ValidateRateLimitCall(a day of burst) = %v, want nil", err)
	}
	// 1 per second with a burst of 60: a minute saved up.
	perSecond := worlds.RateLimitCall{Key: "k", Limit: 1, Period: time.Second, Burst: rateBurst(60)}
	if got := worlds.RateLimitTolerance(perSecond); got != 59*time.Second {
		t.Fatalf("RateLimitTolerance(1/s, burst 60) = %v, want 59s", got)
	}
}

// SDK: packages/world/src/rate-limits.test.ts > burst > keeps a burst above the limit at its exact tolerance when T rounds up
func TestSDKRateLimitBurstAboveTheLimitKeepsItsExactTolerance(t *testing.T) {
	// 3 per microsecond: the interval rounds 1/3 µs up to 1 µs. A burst of 3
	// million saves up about one second, not three.
	fast := worlds.RateLimitCall{Key: "k", Limit: 3_000_000, Period: time.Second}
	if got := worlds.RateLimitInterval(fast); got != time.Microsecond {
		t.Fatalf("RateLimitInterval(fast) = %v, want 1µs", got)
	}
	fast.Burst = rateBurst(3_000_000)
	if got := worlds.RateLimitTolerance(fast); got != time.Second {
		t.Fatalf("RateLimitTolerance(burst 3M) = %v, want 1s", got)
	}
	fast.Burst = rateBurst(9_000_000)
	if got := worlds.RateLimitTolerance(fast); got != 3*time.Second {
		t.Fatalf("RateLimitTolerance(burst 9M) = %v, want 3s", got)
	}
}

// SDK: packages/world/src/rate-limits.test.ts > burst > admits a burst larger than the limit at once, then one per interval
func TestSDKRateLimitBurstAdmitsMoreThanTheLimitAtOnceThenOnePerInterval(t *testing.T) {
	slots := rateSlots(t, slices.Repeat([]time.Time{rateBurstNow}, 27), rateBurst(25))
	if !slices.Equal(slots[:25], slices.Repeat([]time.Time{rateBurstNow}, 25)) {
		t.Fatalf("first slots = %v, want all now", slots[:25])
	}
	if !slots[25].Equal(rateBurstNow.Add(6*time.Second)) || !slots[26].Equal(rateBurstNow.Add(12*time.Second)) {
		t.Fatalf("later slots = %v, want one per interval", slots[25:])
	}
}

// SDK: packages/world/src/rate-limits.test.ts > burst > admits a full burst at once on an idle key, then one per interval
func TestSDKRateLimitBurstAdmitsAFullBurstOnAnIdleKeyThenOnePerInterval(t *testing.T) {
	slots := rateSlots(t, slices.Repeat([]time.Time{rateBurstNow}, 12), rateBurst(10))
	if !slices.Equal(slots[:10], slices.Repeat([]time.Time{rateBurstNow}, 10)) {
		t.Fatalf("first slots = %v, want all now", slots[:10])
	}
	if !slots[10].Equal(rateBurstNow.Add(6*time.Second)) || !slots[11].Equal(rateBurstNow.Add(12*time.Second)) {
		t.Fatalf("later slots = %v, want one per interval", slots[10:])
	}
}

// SDK: packages/world/src/rate-limits.test.ts > burst > spaces calls T apart without a burst, as before
func TestSDKRateLimitWithoutABurstSpacesCallsAnIntervalApart(t *testing.T) {
	slots := rateSlots(t, slices.Repeat([]time.Time{rateBurstNow}, 3), nil)
	if want := []time.Time{rateBurstNow, rateBurstNow.Add(6 * time.Second), rateBurstNow.Add(12 * time.Second)}; !slices.Equal(slots, want) {
		t.Fatalf("slots = %v, want %v", slots, want)
	}
}

// SDK: packages/world/src/rate-limits.test.ts > burst > refills one call per interval, never past the burst
func TestSDKRateLimitBurstRefillsOnePerIntervalNeverPastTheBurst(t *testing.T) {
	// A full burst, then an hour idle: still only burst calls go at once.
	later := rateBurstNow.Add(time.Hour)
	arrivals := append(slices.Repeat([]time.Time{rateBurstNow}, 10), slices.Repeat([]time.Time{later}, 11)...)
	slots := rateSlots(t, arrivals, rateBurst(10))[10:]
	if !slices.Equal(slots[:10], slices.Repeat([]time.Time{later}, 10)) || !slots[10].Equal(later.Add(6*time.Second)) {
		t.Fatalf("slots after an hour = %v, want 10 at once then one interval later", slots)
	}
}

// SDK: packages/world/src/rate-limits.test.ts > burst > measures the deadline from tat - τ
func TestSDKRateLimitBurstMeasuresTheDeadlineFromTatLessTheTolerance(t *testing.T) {
	call := worlds.RateLimitCall{Key: "k", Limit: 10, Period: time.Minute, Burst: rateBurst(3)}
	interval := 6 * time.Second
	got := worlds.DecideRateLimit(worlds.RateLimitRequest{
		Tat:       rateBurstNow.Add(2 * interval),
		Interval:  worlds.RateLimitInterval(call),
		Tolerance: worlds.RateLimitTolerance(call),
		Now:       rateBurstNow,
		// Before tat, but at tat - τ: the slot is now, within it.
		Deadline: rateBurstNow,
	})
	if want := (worlds.RateLimitDecision{Status: worlds.RateLimitReserved, AcquireAt: rateBurstNow, Tat: rateBurstNow.Add(3 * interval)}); got != want {
		t.Fatalf("decision = %+v, want %+v", got, want)
	}
}

// rateBurstNow is the clock of the burst tests.
var rateBurstNow = rateAt(1_900_000_000_000_000)

type rateWakeCase struct {
	lateWakes uint32
	lateBy    time.Duration
	want      worlds.RateWakeDecision
}

// rateWakes checks the wake of a call of a one-minute period, with its slot
// at a fixed instant and its deadline expiresIn after it.
func rateWakes(t *testing.T, cases []rateWakeCase, expiresIn time.Duration) {
	t.Helper()
	slot := rateAt(1_900_000_000_000_000)
	for _, test := range cases {
		wake := worlds.RateWake{AcquireAt: slot, ExpiresAt: slot.Add(expiresIn), Period: time.Minute, LateWakes: test.lateWakes}
		if got := worlds.DecideRateWake(wake, slot.Add(test.lateBy)); got != test.want {
			t.Errorf("DecideRateWake(%d late wakes, %v late) = %s, want %s", test.lateWakes, test.lateBy, got, test.want)
		}
	}
}

// rateSlots reserves one call of 10 per minute per arrival, in order, and
// returns their slots.
func rateSlots(t *testing.T, arrivals []time.Time, burst *uint64) []time.Time {
	t.Helper()
	call := worlds.RateLimitCall{Key: "k", Limit: 10, Period: time.Minute, Burst: burst}
	var tat time.Time
	slots := make([]time.Time, len(arrivals))
	for index, now := range arrivals {
		decision := worlds.DecideRateLimit(worlds.RateLimitRequest{
			Tat:       tat,
			Interval:  worlds.RateLimitInterval(call),
			Tolerance: worlds.RateLimitTolerance(call),
			Now:       now,
			Deadline:  now.Add(time.Hour),
		})
		if decision.Status != worlds.RateLimitReserved {
			t.Fatalf("arrival %d = %+v, want reserved", index, decision)
		}
		tat = decision.Tat
		slots[index] = decision.AcquireAt
	}
	return slots
}

func rateBurst(burst uint64) *uint64 { return &burst }

// rateAt returns the instant us microseconds since the Unix epoch.
func rateAt(us int64) time.Time {
	return time.UnixMicro(us).UTC()
}
