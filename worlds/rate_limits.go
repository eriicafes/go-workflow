package worlds

import (
	"errors"
	"fmt"
	"math"
	"math/bits"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// A World that admits rate limit events reserves each rate limit call's
// slot when its rate_created is written, and commits what the reservation
// decided in place of the request.
//
// The reservation is GCRA. Each key stores its tat, the next free slot. A
// call whose interval is T = period / limit and whose burst tolerance is τ
// gets
//
//	acquireAt = max(now, tat - τ)        then        tat = max(tat, now) + T
//
// Without a burst τ is 0: slots are exactly T apart and no period holds more
// than limit of them. With a burst, τ = (burst - 1) * T, see
// RateLimitTolerance: the key is a token bucket holding burst calls, which
// may be more than limit, saving up at most 24 hours of the rate. An idle key
// admits burst calls at once, then refills one per T. Any window of length W
// holds at most floor((W + τ) / T) + 1 slots, so one rolling period can see up
// to limit + burst - 1 calls.
//
// Each call uses its own T and τ, so calls on one key that ask for different
// rates or bursts blend: each uses up its own share of the key's time, and a
// bursting call can go ahead of calls already waiting without one. Use one
// setting per key. Times are whole microseconds, so an interval that isn't a
// whole millisecond, such as 2.5 ms for 400 per second, stays exact.

const (
	// MaxRateKeyBytes is the longest key a rate limit call may use, in UTF-8
	// bytes.
	MaxRateKeyBytes = 512
	// ReservedRateLimitKeyPrefix starts the keys reserved for the Workflow
	// SDK's own utilities and libraries. A call may use one only when it
	// allows reserved keys, see CheckRateLimitKeyAllowed.
	ReservedRateLimitKeyPrefix = "$"
	// MaxRatePeriod is the longest period a call may use. With a call waiting
	// at most MaxRateWait, a daily limit already queues up to 30 times its
	// limit before calls fail.
	MaxRatePeriod = 24 * time.Hour
	// MaxRateWait is the longest a call may wait for its slot: a later
	// deadline is capped to this long after the World decides the call, and
	// the committed event records the capped one.
	MaxRateWait = 30 * 24 * time.Hour
	// RateGraceFloor is the shortest grace, see RateGrace: about how late a
	// normal wake through the queue arrives, with a cold start, the replay
	// and a cross-region write, at p99.
	RateGraceFloor = 5 * time.Second
	// RateGraceMax is the longest first grace, for long periods.
	RateGraceMax = time.Minute
	// RateGraceMaxDoubling is how many times its first grace a call woken
	// late again can get.
	RateGraceMaxDoubling = 4
	// RateMaxLateWakes is the number of late wakes after which the grace
	// stops growing, log2 of RateGraceMaxDoubling. A call at this count that
	// is late again is not counted further, see DecideRateWake.
	RateMaxLateWakes = 2
)

// ErrRateLimitCallInvalid matches the error of a rate limit call a World
// refuses, see ValidateRateLimitCall and CheckRateLimitKeyAllowed.
var ErrRateLimitCallInvalid = errors.New("workflow: invalid rate limit call")

// RateLimitCall is what a rate limit call asks for, as its rate_created
// carries it.
type RateLimitCall struct {
	Key   string
	Limit uint64
	// Period is a whole number of milliseconds.
	Period time.Duration
	// Burst is how many calls may go at once on an idle key, at least 1,
	// saving up at most 24 hours of the rate. Nil or 1 is no burst.
	Burst *uint64
}

// CheckRateLimitKeyAllowed returns an error matching
// ErrRateLimitCallInvalid for a key in the reserved namespace, see
// ReservedRateLimitKeyPrefix, unless the call allows reserved keys. It is
// checked on the call's rate_created request; a call the World reserves
// again was already checked.
func CheckRateLimitKeyAllowed(key string, allowReservedKey bool) error {
	if !allowReservedKey && strings.HasPrefix(key, ReservedRateLimitKeyPrefix) {
		return invalidRateLimitCall(reservedKeyMessage("rate limit", key))
	}
	return nil
}

// ValidateRateLimitCall returns an error matching ErrRateLimitCallInvalid
// that names the first bad field of call, or nil when a World accepts it.
func ValidateRateLimitCall(call RateLimitCall) error {
	if call.Key == "" {
		return invalidRateLimitCall("rate limit key must be a non-empty string")
	}
	if !utf8.ValidString(call.Key) {
		return invalidRateLimitCall("rate limit key must be well-formed, it holds a lone surrogate or invalid UTF-8")
	}
	if len(call.Key) > MaxRateKeyBytes {
		return invalidRateLimitCall(fmt.Sprintf("rate limit key is %d bytes, more than the %d allowed", len(call.Key), MaxRateKeyBytes))
	}
	if call.Limit < 1 || call.Limit > maxSafeInteger {
		return invalidRateLimitCall(fmt.Sprintf("rate limit must be a positive integer, got %d", call.Limit))
	}
	if call.Period < time.Millisecond || call.Period%time.Millisecond != 0 {
		return invalidRateLimitCall("rate limit period must be a positive whole number of milliseconds, got " + formatMs(call.Period))
	}
	if call.Period > MaxRatePeriod {
		return invalidRateLimitCall(fmt.Sprintf("rate limit period of %dms is longer than the 24 hours allowed", call.Period.Milliseconds()))
	}
	if call.Burst != nil {
		burst := *call.Burst
		if burst < 1 || burst > maxSafeInteger {
			return invalidRateLimitCall(fmt.Sprintf("rate limit burst must be a whole number of at least 1, got %d", burst))
		}
		// A burst saves up (burst - 1) * period / limit of the key's time:
		// at most the longest period, so a bucket holds at most a day of
		// the rate.
		savedHi, savedLo := bits.Mul64(burst-1, uint64(call.Period.Milliseconds()))
		maxHi, maxLo := bits.Mul64(uint64(MaxRatePeriod.Milliseconds()), call.Limit)
		if savedHi > maxHi || savedHi == maxHi && savedLo > maxLo {
			return invalidRateLimitCall(fmt.Sprintf("rate limit burst of %d saves up more than 24 hours of a limit of %d per %dms", burst, call.Limit, call.Period.Milliseconds()))
		}
	}
	return nil
}

// RateGrace returns how long after its slot a call may still go ahead. A
// rate_acquired later than this, from an orchestrator woken late by a queue
// delay or a cold start, or from every waiter resuming at once after an
// outage, does not go ahead on its old slot: the World reserves the call
// again and commits what that decided in place of the rate_acquired. A call
// goes ahead up to its grace late, so any window of length W admits at most
// floor((W + grace) / T) + 1 calls: over one period, about grace / period
// more than the limit.
//
// So the grace is a tenth of the period, never below RateGraceFloor and
// never above RateGraceMax. A call woken late again, lateWakes times as the
// World records on the rate_created it reserves again, gets twice its last
// grace, up to RateGraceMaxDoubling times its first.
func RateGrace(period time.Duration, lateWakes uint32) time.Duration {
	first := min(max(RateGraceFloor, period/10), RateGraceMax)
	return first << min(lateWakes, RateMaxLateWakes)
}

// RateLateAdmitMax returns how late a call at the largest grace may still go
// ahead on its recorded slot: that grace plus one period. Any window then
// sees at most about largest grace / T + limit calls that went ahead late,
// however long an incident held them back.
func RateLateAdmitMax(period time.Duration) time.Duration {
	return RateGrace(period, RateMaxLateWakes) + period
}

// RateWakeDecision is what a World does with a rate_acquired, see
// DecideRateWake.
type RateWakeDecision string

const (
	// RateWakeAcquire lets the call go ahead on its slot.
	RateWakeAcquire RateWakeDecision = "acquire"
	// RateWakeAcquireLate lets the call go ahead past its largest grace.
	RateWakeAcquireLate RateWakeDecision = "acquire_late"
	// RateWakeReserveAgain reserves the call again.
	RateWakeReserveAgain RateWakeDecision = "reserve_again"
	// RateWakeFail fails the call: it is past its deadline.
	RateWakeFail RateWakeDecision = "fail"
)

// RateWake is a rate limit call woken for its recorded slot.
type RateWake struct {
	// AcquireAt is the call's slot.
	AcquireAt time.Time
	// ExpiresAt is the call's deadline.
	ExpiresAt time.Time
	Period    time.Duration
	// LateWakes counts the times the World reserved the call again after a
	// late wake.
	LateWakes uint32
}

// DecideRateWake returns what a rate_acquired woken at now for its recorded
// slot does:
//
//   - within its grace, RateWakeAcquire;
//   - past it, while its grace can still grow, RateWakeReserveAgain;
//   - past the largest grace, within RateLateAdmitMax, RateWakeAcquireLate,
//     or RateWakeFail past the call's deadline;
//   - later than that, RateWakeReserveAgain.
//
// RateWakeAcquireLate is for a call whose wake-to-write time, such as a
// cold start or a long replay, is always longer than the largest grace:
// reserving it again would loop until its deadline. The ceiling keeps a
// sustained delivery incident, which can bring every waiting call to the
// largest grace, from letting them all through at once when it clears: those
// are reserved again, and drain at the limit. A call reserved again records
// min(lateWakes + 1, RateMaxLateWakes).
func DecideRateWake(wake RateWake, now time.Time) RateWakeDecision {
	lateBy := now.Sub(wake.AcquireAt)
	if lateBy <= RateGrace(wake.Period, wake.LateWakes) {
		return RateWakeAcquire
	}
	if wake.LateWakes < RateMaxLateWakes || lateBy > RateLateAdmitMax(wake.Period) {
		return RateWakeReserveAgain
	}
	if now.After(wake.ExpiresAt) {
		return RateWakeFail
	}
	return RateWakeAcquireLate
}

// RateLimitInterval returns a call's interval, period / limit, rounded up to
// a whole microsecond so rounding never lets more than limit through in a
// period, and never 0.
func RateLimitInterval(call RateLimitCall) time.Duration {
	return time.Duration(rateIntervalUs(call)) * time.Microsecond
}

// RateLimitTolerance returns a call's burst tolerance, (burst - 1) * T, in
// whole microseconds: what lets burst calls go at once. It is 0 without a
// burst.
//
// T is rounded up to a whole microsecond, which could stretch it: a limit of
// more than one call per microsecond would otherwise give a tolerance of
// centuries. So it is never more than the exact (burst - 1) * period / limit,
// rounded up, or the period, whichever is longer. Up to a burst of limit that
// is the period, as a full window is less than one anyway.
func RateLimitTolerance(call RateLimitCall) time.Duration {
	burst := uint64(1)
	if call.Burst != nil {
		burst = *call.Burst
	}
	if burst <= 1 {
		return 0
	}
	periodUs := uint64(max(0, int64(call.Period/time.Microsecond)))
	exactUs := ceilMulDiv(burst-1, periodUs, max(1, call.Limit))
	byInterval := saturatingMul(burst-1, uint64(rateIntervalUs(call)))
	return time.Duration(min(byInterval, max(periodUs, exactUs))) * time.Microsecond
}

// RateLimitStatus is the outcome of a reservation, see DecideRateLimit.
type RateLimitStatus string

const (
	// RateLimitReserved is a reservation made.
	RateLimitReserved RateLimitStatus = "reserved"
	// RateLimitDeadlineExceeded is a reservation refused: the call's slot
	// comes after its deadline.
	RateLimitDeadlineExceeded RateLimitStatus = "deadline_exceeded"
)

// RateLimitRequest holds the arguments to DecideRateLimit. Instants are taken
// to the whole microsecond.
type RateLimitRequest struct {
	// Tat is the key's stored next free slot, or zero for a key without one.
	Tat time.Time
	// Interval is the call's RateLimitInterval.
	Interval time.Duration
	// Tolerance is the call's RateLimitTolerance, 0 without a burst.
	Tolerance time.Duration
	Now       time.Time
	// Deadline is the latest slot the call takes.
	Deadline time.Time
}

// RateLimitDecision is one reservation's outcome.
type RateLimitDecision struct {
	Status RateLimitStatus
	// AcquireAt is the call's slot when reserved. At or before the request's
	// Now, the call goes ahead at once.
	AcquireAt time.Time
	// Tat is the key's next free slot when reserved, to store.
	Tat time.Time
	// WouldAcquireAt is the slot the call would have had past its deadline.
	// Nothing is reserved then.
	WouldAcquireAt time.Time
}

// DecideRateLimit decides one reservation from the key's stored tat. A World
// stores the decision's Tat atomically with it.
//
// The deadline is narrowed so tat never passes 2^53 - 1 microseconds since
// the Unix epoch: a far-future deadline, such as an untimed call's, is
// accepted rather than refused.
func DecideRateLimit(request RateLimitRequest) RateLimitDecision {
	nowUs := request.Now.UnixMicro()
	intervalUs := int64(request.Interval / time.Microsecond)
	toleranceUs := int64(request.Tolerance / time.Microsecond)
	acquireAtUs := nowUs
	tatUs := nowUs
	if !request.Tat.IsZero() {
		tatUs = request.Tat.UnixMicro()
		acquireAtUs = max(nowUs, tatUs-toleranceUs)
	}
	// A slot at acquireAt leaves tat <= acquireAt + τ + T.
	deadlineUs := min(request.Deadline.UnixMicro(), maxSafeInteger-intervalUs-toleranceUs)
	if acquireAtUs > deadlineUs {
		return RateLimitDecision{Status: RateLimitDeadlineExceeded, WouldAcquireAt: microTime(acquireAtUs)}
	}
	return RateLimitDecision{
		Status:    RateLimitReserved,
		AcquireAt: microTime(acquireAtUs),
		Tat:       microTime(max(tatUs, nowUs) + intervalUs),
	}
}

// DataRateCreated is the Data of a rate_created event: a rate limit call,
// and on a committed event the slot it waits for.
type DataRateCreated struct {
	Key string `json:"key" cbor:"key"`
	// Limit is the number of calls the key lets through per period.
	Limit    uint64 `json:"limit" cbor:"limit"`
	PeriodMs uint64 `json:"periodMs" cbor:"periodMs"`
	// ExpiresAt is the latest the call waits for its slot.
	ExpiresAt time.Time `json:"expiresAt" cbor:"expiresAt"`
	// AcquireAt is when the call's slot comes. The World sets it on the
	// event it commits.
	AcquireAt *time.Time `json:"acquireAt,omitempty" cbor:"acquireAt,omitempty"`
	// AllowReservedKey permits a key with the reserved "$" prefix.
	AllowReservedKey bool `json:"allowReservedKey,omitempty" cbor:"allowReservedKey,omitempty"`
	// Burst is the number of calls the key may save up, when more than 1.
	Burst *uint64 `json:"burst,omitempty" cbor:"burst,omitempty"`
	// CreatorMessageID is the queued message of the flow that made the call.
	CreatorMessageID string `json:"creatorMessageId,omitempty" cbor:"creatorMessageId,omitempty"`
	// LateWakes counts the times the World reserved the call again after a
	// late wake.
	LateWakes *uint32 `json:"lateWakes,omitempty" cbor:"lateWakes,omitempty"`
}

// DataRateAcquired is the Data of a rate_acquired event. An orchestrator's
// claim carries only CreatedSlot, and the World fills in the call.
type DataRateAcquired struct {
	// CreatedSlot is the slot of the rate_created whose wait this ends.
	CreatedSlot *uint64    `json:"createdSlot,omitempty" cbor:"createdSlot,omitempty"`
	Key         *string    `json:"key,omitempty" cbor:"key,omitempty"`
	Limit       *uint64    `json:"limit,omitempty" cbor:"limit,omitempty"`
	PeriodMs    *uint64    `json:"periodMs,omitempty" cbor:"periodMs,omitempty"`
	Burst       *uint64    `json:"burst,omitempty" cbor:"burst,omitempty"`
	AcquireAt   *time.Time `json:"acquireAt,omitempty" cbor:"acquireAt,omitempty"`
	ExpiresAt   *time.Time `json:"expiresAt,omitempty" cbor:"expiresAt,omitempty"`
}

// DataRateFailed is the Data of a rate_failed event.
type DataRateFailed struct {
	// Reason is why the call failed: "max_wait".
	Reason    string     `json:"reason,omitempty" cbor:"reason,omitempty"`
	Key       string     `json:"key,omitempty" cbor:"key,omitempty"`
	Limit     uint64     `json:"limit,omitempty" cbor:"limit,omitempty"`
	PeriodMs  uint64     `json:"periodMs,omitempty" cbor:"periodMs,omitempty"`
	Burst     *uint64    `json:"burst,omitempty" cbor:"burst,omitempty"`
	AcquireAt *time.Time `json:"acquireAt,omitempty" cbor:"acquireAt,omitempty"`
	ExpiresAt *time.Time `json:"expiresAt,omitempty" cbor:"expiresAt,omitempty"`
	LateWakes *uint32    `json:"lateWakes,omitempty" cbor:"lateWakes,omitempty"`
}

// maxSafeInteger is JavaScript's Number.MAX_SAFE_INTEGER, the largest count
// a call may ask for.
const maxSafeInteger = 1<<53 - 1

// rateIntervalUs is RateLimitInterval in microseconds.
func rateIntervalUs(call RateLimitCall) int64 {
	if call.Limit == 0 {
		return math.MaxInt64
	}
	periodUs := uint64(max(0, int64(call.Period/time.Microsecond)))
	return int64(max(1, min(ceilMulDiv(periodUs, 1, call.Limit), math.MaxInt64)))
}

// ceilMulDiv returns a * b / c rounded up, or math.MaxUint64 when that does
// not fit. c is not 0.
func ceilMulDiv(a, b, c uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	if hi >= c {
		return math.MaxUint64
	}
	quotient, remainder := bits.Div64(hi, lo, c)
	if remainder > 0 {
		if quotient == math.MaxUint64 {
			return quotient
		}
		quotient++
	}
	return quotient
}

// saturatingMul returns a * b, or math.MaxUint64 when that does not fit.
func saturatingMul(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	if hi != 0 {
		return math.MaxUint64
	}
	return lo
}

// microTime returns the instant us microseconds after the Unix epoch.
func microTime(us int64) time.Time {
	return time.UnixMicro(us).UTC()
}

// formatMs writes d in milliseconds, with a fraction when it is not whole.
func formatMs(d time.Duration) string {
	if d%time.Millisecond == 0 {
		return strconv.FormatInt(d.Milliseconds(), 10)
	}
	return strconv.FormatFloat(float64(d)/float64(time.Millisecond), 'f', -1, 64)
}

// reservedKeyMessage is the message refusing a key in the reserved
// namespace, showing at most its first 64 UTF-16 code units.
func reservedKeyMessage(what, key string) string {
	return fmt.Sprintf("%s key %s starts with the reserved prefix %q, which is reserved for Workflow SDK libraries: set allowReservedKey only if the caller is one", what, jsonString(utf16Prefix(key, 64)), ReservedRateLimitKeyPrefix)
}

// utf16Prefix returns the longest prefix of s of whole runes that is at most
// units UTF-16 code units long.
func utf16Prefix(s string, units int) string {
	taken := 0
	for index, r := range s {
		width := 1
		if r >= 0x10000 {
			width = 2
		}
		if taken+width > units {
			return s[:index]
		}
		taken += width
	}
	return s
}

// invalidRateLimitCall returns the error refusing a rate limit call.
func invalidRateLimitCall(message string) error {
	return callError{message: "workflow: " + message, kind: ErrRateLimitCallInvalid}
}

// callError is a lock or rate limit call a World refuses. It matches its
// kind, ErrLockCallInvalid or ErrRateLimitCallInvalid.
type callError struct {
	message string
	kind    error
}

func (e callError) Error() string { return e.message }

func (e callError) Is(target error) bool { return target == e.kind }
