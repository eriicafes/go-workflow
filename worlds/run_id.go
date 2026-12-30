package worlds

import (
	"strings"
	"time"

	"github.com/oklog/ulid/v2"
)

// runIDTime returns the time a run ID was minted at: the time of its ULID,
// with the region tag bit cleared. It reports false for a run ID that is not
// wrun_ and a ULID, and for one whose ULID is the body of an event slot's ID,
// which holds no time.
func runIDTime(id RunID) (time.Time, bool) {
	rest, ok := strings.CutPrefix(string(id), "wrun_")
	if !ok || isSlotBody(rest) {
		return time.Time{}, false
	}
	value, err := ulid.ParseStrict(rest)
	if err != nil {
		return time.Time{}, false
	}
	value[0] &^= 0x80
	return time.UnixMilli(int64(value.Time())).UTC(), true
}
