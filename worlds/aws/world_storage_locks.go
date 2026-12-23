package awsworld

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"slices"
	"strings"
	"time"

	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"

	"github.com/eriicafes/go-workflow/worlds"
)

// Rate limit and lock state lives beside the runs, in the same table:
//
//   - RATE#<key> / META holds a rate limit key's tat, in microseconds since
//     the Unix epoch, and a version.
//   - LOCK#<key> / META, or TAG#<tag> for a key of a tag, holds a lock key's
//     worlds.LockKeyState as JSON, and a version.
//   - RUN#<runID> / LOCKCALL#<correlationID> records a lock call of the run:
//     its key and tag, concurrency, lease and, once the call ended, how it
//     ended (worlds.LockClosedCall as JSON).
//   - LOCKTICK#<tickID> / META names the key, tag and deployment of a lock
//     tick.
//
// The World rules decide on a key's state as they read it, and the World
// commits the new state in the transaction that appends their events,
// conditioned on the version they read.

const (
	// lockTickRetention is how long a lock tick's item lives after the last
	// write that named the tick.
	lockTickRetention = 30 * 24 * time.Hour
	// lockTickHeartbeat is the longest a tick waits before it runs again
	// while its deployment has calls waiting on its key.
	lockTickHeartbeat = worlds.LockFarBackstop
)

// lockWaiters reports whether state has calls of deployment deploymentID
// waiting for a slot.
func lockWaiters(state worlds.LockKeyState, deploymentID string) bool {
	return slices.ContainsFunc(state.Entries, func(entry worlds.LockEntry) bool {
		return entry.Status != worlds.LockEntryHeld && entry.Wake.DeploymentID == deploymentID
	})
}

// lockTickAt returns when a tick of a key in state should run next: when
// the first lease runs out or the first unclaimed grant may move on, and
// within lockTickHeartbeat.
func lockTickAt(state worlds.LockKeyState, now time.Time) time.Time {
	at := now.Add(lockTickHeartbeat)
	for _, entry := range state.Entries {
		var due time.Time
		switch entry.Status {
		case worlds.LockEntryHeld:
			due = entry.LeaseExpiresAt
		case worlds.LockEntryGranted:
			due = grantMovesOnAt(entry)
		}
		if !due.IsZero() && due.Before(at) {
			at = due
		}
	}
	if at.Before(now) {
		at = now
	}
	return wholeMs(at)
}

// grantMovesOnAt returns the first instant worlds.LockGraceRanOut holds for
// a granted entry.
func grantMovesOnAt(entry worlds.LockEntry) time.Time {
	comesBy := entry.GrantedAt.Add(worlds.LockNearHeadBackstop)
	if !entry.RetryAt.IsZero() && entry.RetryAt.Before(comesBy) {
		comesBy = entry.RetryAt
	}
	at := comesBy.Add(worlds.LockRetrySlack)
	if graced := entry.GrantedAt.Add(worlds.LockGrantGrace); graced.After(at) {
		return graced
	}
	return at
}

// lockTickID returns the tick serving the queue of key of tag for
// deployment deploymentID: a hash, so any key fits the tick ID's characters.
func lockTickID(lockKey, tag, deploymentID string) string {
	sum := sha256.Sum256([]byte(tag + "\x00" + lockKey + "\x00" + deploymentID))
	return "lk:" + base64.RawURLEncoding.EncodeToString(sum[:])
}

const lockCallPrefix = "LOCKCALL#"

func rateItemKey(rateKey string) map[string]ddb.AttributeValue { return key("RATE#"+rateKey, "META") }

func lockItemKey(lockKey, tag string) map[string]ddb.AttributeValue {
	if tag != "" {
		return key("LOCK#"+lockKey, "TAG#"+tag)
	}
	return key("LOCK#"+lockKey, "META")
}

func lockTickKey(id string) map[string]ddb.AttributeValue { return key("LOCKTICK#"+id, "META") }

func lockCallKey(runID worlds.RunID, correlationID string) map[string]ddb.AttributeValue {
	return key(runPartitionKey(string(runID)), lockCallPrefix+correlationID)
}

func lockCallItem(call protocol.LockCallRecord) (map[string]ddb.AttributeValue, error) {
	item := merge(lockCallKey(worlds.RunID(call.RunID), call.CorrelationID), map[string]ddb.AttributeValue{
		"key":         avs(call.Key),
		"concurrency": avn(int64(call.Concurrency)),
		"leaseTtlMs":  avn(int64(call.LeaseTtlMs)),
	})
	setString(item, "tag", call.Tag)
	if ended := call.Closed; ended != nil {
		closed := worlds.LockClosedCall{RunID: worlds.RunID(call.RunID), CorrelationID: call.CorrelationID, Reason: worlds.LockClosedReason(ended.Reason), ClosedAt: time.UnixMilli(ended.ClosedAtMs).UTC()}
		if ended.FencingToken != nil {
			closed.FencingToken = *ended.FencingToken
		}
		encoded, err := json.Marshal(closed)
		if err != nil {
			return nil, err
		}
		item["closed"] = avs(string(encoded))
	}
	return item, nil
}

func lockCallFromItem(item map[string]ddb.AttributeValue) protocol.LockCallRecord {
	call := protocol.LockCallRecord{
		RunID:         protocol.RunID(strings.TrimPrefix(read(item, "pk"), "RUN#")),
		CorrelationID: strings.TrimPrefix(read(item, "sk"), lockCallPrefix),
		Key:           read(item, "key"),
		Concurrency:   uint64(readInt(item, "concurrency")),
		LeaseTtlMs:    uint64(readInt(item, "leaseTtlMs")),
		Tag:           read(item, "tag"),
	}
	var closed worlds.LockClosedCall
	if encoded := read(item, "closed"); encoded != "" && json.Unmarshal([]byte(encoded), &closed) == nil {
		call.Closed = &protocol.LockCallClosed{Reason: protocol.LockClosedReason(closed.Reason), ClosedAtMs: closed.ClosedAt.UnixMilli()}
		if closed.FencingToken != 0 {
			call.Closed.FencingToken = new(closed.FencingToken)
		}
	}
	return call
}

// wholeMs returns t rounded down to the whole millisecond, in UTC.
func wholeMs(t time.Time) time.Time {
	return time.UnixMilli(t.UnixMilli()).UTC()
}
