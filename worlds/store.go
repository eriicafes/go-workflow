package worlds

import (
	"context"
	"errors"
	"time"

	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// A Store is a World whose writes the native core decides. It answers keyed
// reads and commits atomically, and nothing else: the core's sessions
// decide every write on it, a delivery's own events.create,
// events.createBatch and locks.tick, and a client's, which the World
// answers through the runtime's call sessions. Each write is one
// transaction, which Transact runs.
//
// The records, the writes and what a session adds around them are those of
// the native core's World rules (spec/world-rules.md in
// workflow-sdk-native).
type Store interface {
	// StoreConfig returns how the Store is configured.
	StoreConfig() StoreConfig
	// Transact runs one write's transaction. It calls write with a reader
	// of the transaction's records; write reads what the session asks for
	// and returns the commit that closes the transaction, which Transact
	// commits atomically: the commit's events, then its writes in order. It
	// returns ErrStoreConflict, committing nothing, when a record the
	// transaction read, or one of the commit's conditions, changed since
	// it was read, and write's error as it is, rolling the transaction
	// back. It may call write again in a new transaction, such as after a
	// deadlock.
	Transact(ctx context.Context, write func(read StoreReader) (protocol.StoreCommit, error)) error
}

// StoreReader reads records in a Store transaction: one record per read, in
// order, with None set for a record the Store does not hold.
type StoreReader func(reads []protocol.RulesRead) ([]protocol.RulesRecord, error)

// ErrStoreConflict is a Store's refusal of a commit whose records changed
// since its transaction read them. The session decides the write again.
var ErrStoreConflict = errors.New("workflow: the records a Store transaction read changed")

// StoreConfig is how a Store is configured.
type StoreConfig struct {
	// Tag partitions the Store's lock keys and the runs it serves; empty
	// for none.
	Tag string
	// Limits are the Store's limits on what the World rules decide.
	Limits StoreLimits
	// Conditions reports that the Store checks a commit's conditions, so a
	// delivery may decide a write from the records it holds instead of
	// reading them again.
	Conditions bool
	// Now is the Store's clock; nil for time.Now.
	Now func() time.Time
}

// StoreLimits are a Store's limits on what the World rules decide.
type StoreLimits struct {
	// HookRetention is the longest a hook token's retention may reach past
	// the World's clock.
	HookRetention time.Duration
	// MaxLockWaiters is the most calls that may wait on one lock key; a call
	// that would wait beyond it fails with waitlist_full. Zero leaves the
	// Workflow SDK's 100,000.
	MaxLockWaiters int
	// MaxLockConcurrency is the most concurrency a lock call may ask for; a
	// call asking for more fails with concurrency_too_high. Zero sets no
	// maximum.
	MaxLockConcurrency int
	// MaxRunEndRecords is the most record writes the release of an ended
	// run adds to one decision; what doesn't fit is left to runs.reclaim,
	// which the session continues the release with once the write commits.
	// Zero releases everything with the run's end.
	MaxRunEndRecords int
	// DataRetention is how long after a run ends its data is kept: the write
	// that ends a run sets its ExpiredAt that long after its end, and
	// runs.expire deletes the data once that has passed. Zero keeps the
	// data.
	DataRetention time.Duration
	// MetadataRetention is how long after a run ends runs.expire deletes the
	// run with every record of it, or later, once the token retention of its
	// last retained hook ends. Zero keeps the runs.
	MetadataRetention time.Duration
}
