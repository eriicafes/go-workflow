// Package testworld implements a World in memory, for tests. It keeps nothing
// across processes and is not meant for production use.
package testworld

import (
	"context"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/core"
)

const baseURL = "http://localhost"

// World is the in-memory World. It is safe for concurrent use, and its base
// URL is http://localhost/v1/workflow.
type World struct {
	mu sync.RWMutex
	// encryptionKey is what WithEncryptionKeyFunc set.
	encryptionKey worlds.EncryptionKeyFunc
	ctx           context.Context
	cancel        context.CancelFunc
	executor      worlds.BoundExecutor
	runs          map[worlds.RunID]worlds.Run
	// seqInBand holds each run's in-band position, run_created's included.
	seqInBand map[worlds.RunID]int
	// snapshots holds each run's snapshot envelope.
	snapshots map[worlds.RunID][]byte
	events    map[worlds.RunID][]worlds.Event
	steps     map[worlds.RunID]map[worlds.StepID]worlds.Step
	hooks     map[worlds.HookID]worlds.Hook
	// disposals holds each disposed hook's run and, after a forced claim,
	// the claimant. The hook itself is deleted.
	disposals map[worlds.HookID]hookDisposal
	tokens    map[string]worlds.HookID
	streams   map[worlds.RunID]map[string]*memoryStream
	queued    []queuedMessage
	// handedOff counts the handoffs of each message, which do not count as
	// attempts.
	handedOff map[string]int
	// resumes holds each deduplicated resume's digest and event, by run
	// and resume ID.
	resumes map[string]resumeClaim
	// startDecisions holds the refused start hook candidates.
	startDecisions map[worlds.RunID]worlds.StartHookDecision
	// flowGates lets one flow of each run execute at a time.
	flowGates map[worlds.RunID]chan struct{}
	// tickGates lets one delivery of each lock tick execute at a time.
	tickGates map[string]chan struct{}
	autoRun   bool
	// rateTats holds each rate limit key's next free slot.
	rateTats map[string]time.Time
	// lockStates holds each lock key's state, and lockCalls each run's lock
	// calls, by correlation ID, with how each ended.
	lockStates map[string]worlds.LockKeyState
	lockCalls  map[worlds.RunID]map[string]*lockCall
	// lockTicks holds the lock key and deployment of each tick the World
	// named.
	lockTicks map[string]lockTickTarget
	// maxLockWaiters is the most calls that may wait on one lock key, or
	// worlds.MaxLockWaiters when 0.
	maxLockWaiters int
	// clock is what WithClock set.
	clock func() time.Time

	changesMu sync.Mutex
	changes   chan struct{}
}

// Close stops delivering queued work, and deliveries already running see
// their context cancelled. State stays readable.
func (w *World) Close()             { w.cancel() }
func (*World) BaseURL() string      { return baseURL }
func (*World) DeploymentID() string { return "" }
func (w *World) Analytics() worlds.Analytics {
	return analytics{LogAnalytics: worlds.LogAnalytics{World: w}, world: w}
}
func (w *World) Capabilities() worlds.Capabilities {
	return worlds.Capabilities{
		HookRetention:   &worlds.Active{Active: true},
		AtomicStartHook: &worlds.Active{Active: true},
		MaxConcurrency:  true,
		InBandFence:     true,
		HookResumeDedup: true,
		HookForceClaim:  true,
		// An in-band write's ConsumedThrough is stored on its event.
		ConsumedThrough: true,
		// An in-band batch refuses every item behind an outcome it refused.
		BatchOutcomeBarrier: true,
		// Each rate limit key's next free slot is reserved in the write, and
		// a batch decides its rate events as single writes do.
		RateLimits:        true,
		RateEventsInBatch: true,
		// Each lock key's holders and queue are decided on in the write, a
		// run's calls are reclaimed in the write that ends it, and the
		// World names a tick per waiting key and deployment.
		Locks:     true,
		LockTicks: true,
	}
}

// Features reports the optional members the World implements.
func (w *World) Features() worlds.Features {
	return worlds.Features{Analytics: true, SetAttributes: true, DeleteData: true, CreateBatch: true}
}

// Option configures a World.
type Option func(*World)

// WithClock makes the World read the time it decides calls by from now,
// rather than time.Now. Deliveries and waiting reads keep to time.Now.
func WithClock(now func() time.Time) Option {
	return func(w *World) { w.clock = now }
}

// WithEncryptionKeyFunc makes the World encrypt each run's payloads with the
// key keyFunc resolves for it, as the SDK's tests give a World a
// getEncryptionKeyForRun.
func WithEncryptionKeyFunc(keyFunc worlds.EncryptionKeyFunc) Option {
	return func(w *World) { w.encryptionKey = keyFunc }
}

// New returns a World that executes deliveries with executor in-process, each
// in its own goroutine once it is due. A nil executor fails each run as
// unregistered. It panics with worlds.ErrNoFunctions when executor holds no
// workflow functions (see worlds.CheckExecutor), as when a test of workflows marked with
// //use: directives does not run through the workflow command.
func New(executor worlds.Executor, options ...Option) *World {
	return newWorld(true, executor, options)
}

// NewManual returns a World that records deliveries without executing them.
// Tests execute them with executor through QueuedMessages and acknowledge
// each with Acknowledge. It panics as New does.
func NewManual(executor worlds.Executor, options ...Option) *World {
	return newWorld(false, executor, options)
}

func newWorld(autoRun bool, executor worlds.Executor, options []Option) *World {
	if err := worlds.CheckExecutor(executor); err != nil {
		panic(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	w := &World{ctx: ctx, cancel: cancel, runs: make(map[worlds.RunID]worlds.Run), seqInBand: make(map[worlds.RunID]int), snapshots: make(map[worlds.RunID][]byte), events: make(map[worlds.RunID][]worlds.Event), steps: make(map[worlds.RunID]map[worlds.StepID]worlds.Step), hooks: make(map[worlds.HookID]worlds.Hook), disposals: make(map[worlds.HookID]hookDisposal), tokens: make(map[string]worlds.HookID), streams: make(map[worlds.RunID]map[string]*memoryStream), autoRun: autoRun, handedOff: make(map[string]int), resumes: make(map[string]resumeClaim), startDecisions: make(map[worlds.RunID]worlds.StartHookDecision), flowGates: make(map[worlds.RunID]chan struct{}), tickGates: make(map[string]chan struct{}), rateTats: make(map[string]time.Time), lockStates: make(map[string]worlds.LockKeyState), lockCalls: make(map[worlds.RunID]map[string]*lockCall), lockTicks: make(map[string]lockTickTarget), changes: make(chan struct{})}
	w.executor = worlds.BoundExecutor{Executor: executor, Runtime: core.NewRuntime(w)}
	for _, option := range options {
		option(w)
	}
	return w
}

// now returns the time by the World's clock, in UTC.
func (w *World) now() time.Time {
	if w.clock == nil {
		return time.Now().UTC()
	}
	return w.clock().UTC()
}

// notify wakes every waiter after a state mutation.
func (w *World) notify() {
	w.changesMu.Lock()
	close(w.changes)
	w.changes = make(chan struct{})
	w.changesMu.Unlock()
}

// changed returns a channel closed by the next state mutation. Waiters take it
// before reading so a concurrent mutation is never missed. Waiting on it
// instead of polling also lets testing/synctest advance its fake clock while a
// run sleeps.
func (w *World) changed() <-chan struct{} {
	w.changesMu.Lock()
	defer w.changesMu.Unlock()
	return w.changes
}

// EncryptionKeyForRun returns the key of a run's payloads, as the function
// WithEncryptionKeyFunc set resolves it, or nil when it set none.
func (w *World) EncryptionKeyForRun(ctx context.Context, runID worlds.RunID, deploymentID string) ([]byte, error) {
	if w.encryptionKey == nil {
		return nil, nil
	}
	return w.encryptionKey(ctx, runID, deploymentID)
}

// resumeClaim is a deduplicated resume: its payload digest and the event it
// committed.
type resumeClaim struct {
	hookID  worlds.HookID
	digest  string
	eventID worlds.EventID
}

// hookDisposal records a disposed hook.
type hookDisposal struct {
	runID          worlds.RunID
	forceClaimedBy *worlds.HookClaimedFrom
}
