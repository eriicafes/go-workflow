// Package localworld implements a World on a SQLite database in a local
// directory, for development and single-machine deployments. It queues
// deliveries in memory and executes them in process with the executor Open
// is given, or, without one, posts them to the app's flow route, which Flow
// serves. It keeps every run across restarts. Several processes may share a
// directory: the database serializes their writes.
package localworld

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/core"
	"github.com/eriicafes/go-workflow/internal/flowroute"
	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/rpc"
)

const (
	// defaultDir is the data directory when neither Config.Dir nor
	// WORKFLOW_LOCAL_DATA_DIR names one.
	defaultDir = ".workflow-data"
	// pollInterval is how often waiters check the database's data version
	// for writes made by other processes.
	pollInterval = 100 * time.Millisecond
)

var (
	// ErrNotPrepared is returned by World methods called before Prepare, and by
	// Clear on a World that is not prepared.
	ErrNotPrepared = errors.New("workflow/local: world is not prepared")
	// ErrClosed is returned by World methods called after Close or Clear.
	ErrClosed = errors.New("workflow/local: world is closed")
)

// DefaultDeploymentID is the deployment the local World reports when
// Config.DeploymentID is empty, as the Workflow SDK's local World reports
// dpl_local@<version>, without the version so that runs keep their
// deployment across upgrades.
const DefaultDeploymentID = "dpl_local"

// Config configures the local World.
type Config struct {
	// Dir is the data directory, which holds the database world.db. Empty
	// uses WORKFLOW_LOCAL_DATA_DIR, or .workflow-data.
	Dir string
	// Tag scopes the runs, hooks, and streams this World writes, such as a
	// test's. A tagged World reads and writes its tag's runs and untagged
	// ones by ID, recovers only its tag's runs, and Clear deletes only its
	// tag's data. RunsList lists the runs of every tag, and steps, events,
	// hooks, and streams are read whatever their tag. Empty is untagged.
	Tag string
	// BaseURL is the app's absolute public URL, its origin and any base
	// path, which webhook URLs are made under. Empty uses
	// http://localhost:$PORT, or port 3000 when PORT is unset.
	BaseURL string
	// FlowURL is the absolute URL of the app's flow route, which a World
	// opened without an executor posts deliveries to. Empty uses
	// core.FlowPath under WORKFLOW_LOCAL_BASE_URL, or under
	// http://localhost:$PORT and BaseURL's path.
	FlowURL string
	// HTTPPrefix is the path RPC serves the client endpoints under, such as
	// /internal/workflow. Empty uses /v1/workflow, and / serves them at the
	// root.
	HTTPPrefix string
	// Concurrency is how many deliveries execute at once. Zero uses
	// WORKFLOW_LOCAL_QUEUE_CONCURRENCY, or 1000.
	Concurrency int
	// HookRetentionLimit caps a hook's token retention. Zero uses
	// WORKFLOW_LOCAL_HOOK_RETENTION_LIMIT_DAYS, or 30 days.
	HookRetentionLimit time.Duration
	// MaxLockWaiters is the most calls that may wait on one lock key; a
	// call that would wait beyond it fails with lock_failed reason
	// waitlist_full. Zero allows the Workflow SDK's 100,000.
	MaxLockWaiters int
	// MaxLockConcurrency is the most concurrency a lock call may ask for; a
	// call asking for more fails with lock_failed reason
	// concurrency_too_high. Zero sets no maximum.
	MaxLockConcurrency int
	// MaxRunEndRecords is the most lock calls closed, lock key states,
	// hooks and tokens the transaction that ends a run releases; the World
	// releases the rest in transactions of their own right after it, and
	// Prepare releases what a stopped process left. Zero releases
	// everything in the run's end.
	MaxRunEndRecords int
	// SkipRecovery leaves the active runs of the World's tag alone when it
	// is prepared, rather than queueing each of them again.
	SkipRecovery bool
	// DeploymentID is the deployment the World reports: runs started without
	// one record it, and with DeploymentAffinity their deliveries are
	// addressed to it. Empty uses "dpl_local".
	DeploymentID string
	// DeploymentAffinity declares that the World's executor delivers each
	// delivery to the deployment its QueueMeta.DeploymentID names, as a
	// remoteworld.Executor with a FlowURLFunc does. Runs then replay only on
	// the deployment they are pinned to. Leave it unset when the World's
	// deliveries all execute in one place.
	DeploymentAffinity bool
	// Now returns the time the World decides calls by, such as the time it
	// records an event at or a lock's lease expires by. Nil uses time.Now.
	// Deliveries and waiting reads keep to time.Now.
	Now func() time.Time
}

// World is the local World. It stores events, run, step, wait, and hook
// views, and streams in a SQLite database, and queues deliveries in memory.
type World struct {
	// mu guards the lifecycle fields.
	mu           sync.RWMutex
	dir          string
	tag          string
	baseURL      string
	flowURL      string
	httpPrefix   string
	db           *database
	prepared     bool
	closed       bool
	skipRecovery bool
	// limits are the World rules' limits: the hook retention limit and
	// Config's lock and run end limits.
	limits runtime.RulesLimits
	// deploymentID is Config.DeploymentID, or its default.
	deploymentID string
	// deploymentAffinity is Config.DeploymentAffinity.
	deploymentAffinity bool
	// now is Config.Now.
	now func() time.Time
	// parent is Prepare's context, which ends delivery. ctx and cancel are
	// the current deliveries' context, which Clear replaces, and workers
	// counts them.
	parent  context.Context
	ctx     context.Context
	cancel  context.CancelFunc
	workers *sync.WaitGroup
	runtime *core.Runtime

	changesMu sync.Mutex
	changes   chan struct{}
	// deciding counts the rules decisions of writes in progress.
	deciding decisions

	queue *queue
	// execute executes a delivery with the World's executor, posts it to
	// the flow route, or is a test's stand-in.
	execute func(context.Context, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error)
}

// Open returns a World on config.Dir that executes deliveries in process
// with executor, or posts them to Config.FlowURL when executor is nil. It
// returns worlds.ErrNoFunctions for an executor that holds no functions (see
// worlds.CheckExecutor). Open reads no state, so call Prepare before using
// the World.
func Open(config Config, executor worlds.Executor) (*World, error) {
	if err := worlds.CheckExecutor(executor); err != nil {
		return nil, err
	}
	baseURL := "http://localhost:" + cmp.Or(os.Getenv("PORT"), "3000")
	if config.BaseURL != "" {
		normalized, err := worlds.NormalizeBaseURL(config.BaseURL)
		if err != nil {
			return nil, err
		}
		baseURL = normalized
	}
	flowURL, err := flowroute.LocalURL(config.FlowURL, baseURL)
	if err != nil {
		return nil, err
	}
	dir := config.Dir
	if dir == "" {
		dir = os.Getenv("WORKFLOW_LOCAL_DATA_DIR")
	}
	if dir == "" {
		dir = defaultDir
	}
	limit, err := hookRetentionLimit(config.HookRetentionLimit)
	if err != nil {
		return nil, err
	}
	world := &World{workers: &sync.WaitGroup{}, dir: dir, tag: config.Tag, baseURL: baseURL, flowURL: flowURL, httpPrefix: config.HTTPPrefix, limits: runtime.RulesLimits{HookRetention: limit, MaxLockWaiters: config.MaxLockWaiters, MaxLockConcurrency: config.MaxLockConcurrency, MaxRunEndRecords: config.MaxRunEndRecords}, skipRecovery: config.SkipRecovery, deploymentID: cmp.Or(config.DeploymentID, DefaultDeploymentID), deploymentAffinity: config.DeploymentAffinity, now: config.Now, changes: make(chan struct{})}
	if world.now == nil {
		world.now = time.Now
	}
	world.runtime = core.NewRuntime(world, core.WithBaseURL(baseURL))
	world.execute = worlds.BoundExecutor{Executor: executor, Runtime: world.runtime}.Execute
	if executor == nil {
		world.execute = world.post
	}
	world.queue = newQueue(world, queueConcurrency(config.Concurrency))
	return world, nil
}

// Prepare opens the database, creating its schema in a new directory,
// begins delivering queued work in the background, and queues every active
// run of the World's tag again unless Config.SkipRecovery: the queue is in
// memory, so a restart lost their messages. Cancelling ctx stops delivery.
//
// Every other World method returns ErrNotPrepared until Prepare succeeds.
// Prepare returns ErrClosed after Close, and nil when the World is already
// prepared.
func (w *World) Prepare(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return ErrClosed
	}
	if w.prepared {
		w.mu.Unlock()
		return nil
	}
	db, err := openDatabase(ctx, w.dir)
	if err != nil {
		w.mu.Unlock()
		return err
	}
	w.db, w.prepared = db, true
	w.parent = ctx
	w.ctx, w.cancel = context.WithCancel(ctx)
	w.mu.Unlock()
	if w.skipRecovery {
		return nil
	}
	return w.recoverActiveRuns(ctx)
}

// Close stops delivery, waits for in-flight deliveries to return, and closes
// the database. Queued deliveries are lost: the next Prepare queues the
// active runs again. Later calls to World methods return ErrClosed, and
// closing twice returns nil.
func (w *World) Close() error {
	if !w.stop(false) {
		return nil
	}
	return w.release()
}

// Clear deletes the World's data: a tagged World's runs, everything they
// own, and its hooks and streams, and an untagged World's whole database.
// Deliveries in flight are cancelled first, and the World stays open for
// new work. It returns ErrNotPrepared unless the World is prepared.
func (w *World) Clear(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	db, err := w.usable()
	if err != nil {
		return err
	}
	w.mu.Lock()
	cancel, workers := w.cancel, w.workers
	w.ctx, w.cancel = context.WithCancel(w.parent)
	w.workers = &sync.WaitGroup{}
	w.mu.Unlock()
	cancel()
	w.signal()
	workers.Wait()
	if err := db.update(ctx, func(tx *sqlTx) error { return clearTag(ctx, tx, w.tag) }); err != nil {
		return err
	}
	db.maintain(ctx)
	return nil
}

// stop rejects new calls, cancels delivery, and waits for workers. It reports
// false when the World was already closed, or not started when requireStarted.
func (w *World) stop(requireStarted bool) bool {
	w.mu.Lock()
	if w.closed || requireStarted && !w.prepared {
		w.mu.Unlock()
		return false
	}
	w.closed = true
	cancel, workers := w.cancel, w.workers
	w.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	w.signal()
	workers.Wait()
	return true
}

func (w *World) release() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.prepared = false
	if w.db == nil {
		return nil
	}
	err := w.db.close()
	w.db = nil
	return err
}

// usable returns the World's database while it is prepared and open.
func (w *World) usable() (*database, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	switch {
	case w.closed:
		return nil, ErrClosed
	case !w.prepared:
		return nil, ErrNotPrepared
	}
	return w.db, nil
}

// read runs fn on a snapshot of the database.
func (w *World) read(ctx context.Context, fn func(*store) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	db, err := w.usable()
	if err != nil {
		return err
	}
	err = db.view(ctx, func(tx *sqlTx) error { return fn(&store{ctx: ctx, q: db.reads.in(tx), tag: w.tag, now: w.now}) })
	db.reads.prepare(ctx)
	return err
}

// write runs fn in a write transaction, which commits when fn returns nil,
// and signals waiters after a commit.
func (w *World) write(ctx context.Context, fn func(*store) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	db, err := w.usable()
	if err != nil {
		return err
	}
	err = db.update(ctx, func(tx *sqlTx) error { return fn(&store{ctx: ctx, q: db.writes.in(tx), tag: w.tag, now: w.now}) })
	db.writes.prepare(ctx)
	if err != nil {
		return err
	}
	w.signal()
	return nil
}

// mark is what a waiter takes before it reads, so a change made while it
// reads is never missed: the channel the next change this process commits
// closes, and the database's data version.
type mark struct {
	changed <-chan struct{}
	version int64
}

// mark returns the waiter's mark.
func (w *World) mark(ctx context.Context) (mark, error) {
	w.changesMu.Lock()
	changed := w.changes
	w.changesMu.Unlock()
	db, err := w.usable()
	if err != nil {
		return mark{}, err
	}
	version, err := db.dataVersion(ctx)
	return mark{changed: changed, version: version}, err
}

func (w *World) signal() {
	w.changesMu.Lock()
	close(w.changes)
	w.changes = make(chan struct{})
	w.changesMu.Unlock()
}

// waitChange waits until this process commits a change after m, the
// timer fires or ctx ends. Every pollInterval it checks the data version
// for a change another process committed, without reading the data.
func (w *World) waitChange(ctx context.Context, m mark, timer <-chan time.Time) error {
	poll := time.NewTicker(pollInterval)
	defer poll.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer:
			return nil
		case <-m.changed:
			return nil
		case <-poll.C:
			db, err := w.usable()
			if err != nil {
				return err
			}
			version, err := db.dataVersion(ctx)
			if err != nil || version != m.version {
				return err
			}
		}
	}
}

func (w *World) DeploymentID() string { return w.deploymentID }
func (w *World) Analytics() worlds.Analytics {
	return analytics{LogAnalytics: worlds.LogAnalytics{World: w}, world: w}
}
func (w *World) Capabilities() worlds.Capabilities {
	return worlds.Capabilities{
		HookRetention:   &worlds.Active{Active: true},
		AtomicStartHook: &worlds.Active{Active: true},
		MaxConcurrency:  true,
		InBandFence:     true,
		// An in-band write's ConsumedThrough is stored on its event.
		ConsumedThrough: true,
		// An in-band batch refuses every event after an outcome it refused.
		BatchOutcomeBarrier: true,
		// A rate limit key's next free slot is a row, reserved in the
		// transaction of its rate_created, in a batch too.
		RateLimits:        true,
		RateEventsInBatch: true,
		// A lock key's holders and queue are a row, decided on in the
		// transaction of the lock write, and a run's calls are reclaimed in
		// the transaction that ends it. Lock answers name ticks.
		Locks:              true,
		LockTicks:          true,
		HookResumeDedup:    true,
		HookForceClaim:     true,
		DeploymentAffinity: w.deploymentAffinity,
	}
}

// Features reports the optional members the World implements.
func (w *World) Features() worlds.Features {
	// Long waits hop as the Workflow SDK's do on every World.
	return worlds.Features{Analytics: true, SetAttributes: true, DeleteData: true, CreateBatch: true, GetMany: true, MaxQueueDelay: worlds.WaitContinuationMaxDelay}
}

// RPC returns a handler serving the World's RPC and stream endpoints under
// Config.HTTPPrefix, which clients such as world-remote and the web UI call.
// They are unauthenticated unless options protect them, such as
// rpc.WithClientToken.
func RPC(world *World, options ...rpc.Option) http.Handler {
	return rpc.Handler(world, world.httpPrefix, options...)
}

// Webhook returns the handler of the app's webhook route, core.Webhook,
// authorized by the hook token in its URL. Mount it at
// core.WebhookPath+"{token}".
func Webhook(world *World) http.Handler { return core.Webhook(world) }

// Flow returns the app's flow route, which executes deliveries with
// executor. Mount it at core.FlowPath, where a World opened without an
// executor posts them. It serves only deliveries that carry the app's queue
// key, which it writes to the file queue-auth-key in the data directory for
// the app's other processes to send, as the Workflow SDK's Local World does;
// WORKFLOW_QUEUE_AUTH=off serves every delivery. It answers a request with a
// __health query parameter as core.WithHealthCheck does.
//
// It panics with worlds.ErrNoFunctions when executor holds no functions (see
// worlds.CheckExecutor).
func Flow(world *World, executor worlds.Executor) http.Handler {
	if err := worlds.CheckExecutor(executor); err != nil {
		panic(err)
	}
	key := queueKeyOf(world.dir)
	key.regenerate()
	bound := worlds.BoundExecutor{Executor: executor, Runtime: world.runtime}
	route := flowroute.Handler(worlds.WorkflowQueuePrefix, bound.Execute)
	return core.WithHealthCheck(flowroute.RequireKey(route, key.verify))
}

// post delivers message to the flow route with the app's queue key, reading
// the key again when the route refuses it.
func (w *World) post(ctx context.Context, message worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
	key := queueKeyOf(w.dir)
	header := http.Header{}
	if current := key.current(); current != "" {
		header.Set(flowroute.AuthHeader, current)
	}
	result, err := flowroute.Send(ctx, nil, w.flowURL, header, message, meta)
	if errors.Is(err, flowroute.ErrUnauthorized) {
		key.refresh()
	}
	return result, err
}
