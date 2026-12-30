// Package localworld implements a World on a SQLite database in a local
// directory, for development and single-machine deployments. It queues
// deliveries in memory and executes them in process with Config.Executor, or,
// without one, posts them to the app's flow route, which Flow serves. It
// keeps every run across restarts. Several processes may share a directory:
// the database serializes their writes.
package localworld

import (
	"cmp"
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/internal/appurl"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/worldkit"
)

const (
	// defaultDir is the data directory when neither Config.DataDir nor
	// WORKFLOW_LOCAL_DATA_DIR names one.
	defaultDir = ".workflow-data"
	// pollInterval is how often waiters check the database's data version
	// for writes made by other processes.
	pollInterval = 100 * time.Millisecond
)

// ErrClosed is returned by World methods called after Close.
var ErrClosed = errors.New("workflow/local: world is closed")

// DefaultDeploymentID is the deployment the local World reports when
// Config.DeploymentID is empty, as the Workflow SDK's local World reports
// dpl_local@<version>, without the version so that runs keep their
// deployment across upgrades.
const DefaultDeploymentID = "dpl_local"

// Config configures the local World.
type Config struct {
	// Executor executes deliveries in this process, such as
	// workflow.Registered().
	Executor worlds.Executor
	// BaseURL is the URL of the app that serves the flow route, its origin
	// and any base path, which a World without an Executor posts deliveries
	// to at worldkit.FlowPath. Empty uses WORKFLOW_LOCAL_BASE_URL, or
	// http://localhost:$PORT, with port 3000 when PORT is unset.
	BaseURL string
	// PublicURL is the app's absolute public URL, its origin and any base
	// path, which webhook URLs are made under. Empty uses
	// WORKFLOW_PUBLIC_URL, https://$VERCEL_URL, or http://localhost:$PORT,
	// with port 3000 when PORT is unset.
	PublicURL string
	// DataDir is the data directory, which holds the database world.db. Empty
	// uses WORKFLOW_LOCAL_DATA_DIR, or .workflow-data.
	DataDir string
	// Tag scopes the runs, hooks, and streams this World writes, such as a
	// test's. A tagged World reads and writes its tag's runs and untagged
	// ones by ID, recovers only its tag's runs, and Clear deletes only its
	// tag's data. RunsList lists the runs of every tag, and steps, events,
	// hooks, and streams are read whatever their tag. Empty is untagged.
	Tag string
	// QueueConcurrency is how many deliveries execute at once. Zero uses
	// WORKFLOW_LOCAL_QUEUE_CONCURRENCY, or 1000.
	QueueConcurrency int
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
	// Open releases what a stopped process left. Zero releases
	// everything in the run's end.
	MaxRunEndRecords int
	// RecoverActiveRuns is whether opening the World queues each active run
	// of its tag again. Turn it off in a process that opens the directory
	// beside the one running its workflows. Nil uses
	// WORKFLOW_LOCAL_RECOVER_ACTIVE_RUNS, or true.
	RecoverActiveRuns *bool
	// Analytics is whether the World serves its analytics namespace. Nil uses
	// WORKFLOW_LOCAL_ANALYTICS, or true.
	Analytics *bool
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

// World is the local World. It stores its data in a SQLite database and
// queues deliveries in memory.
type World struct {
	// mu guards the lifecycle fields.
	mu      sync.RWMutex
	closed  bool
	dir     string
	tag     string
	baseURL string
	db      *database
	// limits are the World rules' limits: the hook retention limit and
	// Config's lock and run end limits.
	limits worlds.StoreLimits
	// deploymentID is Config.DeploymentID, or its default.
	deploymentID string
	// analytics is Config.Analytics, or its default.
	analytics bool
	// deploymentAffinity is Config.DeploymentAffinity.
	deploymentAffinity bool
	// now is Config.Now.
	now func() time.Time
	// parent is the context every ctx derives from.
	parent context.Context
	// ctx is the current deliveries' context, which Clear replaces.
	ctx context.Context
	// cancel cancels ctx.
	cancel context.CancelFunc
	// workers counts the current deliveries.
	workers *sync.WaitGroup
	runtime *worldkit.Runtime

	changesMu sync.Mutex
	changes   chan struct{}

	queue *queue
	// execute executes a delivery with the World's executor, posts it to
	// the flow route, or is a test's stand-in.
	execute func(context.Context, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error)
}

var (
	_ worlds.World                     = (*World)(nil)
	_ worlds.Store                     = (*World)(nil)
	_ worlds.EventsSubscriber          = (*World)(nil)
	_ worlds.RunReadBatches            = (*World)(nil)
	_ worlds.Snapshots                 = (*World)(nil)
	_ worlds.StreamWriteSessionCreator = (*World)(nil)
)

// Open opens the database in Config.DataDir, creating it when there is none,
// begins delivering queued work in the background, and queues every active
// run of the World's tag again unless Config.RecoverActiveRuns is false: the
// queue is in memory, so a restart lost their messages. Deliveries posted
// before the app serves its flow route are posted again until it does.
//
// ctx bounds only the opening. Open returns worlds.ErrNoFunctions for an
// executor that holds no functions (see worlds.CheckExecutor).
func Open(ctx context.Context, config Config) (*World, error) {
	if err := worlds.CheckExecutor(config.Executor); err != nil {
		return nil, err
	}
	if err := worlds.CheckSpecVersion((&World{}).Capabilities()); err != nil {
		return nil, err
	}
	publicURL, err := appurl.Public(config.PublicURL)
	if err != nil {
		return nil, err
	}
	baseURL, err := appurl.Base(config.BaseURL)
	if err != nil {
		return nil, err
	}
	limit, err := hookRetentionLimit(config.HookRetentionLimit)
	if err != nil {
		return nil, err
	}
	world := &World{
		dir:                cmp.Or(config.DataDir, os.Getenv("WORKFLOW_LOCAL_DATA_DIR"), defaultDir),
		tag:                config.Tag,
		baseURL:            cmp.Or(baseURL, appurl.Localhost()),
		limits:             worlds.StoreLimits{HookRetention: limit, MaxLockWaiters: config.MaxLockWaiters, MaxLockConcurrency: config.MaxLockConcurrency, MaxRunEndRecords: config.MaxRunEndRecords},
		deploymentID:       cmp.Or(config.DeploymentID, DefaultDeploymentID),
		analytics:          enabled(config.Analytics, "WORKFLOW_LOCAL_ANALYTICS"),
		deploymentAffinity: config.DeploymentAffinity,
		now:                config.Now,
		workers:            &sync.WaitGroup{},
		changes:            make(chan struct{}),
	}
	if world.now == nil {
		world.now = time.Now
	}
	world.runtime = worldkit.NewRuntime(world, worldkit.WithPublicURL(publicURL))
	world.execute = world.post
	if config.Executor != nil {
		world.execute = worlds.BoundExecutor{Executor: config.Executor, Runtime: world.runtime}.Execute
	}
	world.queue = newQueue(world, queueConcurrency(config.QueueConcurrency))
	if world.db, err = openDatabase(ctx, world.dir); err != nil {
		return nil, err
	}
	world.parent = context.WithoutCancel(ctx)
	world.ctx, world.cancel = context.WithCancel(world.parent)
	if enabled(config.RecoverActiveRuns, "WORKFLOW_LOCAL_RECOVER_ACTIVE_RUNS") {
		if err := world.recoverActiveRuns(ctx); err != nil {
			_ = world.Close()
			return nil, err
		}
	}
	return world, nil
}

// enabled reports whether an option is on: as configured, or as the variable
// env sets it, or on when that is neither 0 nor false.
func enabled(configured *bool, env string) bool {
	if configured != nil {
		return *configured
	}
	value := os.Getenv(env)
	return value != "0" && !strings.EqualFold(value, "false")
}

// Close stops delivery, waits for in-flight deliveries to return, and closes
// the database. Queued deliveries are lost: the next Open queues the active
// runs again. Later calls to World methods return ErrClosed, and closing
// twice returns nil.
func (w *World) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	cancel, workers := w.cancel, w.workers
	w.mu.Unlock()
	cancel()
	w.signal()
	workers.Wait()
	return w.db.close()
}

// Clear deletes the World's data: a tagged World's runs, everything they
// own, and its hooks and streams, and an untagged World's whole database.
// Deliveries in flight are cancelled first, and the World stays open for
// new work.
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

// Analytics returns nil when Config.Analytics is off.
func (w *World) Analytics() worlds.Analytics {
	if !w.analytics {
		return nil
	}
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
		// the transaction that ends it.
		Locks:              true,
		HookResumeDedup:    true,
		HookForceClaim:     true,
		DeploymentAffinity: w.deploymentAffinity,
	}
}

// Features reports the optional members the World implements.
func (w *World) Features() worlds.Features {
	// Long waits hop as the Workflow SDK's do on every World.
	return worlds.Features{Analytics: w.analytics, SetAttributes: true, DeleteData: true, CreateBatch: true, GetMany: true, EventsFeed: true}
}

func (w *World) DeploymentID() string { return w.deploymentID }

// usable returns the World's database while it is open.
func (w *World) usable() (*database, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.closed {
		return nil, ErrClosed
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

// mark is what a waiter takes before it reads, so a change made while it
// reads is never missed: the channel the next change this process commits
// closes, and the database's data version.
type mark struct {
	changed <-chan struct{}
	version int64
}
