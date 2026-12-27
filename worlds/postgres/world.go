// Package postgresworld implements a World on PostgreSQL, for production
// deployments where any number of application and worker processes share one
// database. Deliveries are rows in the database, which the processes that
// call Start claim and execute in process with the executor Open is given,
// or, without one, post to the app's flow route, which Flow serves.
package postgresworld

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/internal/nativecore"
	"github.com/eriicafes/go-workflow/worlds/rpc"

	"github.com/eriicafes/go-workflow/internal/flowroute"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/worldkit"
	"github.com/jackc/pgx/v5/pgxpool"
)

// DefaultDeploymentID is the deployment the World reports when
// Config.DeploymentID is empty, as the Workflow SDK's Postgres World does.
const DefaultDeploymentID = "postgres"

// Config configures the Postgres World.
type Config struct {
	// BaseURL is the app's absolute public URL, its origin and any base
	// path, which webhook URLs are made under. Empty uses
	// http://localhost:$PORT, or port 3000 when PORT is unset.
	BaseURL string
	// FlowURL is the absolute URL of the app's flow route, which a World
	// opened without an executor posts deliveries to. Empty uses
	// worldkit.FlowPath under WORKFLOW_LOCAL_BASE_URL, or under
	// http://localhost:$PORT and BaseURL's path.
	FlowURL string
	// HTTPPrefix is the path RPC serves the client endpoints under, such as
	// /internal/workflow. Empty uses /v1/workflow, and / serves them at the
	// root.
	HTTPPrefix string
	// URL is the PostgreSQL connection string, used by Open and ignored by
	// New. Empty uses WORKFLOW_POSTGRES_URL, or DATABASE_URL.
	URL string
	// Schema is the schema the World's tables live in, created when missing.
	// Empty uses workflow.
	Schema string
	// HookRetentionLimit caps a hook's token retention. Zero uses
	// WORKFLOW_POSTGRES_HOOK_RETENTION_LIMIT_DAYS, or 30 days.
	HookRetentionLimit time.Duration
	// PollInterval bounds how long the delivery loop and waiting reads sleep when
	// no notification arrives. Zero uses WORKFLOW_POSTGRES_POLL_INTERVAL_MS,
	// or 500ms.
	PollInterval time.Duration
	// Concurrency is the most deliveries the World executes at once once
	// started. Zero uses WORKFLOW_POSTGRES_WORKER_CONCURRENCY, or 50.
	Concurrency int
	// LeaseDuration is how long a claimed delivery stays hidden from other
	// processes. The process renews it while executing, so it only bounds how
	// soon a crashed process's delivery is retried. Zero uses 1 minute.
	LeaseDuration time.Duration
	// DataRetention is how long after a run finishes its data is deleted:
	// its inputs, outputs, errors, event payloads, hook metadata and stream
	// chunks. The run's rows are kept and read as expired. Zero uses
	// WORKFLOW_POSTGRES_DATA_RETENTION_DAYS, or keeps the data. A run created
	// with $retention "0" loses its data as it finishes, whatever
	// DataRetention is. Started Worlds enforce it, so every process sharing
	// the database should set the same value.
	DataRetention time.Duration
	// MetadataRetention is how long after a run finishes the run and every
	// row of it are deleted. A run with a hook whose token is still retained
	// is kept until that retention ends. Zero uses
	// WORKFLOW_POSTGRES_METADATA_RETENTION_DAYS, or keeps the runs. Started
	// Worlds enforce it like DataRetention.
	MetadataRetention time.Duration
	// EncryptionKeys are the root keys run payloads are encrypted with, each
	// from the run creation time its From names, so a key is rotated by
	// adding an entry. A run uses the newest entry at or before its creation
	// and a key derived from it for the run; runs created before the oldest
	// entry, or under an entry without a Key, are stored unencrypted. Nil
	// uses WORKFLOW_POSTGRES_ENCRYPTION_KEYS, a JSON array of
	// {"id", "from", "key"} entries, or leaves payloads unencrypted. Removing
	// an entry, or changing one, leaves its runs' payloads unreadable.
	EncryptionKeys []worlds.EncryptionKeyEntry
	// EncryptionKeyFunc resolves each run's key, for key schemes
	// EncryptionKeys doesn't cover. Every process must return the same key
	// for a run. It can't be combined with EncryptionKeys or
	// WORKFLOW_POSTGRES_ENCRYPTION_KEYS.
	EncryptionKeyFunc worlds.EncryptionKeyFunc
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
	// releases the rest in transactions of their own right after it, and a
	// started World releases what a stopped process left. Zero releases
	// everything in the run's end.
	MaxRunEndRecords int
	// SkipRecovery leaves the active runs alone when the World starts,
	// rather than queueing a flow for each of them again.
	SkipRecovery bool
	// DeploymentID is the deployment the World reports: runs started without
	// one record it, and with DeploymentAffinity their deliveries are
	// addressed to it. Empty uses "postgres".
	DeploymentID string
	// DeploymentAffinity declares that the World's executor delivers each
	// delivery to the deployment its QueueMeta.DeploymentID names, as a
	// remoteworld.Executor with a FlowURLFunc does. Runs then replay only on
	// the deployment they are pinned to. Leave it unset when the World's
	// deliveries all execute in one place.
	DeploymentAffinity bool
	// Now returns the time the World decides calls by, such as the time it
	// records an event at or a lock's lease expires by. Nil uses time.Now.
	// Deliveries and waiting reads keep to the database's clock and
	// time.Now.
	Now func() time.Time
}

const (
	// defaultPollIntervalMS is Config.PollInterval's default, in
	// milliseconds.
	defaultPollIntervalMS = 500
	// defaultConcurrency is Config.Concurrency's default. A step that waits
	// for a child run holds its delivery meanwhile, so a low limit starves
	// workflows that fan out.
	defaultConcurrency = 50
)

// positiveIntEnv returns the positive integer the environment variable name
// holds, or zero.
func positiveIntEnv(name string) int {
	value, err := strconv.Atoi(os.Getenv(name))
	if err != nil || value <= 0 {
		return 0
	}
	return value
}

// World is the Postgres World. It is safe for concurrent use, and any number
// of Worlds in any number of processes may share one database.
type World struct {
	qualifier
	pool       *pgxpool.Pool
	ownsPool   bool
	baseURL    string
	flowURL    string
	httpPrefix string
	// execute executes a delivery with the World's executor, or posts it to
	// the flow route.
	execute func(context.Context, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error)
	// queueKey is the app's queue key, which deliveries to its flow route
	// carry.
	queueKey string
	// encryptionKey resolves a run's key, or is nil when runs are stored
	// unencrypted.
	encryptionKey worlds.EncryptionKeyFunc
	interval      time.Duration
	concurrency   int
	lease         time.Duration
	notifier      *notifier
	// announcing tracks the notifications sent after commits, which Close
	// waits for.
	announcing sync.WaitGroup
	// limits are the World rules' limits: Config.HookRetentionLimit, and
	// Config's lock and run end limits.
	limits worlds.StoreLimits
	// skipRecovery is Config.SkipRecovery.
	skipRecovery bool
	// deploymentID is Config.DeploymentID, or its default.
	deploymentID string
	// deploymentAffinity is Config.DeploymentAffinity.
	deploymentAffinity bool
	// clock is Config.Now.
	clock func() time.Time
	// recovery guards recovered, which is set once the World recovered the
	// active runs.
	recovery  sync.Mutex
	recovered bool
	// lifecycle guards started and stop: Start's cancel of the delivery
	// loop, which workers waits for.
	lifecycle sync.Mutex
	started   bool
	stop      context.CancelFunc
	workers   sync.WaitGroup
}

// Open connects to config.URL, migrates the schema, and returns a World that
// owns the connection pool and closes it on Close. Once started, the World
// executes deliveries in process with executor, or posts them to
// Config.FlowURL when executor is nil. It returns worlds.ErrNoFunctions for
// an executor that holds no functions (see worlds.CheckExecutor).
func Open(ctx context.Context, config Config, executor worlds.Executor) (*World, error) {
	if config.URL == "" {
		config.URL = cmp.Or(os.Getenv("WORKFLOW_POSTGRES_URL"), os.Getenv("DATABASE_URL"))
	}
	if config.URL == "" {
		return nil, errors.New("workflow/postgres: URL is required")
	}
	pool, err := pgxpool.New(ctx, config.URL)
	if err != nil {
		return nil, fmt.Errorf("workflow/postgres: open: %w", err)
	}
	world, err := New(ctx, pool, config, executor)
	if err != nil {
		pool.Close()
		return nil, err
	}
	world.ownsPool = true
	return world, nil
}

// New migrates the schema in pool's database and returns a World that uses
// pool, executing deliveries as Open's does. The caller keeps owning pool,
// so Close does not close it.
func New(ctx context.Context, pool *pgxpool.Pool, config Config, executor worlds.Executor) (*World, error) {
	if pool == nil {
		return nil, errors.New("workflow/postgres: pool is required")
	}
	if err := worlds.CheckExecutor(executor); err != nil {
		return nil, err
	}
	encryptionKey, err := encryptionKeyFunc(config)
	if err != nil {
		return nil, err
	}
	baseURL := "http://localhost:" + cmp.Or(os.Getenv("PORT"), "3000")
	if config.BaseURL != "" {
		if baseURL, err = worlds.NormalizeBaseURL(config.BaseURL); err != nil {
			return nil, err
		}
	}
	flowURL, err := flowroute.LocalURL(config.FlowURL, baseURL)
	if err != nil {
		return nil, err
	}
	if config.PollInterval <= 0 {
		config.PollInterval = time.Duration(cmp.Or(positiveIntEnv("WORKFLOW_POSTGRES_POLL_INTERVAL_MS"), defaultPollIntervalMS)) * time.Millisecond
	}
	if config.Concurrency <= 0 {
		config.Concurrency = cmp.Or(positiveIntEnv("WORKFLOW_POSTGRES_WORKER_CONCURRENCY"), defaultConcurrency)
	}
	if config.LeaseDuration <= 0 {
		config.LeaseDuration = time.Minute
	}
	dataRetention, err := retentionSetting("DataRetention", dataRetentionEnv, config.DataRetention)
	if err != nil {
		return nil, err
	}
	metadataRetention, err := retentionSetting("MetadataRetention", metadataRetentionEnv, config.MetadataRetention)
	if err != nil {
		return nil, err
	}
	limit, err := hookRetentionLimit(config.HookRetentionLimit)
	if err != nil {
		return nil, err
	}
	// The native core compiles while the schema migrates.
	nativecore.Preload()
	schema := newQualifier(cmp.Or(config.Schema, defaultSchema))
	if err := migrate(ctx, pool, schema); err != nil {
		return nil, err
	}
	queueKey, err := loadQueueKey(ctx, pool, schema)
	if err != nil {
		return nil, err
	}
	clock := config.Now
	if clock == nil {
		clock = time.Now
	}
	world := &World{
		qualifier:          schema,
		limits:             worlds.StoreLimits{HookRetention: limit, MaxLockWaiters: config.MaxLockWaiters, MaxLockConcurrency: config.MaxLockConcurrency, MaxRunEndRecords: config.MaxRunEndRecords, DataRetention: dataRetention, MetadataRetention: metadataRetention},
		pool:               pool,
		baseURL:            baseURL,
		flowURL:            flowURL,
		queueKey:           queueKey,
		httpPrefix:         config.HTTPPrefix,
		encryptionKey:      encryptionKey,
		interval:           config.PollInterval,
		concurrency:        config.Concurrency,
		lease:              config.LeaseDuration,
		notifier:           newNotifier(pool),
		skipRecovery:       config.SkipRecovery,
		deploymentID:       cmp.Or(config.DeploymentID, DefaultDeploymentID),
		deploymentAffinity: config.DeploymentAffinity,
		clock:              clock,
	}
	world.execute = worlds.BoundExecutor{Executor: executor, Runtime: worldkit.NewRuntime(world, worldkit.WithBaseURL(world.baseURL))}.Execute
	if executor == nil {
		world.execute = world.post
	}
	return world, nil
}

// Start queues a flow for every active run unless Config.SkipRecovery, so a
// run whose process exited before it queued the run's delivery resumes, then
// executes deliveries in the background until ctx is cancelled or the World
// closes. With Config.DataRetention or Config.MetadataRetention set, it also
// enforces them. Any number of started Worlds in any number of processes may
// share one database, and each delivery runs in one of them at a time. A
// process that only starts and reads runs need not start its World.
//
// Runs parked on a hook or a wait are left alone, and a run's recovery flow
// is queued once while it lives, however many processes start. Starting a
// started World does nothing.
func (w *World) Start(ctx context.Context) error {
	w.lifecycle.Lock()
	defer w.lifecycle.Unlock()
	if w.started {
		return nil
	}
	if err := w.recoverOnce(ctx); err != nil {
		return fmt.Errorf("workflow/postgres: recover active runs: %w", err)
	}
	ctx, w.stop = context.WithCancel(ctx)
	w.started = true
	w.workers.Go(func() { w.work(ctx) })
	if w.limits.DataRetention > 0 || w.limits.MetadataRetention > 0 {
		w.workers.Go(func() { w.retentionLoop(ctx) })
	}
	return nil
}

// Close stops executing deliveries and waits for those in flight to return,
// then releases the World's notification connection and closes the
// connection pool when Open created it.
func (w *World) Close() {
	w.lifecycle.Lock()
	if w.stop != nil {
		w.stop()
	}
	w.lifecycle.Unlock()
	w.workers.Wait()
	w.announcing.Wait()
	w.notifier.close()
	if w.ownsPool {
		w.pool.Close()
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
		// An in-band write's consumedThrough is a column of its event.
		ConsumedThrough: true,
		// EventsCreateBatch refuses every item of an in-band batch after a
		// refused outcome.
		BatchOutcomeBarrier: true,
		// A rate limit key's tat is a row of workflow_rate_limits, reserved
		// under its lock in the transaction of the write it decides, batched
		// or not.
		RateLimits:        true,
		RateEventsInBatch: true,
		// A lock key's state is a row of workflow_lock_keys, decided under
		// its lock in the transaction of the lock write, and a run's lock
		// calls are reclaimed in the transaction that ends it. Lock writes
		// are not batched.
		Locks: true,
		// The World names a tick per lock key and deployment, and runs it
		// with LocksTick.
		LockTicks:          true,
		HookResumeDedup:    true,
		HookForceClaim:     true,
		DeploymentAffinity: w.deploymentAffinity,
	}
}

// Features reports the optional members the World implements.
func (w *World) Features() worlds.Features {
	// Long waits hop as the Workflow SDK's do on every World.
	return worlds.Features{Analytics: true, SetAttributes: true, DeleteData: true, CreateBatch: true, GetMany: true, EventsFeed: true}
}

// RPC returns a handler serving the World's RPC and stream endpoints under
// Config.HTTPPrefix, which clients such as world-remote and the web UI call.
// They are unauthenticated unless options protect them, such as
// rpc.WithClientToken.
func RPC(world *World, options ...rpc.Option) http.Handler {
	return rpc.Handler(world, world.httpPrefix, options...)
}

// Webhook returns the handler of the app's webhook route, worldkit.Webhook,
// authorized by the hook token in its URL. Mount it at
// worldkit.WebhookPath+"{token}".
func Webhook(world *World) http.Handler { return worldkit.Webhook(world) }

// recoverOnce recovers the active runs unless Config.SkipRecovery or the
// World already did.
func (w *World) recoverOnce(ctx context.Context) error {
	if w.skipRecovery {
		return nil
	}
	w.recovery.Lock()
	defer w.recovery.Unlock()
	if w.recovered {
		return nil
	}
	if err := w.recoverActiveRuns(ctx); err != nil {
		return err
	}
	w.recovered = true
	return nil
}

// Flow returns the app's flow route, which executes deliveries with
// executor. Mount it at worldkit.FlowPath, where a World opened without an
// executor posts them. It serves only deliveries that carry the app's queue
// key, which the World generates once and keeps in the database for every
// process sharing it; WORKFLOW_QUEUE_AUTH=off serves every delivery. It
// answers a request with a __health query parameter as worldkit.WithHealthCheck
// does.
//
// It panics with worlds.ErrNoFunctions when executor holds no functions (see
// worlds.CheckExecutor).
func Flow(world *World, executor worlds.Executor) http.Handler {
	if err := worlds.CheckExecutor(executor); err != nil {
		panic(err)
	}
	bound := worlds.BoundExecutor{Executor: executor, Runtime: worldkit.NewRuntime(world, worldkit.WithBaseURL(world.baseURL))}
	route := flowroute.Handler(worlds.WorkflowQueuePrefix, bound.Execute)
	return worldkit.WithHealthCheck(world, flowroute.RequireKey(route, func(presented string) bool {
		return flowroute.SameKey(presented, world.queueKey)
	}))
}

// post delivers message to the flow route with the app's queue key.
func (w *World) post(ctx context.Context, message worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
	return flowroute.Send(ctx, nil, w.flowURL, http.Header{flowroute.AuthHeader: {w.queueKey}}, message, meta)
}

// loadQueueKey returns the app's queue key, generating it when the
// database has none.
func loadQueueKey(ctx context.Context, pool *pgxpool.Pool, schema qualifier) (string, error) {
	if _, err := pool.Exec(ctx, schema.q(`INSERT INTO workflow.workflow_settings (name, value) VALUES ('queue_auth_key', $1) ON CONFLICT (name) DO NOTHING`), flowroute.NewKey()); err != nil {
		return "", fmt.Errorf("workflow/postgres: store the queue key: %w", err)
	}
	var key string
	if err := pool.QueryRow(ctx, schema.q(`SELECT value FROM workflow.workflow_settings WHERE name = 'queue_auth_key'`)).Scan(&key); err != nil {
		return "", fmt.Errorf("workflow/postgres: read the queue key: %w", err)
	}
	return key, nil
}

// EncryptionKeyForRun returns the key of a run's payloads, as
// Config.EncryptionKeys or Config.EncryptionKeyFunc resolve it, or nil when
// the run is stored unencrypted.
func (w *World) EncryptionKeyForRun(ctx context.Context, runID worlds.RunID, deploymentID string) ([]byte, error) {
	if w.encryptionKey == nil {
		return nil, nil
	}
	return w.encryptionKey(ctx, runID, deploymentID)
}

// hookRetentionLimit returns the cap on a hook's token retention:
// configured, WORKFLOW_POSTGRES_HOOK_RETENTION_LIMIT_DAYS, or 30 days.
func hookRetentionLimit(configured time.Duration) (time.Duration, error) {
	if configured > 0 {
		return configured, nil
	}
	if raw := os.Getenv("WORKFLOW_POSTGRES_HOOK_RETENTION_LIMIT_DAYS"); raw != "" {
		days, err := strconv.ParseFloat(raw, 64)
		if err != nil || days <= 0 {
			return 0, fmt.Errorf("workflow/postgres: WORKFLOW_POSTGRES_HOOK_RETENTION_LIMIT_DAYS must be a positive number of days, got %q", raw)
		}
		return time.Duration(days * float64(24*time.Hour)), nil
	}
	return 30 * 24 * time.Hour, nil
}
