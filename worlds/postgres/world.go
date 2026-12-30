// Package postgresworld implements a World on PostgreSQL, for production
// deployments where any number of application and worker processes share one
// database. Deliveries are Graphile Worker jobs, which the workers of a World
// with a Config.Executor execute in process, and those of one with a
// Config.BaseURL post to the app's flow route, which Flow serves. A World with
// neither runs no workers, and leaves its deliveries to other processes.
package postgresworld

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/eriicafes/go-workflow/internal/appurl"
	"github.com/eriicafes/go-workflow/internal/nativecore"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/postgres/internal/graphile"
	"github.com/eriicafes/go-workflow/worlds/worldkit"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// DefaultDeploymentID is the deployment the World reports when
// Config.DeploymentID is empty, as the Workflow SDK's Postgres World does.
const DefaultDeploymentID = "postgres"

const (
	// defaultPollIntervalMS is Config.PollInterval's default, in
	// milliseconds.
	defaultPollIntervalMS = 500
	// defaultConcurrency is Config.QueueConcurrency's default. A step that waits
	// for a child run holds its delivery meanwhile, so a low limit starves
	// workflows that fan out.
	defaultConcurrency = 50
	// defaultJobPrefix is Config.JobPrefix's default.
	defaultJobPrefix = "workflow_"
	// defaultJobLockStale is Config.JobLockStale's default.
	defaultJobLockStale = 5 * time.Minute
	// defaultMaxPoolSize is Config.MaxPoolSize's default.
	defaultMaxPoolSize = 10
	// defaultShutdownGrace is Config.ShutdownGrace's default.
	defaultShutdownGrace = 5 * time.Second
)

// keyList is the Postgres World's root key list scheme, as the SDK's
// Postgres World keys runs.
var keyList = worlds.EncryptionKeyList{World: "Postgres", Env: "WORKFLOW_POSTGRES_ENCRYPTION_KEYS", Label: "workflow-postgres"}

// Config configures the Postgres World.
type Config struct {
	// Executor executes deliveries in this process, such as
	// workflow.Registered().
	Executor worlds.Executor
	// BaseURL is the URL of the app that serves the flow route, its origin
	// and any base path, which a World without an Executor posts deliveries
	// to at worldkit.FlowPath. It need only be reachable from this process.
	// Empty uses WORKFLOW_LOCAL_BASE_URL.
	BaseURL string
	// PublicURL is the app's absolute public URL, its origin and any base
	// path, which webhook URLs are made under. Empty uses
	// WORKFLOW_PUBLIC_URL, https://$VERCEL_URL, or http://localhost:$PORT,
	// with port 3000 when PORT is unset.
	PublicURL string
	// SkipWorkers runs no workers in this process, whatever Executor and
	// BaseURL are. WORKFLOW_POSTGRES_SKIP_WORKERS=1 does too.
	SkipWorkers bool
	// ConnectionString is the PostgreSQL connection string. Empty uses
	// WORKFLOW_POSTGRES_URL, DATABASE_URL, POSTGRES_URL, or
	// WORKFLOW_POSTGRES_DIRECT_URL.
	ConnectionString string
	// DirectConnectionString connects to the same database without a
	// transaction-mode pooler, for migrations and for the connection that
	// listens for notifications. Empty uses the variable that pairs with the
	// one ConnectionString came from: WORKFLOW_POSTGRES_DIRECT_URL with any,
	// DATABASE_URL_UNPOOLED with DATABASE_URL, and POSTGRES_URL_NON_POOLING
	// with POSTGRES_URL, or with DATABASE_URL unless POSTGRES_URL differs.
	// Without one, or with ConnectionString or Pool set, both use the
	// World's pool.
	DirectConnectionString string
	// Pool is a connection pool to use in place of ConnectionString's. The
	// caller keeps owning it, so Close does not close it.
	Pool *pgxpool.Pool
	// PreparedStatements is whether the World's queries use named prepared
	// statements. Set it to false for transaction-mode poolers that don't
	// support them, such as Supabase's shared pooler. Nil is true unless
	// WORKFLOW_POSTGRES_PREPARED_STATEMENTS is 0 or false. Pool keeps its own
	// DefaultQueryExecMode.
	PreparedStatements *bool
	// MaxPoolSize is the most connections the World's own pool opens, beside
	// one that listens for notifications. Zero uses
	// WORKFLOW_POSTGRES_MAX_POOL_SIZE, the connection string's
	// pool_max_conns, or 10.
	MaxPoolSize int
	// Schema is the schema the World's tables live in, created when missing.
	// Empty uses workflow.
	Schema string
	// GraphileSchema is the schema Graphile Worker's tables live in, created
	// when missing. Empty uses GRAPHILE_WORKER_SCHEMA, or graphile_worker.
	GraphileSchema string
	// JobPrefix starts the names of the World's Graphile Worker tasks. Apps
	// that share a database need prefixes of their own, which keep their
	// deliveries, startup recovery, retention, rate limits and locks apart.
	// Empty uses WORKFLOW_POSTGRES_JOB_PREFIX, or workflow_.
	JobPrefix string
	// Namespace is the queue namespace Flow serves, and the one startup
	// recovery queues the runs that record none on. Empty uses
	// WORKFLOW_QUEUE_NAMESPACE.
	Namespace string
	// HookRetentionLimit caps a hook's token retention. Zero uses
	// WORKFLOW_POSTGRES_HOOK_RETENTION_LIMIT_DAYS, or 30 days.
	HookRetentionLimit time.Duration
	// PollInterval bounds how long the delivery loop and waiting reads sleep when
	// no notification arrives. Zero uses WORKFLOW_POSTGRES_POLL_INTERVAL_MS,
	// or 500ms.
	PollInterval time.Duration
	// QueueConcurrency is the most deliveries the World executes at once
	// Zero uses WORKFLOW_POSTGRES_WORKER_CONCURRENCY, or 50.
	QueueConcurrency int
	// ShutdownGrace is how long Close lets the deliveries in flight finish
	// before it cancels them. Zero uses WORKFLOW_POSTGRES_SHUTDOWN_GRACE_MS,
	// or 5 seconds, and a negative value cancels them at once.
	ShutdownGrace time.Duration
	// JobLockStale is how long the lock of a delivery may go unrenewed
	// before another process releases it for redelivery. A process renews the
	// locks of the deliveries it executes, so it only bounds how soon a crashed
	// process's deliveries are retried. Zero uses
	// WORKFLOW_POSTGRES_JOB_LOCK_STALE_SECONDS, or 5 minutes, and a negative
	// value, like the variable's 0, neither renews nor releases locks.
	JobLockStale time.Duration
	// DataRetention is how long after a run finishes its data is deleted:
	// its inputs, outputs, errors, event payloads, hook metadata and stream
	// chunks. The run's rows are kept and read as expired. Zero uses
	// WORKFLOW_POSTGRES_DATA_RETENTION_DAYS, or keeps the data. A run created
	// with $retention "0" loses its data as it finishes, whatever
	// DataRetention is. Worlds with workers enforce it, so every process sharing
	// the database should set the same value.
	DataRetention time.Duration
	// MetadataRetention is how long after a run finishes the run and every
	// row of it are deleted. A run with a hook whose token is still retained
	// is kept until that retention ends. Zero uses
	// WORKFLOW_POSTGRES_METADATA_RETENTION_DAYS, or keeps the runs. Worlds
	// with workers enforce it like DataRetention.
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
	// EncryptionKeyForRun resolves each run's key, for key schemes
	// EncryptionKeys doesn't cover. Every process must return the same key
	// for a run. It can't be combined with EncryptionKeys or
	// WORKFLOW_POSTGRES_ENCRYPTION_KEYS.
	EncryptionKeyForRun worlds.EncryptionKeyFunc
	// MaxLockWaiters is the most calls that may wait on one lock key; a
	// call that would wait beyond it fails with lock_failed reason
	// waitlist_full. Zero allows the Workflow SDK's 100,000.
	MaxLockWaiters int
	// MaxLockConcurrency is the most concurrency a lock call may ask for; a
	// call asking for more fails with lock_failed reason
	// concurrency_too_high. Zero sets no maximum.
	MaxLockConcurrency int
	// DeploymentID pins each run to the deployment that started it: the
	// World then executes only the deliveries of its own deployment's runs,
	// and leaves those of others to their Worlds. It holds letters, digits, ".",
	// "-", "_" and "@", and isn't "postgres". Empty uses
	// WORKFLOW_POSTGRES_DEPLOYMENT_ID, or leaves runs unpinned, reporting the
	// deployment "postgres".
	DeploymentID string
	// DeploymentAffinity declares that the World's executor delivers each
	// delivery to the deployment its QueueMeta.DeploymentID names, as a
	// remoteworld.Executor with a FlowURLFunc does. The World then executes the
	// deliveries of every deployment, and DeploymentID only names its own.
	DeploymentAffinity bool
	// Now returns the time the World decides calls by, such as the time it
	// records an event at or a lock's lease expires by. Nil uses time.Now.
	// Deliveries and waiting reads keep to the database's clock and
	// time.Now.
	Now func() time.Time
}

// World is the Postgres World. It is safe for concurrent use, and any number
// of Worlds in any number of processes may share one database.
type World struct {
	qualifier
	pool     *pgxpool.Pool
	ownsPool bool
	jobs     *graphile.Queue
	// baseURL is Config.BaseURL, or "" when the World posts no deliveries.
	baseURL   string
	publicURL string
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
	jobLockStale  time.Duration
	shutdownGrace time.Duration
	// namespace is Config.Namespace.
	namespace string
	// appPrefix is Config.JobPrefix: the scope of the World's rate limit and
	// lock keys, and of its retention. jobPrefix adds the deployment when each
	// has its own workers, and flowsTask is the task the World's workers take
	// jobs of.
	appPrefix, jobPrefix, flowsTask string
	// delivered are the idempotency keys the World delivered.
	delivered deliveredKeys
	notifier  *notifier
	// liveFeeds counts the event feeds subscribed to.
	liveFeeds atomic.Int64
	// announcing tracks the notifications sent after commits, which Close
	// waits for.
	announcing sync.WaitGroup
	// limits are the World rules' limits: Config.HookRetentionLimit, and
	// Config's lock and run end limits.
	limits worlds.StoreLimits
	// dataRetention is Config.DataRetention.
	dataRetention time.Duration
	// deploymentID is Config.DeploymentID, or its default.
	deploymentID string
	// deploymentAffinity is Config.DeploymentAffinity, and pinned reports
	// that Config.DeploymentID is set.
	deploymentAffinity bool
	pinned             bool
	// clock is Config.Now.
	clock func() time.Time
	// stop cancels the workers, which workers waits for.
	stop    context.CancelFunc
	workers sync.WaitGroup
}

var (
	_ worlds.World                     = (*World)(nil)
	_ worlds.Store                     = (*World)(nil)
	_ worlds.EncryptionKeys            = (*World)(nil)
	_ worlds.EventsSubscriber          = (*World)(nil)
	_ worlds.RunReadBatches            = (*World)(nil)
	_ worlds.StreamWriteSessionCreator = (*World)(nil)
)

// Open connects to the database, migrates its schema, and starts the World's
// workers when it has any (see Config.Executor, Config.BaseURL and
// Config.SkipWorkers). They queue a flow for every active run, so a run whose
// process exited before it queued the run's delivery resumes, then deliver
// until Close, and enforce Config.DataRetention and Config.MetadataRetention.
// Runs parked on a hook or a wait are left alone. Any number of Worlds in any
// number of processes may share one database, and each delivery runs in one of
// them at a time.
//
// Workers that post to a server on this machine start once it accepts
// connections, so the World may open before the app listens.
//
// ctx bounds only the opening. Open returns worlds.ErrNoFunctions for an
// executor that holds no functions (see worlds.CheckExecutor).
func Open(ctx context.Context, config Config) (*World, error) {
	if err := worlds.CheckExecutor(config.Executor); err != nil {
		return nil, err
	}
	url, directURL := connectionStrings(config, os.Getenv)
	prepared := preparedStatements(config, os.Getenv)
	direct, err := directConfig(directURL, prepared)
	if err != nil {
		return nil, err
	}
	if config.Pool != nil {
		return open(ctx, config.Pool, direct, config)
	}
	if url == "" {
		return nil, errors.New("workflow/postgres: Config.ConnectionString or Config.Pool is required")
	}
	pool, err := openPool(ctx, url, config.MaxPoolSize, prepared)
	if err != nil {
		return nil, fmt.Errorf("workflow/postgres: open: %w", err)
	}
	world, err := open(ctx, pool, direct, config)
	if err != nil {
		pool.Close()
		return nil, err
	}
	world.ownsPool = true
	return world, nil
}

// openPool opens a pool of at most size connections, or for zero as many as
// Config.MaxPoolSize documents.
func openPool(ctx context.Context, url string, size int, prepared bool) (*pgxpool.Pool, error) {
	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	if size <= 0 {
		size = positiveIntEnv("WORKFLOW_POSTGRES_MAX_POOL_SIZE")
	}
	if size <= 0 && !strings.Contains(url, "pool_max_conns") {
		size = defaultMaxPoolSize
	}
	if size > 0 {
		config.MaxConns = int32(min(size, math.MaxInt32))
	}
	if !prepared {
		config.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeCacheDescribe
	}
	return pgxpool.NewWithConfig(ctx, config)
}

func open(openCtx context.Context, pool *pgxpool.Pool, direct *pgx.ConnConfig, config Config) (*World, error) {
	if err := worlds.CheckSpecVersion((&World{}).Capabilities()); err != nil {
		return nil, err
	}
	encryptionKey, err := encryptionKeyFunc(config)
	if err != nil {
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
	if config.PollInterval <= 0 {
		config.PollInterval = time.Duration(cmp.Or(positiveIntEnv("WORKFLOW_POSTGRES_POLL_INTERVAL_MS"), defaultPollIntervalMS)) * time.Millisecond
	}
	if config.QueueConcurrency <= 0 {
		config.QueueConcurrency = cmp.Or(positiveIntEnv("WORKFLOW_POSTGRES_WORKER_CONCURRENCY"), defaultConcurrency)
	}
	if config.ShutdownGrace == 0 {
		config.ShutdownGrace = shutdownGraceEnv()
	}
	if config.JobLockStale == 0 {
		config.JobLockStale = jobLockStaleEnv()
	}
	config.JobPrefix = cmp.Or(config.JobPrefix, strings.TrimSpace(os.Getenv("WORKFLOW_POSTGRES_JOB_PREFIX")), defaultJobPrefix)
	config.DeploymentID = cmp.Or(config.DeploymentID, strings.TrimSpace(os.Getenv("WORKFLOW_POSTGRES_DEPLOYMENT_ID")))
	config.Namespace = worlds.QueueNamespace(config.Namespace)
	if err := worlds.CheckQueueNamespace(config.Namespace); err != nil {
		return nil, err
	}
	jobPrefix := config.JobPrefix
	if config.DeploymentID != "" && !config.DeploymentAffinity {
		if jobPrefix, err = deploymentPrefix(config.JobPrefix, config.DeploymentID); err != nil {
			return nil, err
		}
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
	schema := newQualifier(cmp.Or(config.Schema, defaultSchema), cmp.Or(config.GraphileSchema, os.Getenv("GRAPHILE_WORKER_SCHEMA"), graphile.DefaultSchema))
	if err := migrateDirect(openCtx, direct, pool, schema); err != nil {
		return nil, err
	}
	queueKey, err := loadQueueKey(openCtx, pool, schema)
	if err != nil {
		return nil, err
	}
	clock := config.Now
	if clock == nil {
		clock = time.Now
	}
	world := &World{
		qualifier:          schema,
		limits:             worlds.StoreLimits{HookRetention: limit, MaxLockWaiters: config.MaxLockWaiters, MaxLockConcurrency: config.MaxLockConcurrency, MetadataRetention: metadataRetention},
		dataRetention:      dataRetention,
		pool:               pool,
		jobs:               graphile.New(pool, schema.graphileName),
		baseURL:            baseURL,
		publicURL:          publicURL,
		queueKey:           queueKey,
		encryptionKey:      encryptionKey,
		interval:           config.PollInterval,
		concurrency:        config.QueueConcurrency,
		shutdownGrace:      config.ShutdownGrace,
		jobLockStale:       config.JobLockStale,
		appPrefix:          config.JobPrefix,
		namespace:          config.Namespace,
		jobPrefix:          jobPrefix,
		flowsTask:          jobPrefix + "flows",
		delivered:          deliveredKeys{inflight: map[string]chan struct{}{}, completed: map[string]bool{}},
		notifier:           newNotifier(pool, direct),
		deploymentID:       cmp.Or(config.DeploymentID, DefaultDeploymentID),
		deploymentAffinity: config.DeploymentAffinity,
		pinned:             config.DeploymentID != "",
		clock:              clock,
	}
	var ctx context.Context
	ctx, world.stop = context.WithCancel(context.WithoutCancel(openCtx))
	switch {
	case config.SkipWorkers || os.Getenv("WORKFLOW_POSTGRES_SKIP_WORKERS") == "1" || config.Executor == nil && baseURL == "":
		slog.Info("workflow/postgres: this process runs no workers; its runs execute in processes that do", "jobPrefix", world.appPrefix, "deploymentId", world.deploymentID)
		return world, nil
	case config.Executor != nil:
		world.execute = worlds.BoundExecutor{Executor: config.Executor, Runtime: worldkit.NewRuntime(world, worldkit.WithPublicURL(publicURL))}.Execute
	default:
		world.execute = world.post
	}
	if err := world.recoverActiveRuns(openCtx); err != nil {
		world.Close()
		return nil, fmt.Errorf("workflow/postgres: recover active runs: %w", err)
	}
	world.workers.Go(func() {
		if config.Executor != nil || waitForLoopback(ctx, baseURL) {
			world.work(ctx)
		}
	})
	world.workers.Go(func() { world.maintain(ctx) })
	if world.dataRetention > 0 || world.limits.MetadataRetention > 0 {
		world.workers.Go(func() { world.retentionLoop(ctx, retentionInterval) })
	}
	return world, nil
}

// Close takes no more deliveries and waits for those in flight, which it
// cancels after Config.ShutdownGrace and leaves to other workers. It then
// releases the World's notification connection and closes the connection pool
// unless it is Config.Pool.
func (w *World) Close() {
	w.stop()
	w.workers.Wait()
	w.announcing.Wait()
	w.notifier.close()
	if w.ownsPool {
		w.pool.Close()
	}
}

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
		Locks:              true,
		HookResumeDedup:    true,
		HookForceClaim:     true,
		DeploymentAffinity: w.deploymentAffinity || w.pinned,
	}
}

// Features reports the optional members the World implements.
func (w *World) Features() worlds.Features {
	// Long waits hop as the Workflow SDK's do on every World.
	return worlds.Features{Analytics: true, SetAttributes: true, DeleteData: true, CreateBatch: true, GetMany: true, EventsFeed: true}
}

func (w *World) DeploymentID() string { return w.deploymentID }

// EncryptionKeyForRun returns the key of a run's payloads, as
// Config.EncryptionKeys or Config.EncryptionKeyForRun resolve it, or nil when
// the run is stored unencrypted.
func (w *World) EncryptionKeyForRun(ctx context.Context, runID worlds.RunID, deploymentID string) ([]byte, error) {
	if w.encryptionKey == nil {
		return nil, nil
	}
	return w.encryptionKey(ctx, runID, deploymentID)
}

// positiveIntEnv returns the positive integer the environment variable name
// holds, or zero.
func positiveIntEnv(name string) int {
	value, err := strconv.Atoi(os.Getenv(name))
	if err != nil || value <= 0 {
		return 0
	}
	return value
}

// shutdownGraceEnv returns Config.ShutdownGrace's default. A value of
// WORKFLOW_POSTGRES_SHUTDOWN_GRACE_MS that is not a nonnegative integer is
// ignored.
func shutdownGraceEnv() time.Duration {
	ms, err := strconv.ParseUint(os.Getenv("WORKFLOW_POSTGRES_SHUTDOWN_GRACE_MS"), 10, 31)
	if err != nil {
		return defaultShutdownGrace
	}
	return time.Duration(ms) * time.Millisecond
}

// jobLockStaleEnv returns Config.JobLockStale's default. A value of
// WORKFLOW_POSTGRES_JOB_LOCK_STALE_SECONDS that is neither 0 nor at least 1
// is ignored.
func jobLockStaleEnv() time.Duration {
	seconds, err := strconv.ParseFloat(os.Getenv("WORKFLOW_POSTGRES_JOB_LOCK_STALE_SECONDS"), 64)
	switch {
	case err == nil && seconds == 0:
		return -1
	case err == nil && seconds >= 1 && seconds <= math.MaxInt32:
		return time.Duration(seconds) * time.Second
	default:
		return defaultJobLockStale
	}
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

// encryptionKeyFunc returns the World's key function: config's
// EncryptionKeyForRun, a resolver of Config.EncryptionKeys, or else of the
// list in WORKFLOW_POSTGRES_ENCRYPTION_KEYS, or nil when none is set.
func encryptionKeyFunc(config Config) (worlds.EncryptionKeyFunc, error) {
	return keyList.KeyFunc(config.EncryptionKeys, config.EncryptionKeyForRun)
}
