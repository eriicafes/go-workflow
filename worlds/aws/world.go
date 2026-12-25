// Package awsworld implements a World on DynamoDB, SQS, and EventBridge
// Scheduler, for deployments on AWS Lambda or other AWS compute where any
// number of functions and processes share one table.
package awsworld

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/eriicafes/go-workflow/worlds/rpc"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/eriicafes/go-workflow/core"
	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
)

// DefaultDeploymentID is the deployment the World reports when
// Config.DeploymentID is empty.
const DefaultDeploymentID = "aws"

const (
	// DefaultMaxLockWaiters is Config.MaxLockWaiters's default. A lock key's
	// state is one item, holding an entry of each holder and waiter, of up
	// to about 450 bytes with long run, call, workflow and deployment names:
	// with Config.MaxLockConcurrency's default of holders and this many
	// waiters, it stays under 300 KB, short of DynamoDB's 400 KB item limit.
	DefaultMaxLockWaiters = 150
	// DefaultMaxLockConcurrency is Config.MaxLockConcurrency's default.
	DefaultMaxLockConcurrency = 500
	// DefaultMaxRunEndRecords is Config.MaxRunEndRecords's default. Each
	// record the release of an ended run writes is an item of its
	// transaction, and a lock call's release writes its key's state too, of
	// up to 300 KB: this many records write at most 10 key states, 3 MB of
	// DynamoDB's 4 MB a transaction, and 20 of its 100 items, leaving the
	// rest to the events of the call that ended the run and the run's own
	// items.
	DefaultMaxRunEndRecords = 20
)

// Config configures the AWS World.
type Config struct {
	// BaseURL is the app's absolute public URL, its origin and any base
	// path, which webhook URLs are made under. It is required.
	BaseURL string
	// HTTPPrefix is the path RPC serves the client endpoints under, such as
	// /internal/workflow. Empty uses /v1/workflow, and / serves them at the
	// root.
	HTTPPrefix string
	// TableName is the DynamoDB table, laid out as CreateTable creates it. It
	// is required.
	TableName string
	// QueueURL is the URL of the SQS standard queue that carries the
	// World's deliveries. It is required.
	QueueURL string
	// Scheduler, when set, delivers work due more than 15 minutes ahead, beyond
	// the SQS delay limit. Without it, a delivery due up to an hour ahead is
	// sent with a 15-minute delay and sent again on each early arrival until
	// it is due, and one due later is refused: a run whose sleep, retry, rate
	// limit wait, or hook or lock timeout is due more than an hour ahead
	// fails, as does a hook whose token is retained more than an hour.
	Scheduler *SchedulerConfig
	// DataRetention is how long after a run finishes its data is deleted:
	// its inputs, outputs, errors, event payloads, hook metadata and stream
	// chunks. The run's items are kept and read as expired. Zero keeps the
	// data. A run created with $retention "0" loses its data as it finishes,
	// whatever DataRetention is. DataRetention requires Scheduler.
	DataRetention time.Duration
	// MetadataRetention is how long after a run finishes the run and every
	// item of it are deleted, by the run's expiry delivery. A run with a hook
	// whose token is still retained keeps its items until that retention
	// ends, and every run until its ID's 24-hour creation window has closed.
	// Zero keeps the runs. MetadataRetention requires Scheduler.
	MetadataRetention time.Duration
	// EncryptionKeys are the root keys run payloads are encrypted with, each
	// from the run creation time its From names, so a key is rotated by
	// adding an entry. A run uses the newest entry at or before its creation
	// and a key derived from it for the run; runs created before the oldest
	// entry, or under an entry without a Key, are stored unencrypted. Nil
	// uses WORKFLOW_AWS_ENCRYPTION_KEYS, a JSON array of
	// {"id", "from", "key"} entries, or leaves payloads unencrypted. Removing
	// an entry, or changing one, leaves its runs' payloads unreadable.
	EncryptionKeys []worlds.EncryptionKeyEntry
	// EncryptionKeyFunc resolves each run's key, for key schemes
	// EncryptionKeys doesn't cover. Every process must return the same key
	// for a run. It can't be combined with EncryptionKeys or
	// WORKFLOW_AWS_ENCRYPTION_KEYS.
	EncryptionKeyFunc worlds.EncryptionKeyFunc
	// MaxLockWaiters is the most calls that may wait on one lock key, so
	// the key's state fits its item; a call that would wait beyond it fails
	// with lock_failed reason waitlist_full. Zero uses
	// DefaultMaxLockWaiters.
	MaxLockWaiters int
	// MaxLockConcurrency is the most concurrency a lock call may ask for, so
	// a key's holders fit its item; a call asking for more fails with
	// lock_failed reason concurrency_too_high. Zero uses
	// DefaultMaxLockConcurrency.
	MaxLockConcurrency int
	// MaxRunEndRecords is the most lock calls closed, lock key states,
	// hooks and tokens a transaction that ends a run, or releases what it
	// still holds, writes, so it fits DynamoDB's transaction limits. The
	// World releases the rest in transactions of their own right after the
	// end, and a delivery queued with the end releases what a stopped
	// process left. Zero uses DefaultMaxRunEndRecords.
	MaxRunEndRecords int
	// DeploymentID is the deployment the World reports: runs started without
	// one record it, and with DeploymentAffinity their deliveries are
	// addressed to it. Empty uses "aws".
	DeploymentID string
	// DeploymentAffinity declares that the World's executor delivers each
	// delivery to the deployment its QueueOptions.DeploymentID names, as a
	// remoteworld.Executor with a FlowURLFunc does. Runs then replay only on
	// the deployment they are pinned to. Leave it unset when the World's
	// deliveries all execute in one place.
	DeploymentAffinity bool
	// Now returns the time the World decides calls by, such as the time it
	// records an event at or a lock's lease expires by. Nil uses time.Now.
	// A run's expiry and reclaim deliveries are due by it, and published
	// with delays from it; other deliveries and waiting reads keep to
	// time.Now.
	Now func() time.Time
}

// SchedulerConfig configures EventBridge Scheduler to deliver work due more
// than 15 minutes ahead. Each such delivery gets a one-time schedule that
// sends it to the SQS queue when it is due.
type SchedulerConfig struct {
	// Client creates and deletes schedules. It is required.
	Client *scheduler.Client
	// Group is the schedule group. Empty uses "default".
	Group string
	// TargetARN is the ARN of the SQS queue at Config.QueueURL. It is required.
	TargetARN string
	// RoleARN is the IAM role Scheduler assumes to send to TargetARN. It is
	// required.
	RoleARN string
}

// World is the AWS World. It is safe for concurrent use, and any number of
// Worlds in any number of processes may share one table.
type World struct {
	config    Config
	dynamo    dynamoAPI
	sqs       sqsAPI
	scheduler schedulerAPI
	// encryptionKey resolves a run's key, or is nil when runs are stored
	// unencrypted.
	encryptionKey worlds.EncryptionKeyFunc
	// limits are the World rules' limits, from Config.
	limits runtime.RulesLimits
}

// New returns a World that uses the supplied clients, which carry the region,
// credentials, retry policy, and endpoints. It does not contact AWS.
func New(config Config, dynamoClient *dynamodb.Client, sqsClient *sqs.Client) (*World, error) {
	if dynamoClient == nil || sqsClient == nil {
		return nil, errors.New("workflow/aws: DynamoDB and SQS clients are required")
	}
	var schedulerClient schedulerAPI
	if config.Scheduler != nil && config.Scheduler.Client != nil {
		schedulerClient = config.Scheduler.Client
	}
	return newWorld(config, dynamoClient, sqsClient, schedulerClient)
}

func newWorld(config Config, dynamoClient dynamoAPI, sqsClient sqsAPI, schedulerClient schedulerAPI) (*World, error) {
	if config.TableName == "" || config.QueueURL == "" || config.BaseURL == "" {
		return nil, errors.New("workflow/aws: base URL, table name and queue URL are required")
	}
	encryptionKey, err := keyList.KeyFunc(config.EncryptionKeys, config.EncryptionKeyFunc)
	if err != nil {
		return nil, err
	}
	if config.BaseURL, err = worlds.NormalizeBaseURL(config.BaseURL); err != nil {
		return nil, fmt.Errorf("workflow/aws: invalid base URL: %w", err)
	}
	if config.Scheduler != nil && (schedulerClient == nil || config.Scheduler.TargetARN == "" || config.Scheduler.RoleARN == "") {
		return nil, errors.New("workflow/aws: scheduler requires a client, target ARN, and role ARN")
	}
	switch {
	case config.DataRetention < 0 || config.MetadataRetention < 0:
		return nil, errors.New("workflow/aws: retention cannot be negative")
	case config.DataRetention > 0 && config.Scheduler == nil:
		return nil, errors.New("workflow/aws: DataRetention requires Config.Scheduler")
	case config.MetadataRetention > 0 && config.Scheduler == nil:
		return nil, errors.New("workflow/aws: MetadataRetention requires Config.Scheduler")
	case config.MaxLockWaiters < 0 || config.MaxLockConcurrency < 0 || config.MaxRunEndRecords < 0:
		return nil, errors.New("workflow/aws: lock and run end limits cannot be negative")
	}
	if config.Now == nil {
		config.Now = time.Now
	}
	config.DeploymentID = cmp.Or(config.DeploymentID, DefaultDeploymentID)
	config.MaxLockWaiters = cmp.Or(config.MaxLockWaiters, DefaultMaxLockWaiters)
	config.MaxLockConcurrency = cmp.Or(config.MaxLockConcurrency, DefaultMaxLockConcurrency)
	config.MaxRunEndRecords = cmp.Or(config.MaxRunEndRecords, DefaultMaxRunEndRecords)
	limits := runtime.RulesLimits{HookRetention: hookRetentionDays * 24 * time.Hour, MaxLockWaiters: config.MaxLockWaiters, MaxLockConcurrency: config.MaxLockConcurrency, MaxRunEndRecords: config.MaxRunEndRecords, DataRetention: config.DataRetention, MetadataRetention: config.MetadataRetention}
	return &World{config: config, dynamo: dynamoClient, sqs: sqsClient, scheduler: schedulerClient, encryptionKey: encryptionKey, limits: limits}, nil
}

// now returns the time the World decides calls by, Config.Now, in UTC.
func (w *World) now() time.Time { return w.config.Now().UTC() }

// Close does nothing, because the World holds no resources beyond the
// supplied clients, which the caller keeps owning.
func (*World) Close()                 {}
func (w *World) DeploymentID() string { return w.config.DeploymentID }
func (w *World) Analytics() worlds.Analytics {
	return analytics{LogAnalytics: worlds.LogAnalytics{World: w}, world: w}
}
func (w *World) Capabilities() worlds.Capabilities {
	return worlds.Capabilities{
		HookRetention:   &worlds.Active{Active: true},
		AtomicStartHook: &worlds.Active{Active: true},
		MaxConcurrency:  true,
		InBandFence:     true,
		// An in-band write's ConsumedThrough is an attribute of its event
		// item, and its answer carries the event.
		ConsumedThrough: true,
		// An in-band batch refuses every item behind an outcome it refused,
		// and commits in one transaction.
		BatchOutcomeBarrier: true,
		// Each rate limit key's tat and each lock key's state is an item,
		// changed in the transaction that appends the write's event, and a
		// run's lock calls are reclaimed when it ends.
		RateLimits:         true,
		RateEventsInBatch:  true,
		Locks:              true,
		LockTicks:          true,
		HookResumeDedup:    true,
		HookForceClaim:     true,
		DeploymentAffinity: w.config.DeploymentAffinity,
	}
}

// Features reports the optional members the World implements.
func (w *World) Features() worlds.Features {
	features := worlds.Features{Analytics: true, SetAttributes: true, DeleteData: true, CreateBatch: true}
	if w.scheduler == nil {
		// Without Scheduler a wait's timer hops within SQS's longest delay,
		// and the queue refuses a delivery due more than maxSQSOnlyDelay
		// ahead.
		features.MaxQueueDelay = maxSQSDelay
	} else {
		features.MaxQueueDelay = worlds.WaitContinuationMaxDelay
	}
	return features
}

// RPC returns a handler serving the World's RPC and stream endpoints under
// Config.HTTPPrefix, which clients such as world-remote and the web UI call.
// They are unauthenticated unless options protect them, such as
// rpc.WithClientToken.
func RPC(world *World, options ...rpc.Option) http.Handler {
	return rpc.Handler(world, world.config.HTTPPrefix, options...)
}

// Webhook returns the handler of the app's webhook route, core.Webhook,
// authorized by the hook token in its URL. Mount it at
// core.WebhookPath+"{token}".
func Webhook(world *World) http.Handler { return core.Webhook(world) }

// Flow returns the SQS Lambda handler, which executes deliveries with
// executor. Attach it through an SQS event source mapping with
// ReportBatchItemFailures enabled. It reports each failed delivery
// individually, so SQS redelivers only those.
// It panics with worlds.ErrNoFunctions when executor holds no functions (see
// worlds.CheckExecutor).
func Flow(world *World, executor worlds.Executor) func(context.Context, events.SQSEvent) (events.SQSEventResponse, error) {
	if err := worlds.CheckExecutor(executor); err != nil {
		panic(err)
	}
	bound := worlds.BoundExecutor{Executor: executor, Runtime: core.NewRuntime(world, core.WithBaseURL(world.config.BaseURL))}
	return func(ctx context.Context, event events.SQSEvent) (events.SQSEventResponse, error) {
		return world.consume(ctx, bound, event), nil
	}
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

// keyList is the AWS World's root key list scheme, the one the SDK's
// Postgres World keys runs with, under its own label.
var keyList = worlds.EncryptionKeyList{World: "AWS", Env: "WORKFLOW_AWS_ENCRYPTION_KEYS", Label: "workflow-aws"}
