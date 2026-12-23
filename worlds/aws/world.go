// Package awsworld implements a World on DynamoDB, SQS, and EventBridge
// Scheduler, for deployments on AWS Lambda or other AWS compute where any
// number of functions and processes share one table.
package awsworld

import (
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
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/core"
)

// Config configures the AWS World.
type Config struct {
	// BaseURL is the app's absolute public URL, its origin and any base
	// path, which webhook URLs are made under. Without it, runs cannot
	// create webhooks.
	BaseURL string
	// HTTPPrefix is the path HTTP serves the client endpoints under, such as
	// /internal/workflow. Empty uses /v1/workflow, and / serves them at the
	// root.
	HTTPPrefix string
	// TableName is the DynamoDB table, laid out as CreateTable creates it. It
	// is required.
	TableName string
	// QueueURL is the URL of the SQS standard queue that carries deliveries of
	// workflows Routes doesn't route. It is required.
	QueueURL string
	// Queues are further SQS queues, by name, that Routes can route
	// workflows to.
	Queues map[string]QueueConfig
	// Routes maps a workflow name to the name of the queue in Queues that
	// carries its runs' deliveries. Build it with Routes and Route.
	Routes map[string]string
	// Scheduler, when set, delivers work due more than 15 minutes ahead, beyond
	// the SQS delay limit. Without it, such a delivery is sent with a 15-minute
	// delay and sent again on each early arrival until it is due.
	Scheduler *SchedulerConfig
	// Retention is how long a run's data is kept after the run completes,
	// fails, or is cancelled. Zero keeps the data. A run created with
	// $retention "0" loses its data as it finishes, whatever Retention is.
	// Retention over 15 minutes requires Scheduler.
	Retention time.Duration
	// Retentions overrides Retention for the workflows it names, by workflow
	// name, as worlds.Retentions builds it. Zero keeps that workflow's runs
	// forever. Any retention over 15 minutes requires Scheduler.
	Retentions map[string]time.Duration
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
	// DeploymentAffinity declares that the World's executor delivers each
	// delivery to the deployment its QueueOptions.DeploymentID names, as a
	// rpc.RemoteExecutor with a FlowURLFunc does. Runs then replay only on
	// the deployment they are pinned to. Leave it unset when the World's
	// deliveries all execute in one place.
	DeploymentAffinity bool
	// Now returns the time the World decides calls by, such as the time it
	// records an event at or a lock's lease expires by. Nil uses time.Now.
	// Deliveries and waiting reads keep to time.Now.
	Now func() time.Time
}

// QueueConfig is an SQS standard queue that deliveries can be routed to.
type QueueConfig struct {
	// URL is the queue URL. It is required.
	URL string
	// ARN is the queue ARN, the Scheduler target for deliveries due later. It
	// is required when Config.Scheduler is set.
	ARN string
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
	// Deliveries to a queue in Config.Queues target that queue's ARN.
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
	if config.TableName == "" || config.QueueURL == "" {
		return nil, errors.New("workflow/aws: table name and queue URL are required")
	}
	encryptionKey, err := keyList.KeyFunc(config.EncryptionKeys, config.EncryptionKeyFunc)
	if err != nil {
		return nil, err
	}
	if config.BaseURL != "" {
		if config.BaseURL, err = worlds.NormalizeBaseURL(config.BaseURL); err != nil {
			return nil, fmt.Errorf("workflow/aws: invalid base URL: %w", err)
		}
	}
	if config.Scheduler != nil && (schedulerClient == nil || config.Scheduler.TargetARN == "" || config.Scheduler.RoleARN == "") {
		return nil, errors.New("workflow/aws: scheduler requires a client, target ARN, and role ARN")
	}
	for name, queue := range config.Queues {
		switch {
		case name == "":
			return nil, errors.New("workflow/aws: a queue name is empty")
		case queue.URL == "":
			return nil, fmt.Errorf("workflow/aws: queue %q requires a URL", name)
		case config.Scheduler != nil && queue.ARN == "":
			return nil, fmt.Errorf("workflow/aws: queue %q requires an ARN as the Scheduler target", name)
		}
	}
	for workflowName, queue := range config.Routes {
		if _, ok := config.Queues[queue]; !ok {
			return nil, fmt.Errorf("workflow/aws: route for %s names unknown queue %q", workflowName, queue)
		}
	}
	switch longest, negative := worlds.MaxRetention(config.Retention, config.Retentions); {
	case negative:
		return nil, errors.New("workflow/aws: retention cannot be negative")
	case longest > maxSQSDelay && config.Scheduler == nil:
		return nil, errors.New("workflow/aws: retention over 15 minutes requires Scheduler")
	}
	if config.Now == nil {
		config.Now = time.Now
	}
	return &World{config: config, dynamo: dynamoClient, sqs: sqsClient, scheduler: schedulerClient, encryptionKey: encryptionKey}, nil
}

// now returns the time the World decides calls by, Config.Now, in UTC.
func (w *World) now() time.Time { return w.config.Now().UTC() }

// Close does nothing, because the World holds no resources beyond the
// supplied clients, which the caller keeps owning.
func (*World) Close()               {}
func (w *World) BaseURL() string    { return w.config.BaseURL }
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
		// Without Scheduler a delivery is due within SQS's delay limit.
		features.MaxQueueDelay = maxSQSDelay
	}
	return features
}

// HTTP returns a handler serving the client endpoints under
// Config.HTTPPrefix and the webhook endpoint at rpc.WebhookPath. Its client
// endpoints are unauthenticated unless options protect them, such as
// rpc.WithClientToken.
func HTTP(world *World, options ...rpc.HTTPOption) http.Handler {
	return rpc.HTTPHandler(world, world.config.HTTPPrefix, options...)
}

// RPC returns a handler serving only the RPC endpoint.
func RPC(world *World) http.Handler { return rpc.RPCHandler(world) }

// Webhook returns a handler serving only the webhook endpoint, authorized by
// the hook token in its URL.
func Webhook(world *World) http.Handler { return rpc.WebhookHandler(world) }

// Queue returns the SQS Lambda handler, which executes deliveries with
// executor. Attach it through an SQS event source mapping with
// ReportBatchItemFailures enabled. It reports each failed delivery
// individually, so SQS redelivers only those.
// It panics with worlds.ErrNoFunctions when executor holds no functions (see
// worlds.CheckExecutor).
func Queue(world *World, executor worlds.Executor) func(context.Context, events.SQSEvent) (events.SQSEventResponse, error) {
	if err := worlds.CheckExecutor(executor); err != nil {
		panic(err)
	}
	bound := worlds.BoundExecutor{Executor: executor, Runtime: core.NewRuntime(world)}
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
