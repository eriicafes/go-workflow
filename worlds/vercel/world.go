// Package vercelworld implements a World on Vercel's managed workflow
// storage and Vercel Queues, for deployments on Vercel Functions. Runs, steps,
// hooks, and streams are stored by Vercel's workflow backend, scoped to the
// deployment's project and environment. Deliveries go through Vercel Queues,
// in hops of up to 23 hours for work due later.
package vercelworld

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/core"
)

// deploymentRouteSuffix is the route under the HTTP prefix that answers with
// the deployment serving it.
const deploymentRouteSuffix = "/deployment"

// Config configures the Vercel World.
type Config struct {
	// BaseURL is the app's absolute public URL, its origin and any base
	// path, which webhook URLs are made under. Empty uses
	// https://$VERCEL_URL, the deployment's URL, which Vercel sets in every
	// deployment, and New fails without either. In a
	// production deployment, the deployment route is asked for at BaseURL
	// when it is set, and at https://$VERCEL_PROJECT_PRODUCTION_URL when it
	// is not.
	BaseURL string
	// HTTPPrefix is the path HTTP serves the client endpoints and the
	// deployment route under, such as /internal/workflow. Empty uses
	// /v1/workflow, and / serves them at the root.
	HTTPPrefix string
	// QueueURL is a Vercel Queues API root including /api/v3 that every queue
	// request goes to. Empty sends each message to
	// https://<region>.vercel-queue.com/api/v3 for the region its run ID
	// carries, else that of VERCEL_REGION, else iad1, and releases each
	// delivery in the region that delivered it. With Token, queue requests go
	// through Vercel's API proxy instead, at <BackendURL>/queues-proxy/api/v3,
	// with Token and the project's headers, and name the region in the
	// x-vercel-queue-region header.
	QueueURL string
	// Topic is the Vercel Queues topic that deliveries of unrouted workflows
	// are published to. Empty publishes each to its queue's topic, as the
	// Workflow SDK does: the queue name with every character other than a
	// letter, digit, - or _ replaced by -, such as __wkf_workflow_<name>,
	// which a trigger on TriggerTopic consumes.
	Topic string
	// Topics names further Vercel Queues topics by queue name, for Routes.
	Topics map[string]string
	// Routes publishes the deliveries of each workflow named by workflow
	// name, as worlds.Routes builds it, to the topic of its queue in Topics.
	// Queue(world, executor) consumes any topic its function is triggered by,
	// so each topic can have its own trigger and concurrency.
	Routes map[string]string
	// OIDCToken returns the deployment's Vercel OIDC token. It is called for
	// every Vercel Queues and workflow backend request without Token, because
	// Vercel rotates the token. Nil uses OIDCTokenFromEnv(DefaultOIDCTokenEnv).
	OIDCToken func(context.Context) (string, error)
	// Token is a Vercel access token for reaching the workflow backend and
	// Vercel Queues from outside a deployment, such as a script or a CLI. With
	// it, requests go through Vercel's API proxy for ProjectID, TeamID, and
	// Environment, which defaults to production, and the OIDC token is not
	// used.
	// Inside a deployment leave it empty.
	Token       string
	ProjectID   string
	TeamID      string
	Environment string
	// BackendURL is the root of the workflow API. Empty uses
	// DefaultBackendURL, or DefaultProxyURL with Token, unless the
	// environment names another: VERCEL_WORKFLOW_SERVER_URL is a backend host,
	// used directly with /api appended, or named to the proxy in the
	// x-vercel-workflow-api-url header, and WORKFLOW_VERCEL_BACKEND_URL is the
	// proxy's root.
	BackendURL string
	// HTTPClient sends workflow backend and Vercel Queues requests. Nil uses
	// http.DefaultClient. Backend requests never follow a redirect, whatever
	// the client's CheckRedirect.
	HTTPClient *http.Client
	// DeploymentID identifies the deployment this World runs in. Runs created
	// through the World are pinned to it, deliveries are addressed to the
	// deployment of their run, and a delivery that reaches another deployment
	// is re-routed to the run's own. Empty uses the VERCEL_DEPLOYMENT_ID
	// environment variable, which Vercel sets in every deployment. With
	// neither, deployment affinity is off.
	DeploymentID string
	// Retention is how long a run's data is kept after the run completes,
	// fails, or is cancelled: worlds.RetainDefault leaves it to Vercel's
	// plan, and worlds.RetainNone deletes it as soon as the run finishes. A
	// run created with its own $retention attribute keeps it.
	Retention worlds.Retention
	// Retentions overrides Retention for the workflows it names, by workflow
	// name, as Retentions builds it.
	Retentions map[string]worlds.Retention
}

// WorkflowRetention sets the retention of one workflow's finished runs.
type WorkflowRetention struct {
	Workflow  string
	Retention worlds.Retention
}

// Retain sets the retention of finished runs of the workflow type In.
func Retain[In worlds.Workflow[Out], Out any](retention worlds.Retention) WorkflowRetention {
	return WorkflowRetention{Workflow: worlds.WorkflowName[In](), Retention: retention}
}

// Retentions returns the retention of each listed workflow, by workflow
// name, for Config.Retentions.
func Retentions(retentions ...WorkflowRetention) map[string]worlds.Retention {
	byWorkflow := make(map[string]worlds.Retention, len(retentions))
	for _, retention := range retentions {
		byWorkflow[retention.Workflow] = retention.Retention
	}
	return byWorkflow
}

// retentionFor returns the retention of runs of workflow.
func (c Config) retentionFor(workflow string) worlds.Retention {
	if retention, ok := c.Retentions[workflow]; ok {
		return retention
	}
	return c.Retention
}

// World is the Vercel World. It is safe for concurrent use, and any number of
// instances may share one project's storage.
type World struct {
	config Config
	http   *http.Client
	api    *backend
	// environment is the environment the backend attributes the World's
	// writes to, or "" when it is not known.
	environment string
	// latestURL is the deployment route ResolveLatestDeploymentID asks for the
	// latest deployment, or "" when it reports none. latest guards latestID,
	// the deployment it last read, and latestAt, when it read it.
	latestURL string
	latest    sync.Mutex
	latestID  string
	latestAt  time.Time
	// cursors remembers where stream reads stopped, so the next read of a
	// stream continues from the backend's cursor instead of its start.
	cursors streamCursors
	// socketMutex guards socketDeclinedUntil, when stream writers next try
	// the backend's stream socket after it declined one.
	socketMutex         sync.Mutex
	socketDeclinedUntil time.Time
	// streamsOverHTTP keeps stream writes on HTTP, set by
	// WORKFLOW_STREAMS_TRANSPORT=http.
	streamsOverHTTP bool
	// runKeyURL overrides the Vercel API route run keys are read from, for
	// tests.
	runKeyURL string
}

// New returns a World for config without contacting Vercel. It returns an
// error when a route names a queue without a topic, or when Token is set
// without ProjectID.
func New(config Config) (*World, error) {
	for workflow, queue := range config.Routes {
		if config.Topics[queue] == "" {
			return nil, fmt.Errorf("workflow/vercel: workflow %s is routed to queue %q, which has no topic", workflow, queue)
		}
	}
	// The production domain serves the latest deployment's deployment route.
	productionURL := config.BaseURL
	if productionURL == "" {
		if host := os.Getenv("VERCEL_PROJECT_PRODUCTION_URL"); host != "" {
			productionURL = "https://" + host
		}
	}
	baseURL := config.BaseURL
	if baseURL == "" && os.Getenv("VERCEL_URL") != "" {
		baseURL = "https://" + os.Getenv("VERCEL_URL")
	}
	if baseURL == "" {
		return nil, errors.New("workflow/vercel: base URL is required outside a deployment")
	}
	baseURL, err := worlds.NormalizeBaseURL(baseURL)
	if err != nil {
		return nil, fmt.Errorf("workflow/vercel: invalid base URL: %w", err)
	}
	config.BaseURL = baseURL
	if config.Token != "" && config.ProjectID == "" {
		return nil, errors.New("workflow/vercel: a token needs a project ID")
	}
	config.QueueURL = strings.TrimRight(config.QueueURL, "/")
	if config.HTTPClient == nil {
		config.HTTPClient = http.DefaultClient
	}
	if config.OIDCToken == nil {
		config.OIDCToken = OIDCTokenFromEnv(DefaultOIDCTokenEnv)
	}
	if config.DeploymentID == "" {
		config.DeploymentID = os.Getenv("VERCEL_DEPLOYMENT_ID")
	}
	if config.Environment == "" {
		config.Environment = "production"
	}
	// A backend other than Vercel's own is named by BackendURL, or else by
	// the environment: VERCEL_WORKFLOW_SERVER_URL is the backend's host, which
	// the API proxy is asked to forward to, and WORKFLOW_VERCEL_BACKEND_URL
	// the proxy's root.
	server := strings.TrimRight(os.Getenv("VERCEL_WORKFLOW_SERVER_URL"), "/")
	if config.BackendURL == "" {
		switch {
		case config.Token != "" && os.Getenv("WORKFLOW_VERCEL_BACKEND_URL") != "":
			config.BackendURL = os.Getenv("WORKFLOW_VERCEL_BACKEND_URL")
		case config.Token != "":
			config.BackendURL = DefaultProxyURL
		case server != "":
			config.BackendURL = server + "/api"
		default:
			config.BackendURL = DefaultBackendURL
		}
	}
	// The same shape as other workflow clients send: the client, its runtime
	// and platform, and the deployment.
	userAgent := fmt.Sprintf("go-workflow/vercelworld %s %s (%s)", runtime.Version(), runtime.GOOS, runtime.GOARCH)
	if config.DeploymentID != "" {
		userAgent += " " + config.DeploymentID
	}
	world := &World{
		config: config,
		http:   config.HTTPClient,
		api: &backend{
			baseURL:   strings.TrimRight(config.BackendURL, "/"),
			proxy:     config.Token != "",
			token:     config.Token,
			oidc:      config.OIDCToken,
			http:      withoutRedirects(config.HTTPClient),
			project:   config.ProjectID,
			team:      config.TeamID,
			env:       config.Environment,
			userAgent: userAgent,
		},
		streamsOverHTTP: strings.EqualFold(strings.TrimSpace(os.Getenv("WORKFLOW_STREAMS_TRANSPORT")), "http"),
	}
	if world.api.proxy {
		world.api.forwardTo = os.Getenv("VERCEL_WORKFLOW_SERVER_URL")
		world.environment = config.Environment
	} else {
		world.environment = cmp.Or(os.Getenv("VERCEL_TARGET_ENV"), os.Getenv("VERCEL_ENV"))
	}
	if config.DeploymentID != "" && os.Getenv("VERCEL_ENV") == "production" && productionURL != "" {
		world.latestURL = strings.TrimRight(productionURL, "/") + worlds.HTTPPrefixPath(config.HTTPPrefix) + deploymentRouteSuffix
	}
	return world, nil
}

func (w *World) BaseURL() string      { return w.config.BaseURL }
func (w *World) DeploymentID() string { return w.config.DeploymentID }

// Environment returns the environment the backend attributes the World's
// writes to, resolved as the Workflow SDK's Vercel World does. With a Token it
// is Config.Environment, which the API proxy is told. Inside a deployment it
// is VERCEL_TARGET_ENV, which matches the OIDC token's environment even for a
// custom environment, else VERCEL_ENV. Otherwise it is "", which skips the
// checks that compare it.
func (w *World) Environment() string         { return w.environment }
func (w *World) Analytics() worlds.Analytics { return analytics{world: w} }
func (w *World) Capabilities() worlds.Capabilities {
	return worlds.Capabilities{
		HookRetention:   &worlds.Active{Active: true},
		AtomicStartHook: &worlds.Active{Active: true},
		MaxConcurrency:  true,
		InBandFence:     true,
		// The backend stores an in-band write's consumedThrough with its
		// event and returns it on every read.
		ConsumedThrough: true,
		// The backend refuses every item of an in-band batch behind an
		// outcome it refused.
		BatchOutcomeBarrier: true,
		// The backend reserves each rate limit call's slot when its in-band
		// rate_created is written, and decides rate events in a batch as
		// single writes do.
		RateLimits:        true,
		RateEventsInBatch: true,
		// The backend decides each lock call in the write, reclaims a run's
		// calls when it ends, and may answer a waiting call with the tick
		// serving its queue, which LocksTick runs.
		Locks:              true,
		LockTicks:          true,
		HookForceClaim:     true,
		DeploymentAffinity: w.config.DeploymentID != "",
	}
}

// Features reports the optional members the World implements.
func (w *World) Features() worlds.Features {
	return worlds.Features{Analytics: true, SetAttributes: true, DeleteData: true, RegionalRunIDs: true, CreateBatch: true, MaxQueueDelay: maxQueueDelay()}
}

// DefaultOIDCTokenEnv is the environment variable Vercel sets to the
// deployment's OIDC token.
const DefaultOIDCTokenEnv = "VERCEL_OIDC_TOKEN"

// OIDCTokenFromEnv returns a Config.OIDCToken that reads the environment
// variable name on every call, so it picks up a rotated token. The returned
// function fails when the variable is unset or empty.
func OIDCTokenFromEnv(name string) func(context.Context) (string, error) {
	return func(context.Context) (string, error) {
		if token := os.Getenv(name); token != "" {
			return token, nil
		}
		return "", fmt.Errorf("workflow/vercel: %s is not set", name)
	}
}

// HTTP returns a handler serving the client endpoints under
// Config.HTTPPrefix and the webhook endpoint at worlds.WebhookPath. Its client
// endpoints are unauthenticated unless options protect them, such as
// worlds.WithClientToken. It also serves GET <HTTPPrefix>/deployment, which
// answers with the deployment serving it, so a World in an older production
// deployment can find the latest one.
func HTTP(world *World, options ...worlds.HTTPOption) http.Handler {
	prefix := world.config.HTTPPrefix
	mux := worlds.HTTPHandler(world, prefix, options...)
	mux.Handle("GET "+worlds.HTTPPrefixPath(prefix)+deploymentRouteSuffix, Deployment(world))
	return mux
}

// RPC returns a handler serving only the RPC endpoint.
func RPC(world *World) http.Handler { return worlds.RPCHandler(world) }

// Webhook returns a handler serving only the webhook endpoint, authorized by
// the hook token in its URL.
func Webhook(world *World) http.Handler { return worlds.WebhookHandler(world) }

// Queue returns the Vercel Queues push consumer, which executes deliveries
// with executor. It acknowledges a delivery that succeeds, leaves the message
// for its next delivery when the runtime asks for a redelivery, and answers
// 500 to one that fails, so Vercel redelivers it.
//
// Deploy it only as a function with a queue/v2beta trigger on TriggerTopic,
// or on Config.Topic when it is set. Vercel does not expose such functions
// publicly, so the handler does not authenticate requests.
//
// It panics with worlds.ErrNoRunners when executor holds no runners (see
// worlds.CheckExecutor).
func Queue(world *World, executor worlds.Executor) http.Handler {
	if err := worlds.CheckExecutor(executor); err != nil {
		panic(err)
	}
	return &consumer{world: world, execute: worlds.BoundExecutor{Executor: executor, Runtime: core.NewRuntime(world)}.Execute}
}

// Deployment returns a handler serving only the deployment route, which
// answers with the ID of the deployment serving it. Mount it at
// GET <Config.HTTPPrefix>/deployment.
func Deployment(world *World) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "text/plain; charset=utf-8")
		writer.Header().Set("Cache-Control", "no-store")
		_, _ = io.WriteString(writer, world.config.DeploymentID)
	})
}
