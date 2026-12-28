// Package vercelworld implements a World on Vercel's managed workflow
// storage and Vercel Queues, for deployments on Vercel Functions. Runs, steps,
// hooks, and streams are stored by Vercel's workflow backend, scoped to the
// deployment's project and environment. Deliveries go through Vercel Queues,
// in hops of up to 23 hours for work due later.
package vercelworld

import (
	"cmp"
	"errors"
	"fmt"
	"net/http"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/eriicafes/go-workflow/internal/nativecore"
	"github.com/eriicafes/go-workflow/worlds/rpc"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/worldkit"
)

const (
	// vercelAPIURL is the root of Vercel's API, which run keys and the latest
	// deployment are read from.
	vercelAPIURL = "https://api.vercel.com"
	// oidcTokenHeader is the header Vercel sends a function its OIDC token in.
	oidcTokenHeader = "X-Vercel-Oidc-Token"
	// oidcTokenEnv is the environment variable that holds the OIDC token.
	oidcTokenEnv = "VERCEL_OIDC_TOKEN"
	// oidcTokenFileEnv is the environment variable that names a file holding
	// the OIDC token.
	oidcTokenFileEnv = "VERCEL_OIDC_TOKEN_FILE"
)

// Config configures the Vercel World.
type Config struct {
	// BaseURL is the app's absolute public URL, its origin and any base
	// path, which webhook URLs are made under. Empty uses
	// https://$VERCEL_URL, the deployment's URL, which Vercel sets in every
	// deployment, and New fails without either.
	BaseURL string
	// HTTPPrefix is the path RPC serves the client endpoints under, such
	// as /internal/workflow. Empty uses /v1/workflow, and / serves them at
	// the root.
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
	// Topic is the Vercel Queues topic that deliveries are published to. Empty publishes each to its queue's topic, as the
	// Workflow SDK does: the queue name with every character other than a
	// letter, digit, - or _ replaced by -, such as __wkf_workflow_<name>,
	// which a trigger on TriggerTopic consumes.
	Topic string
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
	// GitBranch is the git branch whose newest ready preview deployment
	// ResolveLatestDeploymentID starts from when Environment is preview. It
	// is only read outside a deployment, such as from a script or a CLI: a
	// deployment resolves from itself.
	GitBranch string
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
	// cursors remembers where stream reads stopped, so the next read of a
	// stream continues from the backend's cursor instead of its start.
	cursors streamCursors
	// socketMutex guards socketDeclinedUntil, when stream writers next try
	// the backend's stream socket after it declined one.
	socketMutex         sync.Mutex
	socketDeclinedUntil time.Time
	// stepInputsUntil is when a read may ask again for a log without step
	// inputs after the backend refused to leave them out, in Unix
	// milliseconds.
	stepInputsUntil atomic.Int64
	// requestToken is the OIDC token of the latest request that brought one.
	requestToken atomic.Pointer[string]
	// streamsOverHTTP keeps stream writes on HTTP, set by
	// WORKFLOW_STREAMS_TRANSPORT=http.
	streamsOverHTTP bool
	// apiURL is the root of Vercel's API, vercelAPIURL outside tests.
	apiURL string
}

// New returns a World for config without contacting Vercel. It returns an
// error when Token is set without ProjectID.
func New(config Config) (*World, error) {
	baseURL := config.BaseURL
	if baseURL == "" && os.Getenv("VERCEL_URL") != "" {
		baseURL = "https://" + os.Getenv("VERCEL_URL")
	}
	if baseURL == "" {
		return nil, errors.New("workflow/vercel: base URL is required outside a deployment")
	}
	baseURL, err := worlds.NormalizeBaseURL(baseURL)
	if err != nil {
		return nil, err
	}
	config.BaseURL = baseURL
	if config.Token != "" && config.ProjectID == "" {
		return nil, errors.New("workflow/vercel: a token needs a project ID")
	}
	config.QueueURL = strings.TrimRight(config.QueueURL, "/")
	if config.HTTPClient == nil {
		config.HTTPClient = http.DefaultClient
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
	nativecore.Preload()
	world := &World{
		config: config,
		http:   config.HTTPClient,
		api: &backend{
			baseURL:   strings.TrimRight(config.BackendURL, "/"),
			proxy:     config.Token != "",
			token:     config.Token,
			http:      withoutRedirects(config.HTTPClient),
			project:   config.ProjectID,
			team:      config.TeamID,
			env:       config.Environment,
			userAgent: userAgent,
		},
		streamsOverHTTP: strings.EqualFold(strings.TrimSpace(os.Getenv("WORKFLOW_STREAMS_TRANSPORT")), "http"),
	}
	world.api.oidc = world.oidcToken
	if world.api.proxy {
		world.api.forwardTo = os.Getenv("VERCEL_WORKFLOW_SERVER_URL")
		world.environment = config.Environment
	} else {
		world.environment = cmp.Or(os.Getenv("VERCEL_TARGET_ENV"), os.Getenv("VERCEL_ENV"))
	}
	world.apiURL = vercelAPIURL
	return world, nil
}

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
	return worlds.Features{Analytics: true, SetAttributes: true, DeleteData: true, RegionalRunIDs: true, CreateBatch: true, MaxQueueDelay: maxQueueDelay(), CancelMany: true, EventsFeed: true}
}

// UseRequest takes the deployment's OIDC token from a request to the app, for
// the World's requests from then on. Vercel sends a function its token with
// each request. The World's own handlers call it, and so do
// workflow.Middleware and workflow.NewRequestContext with a Client of the
// World. Outside a deployment, where any client could send the header, it does
// nothing.
func (w *World) UseRequest(r *http.Request) {
	if os.Getenv("VERCEL") == "1" {
		w.setRequestToken(r)
	}
}

func (w *World) setRequestToken(r *http.Request) {
	if token := r.Header.Get(oidcTokenHeader); token != "" {
		w.requestToken.Store(&token)
	}
}

// oidcToken returns the deployment's OIDC token, found where the Workflow SDK
// finds it: in the latest request to the app, else in the file
// oidcTokenFileEnv names, else in oidcTokenEnv. It is called for each request
// to Vercel, because Vercel rotates the token. A token file that is empty or
// cannot be read is an error, and oidcTokenEnv is not used in its place.
func (w *World) oidcToken() (string, error) {
	if token := w.requestToken.Load(); token != nil {
		return *token, nil
	}
	if file := os.Getenv(oidcTokenFileEnv); file != "" {
		content, err := os.ReadFile(file)
		if err != nil {
			return "", fmt.Errorf("workflow/vercel: read the OIDC token file: %w", err)
		}
		token := strings.TrimSpace(string(content))
		if token == "" {
			return "", fmt.Errorf("workflow/vercel: the OIDC token file %s is empty", file)
		}
		return token, nil
	}
	if token := os.Getenv(oidcTokenEnv); token != "" {
		return token, nil
	}
	return "", fmt.Errorf("workflow/vercel: %s is not set", oidcTokenEnv)
}

// RPC returns a handler serving the World's RPC and stream endpoints under
// Config.HTTPPrefix, which clients such as world-remote and the web UI call.
// They are unauthenticated unless options protect them, such as
// rpc.WithClientToken.
func RPC(world *World, options ...rpc.Option) http.Handler {
	handler := rpc.Handler(world, world.config.HTTPPrefix, options...)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		world.UseRequest(r)
		handler.ServeHTTP(w, r)
	})
}

// Webhook returns the handler of the app's webhook route, worldkit.Webhook,
// authorized by the hook token in its URL. Mount it at
// worldkit.WebhookPath+"{token}".
func Webhook(world *World) http.Handler {
	handler := worldkit.Webhook(world)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		world.UseRequest(r)
		handler.ServeHTTP(w, r)
	})
}

// Flow returns the app's flow route, the Vercel Queues push consumer, which
// executes deliveries with executor. It acknowledges a delivery that succeeds, leaves the message
// for its next delivery when the runtime asks for a redelivery, and answers
// 500 to one that fails, so Vercel redelivers it.
//
// Deploy it only as a function with a queue/v2beta trigger on TriggerTopic,
// or on Config.Topic when it is set. Vercel does not expose such functions
// publicly, so the handler does not authenticate requests. It answers a
// request with a __health query parameter as worldkit.WithHealthCheck does.
//
// It panics with worlds.ErrNoFunctions when executor holds no functions (see
// worlds.CheckExecutor).
func Flow(world *World, executor worlds.Executor) http.Handler {
	if err := worlds.CheckExecutor(executor); err != nil {
		panic(err)
	}
	flow := &consumer{world: world, execute: worlds.BoundExecutor{Executor: executor, Runtime: worldkit.NewRuntime(world, worldkit.WithBaseURL(world.config.BaseURL))}.Execute}
	handler := worldkit.WithHealthCheck(world, flow)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		world.setRequestToken(r)
		handler.ServeHTTP(w, r)
	})
}
