// Package vercelworld implements a World on Vercel's managed workflow
// storage and Vercel Queues, for deployments on Vercel Functions. Runs, steps,
// hooks, and streams are stored by Vercel's workflow backend, scoped to the
// deployment's project and environment. Deliveries go through Vercel Queues,
// in hops of up to 23 hours for work due later.
package vercelworld

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/eriicafes/go-workflow/internal/appurl"
	"github.com/eriicafes/go-workflow/internal/nativecore"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/oklog/ulid/v2"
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

// Run IDs carry the region a run's data lives in: a ULID with the most
// significant timestamp bit set, a 6-bit region ID at the top of byte 6, and
// a 5-bit encoding version below it, spanning the bottom of byte 6 and the
// top of byte 7. Untagged IDs, and tagged IDs of a region this package does
// not know, live in iad1, as on the backend.

const (
	runIDTagBit        = 0x80
	runIDRegionMask    = 0xfc
	runIDVersionHigh   = 0x03
	runIDVersionLow    = 0xe0
	runIDRegionByte    = 6
	runIDVersionByte   = 7
	runIDVersion       = 1
	defaultRegionCode  = "iad1"
	runIDPrefix        = "wrun_"
	runIDRegionUnknown = 0
)

// The Vercel compute regions a run can live in, including hel1 and zrh1,
// which Vercel reserves for future rollout.
const (
	RegionIAD1 worlds.Region = "iad1"
	RegionSFO1 worlds.Region = "sfo1"
	RegionPDX1 worlds.Region = "pdx1"
	RegionCLE1 worlds.Region = "cle1"
	RegionYUL1 worlds.Region = "yul1"
	RegionGRU1 worlds.Region = "gru1"
	RegionDUB1 worlds.Region = "dub1"
	RegionLHR1 worlds.Region = "lhr1"
	RegionCDG1 worlds.Region = "cdg1"
	RegionFRA1 worlds.Region = "fra1"
	RegionBRU1 worlds.Region = "bru1"
	RegionARN1 worlds.Region = "arn1"
	RegionHEL1 worlds.Region = "hel1"
	RegionZRH1 worlds.Region = "zrh1"
	RegionCPT1 worlds.Region = "cpt1"
	RegionDXB1 worlds.Region = "dxb1"
	RegionBOM1 worlds.Region = "bom1"
	RegionSIN1 worlds.Region = "sin1"
	RegionHKG1 worlds.Region = "hkg1"
	RegionHND1 worlds.Region = "hnd1"
	RegionICN1 worlds.Region = "icn1"
	RegionKIX1 worlds.Region = "kix1"
	RegionSYD1 worlds.Region = "syd1"
)

// regionIDs maps each region to the ID encoded in its run IDs. IDs are never
// reordered or reused.
var regionIDs = map[worlds.Region]byte{
	RegionIAD1: 1, RegionSFO1: 2, RegionPDX1: 3, RegionCLE1: 4,
	RegionYUL1: 5, RegionGRU1: 6, RegionDUB1: 7, RegionLHR1: 8,
	RegionCDG1: 9, RegionFRA1: 10, RegionBRU1: 11, RegionARN1: 12,
	RegionHEL1: 13, RegionZRH1: 14, RegionCPT1: 15, RegionDXB1: 16,
	RegionBOM1: 17, RegionSIN1: 18, RegionHKG1: 19, RegionHND1: 20,
	RegionICN1: 21, RegionKIX1: 22, RegionSYD1: 23,
}

// Config configures the Vercel World.
type Config struct {
	// PublicURL is the app's absolute public URL, its origin and any base
	// path, which webhook URLs are made under. Empty uses
	// WORKFLOW_PUBLIC_URL, https://$VERCEL_URL, the deployment's URL, which
	// Vercel sets in every deployment, or http://localhost:$PORT, with port
	// 3000 when PORT is unset.
	PublicURL string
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
	// noEventsSocket turns the events feed off, set by
	// WORKFLOW_EVENTS_TRANSPORT=http.
	noEventsSocket bool
	// apiURL is the root of Vercel's API, vercelAPIURL outside tests.
	apiURL string
}

var (
	_ worlds.World                     = (*World)(nil)
	_ worlds.EncryptionKeys            = (*World)(nil)
	_ worlds.Environments              = (*World)(nil)
	_ worlds.RegionalRunIDs            = (*World)(nil)
	_ worlds.RunRegions                = (*World)(nil)
	_ worlds.LatestDeployments         = (*World)(nil)
	_ worlds.StepExecutions            = (*World)(nil)
	_ worlds.EventsSubscriber          = (*World)(nil)
	_ worlds.Locks                     = (*World)(nil)
	_ worlds.RunReadBatches            = (*World)(nil)
	_ worlds.RunCancelBatches          = (*World)(nil)
	_ worlds.StreamWriteSessionCreator = (*World)(nil)
)

// New returns a World for config without contacting Vercel. It returns an
// error when Token is set without ProjectID.
func New(config Config) (*World, error) {
	if err := worlds.CheckSpecVersion((&World{}).Capabilities()); err != nil {
		return nil, err
	}
	publicURL, err := appurl.Public(config.PublicURL)
	if err != nil {
		return nil, err
	}
	config.PublicURL = publicURL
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
		noEventsSocket:  strings.EqualFold(strings.TrimSpace(os.Getenv("WORKFLOW_EVENTS_TRANSPORT")), "http"),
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

// UseRequest takes the deployment's OIDC token from a request to the app, for
// the World's requests from then on. Vercel sends a function its token with
// each request. The World's own handlers call it, and so do
// workflow.Middleware and workflow.NewRequestContext with the World. Outside a
// deployment, where any client could send the header, it does nothing.
func (w *World) UseRequest(r *http.Request) {
	if os.Getenv("VERCEL") != "1" {
		return
	}
	if token := r.Header.Get(oidcTokenHeader); token != "" {
		w.requestToken.Store(&token)
	}
}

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
	return worlds.Features{Analytics: true, SetAttributes: true, DeleteData: true, RegionalRunIDs: true, CreateBatch: true, MaxQueueDelay: maxQueueDelay(), GetMany: true, CancelMany: true, EventsFeed: true}
}

func (w *World) DeploymentID() string { return w.config.DeploymentID }

// ResolveLatestDeploymentID returns the newest ready deployment in the same
// environment as the current one, as the Workflow SDK's Vercel World
// resolves it: the same production target, or the same git branch for a
// preview. Vercel's API answers for the deployment this World runs in, or,
// outside a deployment, for the newest ready deployment of ProjectID in
// Environment, on GitBranch for a preview.
func (w *World) ResolveLatestDeploymentID(ctx context.Context) (string, error) {
	current := w.config.DeploymentID
	if current == "" && w.config.ProjectID == "" {
		return "", errors.New("workflow/vercel: resolving the latest deployment needs the current deployment, VERCEL_DEPLOYMENT_ID, or Config.ProjectID")
	}
	token, err := w.deploymentIdentityToken()
	if err != nil {
		return "", err
	}
	if current == "" {
		if current, err = w.sourceDeployment(ctx, token); err != nil {
			return "", err
		}
	}
	query := url.Values{}
	if w.config.TeamID != "" {
		query.Set("teamId", w.config.TeamID)
	}
	target := w.apiURL + "/v1/workflow/resolve-latest-deployment/" + url.PathEscape(current)
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	status, body, err := w.vercelAPIGet(ctx, target, token)
	if err != nil {
		return "", fmt.Errorf("workflow/vercel: resolve the latest deployment for %s: %w", current, err)
	}
	if status != http.StatusOK {
		// A 404 more often means the request resolved to a team that does not
		// own the deployment than that the deployment is gone.
		hint := ""
		if status == http.StatusNotFound {
			hint = "; the deployment was not visible to the identity the request authenticated as, so it resolved to another team: set Config.TeamID"
		}
		return "", fmt.Errorf("workflow/vercel: resolve the latest deployment for %s: %d %s: %s%s", current, status, http.StatusText(status), body, hint)
	}
	var answer struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(body, &answer); err != nil || answer.ID == "" {
		return "", fmt.Errorf("workflow/vercel: resolve the latest deployment: expected {\"id\": string}, got %s", body)
	}
	return answer.ID, nil
}

// CreateRunID returns id tagged with region, or with the region of
// VERCEL_REGION, else iad1, for the empty Region or one that is not a Vercel
// region. An id that is not wrun_ and a ULID is returned unchanged.
func (w *World) CreateRunID(_ context.Context, id worlds.RunID, region worlds.Region) (worlds.RunID, error) {
	return tagRunID(id, region), nil
}

// RegionForRunID returns the region a run's data lives in: a tagged ID's
// region, and iad1 for an untagged one or a region this package does not
// know.
func (w *World) RegionForRunID(id worlds.RunID) (worlds.Region, bool) {
	return runRegion(id)
}

// EncryptionKeyForRun returns the key of a run's payloads, or nil when they
// are not encrypted. With no project ID, from Config.ProjectID or
// VERCEL_PROJECT_ID, payloads are not encrypted. An empty deploymentID is
// the run's own: inside a function, this deployment's, and outside one, the
// deployment the run is pinned to, or this World's for a run the backend
// does not have yet.
//
// Inside a Vercel Function, a run of this deployment derives its key from the
// deployment's key, VERCEL_DEPLOYMENT_KEY. A run of another deployment, or
// any run read from outside a function, asks Vercel's API for its key.
func (w *World) EncryptionKeyForRun(ctx context.Context, runID worlds.RunID, deploymentID string) ([]byte, error) {
	projectID := w.config.ProjectID
	if projectID == "" {
		projectID = os.Getenv("VERCEL_PROJECT_ID")
	}
	if projectID == "" {
		return nil, nil
	}
	if os.Getenv("VERCEL") == "1" && (deploymentID == "" || deploymentID == os.Getenv("VERCEL_DEPLOYMENT_ID")) {
		encoded := os.Getenv("VERCEL_DEPLOYMENT_KEY")
		if encoded == "" {
			return nil, nil
		}
		key, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			return nil, fmt.Errorf("workflow/vercel: VERCEL_DEPLOYMENT_KEY: %w", err)
		}
		return worlds.DeriveRunKey(key, projectID, runID)
	}
	if deploymentID == "" {
		// A caller that names no deployment, such as a Workflow SDK runtime
		// reading a run by its ID, means the run's own.
		// A run the backend does not have yet, such as one whose first
		// delivery arrives before its run_created lands, was started here and
		// is pinned to this World's deployment.
		run, err := w.RunsGet(ctx, worlds.RunsGetInput{RunID: runID, ResolveData: worlds.ResolveDataNone})
		switch {
		case err == nil:
			deploymentID = run.DeploymentID
		case errors.Is(err, worlds.ErrRunNotFound):
			deploymentID = w.config.DeploymentID
		default:
			return nil, err
		}
		if deploymentID == "" {
			return nil, nil
		}
	}
	return w.fetchRunKey(ctx, deploymentID, projectID, runID)
}

// Environment returns the environment the backend attributes the World's
// writes to, resolved as the Workflow SDK's Vercel World does. With a Token it
// is Config.Environment, which the API proxy is told. Inside a deployment it
// is VERCEL_TARGET_ENV, which matches the OIDC token's environment even for a
// custom environment, else VERCEL_ENV. Otherwise it is "", which skips the
// checks that compare it.
func (w *World) Environment() string { return w.environment }

// RecordStepExecution notes that the delivery of ctx is about to run the
// function of step stepID, when it is a flow's delivery, for the
// stepIDsHeader of the delivery's response.
func (w *World) RecordStepExecution(ctx context.Context, stepID worlds.StepID) {
	recorder, ok := ctx.Value(stepRecorderKey{}).(*stepRecorder)
	id := string(stepID)
	if !ok || id == "" {
		return
	}
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	if !recorder.off && len(recorder.ids) < maxStepIDs && !slices.Contains(recorder.ids, id) {
		recorder.ids = append(recorder.ids, id)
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

// sourceDeployment returns the newest ready deployment of ProjectID in
// Environment, on GitBranch for a preview, to stand in for the current
// deployment outside one.
func (w *World) sourceDeployment(ctx context.Context, token string) (string, error) {
	environment := w.config.Environment
	query := url.Values{"projectId": {w.config.ProjectID}, "target": {environment}, "limit": {"1"}, "state": {"READY"}}
	if environment == "preview" {
		if w.config.GitBranch == "" {
			return "", errors.New("workflow/vercel: resolving the latest preview deployment outside a deployment needs Config.GitBranch, or start the run on a concrete deployment")
		}
		query.Set("branch", w.config.GitBranch)
	}
	if w.config.TeamID != "" {
		query.Set("teamId", w.config.TeamID)
	}
	status, body, err := w.vercelAPIGet(ctx, w.apiURL+"/v6/deployments?"+query.Encode(), token)
	if err != nil {
		return "", fmt.Errorf("workflow/vercel: list %s deployments of project %s: %w", environment, w.config.ProjectID, err)
	}
	if status != http.StatusOK {
		return "", fmt.Errorf("workflow/vercel: list %s deployments of project %s: %d %s: %s", environment, w.config.ProjectID, status, http.StatusText(status), body)
	}
	var answer struct {
		Deployments []struct {
			UID string `json:"uid"`
		} `json:"deployments"`
	}
	if err := json.Unmarshal(body, &answer); err != nil {
		return "", fmt.Errorf("workflow/vercel: list deployments: %w", err)
	}
	if len(answer.Deployments) == 0 || answer.Deployments[0].UID == "" {
		where := ""
		if query.Has("branch") {
			where = " on branch " + w.config.GitBranch
		}
		return "", fmt.Errorf("workflow/vercel: project %s has no ready %s deployments%s", w.config.ProjectID, environment, where)
	}
	return answer.Deployments[0].UID, nil
}

// deploymentIdentityToken returns the token that asks Vercel's API about
// deployments. Vercel scopes the answer to the team the token resolves to, so
// in a deployment the OIDC token, which names the deployment's own team, is
// preferred to VERCEL_TOKEN, a user's token of their default team. Outside a
// deployment the order is Config.Token, VERCEL_TOKEN, then the OIDC token.
func (w *World) deploymentIdentityToken() (string, error) {
	if w.config.Token != "" {
		return w.config.Token, nil
	}
	if os.Getenv("VERCEL") == "1" {
		if token, err := w.oidcToken(); err == nil && token != "" {
			return token, nil
		}
	}
	if token := os.Getenv("VERCEL_TOKEN"); token != "" {
		return token, nil
	}
	token, err := w.oidcToken()
	if err != nil || token == "" {
		return "", fmt.Errorf("workflow/vercel: resolving the latest deployment needs an OIDC token or VERCEL_TOKEN: %w", err)
	}
	return token, nil
}

// fetchRunKey asks Vercel's API for a run's key, authorized by Config.Token,
// VERCEL_TOKEN, or the deployment's OIDC token.
func (w *World) fetchRunKey(ctx context.Context, deploymentID, projectID string, runID worlds.RunID) ([]byte, error) {
	token := w.config.Token
	if token == "" {
		token = os.Getenv("VERCEL_TOKEN")
	}
	if token == "" {
		var err error
		if token, err = w.oidcToken(); err != nil {
			return nil, fmt.Errorf("workflow/vercel: run key needs an OIDC token or VERCEL_TOKEN: %w", err)
		}
	}
	query := url.Values{"projectId": {projectID}, "runId": {string(runID)}}
	if w.config.TeamID != "" {
		query.Set("teamId", w.config.TeamID)
	}
	target := w.apiURL + "/v1/workflow/run-key/" + url.PathEscape(deploymentID) + "?" + query.Encode()
	status, body, err := w.vercelAPIGet(ctx, target, token)
	if err != nil {
		return nil, fmt.Errorf("workflow/vercel: fetch run key of %s from deployment %s: %w", runID, deploymentID, err)
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("workflow/vercel: fetch run key of %s from deployment %s: %d %s: %s", runID, deploymentID, status, http.StatusText(status), body)
	}
	var answer struct {
		Key *string `json:"key"`
	}
	if err := json.Unmarshal(body, &answer); err != nil {
		return nil, fmt.Errorf("workflow/vercel: run key answer: %w", err)
	}
	if answer.Key == nil {
		return nil, nil
	}
	return base64.StdEncoding.DecodeString(*answer.Key)
}

// vercelAPIGet sends a GET to Vercel's API with token, again as a read of the
// workflow API is: after a failed connection or a 500, 502, 503 or 504, up
// to maxReadRetries times. It returns the status and body of the last
// answer. A redirect is not followed, so the token stays with Vercel's API.
func (w *World) vercelAPIGet(ctx context.Context, target, token string) (int, []byte, error) {
	for retry := 0; ; retry++ {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
		if err != nil {
			return 0, nil, err
		}
		request.Header.Set("Authorization", "Bearer "+token)
		response, err := w.api.http.Do(request)
		var body []byte
		wait := min(readRetryBase<<min(retry, 16), readRetryMax)
		if err == nil {
			body, _ = io.ReadAll(io.LimitReader(response.Body, 1<<16))
			_ = response.Body.Close()
			switch response.StatusCode {
			case http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
				if retry < maxReadRetries {
					err = fmt.Errorf("%s: %s", response.Status, body)
					if after := retryAfter(response.Header.Get("Retry-After")); after > 0 {
						wait = min(after, readRetryMax)
					}
				}
			}
		}
		if err != nil {
			if retry >= maxReadRetries || ctx.Err() != nil || sleep(ctx, wait) != nil {
				return 0, nil, err
			}
			continue
		}
		return response.StatusCode, body, nil
	}
}

// stepRecorderKey holds, in a flow delivery's context, its *stepRecorder.
type stepRecorderKey struct{}

// stepRecorder collects the IDs of the steps whose functions a flow delivery
// runs.
type stepRecorder struct {
	mu  sync.Mutex
	off bool
	ids []string
}

// header returns the stepIDsHeader value, or "" when no step was recorded.
func (r *stepRecorder) header() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.ids) == 0 {
		return ""
	}
	encoded, _ := json.Marshal(r.ids)
	return string(encoded)
}

// knownRegion returns region and whether it is one of the Vercel regions.
func knownRegion(region worlds.Region) (worlds.Region, bool) {
	_, ok := regionIDs[region]
	return region, ok
}

// envRegion returns the region of VERCEL_REGION, or iad1 when it names none
// of the Vercel regions, as outside a deployment.
func envRegion() worlds.Region {
	if region, ok := knownRegion(worlds.Region(os.Getenv("VERCEL_REGION"))); ok {
		return region
	}
	return RegionIAD1
}

func tagRunID(id worlds.RunID, region worlds.Region) worlds.RunID {
	rest, ok := strings.CutPrefix(string(id), runIDPrefix)
	if !ok {
		return id
	}
	value, err := ulid.ParseStrict(rest)
	if err != nil {
		return id
	}
	regionID, ok := regionIDs[region]
	if !ok {
		regionID = regionIDs[envRegion()]
	}
	value[0] |= runIDTagBit
	value[runIDRegionByte] = regionID<<2 | (runIDVersion>>3)&runIDVersionHigh
	value[runIDVersionByte] = value[runIDVersionByte]&^runIDVersionLow | (runIDVersion&0x07)<<5
	return worlds.RunID(runIDPrefix + value.String())
}

func runRegion(id worlds.RunID) (worlds.Region, bool) {
	rest, _ := strings.CutPrefix(string(id), runIDPrefix)
	value, err := ulid.ParseStrict(rest)
	if err != nil {
		return "", false
	}
	if value[0]&runIDTagBit == 0 {
		return RegionIAD1, true
	}
	regionID := (value[runIDRegionByte] & runIDRegionMask) >> 2
	for region, known := range regionIDs {
		if known == regionID && regionID != runIDRegionUnknown {
			return region, true
		}
	}
	return RegionIAD1, true
}
