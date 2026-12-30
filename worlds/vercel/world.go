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
	// Token is a Vercel token, which authorizes requests in place of the
	// deployment's OIDC token.
	Token string
	// VercelAPIURL is the base URL of Vercel's API. Empty uses
	// https://api.vercel.com. Set it to an API proxy that authenticates
	// requests itself, such as the one the Vercel CLI starts: requests then
	// need no Token, and carry no other credential in its place.
	VercelAPIURL string
	// ProjectConfig is the project the World acts for from outside a
	// deployment. Requests go through Vercel's API when it has a ProjectID
	// and a TeamID. Inside a deployment leave it nil.
	ProjectConfig *ProjectConfig
	// HTTPClient sends workflow backend, Vercel API and Vercel Queues
	// requests. Nil uses http.DefaultClient. Backend requests never follow a
	// redirect, whatever the client's CheckRedirect.
	HTTPClient *http.Client
	// QueueURL is a Vercel Queues API root including /api/v3 that every queue
	// request goes to, such as a test's. Empty sends each message to
	// https://<region>.vercel-queue.com/api/v3 for the region its run ID
	// carries, else that of VERCEL_REGION, else iad1, and releases each
	// delivery in the region that delivered it, or, for requests that go
	// through Vercel's API, to its queues-proxy path with the region in the
	// x-vercel-queue-region header.
	QueueURL string
}

// ProjectConfig is the Vercel project a World acts for from outside a
// deployment, such as in a script or a CLI.
type ProjectConfig struct {
	// ProjectID is the project's ID.
	ProjectID string
	// TeamID is the ID of the team that owns the project. With one, requests
	// go through Vercel's API; without one, they go to the workflow server,
	// and Vercel's API answers for the token's default team.
	TeamID string
	// Environment is the project's environment. Empty is production.
	Environment string
	// GitBranch is the git branch whose newest ready deployment is the
	// latest one when Environment is preview.
	GitBranch string
}

// World is the Vercel World. It is safe for concurrent use, and any number of
// instances may share one project's storage.
type World struct {
	config Config
	// project is Config.ProjectConfig, or its zero value.
	project ProjectConfig
	// deploymentID is VERCEL_DEPLOYMENT_ID, which Vercel sets in every
	// deployment. Runs created through the World are pinned to it, deliveries
	// are addressed to the deployment of their run, and a delivery that
	// reaches another deployment is re-routed to the run's own. Without one,
	// deployment affinity is off.
	deploymentID string
	http         *http.Client
	api          *backend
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
	// apiURL is the root of Vercel's API: Config.VercelAPIURL, or
	// vercelAPIURL.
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
// error for a ProjectConfig that is reached through Vercel's API without a
// token.
func New(config Config) (*World, error) {
	if err := worlds.CheckSpecVersion((&World{}).Capabilities()); err != nil {
		return nil, err
	}
	publicURL, err := appurl.Public(config.PublicURL)
	if err != nil {
		return nil, err
	}
	config.PublicURL = publicURL
	config.QueueURL = strings.TrimRight(config.QueueURL, "/")
	if config.HTTPClient == nil {
		config.HTTPClient = http.DefaultClient
	}
	var project ProjectConfig
	if config.ProjectConfig != nil {
		project = *config.ProjectConfig
		project.Environment = cmp.Or(project.Environment, "production")
	}
	proxy := project.ProjectID != "" && project.TeamID != ""
	if proxy && config.Token == "" && config.VercelAPIURL == "" {
		return nil, errors.New("workflow/vercel: a ProjectConfig with a ProjectID and a TeamID needs Config.Token, a Vercel token")
	}
	apiURL := strings.TrimRight(cmp.Or(config.VercelAPIURL, vercelAPIURL), "/")
	server := os.Getenv("VERCEL_WORKFLOW_SERVER_URL")
	backendURL := strings.TrimRight(cmp.Or(server, defaultServerURL), "/") + "/api"
	if proxy {
		backendURL = strings.TrimRight(cmp.Or(os.Getenv("WORKFLOW_VERCEL_BACKEND_URL"), apiURL+"/v1/workflow"), "/")
	}
	deploymentID := os.Getenv("VERCEL_DEPLOYMENT_ID")
	// The same shape as other workflow clients send: the client, its runtime
	// and platform, and the deployment.
	userAgent := fmt.Sprintf("go-workflow/vercelworld %s %s (%s)", runtime.Version(), runtime.GOOS, runtime.GOARCH)
	if deploymentID != "" {
		userAgent += " " + deploymentID
	}
	nativecore.Preload()
	world := &World{
		config:       config,
		project:      project,
		deploymentID: deploymentID,
		http:         config.HTTPClient,
		apiURL:       apiURL,
		environment:  cmp.Or(project.Environment, os.Getenv("VERCEL_TARGET_ENV"), os.Getenv("VERCEL_ENV")),
		api: &backend{
			baseURL:   backendURL,
			proxy:     proxy,
			token:     config.Token,
			http:      withoutRedirects(config.HTTPClient),
			project:   project,
			userAgent: userAgent,
		},
		streamsOverHTTP: strings.EqualFold(strings.TrimSpace(os.Getenv("WORKFLOW_STREAMS_TRANSPORT")), "http"),
		noEventsSocket:  strings.EqualFold(strings.TrimSpace(os.Getenv("WORKFLOW_EVENTS_TRANSPORT")), "http"),
	}
	world.api.oidc = world.oidcToken
	if proxy {
		world.api.forwardTo = server
	}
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
		DeploymentAffinity: w.deploymentID != "",
	}
}

// Features reports the optional members the World implements.
func (w *World) Features() worlds.Features {
	return worlds.Features{Analytics: true, SetAttributes: true, DeleteData: true, RegionalRunIDs: true, CreateBatch: true, MaxQueueDelayMs: uint64(maxQueueDelay().Milliseconds()), GetMany: true, CancelMany: true, EventsFeed: true}
}

func (w *World) DeploymentID() string { return w.deploymentID }

// ResolveLatestDeploymentID returns the newest ready deployment in the same
// environment as the current one, as the Workflow SDK's Vercel World
// resolves it: the same production target, or the same git branch for a
// preview. Vercel's API answers for the deployment this World runs in, or,
// outside a deployment, for the newest ready deployment of
// Config.ProjectConfig's project in its environment, on its git branch for a
// preview.
func (w *World) ResolveLatestDeploymentID(ctx context.Context) (string, error) {
	current := w.deploymentID
	if current == "" && w.project.ProjectID == "" {
		return "", errors.New("workflow/vercel: resolving the latest deployment needs the current deployment, VERCEL_DEPLOYMENT_ID, or Config.ProjectConfig")
	}
	// Vercel scopes the answer to the team the token resolves to, so in a
	// deployment the OIDC token, which names the deployment's own team, is
	// preferred to VERCEL_TOKEN, a user's token of their default team.
	token, err := w.apiToken("resolve the latest deployment", os.Getenv("VERCEL") == "1")
	if err != nil {
		return "", err
	}
	if current == "" {
		if current, err = w.sourceDeployment(ctx, token); err != nil {
			return "", err
		}
	}
	query := url.Values{}
	if w.project.TeamID != "" {
		query.Set("teamId", w.project.TeamID)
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
			hint = "; the deployment was not visible to the identity the request authenticated as, so it resolved to another team: set ProjectConfig.TeamID"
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
// are not encrypted. With no project ID, from Config.ProjectConfig or
// VERCEL_PROJECT_ID, payloads are not encrypted. An empty deploymentID is
// the run's own: inside a function, this deployment's, and outside one, the
// deployment the run is pinned to, or this World's for a run the backend
// does not have yet.
//
// Inside a Vercel Function, a run of this deployment derives its key from the
// deployment's key, VERCEL_DEPLOYMENT_KEY. A run of another deployment, or
// any run read from outside a function, asks Vercel's API for its key.
func (w *World) EncryptionKeyForRun(ctx context.Context, runID worlds.RunID, deploymentID string) ([]byte, error) {
	projectID := w.project.ProjectID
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
			deploymentID = w.deploymentID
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
// writes to, resolved as the Workflow SDK's Vercel World does. With a
// ProjectConfig it is its environment, which the backend is told. Inside a deployment it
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

// sourceDeployment returns the newest ready deployment of the project in its
// environment, on its git branch for a preview, to stand in for the current
// deployment outside one.
func (w *World) sourceDeployment(ctx context.Context, token string) (string, error) {
	environment := w.project.Environment
	query := url.Values{"projectId": {w.project.ProjectID}, "target": {environment}, "limit": {"1"}, "state": {"READY"}}
	if environment == "preview" {
		if w.project.GitBranch == "" {
			return "", errors.New("workflow/vercel: resolving the latest preview deployment outside a deployment needs ProjectConfig.GitBranch, or start the run on a concrete deployment")
		}
		query.Set("branch", w.project.GitBranch)
	}
	if w.project.TeamID != "" {
		query.Set("teamId", w.project.TeamID)
	}
	status, body, err := w.vercelAPIGet(ctx, w.apiURL+"/v6/deployments?"+query.Encode(), token)
	if err != nil {
		return "", fmt.Errorf("workflow/vercel: list %s deployments of project %s: %w", environment, w.project.ProjectID, err)
	}
	if status != http.StatusOK {
		return "", fmt.Errorf("workflow/vercel: list %s deployments of project %s: %d %s: %s", environment, w.project.ProjectID, status, http.StatusText(status), body)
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
			where = " on branch " + w.project.GitBranch
		}
		return "", fmt.Errorf("workflow/vercel: project %s has no ready %s deployments%s", w.project.ProjectID, environment, where)
	}
	return answer.Deployments[0].UID, nil
}

// apiToken returns the token of a request to Vercel's API: Config.Token, else
// VERCEL_TOKEN's or the OIDC token, the OIDC token first when oidcFirst is
// set. An API that authenticates requests itself, Config.VercelAPIURL, is sent
// no token but Config.Token.
func (w *World) apiToken(action string, oidcFirst bool) (string, error) {
	if w.config.Token != "" || w.config.VercelAPIURL != "" {
		return w.config.Token, nil
	}
	ambient := os.Getenv("VERCEL_TOKEN")
	if ambient != "" && !oidcFirst {
		return ambient, nil
	}
	token, err := w.oidcToken()
	switch {
	case err == nil:
		return token, nil
	case ambient != "":
		return ambient, nil
	}
	return "", fmt.Errorf("workflow/vercel: cannot %s: no OIDC token or VERCEL_TOKEN available: %w", action, err)
}

// fetchRunKey asks Vercel's API for a run's key.
func (w *World) fetchRunKey(ctx context.Context, deploymentID, projectID string, runID worlds.RunID) ([]byte, error) {
	token, err := w.apiToken("fetch a run key", false)
	if err != nil {
		return nil, err
	}
	query := url.Values{"projectId": {projectID}, "runId": {string(runID)}}
	if w.project.TeamID != "" {
		query.Set("teamId", w.project.TeamID)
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
