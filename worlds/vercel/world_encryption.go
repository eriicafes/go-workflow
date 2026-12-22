package vercelworld

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"

	"github.com/eriicafes/go-workflow/worlds"
)

// Inside a Vercel Function, a run of this deployment derives its key from the
// deployment's key, VERCEL_DEPLOYMENT_KEY. A run of another deployment, or
// any run read from outside a function, asks Vercel's API for its key.

var _ worlds.EncryptionKeys = (*World)(nil)

// EncryptionKeyForRun returns the key of a run's payloads, or nil when they
// are not encrypted. With no project ID, from Config.ProjectID or
// VERCEL_PROJECT_ID, payloads are not encrypted. An empty deploymentID is
// the run's own: inside a function, this deployment's, and outside one, the
// deployment the run is pinned to, or this World's for a run the backend
// does not have yet.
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
		run, err := w.RunsGet(ctx, worlds.RunsGetParams{RunID: runID, ResolveData: worlds.ResolveDataNone})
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

// fetchRunKey asks Vercel's API for a run's key, authorized by Config.Token,
// VERCEL_TOKEN, or the deployment's OIDC token.
func (w *World) fetchRunKey(ctx context.Context, deploymentID, projectID string, runID worlds.RunID) ([]byte, error) {
	token := w.config.Token
	if token == "" {
		token = os.Getenv("VERCEL_TOKEN")
	}
	if token == "" {
		var err error
		if token, err = w.config.OIDCToken(ctx); err != nil {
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
