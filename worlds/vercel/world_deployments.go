package vercelworld

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"

	"github.com/eriicafes/go-workflow/worlds"
)

var (
	_ worlds.LatestDeployments         = (*World)(nil)
	_ worlds.StreamWriteSessionCreator = (*World)(nil)
)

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
	token, err := w.deploymentIdentityToken(ctx)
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
func (w *World) deploymentIdentityToken(ctx context.Context) (string, error) {
	if w.config.Token != "" {
		return w.config.Token, nil
	}
	if os.Getenv("VERCEL") == "1" {
		if token, err := w.config.OIDCToken(ctx); err == nil && token != "" {
			return token, nil
		}
	}
	if token := os.Getenv("VERCEL_TOKEN"); token != "" {
		return token, nil
	}
	token, err := w.config.OIDCToken(ctx)
	if err != nil || token == "" {
		return "", fmt.Errorf("workflow/vercel: resolving the latest deployment needs an OIDC token or VERCEL_TOKEN: %w", err)
	}
	return token, nil
}
