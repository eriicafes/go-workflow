package vercelworld

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestResolveLatestDeploymentID(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	all, _, _ := newWorlds(t, 1)
	world := all[0]
	t.Setenv("VERCEL", "1")
	t.Setenv("VERCEL_TOKEN", "user-token")
	world.config.OIDCToken = func(context.Context) (string, error) { return "test-oidc", nil }
	world.config.DeploymentID, world.config.TeamID = "dpl_current", "team_1"
	var requests []string
	api := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests = append(requests, request.Header.Get("Authorization")+" "+request.URL.String())
		switch {
		case request.URL.Path == "/v6/deployments":
			_, _ = writer.Write([]byte(`{"deployments":[{"uid":"dpl_source"}]}`))
		case request.URL.Path == "/v1/workflow/resolve-latest-deployment/dpl_missing":
			http.Error(writer, "not found", http.StatusNotFound)
		case strings.HasPrefix(request.URL.Path, "/v1/workflow/resolve-latest-deployment/"):
			_, _ = writer.Write([]byte(`{"id":"dpl_latest"}`))
		default:
			http.NotFound(writer, request)
		}
	}))
	defer api.Close()
	world.apiURL = api.URL

	// In a deployment, Vercel's API answers for it, asked with the OIDC token,
	// which names the deployment's own team, rather than VERCEL_TOKEN.
	if id, err := world.ResolveLatestDeploymentID(ctx); err != nil || id != "dpl_latest" {
		t.Fatalf("latest = %q, %v", id, err)
	}
	if want := "Bearer test-oidc /v1/workflow/resolve-latest-deployment/dpl_current?teamId=team_1"; len(requests) != 1 || requests[0] != want {
		t.Fatalf("requests = %q, want %q", requests, want)
	}

	// Outside a deployment, it starts from the project's newest ready
	// deployment in its environment, asked with VERCEL_TOKEN.
	t.Setenv("VERCEL", "")
	requests = nil
	world.config.DeploymentID, world.config.ProjectID, world.config.Environment, world.config.GitBranch = "", "prj_1", "preview", "main"
	if id, err := world.ResolveLatestDeploymentID(ctx); err != nil || id != "dpl_latest" {
		t.Fatalf("latest outside a deployment = %q, %v", id, err)
	}
	if len(requests) != 2 || requests[0] != "Bearer user-token /v6/deployments?branch=main&limit=1&projectId=prj_1&state=READY&target=preview&teamId=team_1" || !strings.Contains(requests[1], "/resolve-latest-deployment/dpl_source") {
		t.Fatalf("requests = %q", requests)
	}
	world.config.GitBranch = ""
	if _, err := world.ResolveLatestDeploymentID(ctx); err == nil || !strings.Contains(err.Error(), "GitBranch") {
		t.Fatalf("latest preview without a branch = %v, want a GitBranch error", err)
	}
	world.config.ProjectID = ""
	if _, err := world.ResolveLatestDeploymentID(ctx); err == nil {
		t.Fatal("latest without a deployment or project resolved")
	}

	// A deployment the token's team cannot see fails with a hint to set the
	// team.
	world.config.DeploymentID = "dpl_missing"
	if _, err := world.ResolveLatestDeploymentID(ctx); err == nil || !strings.Contains(err.Error(), "Config.TeamID") {
		t.Fatalf("latest of a deployment of another team = %v, want a TeamID hint", err)
	}
}
