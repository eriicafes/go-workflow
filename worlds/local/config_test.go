package localworld

import "testing"

func TestBaseURLAndFlowURL(t *testing.T) {
	t.Setenv("PORT", "8080")
	t.Setenv("WORKFLOW_LOCAL_BASE_URL", "")
	world, err := Open(Config{Dir: t.TempDir()}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer world.Close()
	if world.baseURL != "http://localhost:8080" || world.flowURL != "http://localhost:8080/.well-known/workflow/v1/flow" {
		t.Fatalf("default URLs = %q, %q", world.baseURL, world.flowURL)
	}
	custom, err := Open(Config{Dir: t.TempDir(), BaseURL: "https://example.com/wf/"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer custom.Close()
	if custom.baseURL != "https://example.com/wf" || custom.flowURL != "http://localhost:8080/wf/.well-known/workflow/v1/flow" {
		t.Fatalf("custom URLs = %q, %q", custom.baseURL, custom.flowURL)
	}
	t.Setenv("WORKFLOW_LOCAL_BASE_URL", "http://127.0.0.1:9000/app/")
	local, err := Open(Config{Dir: t.TempDir()}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()
	if local.flowURL != "http://127.0.0.1:9000/app/.well-known/workflow/v1/flow" {
		t.Fatalf("flow URL under WORKFLOW_LOCAL_BASE_URL = %q", local.flowURL)
	}
	if _, err := Open(Config{Dir: t.TempDir(), BaseURL: "localhost"}, nil); err == nil {
		t.Fatal("invalid BaseURL accepted")
	}
}
