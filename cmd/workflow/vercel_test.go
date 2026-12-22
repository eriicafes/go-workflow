package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestVercelBuildsTheWorkflowFunctions(t *testing.T) {
	if testing.Short() {
		t.Skip("builds binaries")
	}
	output := filepath.Join(t.TempDir(), "output")
	if err := os.MkdirAll(output, 0o755); err != nil {
		t.Fatal(err)
	}
	app := map[string]any{"version": 3, "routes": []any{map[string]any{"handle": "filesystem"}}}
	writeJSON(t, filepath.Join(output, "config.json"), app)
	stale := filepath.Join(output, "functions", ".well-known", "workflow", "v1", "flow.func", "stale")
	if err := os.MkdirAll(filepath.Dir(stale), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(stale, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	wd, _ := os.Getwd()
	module := moduleFiles(t, filepath.Join(wd, "..", ".."))
	t.Chdir(filepath.Join(wd, "..", "..", "internal", "workflowgen", "testdata"))

	for range 2 {
		if code, err := run([]string{"vercel", "-output", output, "-max-duration", "300", "./flows", "./names"}); code != 0 || err != nil {
			t.Fatalf("vercel = %d, %v", code, err)
		}
	}

	if moduleFiles(t, filepath.Join(wd, "..", "..")) != module {
		t.Fatal("the build changed the module's go.mod or go.sum")
	}

	functions := filepath.Join(output, "functions", ".well-known", "workflow", "v1")
	var flow map[string]any
	readJSON(t, filepath.Join(functions, "flow.func", ".vc-config.json"), &flow)
	triggers, _ := flow["experimentalTriggers"].([]any)
	if flow["runtime"] != "provided.al2023" || flow["handler"] != "bootstrap" || flow["architecture"] != "x86_64" || flow["maxDuration"] != 300.0 || len(triggers) != 1 || triggers[0].(map[string]any)["topic"] != "__wkf_workflow_*" {
		t.Fatalf("flow config = %v", flow)
	}
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Fatal("the flow function kept a file of the one it replaced")
	}
	var config map[string]any
	readJSON(t, filepath.Join(output, "config.json"), &config)
	if routes, _ := config["routes"].([]any); len(routes) != 1 {
		t.Fatalf("the build changed config.json: %v", config)
	}
	bare := t.TempDir()
	if err := writeVercelConfig(bare); err != nil {
		t.Fatal(err)
	}
	config = nil
	readJSON(t, filepath.Join(bare, "config.json"), &config)
	if len(config) != 1 || config["version"] != 3.0 {
		t.Fatalf("config.json = %v, want only the version", config)
	}
	entries, _ := os.ReadDir(functions)
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".") {
			t.Fatalf("staging directory %s left behind", entry.Name())
		}
	}

	// The webhook function answers through the Vercel Go bridge.
	response := invokeFunction(t, filepath.Join(functions, "webhook", "[token].func", "bootstrap"), `{"method":"POST","path":"/elsewhere","headers":{},"body":""}`)
	if response.StatusCode != http.StatusNotFound {
		t.Fatalf("webhook function answered %+v", response)
	}
}

func TestVercelRefusesABuildWithoutDirectives(t *testing.T) {
	wd, _ := os.Getwd()
	t.Chdir(filepath.Join(wd, "..", "..", "internal", "workflowgen", "testdata"))
	if code, err := run([]string{"vercel", "-output", t.TempDir(), "github.com/eriicafes/go-workflow/worlds"}); code != 1 || err == nil || !strings.Contains(err.Error(), "no functions") {
		t.Fatalf("vercel = %d, %v", code, err)
	}
	if code, err := run([]string{"vercel", "-max-duration", "soon"}); code != 2 || err == nil {
		t.Fatalf("vercel -max-duration soon = %d, %v", code, err)
	}
}

func TestVercelWritesToTheProjectsOutput(t *testing.T) {
	project := t.TempDir()
	if got := defaultVercelOutput(project); got != filepath.Join(project, ".vercel", "output") {
		t.Fatalf("output = %s", got)
	}
	next := filepath.Join(project, ".next", "output")
	if err := os.MkdirAll(next, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(next, "config.json"), []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := defaultVercelOutput(project); got != next {
		t.Fatalf("output = %s, want the Next.js adapter's %s", got, next)
	}
}

// bridgeResponse is the response of a function served through the Vercel Go
// bridge.
type bridgeResponse struct {
	StatusCode int    `json:"statusCode"`
	Body       string `json:"body"`
}

// invokeFunction runs bootstrap against a Lambda runtime API that delivers
// one event whose body is request, and returns the function's response.
func invokeFunction(t *testing.T, bootstrap, request string) bridgeResponse {
	t.Helper()
	responses := make(chan []byte, 1)
	delivered := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/2018-06-01/runtime/invocation/next" && !delivered:
			delivered = true
			w.Header().Set("Lambda-Runtime-Aws-Request-Id", "req_1")
			w.Header().Set("Lambda-Runtime-Deadline-Ms", "9999999999999")
			_ = json.NewEncoder(w).Encode(map[string]any{"body": request})
		case r.URL.Path == "/2018-06-01/runtime/invocation/req_1/response":
			body, _ := io.ReadAll(r.Body)
			responses <- body
		default:
			<-r.Context().Done()
		}
	}))
	defer server.Close()
	cmd := exec.Command(bootstrap)
	cmd.Env = append(os.Environ(), "AWS_LAMBDA_RUNTIME_API="+strings.TrimPrefix(server.URL, "http://"), "VERCEL_URL=app.example.com")
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	select {
	case body := <-responses:
		var response bridgeResponse
		if err := json.Unmarshal(body, &response); err != nil {
			t.Fatalf("response %s: %v", body, err)
		}
		return response
	case <-time.After(30 * time.Second):
		t.Fatal("the function did not respond")
		return bridgeResponse{}
	}
}

func writeJSON(t *testing.T, path string, value any) {
	t.Helper()
	content, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatal(err)
	}
}

func readJSON(t *testing.T, path string, value any) {
	t.Helper()
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(content, value); err != nil {
		t.Fatal(err)
	}
}

// moduleFiles returns the go.mod and go.sum of the module in dir.
func moduleFiles(t *testing.T, dir string) string {
	t.Helper()
	gomod, err := os.ReadFile(filepath.Join(dir, "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	gosum, err := os.ReadFile(filepath.Join(dir, "go.sum"))
	if err != nil {
		t.Fatal(err)
	}
	return string(gomod) + string(gosum)
}
