package vercelworld

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/eriicafes/go-workflow"
	remoteworld "github.com/eriicafes/go-workflow/worlds/remote"
)

func TestHandlersTakeTheRequestToken(t *testing.T) {
	newWorld := func(t *testing.T) *World {
		world, err := New(Config{PublicURL: "https://app.example.com", BackendURL: "http://127.0.0.1:1", QueueURL: "http://127.0.0.1:1"})
		if err != nil {
			t.Fatal(err)
		}
		return world
	}
	request := func(token string) *http.Request {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Header.Set("x-vercel-oidc-token", token)
		return r
	}
	token := func(t *testing.T, world *World) string {
		value, err := world.oidcToken()
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	handlers := map[string]func(*World) http.Handler{
		"flow":    func(world *World) http.Handler { return Flow(world, nil) },
		"webhook": Webhook,
		"rpc":     func(world *World) http.Handler { return remoteworld.Serve(world, remoteworld.WithoutToken()) },
		"middleware": func(world *World) http.Handler {
			return workflow.Middleware(http.NotFoundHandler(), world)
		},
	}
	for name, handler := range handlers {
		t.Run(name, func(t *testing.T) {
			t.Setenv(oidcTokenEnv, "environment")
			t.Setenv("VERCEL", "1")
			world := newWorld(t)
			if got := token(t, world); got != "environment" {
				t.Fatalf("token before a request = %q", got)
			}
			serve := handler(world)
			for _, sent := range []string{"first", "rotated"} {
				serve.ServeHTTP(httptest.NewRecorder(), request(sent))
				if got := token(t, world); got != sent {
					t.Fatalf("token = %q, want %q", got, sent)
				}
			}
			serve.ServeHTTP(httptest.NewRecorder(), request(""))
			if got := token(t, world); got != "rotated" {
				t.Fatalf("token after a request without one = %q", got)
			}
		})
	}
	t.Run("outside a deployment", func(t *testing.T) {
		t.Setenv(oidcTokenEnv, "environment")
		t.Setenv("VERCEL", "")
		world := newWorld(t)
		world.UseRequest(request("forged"))
		if got := token(t, world); got != "environment" {
			t.Fatalf("token = %q", got)
		}
	})
	t.Run("a token file", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "token")
		t.Setenv("VERCEL", "1")
		t.Setenv(oidcTokenEnv, "environment")
		t.Setenv(oidcTokenFileEnv, file)
		world := newWorld(t)
		if got, err := world.oidcToken(); err == nil {
			t.Fatalf("a missing token file gave %q", got)
		}
		for _, content := range []string{"first\n", "rotated"} {
			if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
			if got := token(t, world); got != strings.TrimSpace(content) {
				t.Fatalf("token = %q", got)
			}
		}
		if err := os.WriteFile(file, []byte(" \n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if got, err := world.oidcToken(); err == nil {
			t.Fatalf("an empty token file gave %q", got)
		}
		world.UseRequest(request("request"))
		if got := token(t, world); got != "request" {
			t.Fatalf("token = %q, want the request's", got)
		}
	})
}
