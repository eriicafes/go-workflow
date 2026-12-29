package appurl

import "testing"

func TestURLs(t *testing.T) {
	for _, test := range []struct {
		name, configured, env, local, vercel, port string
		public, base                               string
	}{
		{name: "nothing set", public: "http://localhost:3000"},
		{name: "port", port: "8080", public: "http://localhost:8080"},
		{name: "vercel", port: "8080", vercel: "app.vercel.app", public: "https://app.vercel.app"},
		{name: "local base URL", local: "http://web.internal:3000/api/", public: "http://localhost:3000", base: "http://web.internal:3000/api"},
		{name: "public URL", env: "https://env.example.com/", vercel: "app.vercel.app", public: "https://env.example.com"},
		{name: "configured", configured: "https://app.example.com/", env: "https://env.example.com", local: "http://web.internal", vercel: "app.vercel.app", public: "https://app.example.com", base: "https://app.example.com"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("WORKFLOW_PUBLIC_URL", test.env)
			t.Setenv("WORKFLOW_LOCAL_BASE_URL", test.local)
			t.Setenv("VERCEL_URL", test.vercel)
			t.Setenv("PORT", test.port)
			if public, err := Public(test.configured); err != nil || public != test.public {
				t.Errorf("public = %q, %v, want %q", public, err, test.public)
			}
			if base, err := Base(test.configured); err != nil || base != test.base {
				t.Errorf("base = %q, %v, want %q", base, err, test.base)
			}
		})
	}
	t.Setenv("WORKFLOW_PUBLIC_URL", "app.example.com")
	if _, err := Public(""); err == nil {
		t.Error("an invalid WORKFLOW_PUBLIC_URL was accepted")
	}
	t.Setenv("WORKFLOW_LOCAL_BASE_URL", "web.internal")
	if _, err := Base(""); err == nil {
		t.Error("an invalid WORKFLOW_LOCAL_BASE_URL was accepted")
	}
}
