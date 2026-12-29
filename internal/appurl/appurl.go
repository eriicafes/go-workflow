// Package appurl resolves an app's URLs: the public one its webhook URLs are
// made under, and the one a World posts its deliveries to.
package appurl

import (
	"cmp"
	"fmt"
	"os"

	"github.com/eriicafes/go-workflow/worlds"
)

// Public returns the app's public URL: configured, else https://$VERCEL_URL,
// else Localhost.
func Public(configured string) (string, error) {
	if configured == "" && os.Getenv("VERCEL_URL") != "" {
		configured = "https://" + os.Getenv("VERCEL_URL")
	}
	return worlds.NormalizeBaseURL(cmp.Or(configured, Localhost()))
}

// Base returns the URL of the app that serves the flow route: configured,
// else WORKFLOW_LOCAL_BASE_URL, else "".
func Base(configured string) (string, error) {
	if configured != "" {
		return worlds.NormalizeBaseURL(configured)
	}
	env := os.Getenv("WORKFLOW_LOCAL_BASE_URL")
	if env == "" {
		return "", nil
	}
	base, err := worlds.NormalizeBaseURL(env)
	if err != nil {
		return "", fmt.Errorf("workflow: WORKFLOW_LOCAL_BASE_URL: %w", err)
	}
	return base, nil
}

// Localhost returns http://localhost:$PORT, with port 3000 when PORT is unset.
func Localhost() string {
	return "http://localhost:" + cmp.Or(os.Getenv("PORT"), "3000")
}
