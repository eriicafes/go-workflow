// Package appurl resolves an app's URLs: the public one its webhook URLs are
// made under, and the one a World posts its deliveries to.
package appurl

import (
	"cmp"
	"fmt"
	"os"

	"github.com/eriicafes/go-workflow/worlds"
)

// Public returns the app's public URL: ConfiguredPublic's, else
// https://$VERCEL_URL, else Localhost.
func Public(configured string) (string, error) {
	public, err := ConfiguredPublic(configured)
	if public != "" || err != nil {
		return public, err
	}
	if host := os.Getenv("VERCEL_URL"); host != "" {
		return worlds.NormalizeBaseURL("https://" + host)
	}
	return Localhost(), nil
}

// ConfiguredPublic returns the app's public URL as it is configured: in
// configured, else in WORKFLOW_PUBLIC_URL, else "".
func ConfiguredPublic(configured string) (string, error) {
	return configuredURL(configured, "WORKFLOW_PUBLIC_URL")
}

// Base returns the URL of the app that serves the flow route: configured,
// else WORKFLOW_LOCAL_BASE_URL, else "".
func Base(configured string) (string, error) {
	return configuredURL(configured, "WORKFLOW_LOCAL_BASE_URL")
}

func configuredURL(configured, variable string) (string, error) {
	if configured != "" {
		return worlds.NormalizeBaseURL(configured)
	}
	env := os.Getenv(variable)
	if env == "" {
		return "", nil
	}
	url, err := worlds.NormalizeBaseURL(env)
	if err != nil {
		return "", fmt.Errorf("workflow: %s: %w", variable, err)
	}
	return url, nil
}

// Localhost returns http://localhost:$PORT, with port 3000 when PORT is unset.
func Localhost() string {
	return "http://localhost:" + cmp.Or(os.Getenv("PORT"), "3000")
}
