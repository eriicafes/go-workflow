package postgresworld

import (
	"context"
	"log/slog"
	"net"
	"net/url"
	"time"
)

const (
	loopbackPollInterval   = 50 * time.Millisecond
	loopbackConnectTimeout = 200 * time.Millisecond
	// loopbackWarnAfter is how long workers are held back before a warning.
	loopbackWarnAfter = 5 * time.Second
)

// waitForLoopback waits until the server of baseURL accepts a connection when
// it is on this machine, so that a job isn't failed for a server that is
// still starting. It reports false when ctx ends first.
func waitForLoopback(ctx context.Context, baseURL string) bool {
	target, err := url.Parse(baseURL)
	if err != nil {
		return true
	}
	hosts := []string{target.Hostname()}
	switch target.Hostname() {
	case "localhost":
		hosts = []string{"127.0.0.1", "::1"}
	case "127.0.0.1", "::1":
	default:
		return true
	}
	port := target.Port()
	if port == "" {
		port = map[string]string{"http": "80", "https": "443"}[target.Scheme]
	}
	dialer := net.Dialer{Timeout: loopbackConnectTimeout}
	started, warned := time.Now(), false
	poll := time.NewTicker(loopbackPollInterval)
	defer poll.Stop()
	for {
		for _, host := range hosts {
			connection, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort(host, port))
			if err != nil {
				continue
			}
			_ = connection.Close()
			if warned {
				slog.Info("workflow/postgres: the app accepts connections, starting workers", "address", target.Host, "waited", time.Since(started))
			}
			return ctx.Err() == nil
		}
		if !warned && time.Since(started) >= loopbackWarnAfter {
			warned = true
			slog.Warn("workflow/postgres: no job runs until the app accepts connections; if it listens elsewhere, set Config.BaseURL or WORKFLOW_LOCAL_BASE_URL", "address", target.Host)
		}
		select {
		case <-ctx.Done():
			return false
		case <-poll.C:
		}
	}
}
