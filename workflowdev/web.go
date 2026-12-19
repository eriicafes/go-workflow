package workflowdev

import (
	"github.com/eriicafes/go-dev"
)

// Web returns a go-dev command that runs the Workflow SDK web UI through npx,
// connected through @workflow/world-remote to the World served by
// worlds.HTTPHandler at baseURL. A WORKFLOW_REMOTE_TOKEN set in the
// environment is passed on.
func Web(baseURL string) dev.Cmd {
	return dev.Cmd{
		Run:  dev.Binary("npx"),
		Args: dev.Values("workflow", "web", "--noBrowser"),
		Env: dev.OsEnv(
			dev.Pair("WORKFLOW_TARGET_WORLD", "@workflow/world-remote"),
			dev.Pair("WORKFLOW_REMOTE_URL", baseURL),
		),
	}
}
