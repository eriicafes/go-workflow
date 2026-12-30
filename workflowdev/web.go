package workflowdev

import (
	"github.com/eriicafes/go-dev"
)

// Web returns a go-dev command that runs the Workflow SDK web UI through npx,
// connected to the World served by remoteworld.Serve at baseURL. It passes on
// the environment's WORKFLOW_REMOTE_TOKEN, which must be the token the World
// is served with.
func Web(baseURL string) dev.Cmd {
	return dev.Cmd{
		Run:  dev.Binary("npx"),
		Args: dev.Values("workflow", "web", "--noBrowser"),
		Env: dev.OsEnv(
			dev.Pair("WORKFLOW_TARGET_WORLD", "@eriicafes/workflow-world-remote"),
			dev.Pair("WORKFLOW_REMOTE_URL", baseURL),
		),
	}
}
