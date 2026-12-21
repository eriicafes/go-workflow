// Command server serves an in-memory World over HTTP for the tests in
// worlds/remote/tests, which drive it through world-remote as the Workflow SDK
// would. It prints one line of JSON with its URL and the names of its
// workflows, then serves until it is killed. Its World serves the manifest of
// its workflows.
//
// With SERVER_REMOTE_URL set, the World sends its deliveries to that URL with
// a worlds.RemoteExecutor instead of running Go workflows, and with
// WORKFLOW_REMOTE_TOKEN set, both the deliveries and the client endpoints use
// that token.
package main

import (
	"context"
	"encoding/json"
	"log"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/testworld"
)

// Review waits for one payload on the hook Token and returns it.
type Review struct {
	workflow.Struct[Decision]
	Token string `json:"token"`
}

// Decision is the payload a Review's hook receives.
type Decision struct {
	Approved bool `json:"approved"`
}

// Nap sleeps for an hour, so a test can wake it.
type Nap struct {
	workflow.Struct[string]
}

func main() {
	runners := new(workflow.Registry)
	workflow.Register(runners, func(ctx context.Context, input Review) (Decision, error) {
		return workflow.CreateHook[Decision](ctx, workflow.HookOptions{Token: input.Token}).Next(ctx)
	})
	workflow.Register(runners, func(ctx context.Context, _ Nap) (string, error) {
		if err := workflow.Sleep(ctx, time.Hour); err != nil {
			return "", err
		}
		return "rested", nil
	})
	var executor worlds.Executor = runners
	token := os.Getenv("WORKFLOW_REMOTE_TOKEN")
	if url := os.Getenv("SERVER_REMOTE_URL"); url != "" {
		executor = worlds.RemoteExecutor{FlowURL: worlds.FlowURLString(url), Token: token}
	}
	world := testworld.New(executor)
	options := []worlds.HTTPOption{worlds.WithManifest(worlds.RunnerManifest(runners.Runners()))}
	if token != "" {
		options = append(options, worlds.WithClientToken(token))
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	if err := json.NewEncoder(os.Stdout).Encode(map[string]string{
		"url":    "http://" + listener.Addr().String() + worlds.HTTPPrefixPath(""),
		"review": worlds.WorkflowName[Review](),
		"nap":    worlds.WorkflowName[Nap](),
	}); err != nil {
		log.Fatal(err)
	}
	log.Fatal(http.Serve(listener, worlds.HTTPHandler(world, "", options...)))
}
