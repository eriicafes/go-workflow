// Command server serves a Local World in a temporary directory over HTTP for the tests in
// worlds/remote/tests, which drive it through world-remote as the Workflow SDK
// would. It prints one line of JSON with its URL and the names of its
// workflows, then serves until it is killed. Its World serves the manifest of
// its workflows.
//
// With SERVER_REMOTE_URL set, the World sends its deliveries to that URL with
// a remoteworld.Executor instead of running Go workflows, and with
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
	"os/signal"
	"syscall"
	"time"

	remoteworld "github.com/eriicafes/go-workflow/worlds/remote"

	"github.com/eriicafes/go-workflow/worlds/rpc"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/worlds"
	localworld "github.com/eriicafes/go-workflow/worlds/local"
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
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, input Review) (Decision, error) {
		return workflow.CreateHook[Decision](ctx, workflow.HookOptions{Token: input.Token}).Next(ctx)
	})
	workflow.Register(registry, func(ctx context.Context, _ Nap) (string, error) {
		if err := workflow.Sleep(ctx, time.Hour); err != nil {
			return "", err
		}
		return "rested", nil
	})
	var executor worlds.Executor = registry
	token := os.Getenv("WORKFLOW_REMOTE_TOKEN")
	if url := os.Getenv("SERVER_REMOTE_URL"); url != "" {
		executor = remoteworld.Executor{FlowURL: remoteworld.FlowURLString(url), Token: token}
	}
	dir, err := os.MkdirTemp("", "remote-server-")
	if err != nil {
		log.Fatal(err)
	}
	// The directory goes when the tests kill the server.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		_ = os.RemoveAll(dir)
		os.Exit(0)
	}()
	world, err := localworld.Open(localworld.Config{Dir: dir}, executor)
	if err != nil {
		log.Fatal(err)
	}
	if err := world.Prepare(ctx); err != nil {
		log.Fatal(err)
	}
	options := []rpc.Option{rpc.WithManifest(registry.Functions().Manifest())}
	if token != "" {
		options = append(options, rpc.WithClientToken(token))
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	if err := json.NewEncoder(os.Stdout).Encode(map[string]string{
		"url":    "http://" + listener.Addr().String() + "/v1/workflow",
		"review": worlds.WorkflowName[Review](),
		"nap":    worlds.WorkflowName[Nap](),
	}); err != nil {
		log.Fatal(err)
	}
	log.Fatal(http.Serve(listener, rpc.Handler(world, "", options...)))
}
