// pg runs the Postgres-backed example worker.
package main

import (
	"cmp"
	"context"
	"log"
	"net/http"
	"os"

	"github.com/eriicafes/go-workflow"
	_ "github.com/eriicafes/go-workflow/examples/basic/workflows"
	postgresworld "github.com/eriicafes/go-workflow/worlds/postgres"
	remoteworld "github.com/eriicafes/go-workflow/worlds/remote"
	"github.com/eriicafes/go-workflow/worlds/worldkit"
)

func main() {
	ctx := context.Background()
	world, err := postgresworld.Open(
		ctx,
		postgresworld.Config{
			BaseURL:          os.Getenv("WORKFLOW_BASE_URL"),
			ConnectionString: os.Getenv("DATABASE_URL"),
		},
		workflow.Registered(),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer world.Close()

	if err := world.Start(ctx); err != nil {
		log.Fatal(err)
	}

	address := cmp.Or(os.Getenv("WORKFLOW_ADDR"), ":8081")
	log.Printf("workflow worker listening on %s", address)
	// The app reaches the World with remoteworld.Connect and the same
	// WORKFLOW_REMOTE_TOKEN, and webhooks reach their runs.
	mux := http.NewServeMux()
	mux.Handle("/v1/workflow/", remoteworld.Serve(world))
	mux.Handle(worldkit.BasePath, postgresworld.Handler(world, workflow.Registered()))
	log.Fatal(http.ListenAndServe(address, mux))
}
