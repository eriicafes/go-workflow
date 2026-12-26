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
	"github.com/eriicafes/go-workflow/worlds/worldkit"
)

func main() {
	ctx := context.Background()
	world, err := postgresworld.Open(
		ctx,
		postgresworld.Config{
			BaseURL: os.Getenv("WORKFLOW_BASE_URL"),
			URL:     os.Getenv("DATABASE_URL"),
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
	// The World's RPC serves the app's client, and webhooks reach their runs.
	mux := http.NewServeMux()
	mux.Handle("/v1/workflow/", postgresworld.RPC(world))
	mux.Handle(worldkit.WebhookPath+"{token}", postgresworld.Webhook(world))
	log.Fatal(http.ListenAndServe(address, mux))
}
