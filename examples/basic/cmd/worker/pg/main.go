// pg runs the Postgres-backed example worker.
package main

import (
	"cmp"
	"context"
	_ "github.com/eriicafes/go-workflow/examples/basic/workflows"
	"github.com/eriicafes/go-workflow/worlds"
	"log"
	"net/http"
	"os"

	postgresworld "github.com/eriicafes/go-workflow/worlds/postgres"
)

func main() {
	ctx := context.Background()
	world, err := postgresworld.Open(
		ctx,
		postgresworld.Config{
			BaseURL: os.Getenv("WORKFLOW_BASE_URL"),
			URL:     os.Getenv("DATABASE_URL"),
		},
	)
	if err != nil {
		log.Fatal(err)
	}
	defer world.Close()

	runners := worlds.Linked()
	go func() {
		if err := postgresworld.Worker(ctx, world, runners); err != nil {
			log.Printf("workflow worker stopped: %v", err)
		}
	}()

	address := cmp.Or(os.Getenv("WORKFLOW_ADDR"), ":8081")
	log.Printf("workflow worker listening on %s", address)
	log.Fatal(http.ListenAndServe(address, postgresworld.HTTP(world)))
}
