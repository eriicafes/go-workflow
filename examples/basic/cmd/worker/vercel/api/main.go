// api runs the app-facing Vercel workflow API.
package main

import (
	"cmp"
	"log"
	"net/http"
	"os"

	vercelworld "github.com/eriicafes/go-workflow/worlds/vercel"
	"github.com/eriicafes/go-workflow/worlds/worldkit"
)

func main() {
	world, err := vercelworld.New(vercelworld.Config{
		BaseURL: os.Getenv("WORKFLOW_BASE_URL"),
	})
	if err != nil {
		log.Fatal(err)
	}

	address := cmp.Or(os.Getenv("PORT"), ":8081")
	log.Printf("workflow API listening on %s", address)
	// The World's RPC serves the app's client, and webhooks reach their runs.
	mux := http.NewServeMux()
	mux.Handle("/v1/workflow/", vercelworld.RPC(world))
	mux.Handle(worldkit.WebhookPath+"{token}", vercelworld.Webhook(world))
	log.Fatal(http.ListenAndServe(address, mux))
}
