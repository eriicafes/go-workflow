// api runs the app-facing Vercel workflow API.
package main

import (
	"cmp"
	"log"
	"net/http"
	"os"

	remoteworld "github.com/eriicafes/go-workflow/worlds/remote"
	vercelworld "github.com/eriicafes/go-workflow/worlds/vercel"
	"github.com/eriicafes/go-workflow/worlds/worldkit"
)

func main() {
	world, err := vercelworld.New(vercelworld.Config{
		PublicURL: os.Getenv("WORKFLOW_PUBLIC_URL"),
	})
	if err != nil {
		log.Fatal(err)
	}

	address := cmp.Or(os.Getenv("PORT"), ":8081")
	log.Printf("workflow API listening on %s", address)
	// The app reaches the World with remoteworld.Connect and the same
	// WORKFLOW_REMOTE_TOKEN, and webhooks reach their runs.
	mux := http.NewServeMux()
	mux.Handle("/v1/workflow/", remoteworld.Serve(world))
	mux.Handle(worldkit.WebhookPath+"{token}", vercelworld.Webhook(world))
	log.Fatal(http.ListenAndServe(address, mux))
}
