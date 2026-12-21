// queue runs the Vercel Queue consumer for the basic workflow worker.
package main

import (
	"cmp"
	_ "github.com/eriicafes/go-workflow/examples/basic/workflows"
	"github.com/eriicafes/go-workflow/worlds"
	"log"
	"net/http"
	"os"

	vercelworld "github.com/eriicafes/go-workflow/worlds/vercel"
)

func main() {
	world, err := vercelworld.New(vercelworld.Config{
		BaseURL: os.Getenv("WORKFLOW_BASE_URL"),
		Topic:   os.Getenv("VERCEL_WORKFLOW_QUEUE_TOPIC"),
	})
	if err != nil {
		log.Fatal(err)
	}

	runners := worlds.Linked()

	address := cmp.Or(os.Getenv("PORT"), ":8081")
	log.Printf("workflow queue worker listening on %s", address)
	log.Fatal(http.ListenAndServe(address, vercelworld.Queue(world, runners)))
}
