// queue runs the Vercel Queue consumer for the basic workflow worker.
package main

import (
	"cmp"
	"log"
	"net/http"
	"os"

	"github.com/eriicafes/go-workflow"
	_ "github.com/eriicafes/go-workflow/examples/basic/workflows"
	vercelworld "github.com/eriicafes/go-workflow/worlds/vercel"
)

func main() {
	world, err := vercelworld.New(vercelworld.Config{
		PublicURL: os.Getenv("WORKFLOW_PUBLIC_URL"),
	})
	if err != nil {
		log.Fatal(err)
	}

	registry := workflow.Registered()

	address := cmp.Or(os.Getenv("PORT"), ":8081")
	log.Printf("workflow queue worker listening on %s", address)
	log.Fatal(http.ListenAndServe(address, vercelworld.Flow(world, registry)))
}
