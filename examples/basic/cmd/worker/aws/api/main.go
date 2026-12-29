// api runs the app-facing workflow API as an AWS Lambda Function URL.
package main

import (
	"context"
	"log"
	"net/http"
	"os"

	"github.com/aws/aws-lambda-go/lambdaurl"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	awsworld "github.com/eriicafes/go-workflow/worlds/aws"
	remoteworld "github.com/eriicafes/go-workflow/worlds/remote"
	"github.com/eriicafes/go-workflow/worlds/worldkit"
)

func main() {
	ctx := context.Background()
	awsConfig, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		log.Fatal(err)
	}

	world, err := awsworld.New(
		awsworld.Config{
			PublicURL: os.Getenv("WORKFLOW_PUBLIC_URL"),
			TableName: os.Getenv("WORKFLOW_TABLE"),
			QueueURL:  os.Getenv("WORKFLOW_QUEUE_URL"),
		},
		dynamodb.NewFromConfig(awsConfig),
		sqs.NewFromConfig(awsConfig),
	)
	if err != nil {
		log.Fatal(err)
	}

	// The app reaches the World with remoteworld.Connect and the same
	// WORKFLOW_REMOTE_TOKEN, and webhooks reach their runs.
	mux := http.NewServeMux()
	mux.Handle("/v1/workflow/", remoteworld.Serve(world))
	mux.Handle(worldkit.WebhookPath+"{token}", awsworld.Webhook(world))
	lambdaurl.Start(mux)
}
