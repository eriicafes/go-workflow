// queue runs the basic workflow worker from an SQS-triggered Lambda.
package main

import (
	"context"
	"log"
	"os"

	"github.com/aws/aws-lambda-go/lambda"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/eriicafes/go-workflow"
	_ "github.com/eriicafes/go-workflow/examples/basic/workflows"
	awsworld "github.com/eriicafes/go-workflow/worlds/aws"
)

func main() {
	ctx := context.Background()
	config, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		log.Fatal(err)
	}

	world, err := awsworld.New(
		awsworld.Config{
			PublicURL: os.Getenv("WORKFLOW_PUBLIC_URL"),
			TableName: os.Getenv("WORKFLOW_TABLE"),
			QueueURL:  os.Getenv("WORKFLOW_QUEUE_URL"),
			Scheduler: &awsworld.SchedulerConfig{
				Client:    scheduler.NewFromConfig(config),
				Group:     os.Getenv("WORKFLOW_SCHEDULER_GROUP"),
				TargetARN: os.Getenv("WORKFLOW_QUEUE_ARN"),
				RoleARN:   os.Getenv("WORKFLOW_SCHEDULER_ROLE_ARN"),
			},
		},
		dynamodb.NewFromConfig(config),
		sqs.NewFromConfig(config),
	)
	if err != nil {
		log.Fatal(err)
	}

	registry := workflow.Registered()

	lambda.Start(awsworld.Flow(world, registry))
}
