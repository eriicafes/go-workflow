package main

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-lambda-go/events"
	awsv2 "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/eriicafes/go-workflow/worlds"
	awsworld "github.com/eriicafes/go-workflow/worlds/aws"
)

// awsPollers is how many messages the AWS World's queue is read for at once,
// as concurrent Lambda invocations of its queue handler would.
const awsPollers = 16

// openAWS returns the AWS World on a fresh DynamoDB table and SQS queue, at
// DYNAMODB_ENDPOINT and SQS_ENDPOINT, by default DynamoDB Local and ElasticMQ
// on their usual ports, and a schedules in place of EventBridge Scheduler, so
// waits may be due any time ahead. Pollers hand the queue's messages to the World's
// queue handler, as Lambda's SQS event source does, and delete the ones it
// does not report as failed. Closing it deletes the table and the queue.
func openAWS(ctx context.Context, publicURL string, executor worlds.Executor) (worlds.World, func(), error) {
	credentials := awsv2.CredentialsProviderFunc(func(context.Context) (awsv2.Credentials, error) {
		return awsv2.Credentials{AccessKeyID: "test", SecretAccessKey: "test"}, nil
	})
	dynamo := dynamodb.New(dynamodb.Options{
		Region:       "us-east-1",
		BaseEndpoint: awsv2.String(cmp.Or(os.Getenv("DYNAMODB_ENDPOINT"), "http://localhost:8000")),
		Credentials:  credentials,
		// DynamoDB Local occasionally closes a connection mid-response, which
		// the SDK retries as a transient error.
		RetryMaxAttempts: 5,
	})
	queues := sqs.New(sqs.Options{
		Region:       "us-east-1",
		BaseEndpoint: awsv2.String(cmp.Or(os.Getenv("SQS_ENDPOINT"), "http://localhost:9324")),
		Credentials:  credentials,
	})
	name := fmt.Sprintf("harness_%d_%d", os.Getpid(), time.Now().UnixNano())
	if err := awsworld.CreateTable(ctx, dynamo, name); err != nil {
		return nil, nil, err
	}
	created, err := queues.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: awsv2.String(name)})
	if err != nil {
		deleteTable(dynamo, name)
		return nil, nil, err
	}
	queueURL := awsv2.ToString(created.QueueUrl)
	scheduled := &schedules{queues: queues, queueURL: queueURL, timers: map[string]*time.Timer{}}
	world, err := awsworld.New(awsworld.Config{
		PublicURL: publicURL,
		TableName: name,
		QueueURL:  queueURL,
		Scheduler: &awsworld.SchedulerConfig{
			Client:    scheduler.New(scheduler.Options{Region: "us-east-1", Credentials: credentials, HTTPClient: scheduled}),
			TargetARN: "arn:aws:sqs:us-east-1:000000000000:" + name,
			RoleARN:   "arn:aws:iam::000000000000:role/scheduler",
		},
	}, dynamo, queues)
	if err != nil {
		deleteQueue(queues, queueURL)
		deleteTable(dynamo, name)
		return nil, nil, err
	}
	handler := awsworld.Flow(world, executor)
	polling, stop := context.WithCancel(ctx)
	var pollers sync.WaitGroup
	for range awsPollers {
		pollers.Go(func() { pollSQS(polling, queues, queueURL, handler) })
	}
	return world, func() {
		stop()
		pollers.Wait()
		scheduled.stop()
		deleteQueue(queues, queueURL)
		deleteTable(dynamo, name)
	}, nil
}

// pollSQS receives queueURL's messages one at a time until ctx is done, hands
// each to handler as an SQS event, and deletes it unless handler reports it
// as failed, which leaves it for its next delivery.
func pollSQS(ctx context.Context, client *sqs.Client, queueURL string, handler func(context.Context, events.SQSEvent) (events.SQSEventResponse, error)) {
	for ctx.Err() == nil {
		received, err := client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
			QueueUrl:                    awsv2.String(queueURL),
			MaxNumberOfMessages:         1,
			WaitTimeSeconds:             1,
			MessageSystemAttributeNames: []sqstypes.MessageSystemAttributeName{sqstypes.MessageSystemAttributeNameAll},
		})
		if err != nil {
			if ctx.Err() == nil {
				log.Printf("harness: receive from SQS: %v", err)
				time.Sleep(100 * time.Millisecond)
			}
			continue
		}
		var event events.SQSEvent
		for _, message := range received.Messages {
			event.Records = append(event.Records, events.SQSMessage{
				MessageId:     awsv2.ToString(message.MessageId),
				ReceiptHandle: awsv2.ToString(message.ReceiptHandle),
				Body:          awsv2.ToString(message.Body),
				Attributes:    message.Attributes,
			})
		}
		if len(event.Records) == 0 {
			continue
		}
		response, err := handler(ctx, event)
		if err != nil {
			log.Printf("harness: SQS handler: %v", err)
			continue
		}
		failed := make(map[string]bool, len(response.BatchItemFailures))
		for _, failure := range response.BatchItemFailures {
			failed[failure.ItemIdentifier] = true
		}
		for _, record := range event.Records {
			if failed[record.MessageId] {
				continue
			}
			if _, err := client.DeleteMessage(context.WithoutCancel(ctx), &sqs.DeleteMessageInput{QueueUrl: awsv2.String(queueURL), ReceiptHandle: awsv2.String(record.ReceiptHandle)}); err != nil {
				log.Printf("harness: delete SQS message %s: %v", record.MessageId, err)
			}
		}
	}
}

// schedules answers a scheduler.Client's CreateSchedule calls in place of
// EventBridge Scheduler, for which there is no local stand-in: a one-time
// schedule sends its input to the queue when it is due.
type schedules struct {
	queues   *sqs.Client
	queueURL string
	mu       sync.Mutex
	timers   map[string]*time.Timer // by schedule name
}

// Do implements scheduler.HTTPClient.
func (s *schedules) Do(request *http.Request) (*http.Response, error) {
	name, ok := strings.CutPrefix(request.URL.Path, "/schedules/")
	if !ok || request.Method != http.MethodPost {
		return nil, fmt.Errorf("harness: unexpected Scheduler request %s %s", request.Method, request.URL.Path)
	}
	var schedule struct {
		ScheduleExpression string
		Target             struct{ Input string }
	}
	if err := json.NewDecoder(request.Body).Decode(&schedule); err != nil {
		return nil, err
	}
	due, err := time.Parse("at(2006-01-02T15:04:05)", schedule.ScheduleExpression)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.timers[name] != nil {
		return schedulerResponse(request, http.StatusConflict, "ConflictException", `{"Message":"the schedule exists"}`), nil
	}
	s.timers[name] = time.AfterFunc(time.Until(due), func() {
		if _, err := s.queues.SendMessage(context.Background(), &sqs.SendMessageInput{QueueUrl: awsv2.String(s.queueURL), MessageBody: awsv2.String(schedule.Target.Input)}); err != nil {
			log.Printf("harness: schedule %s: %v", name, err)
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.timers, name)
	})
	return schedulerResponse(request, http.StatusOK, "", `{"ScheduleArn":"arn:aws:scheduler:us-east-1:000000000000:schedule/default/`+name+`"}`), nil
}

// stop cancels the schedules that are not due yet.
func (s *schedules) stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, timer := range s.timers {
		timer.Stop()
	}
}

func schedulerResponse(request *http.Request, status int, errorType, body string) *http.Response {
	header := http.Header{"Content-Type": {"application/json"}}
	if errorType != "" {
		header.Set("X-Amzn-Errortype", errorType)
	}
	return &http.Response{StatusCode: status, Header: header, Body: io.NopCloser(strings.NewReader(body)), Request: request}
}

func deleteTable(client *dynamodb.Client, name string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := client.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: awsv2.String(name)}); err != nil {
		log.Printf("harness: delete table %s: %v", name, err)
	}
}

func deleteQueue(client *sqs.Client, queueURL string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := client.DeleteQueue(ctx, &sqs.DeleteQueueInput{QueueUrl: awsv2.String(queueURL)}); err != nil {
		log.Printf("harness: delete queue %s: %v", queueURL, err)
	}
}
