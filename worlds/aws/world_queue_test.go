package awsworld

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-lambda-go/events"
	awsv2 "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/eriicafes/go-workflow/worlds"
)

// The queue takes a message due any time ahead with Scheduler, so waits hop
// as the Workflow SDK's do, and caps the hops at SQS's longest delay
// without it.
func TestFeaturesReportTheQueueContract(t *testing.T) {
	without := testWorld(t, newFakeDynamo(), &fakeSQS{}, nil).Features()
	if without.MaxQueueDelayMs != uint64(maxSQSDelay.Milliseconds()) {
		t.Fatalf("features without Scheduler = %+v", without)
	}
	with := testWorld(t, newFakeDynamo(), &fakeSQS{}, newFakeScheduler()).Features()
	if with.MaxQueueDelayMs != 0 {
		t.Fatalf("features with Scheduler = %+v", with)
	}
}

// A delivery due beyond SQS's longest delay, up to an hour, is accepted
// without Scheduler: it is sent with that delay, and each early arrival
// sends it again until it is due.
func TestQueueHoldsALongDelayWithoutScheduler(t *testing.T) {
	ctx := context.Background()
	dynamo, queue := newFakeDynamo(), &fakeSQS{}
	world := testWorld(t, dynamo, queue, nil)
	later := time.Now().Add(time.Hour)
	result, err := world.Queue(ctx, testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_later"}, worlds.QueueOptions{Delay: time.Until(later)}))
	if err != nil {
		t.Fatal(err)
	}
	sent := queue.sent()
	if len(sent) != 1 || sent[0].DelaySeconds != int32(maxSQSDelay/time.Second) {
		t.Fatalf("sent = %d messages, first delayed %ds, want one delayed %ds", len(sent), sent[0].DelaySeconds, int32(maxSQSDelay/time.Second))
	}
	executor := &recordingExecutor{}
	response, err := Flow(world, executor)(ctx, events.SQSEvent{Records: []events.SQSMessage{sqsRecord(t, result.MessageID, testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_later"}, worlds.QueueOptions{Delay: time.Until(later)}))}})
	if err != nil || len(response.BatchItemFailures) != 0 {
		t.Fatalf("early arrival: response = %+v, err = %v", response, err)
	}
	if len(executor.metas) != 0 {
		t.Fatal("an early arrival was executed")
	}
	if sent := queue.sent(); len(sent) != 2 || sent[1].DelaySeconds != int32(maxSQSDelay/time.Second) {
		t.Fatalf("early arrival re-sent %d messages, want one more delayed %ds", len(queue.sent())-1, int32(maxSQSDelay/time.Second))
	}
}

// A delivery due more than an hour ahead is refused without Scheduler, with
// an error the runtime fails the run with, and nothing is stored or sent.
func TestQueueRefusesADeliveryBeyondAnHourWithoutScheduler(t *testing.T) {
	ctx := context.Background()
	dynamo, queue := newFakeDynamo(), &fakeSQS{}
	world := testWorld(t, dynamo, queue, nil)
	_, err := world.Queue(ctx, testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_later"}, worlds.QueueOptions{Delay: maxSQSOnlyDelay + time.Second}))
	if !errors.Is(err, worlds.ErrQueueDelayUnsupported) || err.Error() != "workflow/aws: a delivery due more than 1h ahead requires Config.Scheduler" {
		t.Fatalf("err = %v, want the refusal of a delivery due beyond an hour", err)
	}
	if sent := queue.sent(); len(sent) != 0 {
		t.Fatalf("sent %d messages, want none", len(sent))
	}
	// A wait's hop is refused when its wait is due beyond the hour, and
	// accepted when it is due within it.
	hop := func(resumeAt time.Time) worlds.QueueInput {
		hopAt := time.Now().Add(maxSQSDelay)
		return testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_hop", WaitContinuation: &worlds.WaitContinuation{CorrelationID: "wait_1", ResumeAt: &resumeAt, HopAt: &hopAt}}, worlds.QueueOptions{Delay: maxSQSDelay})
	}
	if _, err := world.Queue(ctx, hop(time.Now().Add(2*time.Hour))); !errors.Is(err, errDueBeyondSQS) {
		t.Fatalf("hop of a wait due in 2h: err = %v, want the refusal", err)
	}
	if _, err := world.Queue(ctx, hop(time.Now().Add(50*time.Minute))); err != nil {
		t.Fatalf("hop of a wait due in 50m: %v", err)
	}
	if err := world.queueRunTask(ctx, "expire-wrun_later", "expire", "wrun_later", "wf", world.now().Add(2*time.Hour)); !errors.Is(err, errDueBeyondSQS) {
		t.Fatalf("run task due in 2h: err = %v, want the refusal", err)
	}
	if err := world.queueRunTask(ctx, "expire-wrun_soon", "expire", "wrun_soon", "wf", world.now().Add(time.Hour)); err != nil {
		t.Fatalf("run task due in 1h: %v", err)
	}

	scheduled := testWorld(t, newFakeDynamo(), &fakeSQS{}, newFakeScheduler())
	if _, err := scheduled.Queue(ctx, testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_later"}, worlds.QueueOptions{Delay: 48 * time.Hour})); err != nil {
		t.Fatalf("with Scheduler: %v", err)
	}
}

func TestQueueDeduplicatesByIdempotencyKey(t *testing.T) {
	ctx := context.Background()
	dynamo, queue := newFakeDynamo(), &fakeSQS{}
	world := testWorld(t, dynamo, queue, nil)

	first, err := world.Queue(ctx, testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_a"}, worlds.QueueOptions{IdempotencyKey: "key"}))
	if err != nil {
		t.Fatal(err)
	}
	again, err := world.Queue(ctx, testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_a"}, worlds.QueueOptions{IdempotencyKey: "key"}))
	if err != nil {
		t.Fatal(err)
	}
	if again.MessageID != first.MessageID || len(queue.sent()) != 1 {
		t.Fatalf("repeat = %s, first %s, %d sends; want the first message once", again.MessageID, first.MessageID, len(queue.sent()))
	}
	other, err := world.Queue(ctx, testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_b"}, worlds.QueueOptions{IdempotencyKey: "key"}))
	if err != nil || other.MessageID == first.MessageID {
		t.Fatalf("another run's key = %s, %v; want its own message", other.MessageID, err)
	}
	for range 2 {
		if _, err := world.Queue(ctx, testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_a"}, worlds.QueueOptions{})); err != nil {
			t.Fatal(err)
		}
	}
	if len(queue.sent()) != 4 {
		t.Fatalf("%d sends, want deliveries without a key sent every time", len(queue.sent()))
	}

	// Once the first message is acknowledged, its key queues a new one.
	if err := world.deleteQueueRecord(ctx, first.MessageID); err != nil {
		t.Fatal(err)
	}
	next, err := world.Queue(ctx, testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_a"}, worlds.QueueOptions{IdempotencyKey: "key"}))
	if err != nil || next.MessageID == first.MessageID || !dynamo.has(next.MessageID) {
		t.Fatalf("key after acknowledgement = %s, %v; want a new message", next.MessageID, err)
	}
	if read(dynamo.items[itemID(dedupeKey("wrun_a", "key"))], "messageId") != next.MessageID {
		t.Fatal("the new message does not hold the key")
	}

	// A claim past its window is taken over even while its message lives.
	dynamo.items[itemID(dedupeKey("wrun_a", "key"))]["dedupeUntil"] = avn(time.Now().Add(-time.Second).UnixMilli())
	late, err := world.Queue(ctx, testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_a"}, worlds.QueueOptions{IdempotencyKey: "key"}))
	if err != nil || late.MessageID == next.MessageID {
		t.Fatalf("key past its window = %s, %v; want a new message", late.MessageID, err)
	}
}

// TestQueueSendsAMessageItsProcessDidNot checks a repeat of a message whose
// process stopped after claiming the key sends that message, once, when it is
// due.
func TestQueueSendsAMessageItsProcessDidNot(t *testing.T) {
	for _, delay := range []time.Duration{0, 10 * time.Minute, time.Hour} {
		t.Run(delay.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				dynamo, queue, schedules := newFakeDynamo(), &fakeSQS{}, newFakeScheduler()
				input := testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_a"}, worlds.QueueOptions{IdempotencyKey: "key", Delay: delay})
				// The process stops at its send.
				stopping, stop := context.WithCancel(ctx)
				stopped := testWorld(t, dynamo, stoppedSender{}, schedules)
				stopped.scheduler = stoppedSender{}
				go func() { _, _ = stopped.Queue(stopping, input) }()
				synctest.Wait()
				defer stop()
				time.Sleep(time.Minute)

				world := testWorld(t, dynamo, queue, schedules)
				first, err := world.Queue(ctx, input)
				if err != nil {
					t.Fatal(err)
				}
				if again, err := world.Queue(ctx, input); err != nil || again != first {
					t.Fatalf("repeat = %+v, %v, want %+v", again, err, first)
				}
				if sent := len(queue.sent()) + schedules.count(); sent != 1 {
					t.Fatalf("sends = %d, want 1", sent)
				}
				if delay == 10*time.Minute {
					if got := queue.sent()[0].DelaySeconds; got != 9*60 {
						t.Fatalf("delay = %ds, want the 9m left", got)
					}
				}
			})
		})
	}
}

// TestQueueRepeatWaitsForTheFirstSend checks a repeat queued while the first
// message is being sent sends nothing itself, and takes the key over when
// that send fails.
func TestQueueRepeatWaitsForTheFirstSend(t *testing.T) {
	for name, sendErr := range map[string]error{"sent": nil, "failed": errors.New("throttled")} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				dynamo, queue := newFakeDynamo(), &fakeSQS{}
				input := testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_a"}, worlds.QueueOptions{IdempotencyKey: "key"})
				var first worlds.QueueResult
				var firstErr error
				done := make(chan struct{})
				go func() {
					defer close(done)
					first, firstErr = testWorld(t, dynamo, &slowSQS{fakeSQS: queue, err: sendErr}, nil).Queue(ctx, input)
				}()
				synctest.Wait()
				repeat, err := testWorld(t, dynamo, queue, nil).Queue(ctx, input)
				<-done
				if err != nil || !errors.Is(firstErr, sendErr) {
					t.Fatalf("errors = %v and %v", firstErr, err)
				}
				if sendErr == nil && repeat != first {
					t.Fatalf("repeat = %+v, want %+v", repeat, first)
				}
				if sent := queue.sent(); len(sent) != 1 || !strings.Contains(awsv2.ToString(sent[0].MessageBody), string(repeat.MessageID)) {
					t.Fatalf("sends = %d, want %s sent once", len(sent), repeat.MessageID)
				}
			})
		})
	}
}

// TestQueueKeepsAMessageARepeatSent checks a first send that fails after a
// repeat sent the message leaves it and its key in place.
func TestQueueKeepsAMessageARepeatSent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		dynamo, queue := newFakeDynamo(), &fakeSQS{}
		input := testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_a"}, worlds.QueueOptions{IdempotencyKey: "key"})
		throttled := errors.New("throttled")
		var firstErr error
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, firstErr = testWorld(t, dynamo, &slowSQS{fakeSQS: queue, err: throttled, takes: 2 * sendGrace}, nil).Queue(ctx, input)
		}()
		synctest.Wait()
		world := testWorld(t, dynamo, queue, nil)
		repeat, err := world.Queue(ctx, input)
		<-done
		if err != nil || !errors.Is(firstErr, throttled) {
			t.Fatalf("errors = %v and %v", firstErr, err)
		}
		if !dynamo.has(repeat.MessageID) || len(queue.sent()) != 1 {
			t.Fatalf("message kept: %t, sends = %d, want it kept and sent once", dynamo.has(repeat.MessageID), len(queue.sent()))
		}
		if again, err := world.Queue(ctx, input); err != nil || again != repeat || len(queue.sent()) != 1 {
			t.Fatalf("second repeat = %+v, %v after %d sends, want %+v and no other send", again, err, len(queue.sent()), repeat)
		}
	})
}

func TestQueueReleasesTheKeyWhenPublishingFails(t *testing.T) {
	ctx := context.Background()
	dynamo, queue := newFakeDynamo(), &fakeSQS{err: errors.New("sqs down")}
	world := testWorld(t, dynamo, queue, nil)
	if _, err := world.Queue(ctx, testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_a"}, worlds.QueueOptions{IdempotencyKey: "key"})); err == nil {
		t.Fatal("queue succeeded while SQS failed")
	}
	if dynamo.count() != 0 {
		t.Fatalf("a failed publish left %d items", dynamo.count())
	}
	queue.err = nil
	result, err := world.Queue(ctx, testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_a"}, worlds.QueueOptions{IdempotencyKey: "key"}))
	if err != nil || !dynamo.has(result.MessageID) || len(queue.sent()) != 1 {
		t.Fatalf("retry = %+v, %v", result, err)
	}
}

// fullInput sets every field of a run's message the queue carries.
func fullInput() worlds.QueueInput {
	resumeAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	hopAt := resumeAt.Add(-time.Hour)
	return testInput("flow", worlds.WorkflowInvokePayload{
		RunID: "wrun_full", StepID: "step_1", DeploymentMismatchRetryCount: 1,
		ReplayDivergence: &worlds.ReplayDivergence{EventID: "evnt_1", Count: 2},
		StepName:         "step", StepAttempt: 3, StepResent: true, StepCreatedAt: hopAt, RunSpecVersion: worlds.SpecVersion,
		CompleteWaits:    []string{"wait_1"},
		Recovery:         true,
		WaitContinuation: &worlds.WaitContinuation{CorrelationID: "wait_1", Attempt: 2, ResumeAt: &resumeAt, HopAt: &hopAt},
	}, worlds.QueueOptions{IdempotencyKey: "key", DeploymentID: "dpl", Retention: worlds.StepRetention, SpecVersion: worlds.SpecVersion})
}

func TestQueueRoundTripsEveryField(t *testing.T) {
	ctx := context.Background()
	dynamo, queue, schedules := newFakeDynamo(), &fakeSQS{}, newFakeScheduler()
	world := testWorld(t, dynamo, queue, schedules)
	input := fullInput()
	result, err := world.Queue(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	record, _, err := world.queueRecord(ctx, result.MessageID)
	if err != nil || record.queueName != input.QueueName || !reflect.DeepEqual(record.message, input.Message) || record.opts != input.Opts {
		t.Fatalf("record = %+v %+v, %v; want %+v", record, record.message.WorkflowInvoke, err, input.Message.WorkflowInvoke)
	}
	// The World stamps when the message was queued.
	if record.createdAt.IsZero() || time.Since(record.createdAt) > time.Minute {
		t.Fatalf("record createdAt = %s", record.createdAt)
	}
	var message queueMessage
	if err := json.Unmarshal([]byte(awsv2.ToString(queue.sent()[0].MessageBody)), &message); err != nil || message.Message == nil || !reflect.DeepEqual(*message.Message, input.Message) {
		t.Fatalf("message = %+v, %v", message.Message, err)
	}
	if record.expiresAt == nil || record.expiresAt.Before(time.Now().Add(worlds.StepRetention-time.Minute)) {
		t.Fatalf("expiresAt = %v, want the message's retention from now", record.expiresAt)
	}

	// The delivery's meta comes from the record.
	runtime := &fakeExecutor{}
	if err := world.deliver(ctx, runtime, awsv2.ToString(queue.sent()[0].MessageBody)); err != nil {
		t.Fatal(err)
	}
	wantMeta := worlds.QueueMeta{QueueName: input.QueueName, MessageID: result.MessageID, Attempt: 1, CreatedAt: record.createdAt, DeliveryCount: 1, DeploymentID: "dpl"}
	if len(runtime.metas) != 1 || runtime.metas[0] != wantMeta {
		t.Fatalf("metas = %+v, want %+v", runtime.metas, wantMeta)
	}

	// A schedule carries the message when it fits, and the ID alone
	// otherwise.
	invoke := *input.Message.WorkflowInvoke
	input.Message.WorkflowInvoke = &invoke
	input.Opts.Delay, input.Opts.IdempotencyKey = time.Hour, ""
	scheduled, err := world.Queue(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	body := awsv2.ToString(schedules.schedules[scheduleName(scheduled.MessageID)].Target.Input)
	message = queueMessage{}
	if err := json.Unmarshal([]byte(body), &message); err != nil || message.ID != scheduled.MessageID || message.Message == nil || !reflect.DeepEqual(message.Message.WorkflowInvoke.CompleteWaits, invoke.CompleteWaits) || message.Message.WorkflowInvoke.WaitContinuation == nil {
		t.Fatalf("schedule body = %s, %v", body, err)
	}
	invoke.CompleteWaits = nil
	for len(invoke.CompleteWaits) < maxScheduleInput/8 {
		invoke.CompleteWaits = append(invoke.CompleteWaits, fmt.Sprintf("wait_%d", len(invoke.CompleteWaits)))
	}
	large, err := world.Queue(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	body = awsv2.ToString(schedules.schedules[scheduleName(large.MessageID)].Target.Input)
	message = queueMessage{}
	if len(body) > maxScheduleInput || json.Unmarshal([]byte(body), &message) != nil || message.ID != large.MessageID || message.Message != nil {
		t.Fatalf("large schedule body of %d bytes", len(body))
	}
	if record, _, _ := world.queueRecord(ctx, large.MessageID); !reflect.DeepEqual(record.message.WorkflowInvoke.CompleteWaits, invoke.CompleteWaits) {
		t.Fatal("the record lost the large message")
	}
}

func TestConsumerResendsAnEarlyDelivery(t *testing.T) {
	ctx := context.Background()
	queue := &fakeSQS{}
	world := testWorld(t, newFakeDynamo(), queue, newFakeScheduler())
	handler := Flow(world, worlds.Functions{})

	later := time.Now().Add(10 * time.Minute)
	input := testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_early"}, worlds.QueueOptions{Delay: time.Until(later)})
	result, err := world.Queue(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	sentBefore := len(queue.sent())

	response, err := handler(ctx, events.SQSEvent{Records: []events.SQSMessage{sqsRecord(t, result.MessageID, input)}})
	if err != nil || len(response.BatchItemFailures) != 0 {
		t.Fatalf("response = %+v, err = %v", response, err)
	}
	sent := queue.sent()
	if len(sent) != sentBefore+1 || awsv2.ToString(sent[len(sent)-1].QueueUrl) != testQueueURL {
		t.Fatalf("early delivery was not sent again: %+v", sent[sentBefore:])
	}
}

// recordingExecutor records the deliveries it executes.
type recordingExecutor struct {
	metas []worlds.QueueMeta
}

func (e *recordingExecutor) Execute(_ context.Context, _ worlds.Runtime, _ worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
	e.metas = append(e.metas, meta)
	return worlds.QueueHandlerResult{}, nil
}

// stoppedSender is the queue and scheduler of a process that stopped at its
// send, which never ends while the process's context lasts.
type stoppedSender struct{ sqsAPI }

func (stoppedSender) SendMessage(ctx context.Context, _ *sqs.SendMessageInput, _ ...func(*sqs.Options)) (*sqs.SendMessageOutput, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (stoppedSender) CreateSchedule(ctx context.Context, _ *scheduler.CreateScheduleInput, _ ...func(*scheduler.Options)) (*scheduler.CreateScheduleOutput, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// slowSQS is a queue whose sends take a second, and fail with err when it is
// set.
type slowSQS struct {
	*fakeSQS
	err error
	// takes is how long a send takes, a second when it is zero.
	takes time.Duration
}

func (q *slowSQS) SendMessage(ctx context.Context, input *sqs.SendMessageInput, options ...func(*sqs.Options)) (*sqs.SendMessageOutput, error) {
	time.Sleep(cmp.Or(q.takes, time.Second))
	if q.err != nil {
		return nil, q.err
	}
	return q.fakeSQS.SendMessage(ctx, input, options...)
}
