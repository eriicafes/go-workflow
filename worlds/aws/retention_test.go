package awsworld

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	awsv2 "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	"github.com/oklog/ulid/v2"
)

func TestRetentionRequiresScheduler(t *testing.T) {
	config := Config{PublicURL: testPublicURL, TableName: "workflow", QueueURL: testQueueURL, DataRetention: time.Minute}
	if _, err := newWorld(config, newFakeDynamo(), &fakeSQS{}, nil); err == nil || err.Error() != "workflow/aws: DataRetention requires Config.Scheduler" {
		t.Fatalf("New without Scheduler and a retention: err = %v", err)
	}
	config.DataRetention, config.MetadataRetention = 0, time.Minute
	if _, err := newWorld(config, newFakeDynamo(), &fakeSQS{}, nil); err == nil || err.Error() != "workflow/aws: MetadataRetention requires Config.Scheduler" {
		t.Fatalf("New without Scheduler and a metadata retention: err = %v", err)
	}
	config.MetadataRetention = 0
	if _, err := newWorld(config, newFakeDynamo(), &fakeSQS{}, nil); err != nil {
		t.Fatalf("New without Scheduler or retention: %v", err)
	}
	for _, negative := range []Config{{DataRetention: -time.Second}, {MetadataRetention: -time.Second}} {
		negative.PublicURL, negative.TableName, negative.QueueURL = testPublicURL, "workflow", testQueueURL
		if _, err := newWorld(negative, newFakeDynamo(), &fakeSQS{}, nil); err == nil {
			t.Fatal("New accepted a negative retention")
		}
	}
}

// TestRetentionDynamo finishes a run on DynamoDB Local and checks that its
// expiry delivery deletes its data when its expiredAt passes, and not
// before.
func TestRetentionDynamo(t *testing.T) {
	clock := newTestClock()
	world, schedules := retentionWorld(t, Config{DataRetention: time.Hour, Now: clock.Now})
	ctx := context.Background()
	runID := retentionRun(t, world, protocol.HookCreatedData{Token: "token", IsWebhook: true})
	if _, err := world.writeStream(ctx, worlds.StreamsCreateWriteSessionInput{RunID: runID, Name: "out", WriterID: "wrtr_1"}, 0, [][]byte{[]byte("chunk")}); err != nil {
		t.Fatal(err)
	}
	completeRun(t, world, runID)
	run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID})
	if err != nil || run.ExpiredAt == nil || run.ExpiredAt.Sub(*run.CompletedAt) != time.Hour || run.Output == nil {
		t.Fatalf("finished run = %+v, %v", run, err)
	}
	due := *run.ExpiredAt
	if schedules.schedules[scheduleName(fmt.Sprintf("%s-%d", expiryMessageID(runID), due.Unix()))] == nil {
		t.Fatal("finishing the run scheduled no expiry")
	}

	clock.add(due.Sub(clock.Now()) - time.Millisecond)
	record := expiryRecord(t, world, runID)
	if err := world.expireRun(ctx, expiryMessageID(runID), record); err != nil {
		t.Fatal(err)
	}
	if run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID}); err != nil || run.Output == nil {
		t.Fatalf("run before its expiry = %+v, %v", run, err)
	}
	if record := expiryRecord(t, world, runID); record.notBefore == nil || !record.notBefore.Equal(due) {
		t.Fatalf("expiry before it is due = %+v, want it queued again for %v", record, due)
	}

	clock.add(time.Millisecond)
	if err := world.expireRun(ctx, expiryMessageID(runID), expiryRecord(t, world, runID)); err != nil {
		t.Fatal(err)
	}
	run, err = world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID})
	if err != nil || run.Status != worlds.StatusCompleted || run.Input != nil || run.Output != nil || !worlds.RunDataExpired(run, clock.Now()) {
		t.Fatalf("expired run = %+v, %v", run, err)
	}
	step, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: runID, StepID: "step"})
	if err != nil || step.StepName != "step" || step.Input != nil {
		t.Fatalf("expired run's step = %+v, %v", step, err)
	}
	meta, _, err := world.item(ctx, runKey(string(runID)))
	if err != nil || !readBool(meta, "dataPurged") {
		t.Fatalf("expired run's META = %v, %v, want it marked purged", meta, err)
	}
	if stream, err := world.streamMeta(ctx, runID, "out"); err != nil || stream.count != 0 || !stream.closed {
		t.Errorf("expired run's stream = %+v, %v", stream, err)
	}
	if _, found, err := world.item(ctx, chunkKey(string(runID), "out", 0)); err != nil || found {
		t.Errorf("expired run's chunk found = %v, %v", found, err)
	}
	if _, found, err := world.item(ctx, writerKey(string(runID), "out", "wrtr_1")); err != nil || found {
		t.Errorf("expired run's stream writer found = %v, %v", found, err)
	}
	if _, found, err := world.queueRecord(ctx, expiryMessageID(runID)); err != nil || found {
		t.Errorf("expiry message found = %v, %v, want it deleted with nothing left to expire", found, err)
	}
}

// TestMetadataRetentionDynamo finishes runs on DynamoDB Local and checks
// that their expiry deletes every item of a run once its metadata retention
// ends, and not before, held back by a hook whose token is retained longer,
// and that the lock keys the run used stay.
func TestMetadataRetentionDynamo(t *testing.T) {
	clock := newTestClock()
	world, _ := retentionWorld(t, Config{MetadataRetention: 25 * time.Hour, Now: clock.Now})
	ctx := context.Background()
	retained := clock.Now().Add(27 * time.Hour).Truncate(time.Second)
	plain := retentionRun(t, world, protocol.HookCreatedData{Token: "plain", IsWebhook: true})
	kept := retentionRun(t, world, protocol.HookCreatedData{Token: "kept", IsWebhook: true, TokenRetentionUntil: new(protocol.Timestamp(retained.UnixMilli()))})
	for _, runID := range []worlds.RunID{plain, kept} {
		if _, err := inBand(t, world, runID, worlds.EventTypeLockCreated, "lock", protocol.LockCreatedData{Key: "key_" + string(runID), Concurrency: 1, LeaseTtlMs: 60_000}); err != nil {
			t.Fatal(err)
		}
		if err := world.StreamsWrite(ctx, worlds.StreamsWriteInput{RunID: runID, Name: "out", Chunk: []byte("chunk")}); err != nil {
			t.Fatal(err)
		}
		completeRun(t, world, runID)
	}
	if _, found, _ := world.item(ctx, hookKey("hook_"+string(kept))); !found {
		t.Fatal("the run's end deleted a hook whose token is retained")
	}
	// Each run's end queues its first expiry for its deletion: its metadata
	// retention's end, or its retained token's when that is later.
	ended, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: plain})
	if err != nil {
		t.Fatal(err)
	}
	if record := expiryRecord(t, world, plain); record.notBefore == nil || !record.notBefore.Equal(ended.CompletedAt.Add(25*time.Hour)) {
		t.Fatalf("plain run's first expiry = %+v, want it due %v", record, ended.CompletedAt.Add(25*time.Hour))
	}
	if record := expiryRecord(t, world, kept); record.notBefore == nil || !record.notBefore.Equal(retained) {
		t.Fatalf("retained run's first expiry = %+v, want it due at its token's retention end %v", record, retained)
	}

	clock.add(25*time.Hour - time.Millisecond)
	for _, runID := range []worlds.RunID{plain, kept} {
		expired, err := runtime.ExpireRun(ctx, world, runID)
		if err != nil || expired.Deleted || expired.NextAt == nil {
			t.Fatalf("expiry before it is due = %+v, %v", expired, err)
		}
		if len(runItems(t, world, runID)) == 0 {
			t.Fatal("a run was deleted before its retention ended")
		}
	}

	clock.add(time.Millisecond)
	for _, runID := range []worlds.RunID{plain, kept} {
		if err := world.expireRun(ctx, expiryMessageID(runID), expiryRecord(t, world, runID)); err != nil {
			t.Fatal(err)
		}
	}
	checkRunDeleted(t, world, plain, "plain")
	if _, found, _ := world.item(ctx, runKey(string(kept))); !found {
		t.Fatal("a run was deleted while its hook's token is retained")
	}
	if record := expiryRecord(t, world, kept); record.notBefore == nil || !record.notBefore.Equal(retained) {
		t.Fatalf("retained run's expiry = %+v, want it queued for its token's retention end %v", record, retained)
	}

	clock.add(retained.Sub(clock.Now()))
	if err := world.expireRun(ctx, expiryMessageID(kept), expiryRecord(t, world, kept)); err != nil {
		t.Fatal(err)
	}
	checkRunDeleted(t, world, kept, "kept")
	for _, runID := range []worlds.RunID{plain, kept} {
		if _, found, err := world.item(ctx, lockItemKey("key_"+string(runID), "")); err != nil || !found {
			t.Errorf("lock key of a deleted run found = %v, %v, want it kept", found, err)
		}
		if _, found, err := world.queueRecord(ctx, expiryMessageID(runID)); err != nil || found {
			t.Errorf("expiry message of a deleted run found = %v, %v", found, err)
		}
	}
}

// TestShortMetadataRetentionWaitsForRunIDDynamo ends a run on DynamoDB
// Local under a metadata retention shorter than the run ID's window and
// checks that its first expiry is queued for when run creation refuses the
// ID, which deletes the run.
func TestShortMetadataRetentionWaitsForRunIDDynamo(t *testing.T) {
	clock := newTestClock()
	world, _ := retentionWorld(t, Config{MetadataRetention: time.Minute, Now: clock.Now})
	ctx := context.Background()
	runID := retentionRun(t, world, protocol.HookCreatedData{Token: "token", IsWebhook: true})
	completeRun(t, world, runID)
	id, err := ulid.ParseStrict(strings.TrimPrefix(string(runID), "wrun_"))
	if err != nil {
		t.Fatal(err)
	}
	refusedFrom := ulid.Time(id.Time()).UTC().Add(24*time.Hour + time.Millisecond)
	record := expiryRecord(t, world, runID)
	if record.notBefore == nil || !record.notBefore.Equal(refusedFrom) {
		t.Fatalf("first expiry = %+v, want it due when the run ID is refused, %v", record, refusedFrom)
	}
	clock.add(refusedFrom.Sub(clock.Now()))
	if err := world.expireRun(ctx, expiryMessageID(runID), record); err != nil {
		t.Fatal(err)
	}
	checkRunDeleted(t, world, runID, "run")
}

// TestRetainedHookExpiresWithoutRetention ends runs on DynamoDB Local with
// no retention configured and checks that a run whose end kept a hook for
// its token's retention gets an expiry at that retention's end, which
// deletes the hook and its token and leaves the run, while a run with
// nothing to expire gets no expiry.
func TestRetainedHookExpiresWithoutRetention(t *testing.T) {
	clock := newTestClock()
	world, schedules := retentionWorld(t, Config{Now: clock.Now})
	ctx := context.Background()
	retained := clock.Now().Add(2 * time.Hour).Truncate(time.Second)
	plain := retentionRun(t, world, protocol.HookCreatedData{Token: "plain", IsWebhook: true})
	kept := retentionRun(t, world, protocol.HookCreatedData{Token: "kept", IsWebhook: true, TokenRetentionUntil: new(protocol.Timestamp(retained.UnixMilli()))})
	completeRun(t, world, plain)
	completeRun(t, world, kept)

	if _, found, err := world.queueRecord(ctx, expiryMessageID(plain)); err != nil || found {
		t.Fatalf("expiry of a run with nothing to expire found = %v, %v", found, err)
	}
	if record := expiryRecord(t, world, kept); record.notBefore == nil || !record.notBefore.Equal(retained) {
		t.Fatalf("expiry = %+v, want it due at the token's retention end %v", record, retained)
	}
	if schedules.schedules[scheduleName(fmt.Sprintf("%s-%d", expiryMessageID(kept), retained.Unix()))] == nil {
		t.Fatal("the run's end scheduled no expiry for its retained hook")
	}

	clock.add(retained.Sub(clock.Now()) - time.Millisecond)
	if err := world.expireRun(ctx, expiryMessageID(kept), expiryRecord(t, world, kept)); err != nil {
		t.Fatal(err)
	}
	if _, found, err := world.item(ctx, hookKey("hook_"+string(kept))); err != nil || !found {
		t.Fatalf("hook before its retention ended found = %v, %v", found, err)
	}

	clock.add(time.Millisecond)
	if err := world.expireRun(ctx, expiryMessageID(kept), expiryRecord(t, world, kept)); err != nil {
		t.Fatal(err)
	}
	for _, k := range []map[string]ddb.AttributeValue{hookKey("hook_" + string(kept)), tokenKey("kept")} {
		if _, found, err := world.item(ctx, k); err != nil || found {
			t.Errorf("item %v found = %v, %v, want it deleted at the retention end", k, found, err)
		}
	}
	if run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: kept}); err != nil || run.Status != worlds.StatusCompleted || run.Output == nil {
		t.Fatalf("run kept without retention = %+v, %v", run, err)
	}
	if _, found, err := world.queueRecord(ctx, expiryMessageID(kept)); err != nil || found {
		t.Errorf("expiry message found = %v, %v, want it deleted with nothing left to expire", found, err)
	}
}

// TestExpiryDelayFollowsNow ends a run on DynamoDB Local with a Config.Now
// an hour ahead of the wall clock, and checks that its expiry is published
// with the delay from Config.Now to its due time, and that its delivery
// expires the run once Config.Now reaches that time.
func TestExpiryDelayFollowsNow(t *testing.T) {
	clock := newTestClock()
	clock.add(time.Hour)
	world, schedules := retentionWorld(t, Config{DataRetention: 10 * time.Minute, Now: clock.Now})
	ctx := context.Background()
	runID := retentionRun(t, world, protocol.HookCreatedData{Token: "token", IsWebhook: true})
	completeRun(t, world, runID)

	var body string
	for _, message := range world.sqs.(*fakeSQS).sent() {
		var sent queueMessage
		if err := json.Unmarshal([]byte(*message.MessageBody), &sent); err != nil {
			t.Fatal(err)
		}
		if sent.ID != expiryMessageID(runID) {
			continue
		}
		if message.DelaySeconds != 600 {
			t.Fatalf("expiry sent with a delay of %ds, want 600s from Config.Now", message.DelaySeconds)
		}
		body = *message.MessageBody
	}
	if body == "" {
		t.Fatalf("expiry not sent through SQS; schedules %v", schedules.schedules)
	}

	clock.add(10 * time.Minute)
	sent := len(world.sqs.(*fakeSQS).sent())
	if err := world.deliver(ctx, nil, body); err != nil {
		t.Fatal(err)
	}
	if resent := len(world.sqs.(*fakeSQS).sent()) - sent; resent != 0 {
		t.Fatalf("expiry sent again %d times once due by Config.Now", resent)
	}
	run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID})
	if err != nil || run.Output != nil || !worlds.RunDataExpired(run, clock.Now()) {
		t.Fatalf("run after its expiry = %+v, %v", run, err)
	}
	if _, found, err := world.queueRecord(ctx, expiryMessageID(runID)); err != nil || found {
		t.Errorf("expiry message found = %v, %v, want it deleted", found, err)
	}
}

// TestMetadataRetentionReleasesManyLocks deletes on DynamoDB Local a run
// whose end left more lock calls and hooks than one transaction releases:
// the expiry releases them through reclaims, deletes the run, and wakes the
// waiter a slot handed to.
func TestMetadataRetentionReleasesManyLocks(t *testing.T) {
	clock := newTestClock()
	world, _ := retentionWorld(t, Config{MetadataRetention: 25 * time.Hour, MaxRunEndRecords: 2, Now: clock.Now})
	ctx := context.Background()
	holder, waiter := lockRun(t, world, ""), lockRun(t, world, "")
	const n = 5
	createLocksAndHooks(t, world, holder, n)
	if _, err := inBand(t, world, waiter, worlds.EventTypeLockCreated, "lock_w", protocol.LockCreatedData{Key: "key_4", Concurrency: 1, LeaseTtlMs: 60_000}); err != nil {
		t.Fatal(err)
	}
	endAlone(t, world, holder)
	clock.add(25 * time.Hour)
	sent := len(world.sqs.(*fakeSQS).sent())
	expired, err := runtime.ExpireRun(ctx, world, holder)
	if err != nil || !expired.Deleted {
		t.Fatalf("expiry = %+v, %v, want the run deleted", expired, err)
	}
	world.wake(ctx, expired.LockHandoffs)
	checkRunDeleted(t, world, holder, "holder")
	for index := range n {
		if _, found, err := world.item(ctx, hookKey(fmt.Sprintf("hook_%d", index))); err != nil || found {
			t.Errorf("hook_%d found = %v, %v", index, found, err)
		}
	}
	if state := lockState(t, world, "key_4"); len(state.Entries) != 1 || state.Entries[0].RunID != waiter || state.Entries[0].Status != worlds.LockEntryGranted {
		t.Fatalf("key state = %+v, want lock_w granted", state)
	}
	if wakes := world.sqs.(*fakeSQS).sent()[sent:]; len(wakes) != 1 {
		t.Fatalf("%d messages sent, want the waiter's wake", len(wakes))
	}
}

// TestDeleteDataDynamo deletes runs' data on DynamoDB Local and checks the
// outcome of each run and the summary.
func TestDeleteDataDynamo(t *testing.T) {
	world, _ := retentionWorld(t, Config{})
	ctx := context.Background()
	done, alive := retentionRun(t, world, protocol.HookCreatedData{Token: "done", IsWebhook: true}), retentionRun(t, world, protocol.HookCreatedData{Token: "alive", IsWebhook: true})
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteInput{RunID: done, Name: "out", Chunk: []byte("chunk")}); err != nil {
		t.Fatal(err)
	}
	completeRun(t, world, done)
	missing := worlds.NewRunID()
	result, err := world.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyInput{RunIDs: []worlds.RunID{done, alive, missing, "wrun_a.b"}})
	want := []worlds.RunsDeleteDataResult{
		{RunID: done, Outcome: worlds.DeleteDataDeleted},
		{RunID: alive, Outcome: worlds.DeleteDataSkipped, Reason: worlds.DeleteDataRunNotTerminal, Status: worlds.StatusRunning},
		{RunID: missing, Outcome: worlds.DeleteDataNotFound},
		{RunID: "wrun_a.b", Outcome: worlds.DeleteDataNotFound},
	}
	if err != nil || !slices.Equal(result.Results, want) || result.Summary != (worlds.DeleteDataSummary{Requested: 4, Deleted: 1, Skipped: 1, NotFound: 2}) {
		t.Fatalf("deletion = %+v, %v", result, err)
	}
	run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: done})
	if err != nil || run.Input != nil || run.Output != nil || run.ExpiredAt == nil {
		t.Fatalf("deleted run = %+v, %v", run, err)
	}
	if stream, err := world.streamMeta(ctx, done, "out"); err != nil || stream.count != 0 || !stream.closed {
		t.Errorf("deleted run's stream = %+v, %v", stream, err)
	}
	for runID, purged := range map[worlds.RunID]bool{done: true, alive: false} {
		meta, _, err := world.item(ctx, runKey(string(runID)))
		if err != nil || readBool(meta, "dataPurged") != purged {
			t.Errorf("%s dataPurged = %v, %v, want %v", runID, readBool(meta, "dataPurged"), err, purged)
		}
	}
	again, err := world.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyInput{RunIDs: []worlds.RunID{done}})
	if err != nil || again.Results[0].Outcome != worlds.DeleteDataAlreadyDeleted {
		t.Fatalf("second deletion = %+v, %v", again, err)
	}
	if _, err := world.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyInput{}); !errors.Is(err, worlds.ErrDeleteDataInvalid) {
		t.Fatalf("deletion of no run: %v", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := world.RunsDeleteDataMany(cancelled, worlds.RunsDeleteDataManyInput{RunIDs: []worlds.RunID{alive}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled deletion: %v", err)
	}
}

// TestRecoverReclaimReleasesWhatAnEndedRunHolds checks the reclaim message
// queued with a run's end releases what the run still holds when the
// process that ended it stopped before its reclaims, wakes the waiter a
// slot handed to, and is deleted once the release ended.
func TestRecoverReclaimReleasesWhatAnEndedRunHolds(t *testing.T) {
	world := lockWorld(t)
	ctx := context.Background()
	holder, waiter := lockRun(t, world, ""), lockRun(t, world, "")
	const n = 15
	createLocksAndHooks(t, world, holder, n)
	// lock_9's call is released last, by the reclaims.
	if _, err := inBand(t, world, waiter, worlds.EventTypeLockCreated, "lock_w", protocol.LockCreatedData{Key: "key_9", Concurrency: 1, LeaseTtlMs: 60_000}); err != nil {
		t.Fatal(err)
	}
	if err := world.queueReclaim(ctx, holder, "locks"); err != nil {
		t.Fatal(err)
	}
	endAlone(t, world, holder)
	record, found, err := world.queueRecord(ctx, reclaimMessageID(holder))
	if err != nil || !found || !record.reclaim {
		t.Fatalf("reclaim message = %+v found = %v err = %v", record, found, err)
	}
	sent := len(world.sqs.(*fakeSQS).sent())
	if err := world.recoverReclaim(ctx, record); err != nil {
		t.Fatal(err)
	}
	checkReleased(t, world, holder, n)
	if _, found, err := world.queueRecord(ctx, reclaimMessageID(holder)); err != nil || found {
		t.Fatalf("reclaim message found = %v err = %v, want it deleted", found, err)
	}
	wakes := world.sqs.(*fakeSQS).sent()[sent:]
	if len(wakes) != 1 {
		t.Fatalf("%d messages sent, want the waiter's wake", len(wakes))
	}
	var woken queueMessage
	if err := json.Unmarshal([]byte(*wakes[0].MessageBody), &woken); err != nil {
		t.Fatal(err)
	}
	wake, found, err := world.queueRecord(ctx, woken.ID)
	if err != nil || !found || wake.message.RunID() != waiter {
		t.Fatalf("wake = %+v found = %v err = %v, want the waiter's run", wake, found, err)
	}
}

// retentionWorld returns a World on a fresh DynamoDB Local table with
// config's retention, clock and limits, and its fake scheduler.
func retentionWorld(t *testing.T, config Config) (*World, *fakeScheduler) {
	t.Helper()
	client := dynamoClient(t)
	schedules := newFakeScheduler()
	config.PublicURL, config.TableName, config.QueueURL = testPublicURL, newTable(t, client), testQueueURL
	config.Scheduler = &SchedulerConfig{TargetARN: "arn:aws:sqs:us-east-1:000000000000:workflow", RoleARN: "arn:aws:iam::000000000000:role/scheduler"}
	world, err := newWorld(config, client, &fakeSQS{}, schedules)
	if err != nil {
		t.Fatal(err)
	}
	return world, schedules
}

// retentionRun creates and starts a run with a step and a hook created with
// hook as its data.
func retentionRun(t *testing.T, world *World, hook protocol.HookCreatedData) worlds.RunID {
	t.Helper()
	ctx := context.Background()
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "retention", Input: []byte(`"input"`)}); err != nil {
		t.Fatal(err)
	}
	for _, event := range []worlds.EventsCreateRequest{
		{EventType: worlds.EventTypeRunStarted},
		{EventType: worlds.EventTypeStepCreated, CorrelationID: "step", Data: marshalData(protocol.StepCreatedData{StepName: "step", Input: []byte("input")})},
		{EventType: worlds.EventTypeHookCreated, CorrelationID: "hook_" + string(runID), Data: marshalData(hook)},
	} {
		if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: event}); err != nil {
			t.Fatalf("EventsCreate(%s): %v", event.EventType, err)
		}
	}
	return runID
}

// completeRun completes runID.
func completeRun(t *testing.T, world *World, runID worlds.RunID) {
	t.Helper()
	if _, err := world.EventsCreate(context.Background(), worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunCompleted, Data: marshalData(protocol.RunCompletedData{Output: []byte("ok")})}}); err != nil {
		t.Fatal(err)
	}
}

// expiryRecord returns the expiry message of runID, failing the test when
// none is queued.
func expiryRecord(t *testing.T, world *World, runID worlds.RunID) queueRecord {
	t.Helper()
	record, found, err := world.queueRecord(context.Background(), expiryMessageID(runID))
	if err != nil || !found || !record.expire {
		t.Fatalf("expiry message of %s = %+v, %v, %v", runID, record, found, err)
	}
	return record
}

// runItems returns the items of runID's partition.
func runItems(t *testing.T, world *World, runID worlds.RunID) []map[string]ddb.AttributeValue {
	t.Helper()
	var items []map[string]ddb.AttributeValue
	if err := world.query(context.Background(), &dynamodb.QueryInput{
		KeyConditionExpression:    awsv2.String("pk = :pk"),
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":pk": avs(runPartitionKey(string(runID)))},
		ConsistentRead:            awsv2.Bool(true),
	}, func(item map[string]ddb.AttributeValue) bool { items = append(items, item); return true }); err != nil {
		t.Fatal(err)
	}
	return items
}

// checkRunDeleted fails the test unless no item of runID is left: its
// partition, its hook and disposal items, and the token items naming it.
func checkRunDeleted(t *testing.T, world *World, runID worlds.RunID, name string) {
	t.Helper()
	ctx := context.Background()
	if items := runItems(t, world, runID); len(items) != 0 {
		for _, item := range items {
			t.Errorf("%s: item %s left", name, read(item, "sk"))
		}
	}
	var left []string
	pages := dynamodb.NewScanPaginator(world.dynamo.(*dynamodb.Client), &dynamodb.ScanInput{TableName: awsv2.String(world.config.TableName), ConsistentRead: awsv2.Bool(true)})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, item := range page.Items {
			if read(item, "runId") == string(runID) {
				left = append(left, read(item, "pk")+" "+read(item, "sk"))
			}
		}
	}
	if len(left) != 0 {
		t.Errorf("%s: items naming the deleted run left: %v", name, left)
	}
	if _, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: runID}); !errors.Is(err, worlds.ErrRunNotFound) {
		t.Errorf("%s: deleted run read: %v", name, err)
	}
}

type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func newTestClock() *testClock {
	return &testClock{now: time.Now().UTC().Truncate(time.Millisecond)}
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// Without Scheduler, a hook whose token is retained more than an hour ahead
// is refused before the World rules decide it: the run's expiry delivery,
// which deletes the token, would be due beyond what SQS reaches.
func TestHookRetentionBeyondAnHourRequiresScheduler(t *testing.T) {
	world := testWorld(t, newFakeDynamo(), &fakeSQS{}, nil)
	hook := func(until time.Time) worlds.EventsCreateRequest {
		return worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: "hook", Data: marshalData(protocol.HookCreatedData{Token: "kept", IsWebhook: true, TokenRetentionUntil: new(protocol.Timestamp(until.UnixMilli()))})}
	}
	err := world.checkRequest("wrun_1", hook(world.now().Add(2*time.Hour)))
	if !errors.Is(err, worlds.ErrEventInvalid) || !errors.Is(err, errDueBeyondSQS) {
		t.Fatalf("hook retained 2h: err = %v, want the refusal", err)
	}
	if err := world.checkRequest("wrun_1", hook(world.now().Add(30*time.Minute))); err != nil {
		t.Fatalf("hook retained 30m: %v", err)
	}
	if _, err := world.EventsCreateRun(context.Background(), worlds.EventsCreateRunInput{RunID: "wrun_2", WorkflowName: "retention", StartHook: &worlds.StartHook{Token: "start", TokenRetentionUntil: new(world.now().Add(2 * time.Hour))}}); !errors.Is(err, errDueBeyondSQS) {
		t.Fatalf("start hook retained 2h: err = %v, want the refusal", err)
	}
	scheduled := testWorld(t, newFakeDynamo(), &fakeSQS{}, newFakeScheduler())
	if err := scheduled.checkRequest("wrun_1", hook(scheduled.now().Add(48*time.Hour))); err != nil {
		t.Fatalf("with Scheduler: %v", err)
	}
}
