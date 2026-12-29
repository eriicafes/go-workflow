// Package testingworld holds the conformance suites a World implementation
// runs from its own tests: Conformance runs the World contract against a
// World, ConformanceShared runs it against two instances sharing one
// backend, ConformanceDelivery runs runs through a World's queue, and
// WorldVectors plays the World vectors of workflow-sdk-native against it.
package testingworld

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// Conformance runs the World contract against Worlds created by newWorld. Each
// subtest receives a fresh World, so implementations backed by shared storage
// must isolate state per call, such as with a unique table, prefix, or
// directory.
func Conformance(t *testing.T, newWorld func(t *testing.T) worlds.World) {
	t.Helper()
	tests := []struct {
		name string
		run  func(*testing.T, worlds.World)
	}{
		{"Identity", conformIdentity},
		{"RunCreate", conformRunCreate},
		{"Validation", conformValidation},
		{"ResilientStart", conformResilientStart},
		{"RunInputInLog", conformRunInputInLog},
		{"EventDeltas", conformEventDeltas},
		{"RunDeployment", conformRunDeployment},
		{"InBandFence", conformInBandFence},
		{"SkippedSlots", conformSkippedSlots},
		{"RunLifecycle", conformRunLifecycle},
		{"RunsWaitForTerminalStatus", conformRunsWaitForTerminalStatus},
		{"RunsList", conformRunsList},
		{"Steps", conformSteps},
		{"TerminalSteps", conformTerminalSteps},
		{"StepAdmission", conformStepAdmission},
		{"InlineSteps", conformInlineSteps},
		{"LargePayloads", conformLargePayloads},
		{"PayloadsOverAKilobyte", conformPayloadsOverAKilobyte},
		{"Batch", conformBatch},
		{"EventsList", conformEventsList},
		{"EventsSubscribe", conformEventsSubscribe},
		{"EventShapes", conformEventShapes},
		{"Attributes", conformAttributes},
		{"DeleteData", conformDeleteData},
		{"RunBatches", conformRunBatches},
		{"Snapshots", conformSnapshots},
		{"HookTokens", conformHookTokens},
		{"HooksForce", conformHooksForce},
		{"ResumeDedup", conformResumeDedup},
		{"HooksRetention", conformHooksRetention},
		{"HookDisposal", conformHookDisposal},
		{"StartHook", conformStartHook},
		{"StartHookDecisions", conformStartHookDecisions},
		{"Webhooks", conformWebhooks},
		{"Waits", conformWaits},
		{"Repeats", conformRepeats},
		{"Streams", conformStreams},
		{"StreamsDirect", conformStreamsDirect},
		{"StreamsWriteDedupe", conformStreamsWriteDedupe},
		{"StreamsStartIndex", conformStreamsStartIndex},
		{"StreamsWait", conformStreamsWait},
		{"Queue", conformQueue},
		{"Analytics", conformAnalytics},
		{"SDKAttributeLimits", conformSDKAttributeLimits},
		{"SDKAttributeChanges", conformSDKAttributeChanges},
		{"SDKAttributeEventDataSize", conformSDKAttributeEventDataSize},
		{"SDKRetention", conformSDKRetention},
		{"SDKStartHook", conformSDKStartHook},
		{"SDKEventData", conformSDKEventData},
		{"SDKQueueDedupesSimultaneousSends", conformSDKQueueDedupesSimultaneousSends},
		{"SDKQueueDedupesKeyedMessages", conformSDKQueueDedupesKeyedMessages},
		{"SDKStreamsRoundTrip", conformSDKStreamsRoundTrip},
		{"SDKStreamsResume", conformSDKStreamsResume},
		{"SDKStreamsWriteMulti", conformSDKStreamsWriteMulti},
		{"SDKStreamsGroupForAReaderOpeningMidWrite", conformSDKStreamsGroupForAReaderOpeningMidWrite},
		{"SDKStreamsClose", conformSDKStreamsClose},
		{"SDKStreamsReadFromAnIndex", conformSDKStreamsReadFromAnIndex},
		{"SDKStreamsLiveReadFromAnIndex", conformSDKStreamsLiveReadFromAnIndex},
		{"SDKStreamsOrder", conformSDKStreamsOrder},
		{"SDKStreamsBacklog", conformSDKStreamsBacklog},
		{"SDKStreamsList", conformSDKStreamsList},
		{"SDKStreamsListConcurrentFirstWrites", conformSDKStreamsListConcurrentFirstWrites},
		{"SDKStreamsGetChunks", conformSDKStreamsGetChunks},
		{"SDKStreamsGetInfo", conformSDKStreamsGetInfo},
		{"SDKStreamsDropWritesAfterClose", conformSDKStreamsDropWritesAfterClose},
		{"SDKStreamsLiveReadPastTheTail", conformSDKStreamsLiveReadPastTheTail},
		{"SDKStreamsConcurrentWriters", conformSDKStreamsConcurrentWriters},
		{"SDKStreamsCancelALiveRead", conformSDKStreamsCancelALiveRead},
		{"SDKStreamsWithoutARun", conformSDKStreamsWithoutARun},
		{"SDKRunCreate", conformSDKRunCreate},
		{"SDKRunUpdates", conformSDKRunUpdates},
		{"SDKRunTerminal", conformSDKRunTerminal},
		{"SDKRunsList", conformSDKRunsList},
		{"SDKRunsWait", conformSDKRunsWait},
		{"SDKSetAttributes", conformSDKSetAttributes},
		{"SDKRetainNone", conformSDKRetainNone},
		{"SDKRetainNoneLateSteps", conformSDKRetainNoneLateSteps},
		{"SDKRetentionKeeps", conformSDKRetentionKeeps},
		{"SDKDeleteDataMany", conformSDKDeleteDataMany},
		{"SDKSteps", conformSDKSteps},
		{"SDKStepsList", conformSDKStepsList},
		{"SDKLazySteps", conformSDKLazySteps},
		{"SDKFinishedSteps", conformSDKFinishedSteps},
		{"SDKStepOrdering", conformSDKStepOrdering},
		{"SDKRaces", conformSDKRaces},
		{"SDKFinishedRunSteps", conformSDKFinishedRunSteps},
		{"SDKEventsCreate", conformSDKEventsCreate},
		{"SDKSinceCursorDeltas", conformSDKSinceCursorDeltas},
		{"SDKEventsList", conformSDKEventsList},
		{"SDKEventsByCorrelation", conformSDKEventsByCorrelation},
		{"SDKSlotIDs", conformSDKSlotIDs},
		{"SDKSkippedSlotReport", conformSDKSkippedSlotReport},
		{"SDKInBandFence", conformSDKInBandFence},
		{"SDKHooks", conformSDKHooks},
		{"SDKHooksList", conformSDKHooksList},
		{"SDKHookRetention", conformSDKHookRetention},
		{"SDKRepeatedCreations", conformSDKRepeatedCreations},
		{"SDKForceClaimRace", conformSDKForceClaimRace},
		{"SDKResumeConvergence", conformSDKResumeConvergence},
		{"SDKStartHookCandidates", conformSDKStartHookCandidates},
		{"SDKRunIDs", conformSDKRunIDs},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			test.run(t, newWorld(t))
		})
	}
}

// ConformanceShared runs the parts of the World contract that involve several
// instances, which are concurrent appends, hook claims, and stream writers.
// newPair returns two Worlds backed by the same storage, as two processes
// would be.
func ConformanceShared(t *testing.T, newPair func(t *testing.T) (worlds.World, worlds.World)) {
	t.Helper()
	t.Run("ConcurrentAppends", func(t *testing.T) {
		a, b := newPair(t)
		conformConcurrentAppends(t, a, b)
	})
	t.Run("ConcurrentHookClaims", func(t *testing.T) {
		a, b := newPair(t)
		conformConcurrentHookClaims(t, a, b)
	})
	t.Run("SharedStreams", func(t *testing.T) {
		a, b := newPair(t)
		conformSharedStreams(t, a, b)
	})
	for _, test := range []struct {
		name string
		run  func(*testing.T, worlds.World, worlds.World)
	}{
		{"SDKSharedStreamsReadFromEveryInstance", conformSDKSharedStreamsReadFromEveryInstance},
		{"SDKSharedStreamsCloseTwice", conformSDKSharedStreamsCloseTwice},
		{"SDKSharedStreamsGroupsStayWhole", conformSDKSharedStreamsGroupsStayWhole},
		{"SDKSharedStreamsCommitOrder", conformSDKSharedStreamsCommitOrder},
		{"SDKSharedStreamsListNames", conformSDKSharedStreamsListNames},
		{"SDKSharedStreamsAnotherInstanceWrites", conformSDKSharedStreamsAnotherInstanceWrites},
		{"SDKSharedDeleteData", conformSDKSharedDeleteData},
		{"SDKSharedResumes", conformSDKSharedResumes},
		{"SDKSharedInBandFence", conformSDKSharedInBandFence},
		{"SDKSharedHookRetention", conformSDKSharedHookRetention},
	} {
		t.Run(test.name, func(t *testing.T) {
			a, b := newPair(t)
			test.run(t, a, b)
		})
	}
}

// ConformanceDelivery runs the delivery contract: redeliveries, handoffs,
// attempts, retries of failed deliveries, delays, deduplication while a
// message lives, and one flow of a run at a time. newWorld returns a World
// whose queue delivers each message it stores to executor, as the World
// delivers them in production. Each subtest creates its own Worlds.
func ConformanceDelivery(t *testing.T, newWorld func(t *testing.T, executor worlds.Executor) worlds.World) {
	t.Helper()
	tests := []struct {
		name string
		run  func(*testing.T, sdkOpen)
	}{
		{"SDKDeliveryRedelivers", conformSDKDeliveryRedelivers},
		{"SDKDeliveryDedupesWhileRetrying", conformSDKDeliveryDedupesWhileRetrying},
		{"SDKDeliveryUnkeyedWakes", conformSDKDeliveryUnkeyedWakes},
		{"SDKDeliveryRetriesFailures", conformSDKDeliveryRetriesFailures},
		{"SDKDeliveryHandoff", conformSDKDeliveryHandoff},
		{"SDKDeliveryHonorsDelay", conformSDKDeliveryHonorsDelay},
		{"SDKDeliveryWithoutDelay", conformSDKDeliveryWithoutDelay},
		{"SDKDeliverySerializesFlows", conformSDKDeliverySerializesFlows},
		{"SDKDeliveryRunsAndStepsInParallel", conformSDKDeliveryRunsAndStepsInParallel},
		{"SDKDeliveryFreesTheRunDuringARedeliveryDelay", conformSDKDeliveryFreesTheRunDuringARedeliveryDelay},
		{"SDKDeliveryKeepsTheFirstSchedule", conformSDKDeliveryKeepsTheFirstSchedule},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			test.run(t, func(execute func(context.Context, sdkDelivery) (worlds.QueueHandlerResult, error)) worlds.World {
				return newWorld(t, sdkExecutor(execute))
			})
		})
	}
}

// conformRunID returns a new run ID, a ULID minted now, as a World requires
// of a new run. Its argument names what the run is for.
func conformRunID(string) worlds.RunID {
	return worlds.NewRunID()
}

func conformCreateRun(t *testing.T, world worlds.World, prefix string) worlds.RunID {
	t.Helper()
	runID := conformRunID(prefix)
	if _, err := world.EventsCreateRun(context.Background(), worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "conformance", Input: []byte(`"input"`)}); err != nil {
		t.Fatalf("EventsCreateRun: %v", err)
	}
	return runID
}

func conformAppend(t *testing.T, world worlds.World, runID worlds.RunID, eventType worlds.EventType, correlationID string, data any) worlds.EventResult {
	t.Helper()
	result, err := world.EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: runID, Event: conformEvent(t, eventType, correlationID, data)})
	if err != nil {
		t.Fatalf("EventsCreate(%s %s): %v", eventType, correlationID, err)
	}
	return result
}

// conformCompleteWait writes the wait_completed of the run's wait
// correlationID in band, as the run's orchestrator writes it.
func conformCompleteWait(t *testing.T, world worlds.World, runID worlds.RunID, correlationID string, data any) worlds.EventResult {
	t.Helper()
	result, err := conformTryCompleteWait(t, world, runID, correlationID, data)
	if err != nil {
		t.Fatalf("EventsCreate(wait_completed %s): %v", correlationID, err)
	}
	return result
}

// conformTryCompleteWait writes the wait_completed of the run's wait
// correlationID in band, fenced at the run's current in-band position.
func conformTryCompleteWait(t *testing.T, world worlds.World, runID worlds.RunID, correlationID string, data any) (worlds.EventResult, error) {
	t.Helper()
	seqInBand := conformSnapshot(t, world, runID).SeqInBand
	return world.EventsCreate(context.Background(), worlds.EventsCreateParams{RunID: runID, Event: conformEvent(t, worlds.EventTypeWaitCompleted, correlationID, data), InBand: true, ExpectedSeqInBand: new(seqInBand)})
}

// conformReceived returns hook_received Data carrying value as its payload.
// A []byte value is used as the JSON payload as is.
func conformReceived(t *testing.T, value any) worlds.DataHookReceived {
	t.Helper()
	payload, ok := value.([]byte)
	if !ok {
		var err error
		if payload, err = json.Marshal(value); err != nil {
			t.Fatal(err)
		}
	}
	return worlds.DataHookReceived{Payload: payload}
}

func conformEvent(t *testing.T, eventType worlds.EventType, correlationID string, data any) worlds.EventsCreateRequest {
	t.Helper()
	event := worlds.EventsCreateRequest{EventType: eventType, CorrelationID: correlationID}
	encoded, err := eventData(eventType, data)
	if err != nil {
		t.Fatal(err)
	}
	event.Data = encoded
	return event
}

func conformExpect(t *testing.T, err, want error, label string) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("%s: error = %v, want %v", label, err, want)
	}
}

// conformExpectType checks that err's chain has an error of type E.
func conformExpectType[E error](t *testing.T, err error, label string) {
	t.Helper()
	if !is[E](err) {
		var want E
		t.Fatalf("%s: error = %v, want a %T", label, err, want)
	}
}

// is reports whether err's chain has an error of type E.
func is[E error](err error) bool {
	_, ok := errors.AsType[E](err)
	return ok
}

// conformExpectDropped checks the answer to a write a stream takes no more
// data for: the local and Postgres Worlds drop it without an error, and
// Vercel's backend refuses it with ErrStreamClosed.
func conformExpectDropped(t *testing.T, err error, label string) {
	t.Helper()
	if err != nil && !errors.Is(err, worlds.ErrStreamClosed) {
		t.Fatalf("%s: error = %v, want none or %v", label, err, worlds.ErrStreamClosed)
	}
}

func conformAllEvents(t *testing.T, world worlds.World, runID worlds.RunID) []worlds.Event {
	t.Helper()
	var events []worlds.Event
	var cursor worlds.PaginationOptions
	for {
		page, err := world.EventsList(context.Background(), worlds.EventsListParams{RunID: runID, Pagination: cursor})
		if err != nil {
			t.Fatalf("EventsList: %v", err)
		}
		events = append(events, page.Data...)
		if !page.HasMore {
			return events
		}
		cursor = worlds.PaginationOptions{Cursor: page.Cursor}
	}
}

func conformHookData(token string, webhook bool, retention time.Duration) worlds.DataHookCreated {
	data := worlds.DataHookCreated{Token: token, Metadata: []byte("meta"), IsWebhook: webhook}
	if retention > 0 {
		until := time.Now().UTC().Add(retention)
		data.TokenRetentionUntil = &until
	}
	return data
}

func conformClaim(world worlds.World, runID worlds.RunID, hookID worlds.HookID, token string, force bool) (worlds.EventResult, error) {
	data, _ := worlds.MarshalEventData(worlds.EventTypeHookCreated, worlds.DataHookCreated{Token: token, Force: force, Metadata: []byte("meta")})
	return world.EventsCreate(context.Background(), worlds.EventsCreateParams{
		RunID: runID,
		Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: string(hookID), Data: data},
	})
}

func conformIdentity(t *testing.T, world worlds.World) {
	if world.Features().Analytics != (world.Analytics() != nil) {
		t.Fatalf("Features().Analytics = %v but Analytics() = %v", world.Features().Analytics, world.Analytics())
	}
	if _, regional := world.(worlds.RegionalRunIDs); world.Features().RegionalRunIDs && !regional {
		t.Fatal("Features().RegionalRunIDs is set but the World does not implement worlds.RegionalRunIDs")
	}
}

// conformWait is the data of a wait_created due long after any test ends,
// and conformWaitData the same encoded.
var (
	conformWait     = worlds.DataWaitCreated{ResumeAt: time.Date(2099, time.January, 1, 0, 0, 0, 0, time.UTC)}
	conformWaitData = jsonData(worlds.EventTypeWaitCreated, `{"resumeAt":"2099-01-01T00:00:00.000Z"}`)
)

// jsonData returns event Data of eventType from its JSON view.
func jsonData(eventType worlds.EventType, text string) []byte {
	data, err := worlds.EventDataFromJSON(eventType, []byte(text))
	if err != nil {
		panic(err)
	}
	return data
}

// eventData returns event Data of eventType from data: nil, Data's JSON
// text, Data as a World holds it, or a value of its JSON view.
func eventData(eventType worlds.EventType, data any) ([]byte, error) {
	switch value := data.(type) {
	case nil:
		return nil, nil
	case []byte:
		if json.Valid(value) {
			return worlds.EventDataFromJSON(eventType, value)
		}
		return value, nil
	}
	return worlds.MarshalEventData(eventType, data)
}
