package sdke2e

import (
	"context"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"time"

	workflow "github.com/eriicafes/go-workflow"
)

func registerFixtures(r *workflow.Registry) {
	workflow.Register(r, addTenRun)
	workflow.Register(r, promiseAllRun)
	workflow.Register(r, promiseRaceRun)
	workflow.Register(r, promiseAnyRun)
	workflow.Register(r, nullByteRun)
	workflow.Register(r, sleepingRun)
	workflow.Register(r, parallelSleepRun)
	workflow.Register(r, sleepWithSequentialStepsRun)
	workflow.Register(r, stepWinsRaceRun)
	workflow.Register(r, sleepWinsRaceRun)
	workflow.Register(r, errorRetrySuccessRun)
	workflow.Register(r, errorRetryFatalRun)
	workflow.Register(r, errorRetryDisabledRun)
	workflow.Register(r, errorRetryCustomDelayRun)
	workflow.Register(r, errorFatalCatchableRun)
	workflow.Register(r, hookRun)
	workflow.Register(r, hookCleanupTestRun)
	workflow.Register(r, hookDisposeTestRun)
	workflow.Register(r, hookGetConflictRun)
	workflow.Register(r, hookGetConflictWithPriorStepRun)
	workflow.Register(r, hookGetConflictWithParallelStepRun)
	workflow.Register(r, hookGetConflictThenStepParallelRun)
	workflow.Register(r, hookMinRetentionRun)
	workflow.Register(r, hookClaimOnlyMutexRun)
	workflow.Register(r, hookAdoptOwnerResultRun)
	workflow.Register(r, hookSignalOwnerRun)
	workflow.Register(r, hookTokenReuseLoopRun)
	workflow.Register(r, hookWithSleepRun)
	workflow.Register(r, hookWithSleepFinalStepRun)
	workflow.Register(r, retainedInterleavingRun)
	workflow.Register(r, hookRaceAfterLostRaceRun)
	workflow.Register(r, hookRaceLoopAfterLostRacesRun)
	workflow.Register(r, hookRaceOncePromiseRun)
	workflow.Register(r, outputStreamRun)
	workflow.Register(r, outputStreamInsideStepRun)
	workflow.Register(r, utf8StreamRun)
	workflow.Register(r, writableForwardedChildRun)
	workflow.Register(r, writableForwardedFromWorkflowRun)
	workflow.Register(r, writableForwardedFromStepRun)
	workflow.Register(r, sleepInLoopRun)
	workflow.Register(r, promiseRaceStressTestRun)
	workflow.Register(r, parallelBranchesAdvanceIndependentlyRun)
	workflow.Register(r, metadataFromHelperRun)
	workflow.Register(r, childRun)
	workflow.Register(r, spawnWorkflowFromStepRun)
	workflow.Register(r, errorStepThrowFatalRoundTripRun)
	workflow.Register(r, errorWorkflowThrowFatalRoundTripRun)
	workflow.Register(r, setAttributesRun)
	workflow.Register(r, setAttributesInsideStepRun)
	workflow.Register(r, setAttributesThrowsAfterRun)
	workflow.Register(r, abortTimeoutRun)
	workflow.Register(r, abortParallelRun)
	workflow.Register(r, abortFromStepRun)
	workflow.Register(r, abortAlreadyAbortedRun)
	workflow.Register(r, abortReasonRun)
	workflow.Register(r, abortAfterCompletionRun)
	workflow.Register(r, abortViaHookRun)
	workflow.Register(r, abortSurvivesReplayRun)
	workflow.Register(r, abortThrowIfAbortedRun)
	workflow.Register(r, abortReasonTypesRun)
	workflow.Register(r, abortFetchInFlightRun)
	workflow.Register(r, abortVoidSleepTimeoutRun)
	workflow.Register(r, abortFetchUncaughtRun)
	workflow.Register(r, abortDeterministicBranchRun)
	workflow.Register(r, abortListenerRun)
	workflow.Register(r, abortThrowIfAbortedMidFlightRun)
	workflow.Register(r, abortDeterministicBranchFromStepRun)
	workflow.Register(r, abortAnyInWorkflowRun)
	workflow.Register(r, abortAnyInStepRun)
	workflow.Register(r, webhookRun)
	workflow.Register(r, parallelStepsThenWebhookRun)
	workflow.Register(r, childWithHookSignalRun)
	workflow.Register(r, startFromRun)
	workflow.Register(r, fibonacciRun)
	workflow.Register(r, slowChildRun)
	workflow.Register(r, awaitChildReturnValueRun)
	workflow.Register(r, gatedChildRun)
	workflow.Register(r, awaitChildrenFanOutRun)
	workflow.Register(r, hookSupersedeOwnerRun)
	workflow.Register(r, hookForceClaimVictimRun)
	workflow.Register(r, hookForceClaimVictimForcedRun)
	workflow.Register(r, hookForceClaimClaimerRun)
	workflow.Register(r, hookForceClaimIteratingVictimRun)
	workflow.Register(r, hookForceClaimCollectorRun)
	workflow.Register(r, hookForceClaimRetainedVictimRun)
	workflow.Register(r, hookForceClaimOwnHookRun)
	workflow.Register(r, hookForceClaimTolerantClaimerRun)
	workflow.Register(r, distributedAbortControllerRun)
	workflow.Register(r, fetchRun)
	workflow.Register(r, serializationErrorStepArgsCaughtRun)
	workflow.Register(r, serializationErrorStepArgsUncaughtRun)
	workflow.Register(r, serializationErrorStepReturnCaughtRun)
	workflow.Register(r, serializationErrorStepReturnUncaughtRun)
	workflow.Register(r, workflowAndStepMetadataRun)
	workflow.Register(r, setAttributesValidationRun)
	workflow.Register(r, setAttributesParallelRun)
}

type addTenWorkflow struct {
	workflow.StructArgs[int]
	Input int
}

func addTenRun(ctx context.Context, input addTenWorkflow) (int, error) {
	a, err := workflow.Step(ctx, add, pair{input.Input, 2})
	if err != nil {
		return 0, err
	}
	b, err := workflow.Step(ctx, add, pair{a, 3})
	if err != nil {
		return 0, err
	}
	return workflow.Step(ctx, add, pair{b, 5})
}

type promiseAllWorkflow struct{ workflow.Struct[string] }

func promiseAllRun(ctx context.Context, _ promiseAllWorkflow) (string, error) {
	values, err := workflow.All(ctx, randomDelay, []string{"a", "b", "c"})
	return strings.Join(values, ""), err
}

type promiseRaceWorkflow struct{ workflow.Struct[string] }

func promiseRaceRun(ctx context.Context, _ promiseRaceWorkflow) (string, error) {
	a := workflow.Background(ctx, specificDelay, delayed{10000, "a"})
	b := workflow.Background(ctx, specificDelay, delayed{100, "b"})
	c := workflow.Background(ctx, specificDelay, delayed{20000, "c"})
	return first(ctx, workflow.Select, workflow.MapResults([]*workflow.Result[string]{a, b, c}), a, b, c)
}

type promiseAnyWorkflow struct{ workflow.Struct[string] }

func promiseAnyRun(ctx context.Context, _ promiseAnyWorkflow) (string, error) {
	a := workflow.Background(ctx, stepThatFails, struct{}{})
	b := workflow.Background(ctx, specificDelay, delayed{100, "b"})
	c := workflow.Background(ctx, specificDelay, delayed{6000, "c"})
	return first(ctx, workflow.SelectOk, workflow.MapResults([]*workflow.Result[string]{a, b, c}), a, b, c)
}

type nullByteWorkflow struct{ workflow.Struct[string] }

func nullByteRun(ctx context.Context, _ nullByteWorkflow) (string, error) {
	return workflow.Step(ctx, nullByteStep, struct{}{})
}

type sleepingWorkflow struct {
	workflow.StructArgs[span]
	DurationMs *int
}

func sleepingRun(ctx context.Context, input sleepingWorkflow) (span, error) {
	duration := 10_000
	if input.DurationMs != nil {
		duration = *input.DurationMs
	}
	start := workflow.Now(ctx).UnixMilli()
	if err := workflow.Sleep(ctx, time.Duration(duration)*time.Millisecond); err != nil {
		return span{}, err
	}
	return span{StartTime: start, EndTime: workflow.Now(ctx).UnixMilli()}, nil
}

type parallelSleepWorkflow struct{ workflow.Struct[span] }

func parallelSleepRun(ctx context.Context, _ parallelSleepWorkflow) (span, error) {
	start := workflow.Now(ctx).UnixMilli()
	timers := make([]*workflow.Result[struct{}], 10)
	for i := range timers {
		timers[i] = workflow.Timer(ctx, time.Second)
	}
	if err := workflow.Join(ctx, workflow.MapResults(timers)...); err != nil {
		return span{}, err
	}
	return span{StartTime: start, EndTime: workflow.Now(ctx).UnixMilli()}, nil
}

type sequentialSums struct {
	A            int  `json:"a"`
	B            int  `json:"b"`
	C            int  `json:"c"`
	ShouldCancel bool `json:"shouldCancel"`
}

type sleepWithSequentialStepsWorkflow struct {
	workflow.Struct[sequentialSums]
}

func sleepWithSequentialStepsRun(ctx context.Context, _ sleepWithSequentialStepsWorkflow) (sequentialSums, error) {
	// A timer nobody waits for, which must not hold the run open.
	timer := workflow.Timer(ctx, 24*time.Hour)
	a, err := workflow.Step(ctx, addNumbers, pair{1, 2})
	if err != nil {
		return sequentialSums{}, err
	}
	b, err := workflow.Step(ctx, addNumbers, pair{a, 3})
	if err != nil {
		return sequentialSums{}, err
	}
	c, err := workflow.Step(ctx, addNumbers, pair{b, 4})
	if err != nil {
		return sequentialSums{}, err
	}
	winner, err := workflow.Select(ctx, timer, workflow.NewResult(struct{}{}, nil))
	if err != nil {
		return sequentialSums{}, err
	}
	return sequentialSums{A: a, B: b, C: c, ShouldCancel: winner == timer}, nil
}

type raceResult struct {
	Winner     string `json:"winner"`
	DurationMs int64  `json:"durationMs"`
}

type stepWinsRaceWorkflow struct{ workflow.Struct[raceResult] }

func stepWinsRaceRun(ctx context.Context, _ stepWinsRaceWorkflow) (raceResult, error) {
	return raceStepAndSleep(ctx, 1_000*time.Millisecond, 10*time.Second)
}

type sleepWinsRaceWorkflow struct{ workflow.Struct[raceResult] }

func sleepWinsRaceRun(ctx context.Context, _ sleepWinsRaceWorkflow) (raceResult, error) {
	return raceStepAndSleep(ctx, 10_000*time.Millisecond, time.Second)
}

func raceStepAndSleep(ctx context.Context, stepDelay, sleep time.Duration) (raceResult, error) {
	start := workflow.Now(ctx).UnixMilli()
	step := workflow.Background(ctx, delayMsStep, delayed{int(stepDelay.Milliseconds()), "step"})
	timer := workflow.Timer(ctx, sleep)
	winner, err := workflow.Select(ctx, step, timer)
	if err != nil {
		return raceResult{}, err
	}
	label := "sleep"
	if winner == step {
		if label, err = step.Value(ctx); err != nil {
			return raceResult{}, err
		}
	}
	return raceResult{Winner: label, DurationMs: workflow.Now(ctx).UnixMilli() - start}, nil
}

type finalAttempt struct {
	FinalAttempt int `json:"finalAttempt"`
}

type errorRetrySuccess struct{ workflow.Struct[finalAttempt] }

func errorRetrySuccessRun(ctx context.Context, _ errorRetrySuccess) (finalAttempt, error) {
	attempt, err := workflow.Step(ctx, retryUntilAttempt3, struct{}{})
	return finalAttempt{FinalAttempt: attempt}, err
}

type errorRetryFatal struct{ workflow.Struct[string] }

func errorRetryFatalRun(ctx context.Context, _ errorRetryFatal) (string, error) {
	if _, err := workflow.Step(ctx, throwFatalError, struct{}{}); err != nil {
		return "", err
	}
	return "never reached", nil
}

type disabledRetry struct {
	Failed  bool `json:"failed"`
	Attempt *int `json:"attempt"`
}

type errorRetryDisabled struct{ workflow.Struct[disabledRetry] }

func errorRetryDisabledRun(ctx context.Context, _ errorRetryDisabled) (disabledRetry, error) {
	_, err := workflow.Step(ctx, throwWithNoRetries, struct{}{})
	if err == nil {
		return disabledRetry{}, nil
	}
	match := attemptPattern.FindStringSubmatch(err.Error())
	if match == nil {
		return disabledRetry{Failed: true}, nil
	}
	attempt, _ := strconv.Atoi(match[1])
	return disabledRetry{Failed: true, Attempt: &attempt}, nil
}

var attemptPattern = regexp.MustCompile(`attempt (\d+)`)

type retriedAfter struct {
	Attempt  int   `json:"attempt"`
	Duration int64 `json:"duration"`
}

type errorRetryCustomDelay struct{ workflow.Struct[retriedAfter] }

func errorRetryCustomDelayRun(ctx context.Context, _ errorRetryCustomDelay) (retriedAfter, error) {
	return workflow.Step(ctx, throwRetryableError, struct{}{})
}

type caughtFatal struct {
	Caught  bool `json:"caught"`
	IsFatal bool `json:"isFatal"`
}

type errorFatalCatchable struct{ workflow.Struct[caughtFatal] }

func errorFatalCatchableRun(ctx context.Context, _ errorFatalCatchable) (caughtFatal, error) {
	_, err := workflow.Step(ctx, throwFatalError, struct{}{})
	if err == nil {
		return caughtFatal{}, nil
	}
	return caughtFatal{Caught: true, IsFatal: isFatal(err)}, nil
}

// first waits for results with wait, Select or SelectOk, and returns the
// winner's value.
func first[P comparable](ctx context.Context, wait func(context.Context, ...P) (P, error), promises []P, results ...*workflow.Result[string]) (string, error) {
	winner, err := wait(ctx, promises...)
	if err != nil {
		return "", err
	}
	for i, promise := range promises {
		if promise == winner {
			return results[i].Value(ctx)
		}
	}
	return "", errors.New("sdke2e: the winner is none of the results")
}

func isFatal(err error) bool {
	var recorded *workflow.Error
	return errors.As(err, &recorded) && recorded.Type == "FatalError"
}
