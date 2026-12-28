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

func registerFixtures(r *registry) {
	registerArguments(r, addTenRun)
	workflow.Register(r.Registry, promiseAllRun)
	workflow.Register(r.Registry, promiseRaceRun)
	workflow.Register(r.Registry, promiseAnyRun)
	workflow.Register(r.Registry, nullByteRun)
	registerArguments(r, sleepingRun)
	workflow.Register(r.Registry, parallelSleepRun)
	workflow.Register(r.Registry, sleepWithSequentialStepsRun)
	workflow.Register(r.Registry, stepWinsRaceRun)
	workflow.Register(r.Registry, sleepWinsRaceRun)
	workflow.Register(r.Registry, errorRetrySuccessRun)
	workflow.Register(r.Registry, errorRetryFatalRun)
	workflow.Register(r.Registry, errorRetryDisabledRun)
	workflow.Register(r.Registry, errorRetryCustomDelayRun)
	workflow.Register(r.Registry, errorFatalCatchableRun)
	registerArguments(r, hookRun)
	registerArguments(r, hookCleanupTestRun)
	registerArguments(r, hookDisposeTestRun)
	registerArguments(r, hookGetConflictRun)
	registerArguments(r, hookGetConflictWithPriorStepRun)
	registerArguments(r, hookGetConflictWithParallelStepRun)
	registerArguments(r, hookGetConflictThenStepParallelRun)
	registerArguments(r, hookMinRetentionRun)
	registerArguments(r, hookClaimOnlyMutexRun)
	registerArguments(r, hookAdoptOwnerResultRun)
	registerArguments(r, hookSignalOwnerRun)
	registerArguments(r, hookTokenReuseLoopRun)
	registerArguments(r, hookWithSleepRun)
	registerArguments(r, hookWithSleepFinalStepRun)
	registerArguments(r, retainedInterleavingRun)
	registerArguments(r, hookRaceAfterLostRaceRun)
	registerArguments(r, hookRaceLoopAfterLostRacesRun)
	registerArguments(r, hookRaceOncePromiseRun)
	workflow.Register(r.Registry, outputStreamRun)
	workflow.Register(r.Registry, outputStreamInsideStepRun)
	workflow.Register(r.Registry, utf8StreamRun)
	registerArguments(r, writableForwardedChildRun)
	registerArguments(r, writableForwardedFromWorkflowRun)
	registerArguments(r, writableForwardedFromStepRun)
	workflow.Register(r.Registry, sleepInLoopRun)
	workflow.Register(r.Registry, promiseRaceStressTestRun)
	workflow.Register(r.Registry, parallelBranchesAdvanceIndependentlyRun)
	registerArguments(r, metadataFromHelperRun)
	registerArguments(r, childRun)
	registerArguments(r, spawnWorkflowFromStepRun)
	workflow.Register(r.Registry, errorStepThrowFatalRoundTripRun)
	workflow.Register(r.Registry, errorWorkflowThrowFatalRoundTripRun)
	registerArguments(r, setAttributesRun)
	registerArguments(r, setAttributesInsideStepRun)
	workflow.Register(r.Registry, setAttributesThrowsAfterRun)
	workflow.Register(r.Registry, abortTimeoutRun)
	workflow.Register(r.Registry, abortParallelRun)
	workflow.Register(r.Registry, abortFromStepRun)
	workflow.Register(r.Registry, abortAlreadyAbortedRun)
	workflow.Register(r.Registry, abortReasonRun)
	workflow.Register(r.Registry, abortAfterCompletionRun)
	registerArguments(r, abortViaHookRun)
	workflow.Register(r.Registry, abortSurvivesReplayRun)
	workflow.Register(r.Registry, abortThrowIfAbortedRun)
	workflow.Register(r.Registry, abortReasonTypesRun)
	workflow.Register(r.Registry, abortFetchInFlightRun)
	workflow.Register(r.Registry, abortVoidSleepTimeoutRun)
	workflow.Register(r.Registry, abortFetchUncaughtRun)
	workflow.Register(r.Registry, abortDeterministicBranchRun)
	workflow.Register(r.Registry, abortListenerRun)
	workflow.Register(r.Registry, abortThrowIfAbortedMidFlightRun)
	workflow.Register(r.Registry, abortDeterministicBranchFromStepRun)
	workflow.Register(r.Registry, abortAnyInWorkflowRun)
	workflow.Register(r.Registry, abortAnyInStepRun)
	workflow.Register(r.Registry, webhookRun)
	registerArguments(r, parallelStepsThenWebhookRun)
	registerArguments(r, childWithHookSignalRun)
	registerArguments(r, startFromRun)
	registerArguments(r, fibonacciRun)
	registerArguments(r, slowChildRun)
	registerArguments(r, awaitChildReturnValueRun)
	registerArguments(r, gatedChildRun)
	registerArguments(r, awaitChildrenFanOutRun)
	registerArguments(r, hookSupersedeOwnerRun)
	registerArguments(r, hookForceClaimVictimRun)
	registerArguments(r, hookForceClaimVictimForcedRun)
	registerArguments(r, hookForceClaimClaimerRun)
	registerArguments(r, hookForceClaimIteratingVictimRun)
	registerArguments(r, hookForceClaimCollectorRun)
	registerArguments(r, hookForceClaimRetainedVictimRun)
	registerArguments(r, hookForceClaimOwnHookRun)
	registerArguments(r, hookForceClaimTolerantClaimerRun)
	registerArguments(r, distributedAbortControllerRun)
	workflow.Register(r.Registry, fetchRun)
	workflow.Register(r.Registry, serializationErrorStepArgsCaughtRun)
	workflow.Register(r.Registry, serializationErrorStepArgsUncaughtRun)
	workflow.Register(r.Registry, serializationErrorStepReturnCaughtRun)
	workflow.Register(r.Registry, serializationErrorStepReturnUncaughtRun)
	workflow.Register(r.Registry, workflowAndStepMetadataRun)
	workflow.Register(r.Registry, setAttributesValidationRun)
	workflow.Register(r.Registry, setAttributesParallelRun)
}

type addTenWorkflow struct {
	workflow.Struct[int]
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
	workflow.Struct[span]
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
