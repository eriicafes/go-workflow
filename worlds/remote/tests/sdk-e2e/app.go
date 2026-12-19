// Package sdke2e ports the Workflow SDK's workbench/example/workflows/99_e2e.ts
// fixtures to Go, so the SDK's e2e suite can run against Go workflows. The
// harness in worlds/remote/testdata/harness runs them with HARNESS_APP=go and
// serves the manifest that maps each fixture's TypeScript name to its Go
// workflow. e2e-conformance.json lists the fixtures ported so far.
//
// Each fixture is a workflow type named after the TypeScript function, so the
// manifest can key it by the same name. Steps that take several arguments in
// TypeScript take a struct here, as a Go step has one input.
package sdke2e

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/worlds"
)

// Runners returns the runners of the fixtures and of the steps they call.
func Runners() worlds.RunnerSet { return worlds.Runners(append(fixtures, steps...)...) }

// steps are the steps the fixtures call, with the retries the SDK's
// fixtures give them.
var steps = []worlds.Runner{
	workflow.UseStep(abortFromStep),
	workflow.UseStep(acceptAnyValue),
	workflow.UseStep(add),
	workflow.UseStep(addNumbers),
	workflow.UseStep(awaitWorkflowResult),
	workflow.UseStep(checkSignalState),
	workflow.UseStep(closeStream),
	workflow.UseStep(delayMsStep),
	workflow.UseStep(doubleValue),
	workflow.UseStep(fetchJSON),
	workflow.UseStep(fetchWithSignal),
	workflow.UseStep(forwardPayloadToOwner),
	workflow.UseStep(hookGetConflictStep),
	workflow.UseStep(hookGetConflictTimedStep),
	workflow.UseStep(hookRaceReminderStep),
	workflow.UseStep(longStep),
	workflow.UseStep(metadataHelperStep),
	workflow.UseStep(noopStep),
	workflow.UseStep(nullByteStep),
	workflow.UseStep(parallelHookRaceStep),
	workflow.UseStep(processAndSignalParent),
	workflow.UseStep(processPayload),
	workflow.UseStep(promiseRaceStressTestDelayStep),
	workflow.UseStep(randomDelay),
	workflow.UseStep(readWebhookBody),
	workflow.UseStep(sendWebhookResponse),
	workflow.UseStep(retryUntilAttempt3),
	workflow.UseStep(returnUnserializableValue),
	workflow.UseStep(setAttributeFromStep),
	workflow.UseStep(setAttributesFromStep),
	workflow.UseStep(spawnChildWorkflow),
	workflow.UseStep(specificDelay),
	workflow.UseStep(startChildWithStepWritable),
	workflow.UseStep(startChildWithWorkflowWritable),
	workflow.UseStep(stepPollingThrowIfAborted),
	workflow.UseStep(stepThatFails),
	workflow.UseStep(stepThatFetchesWithSignal),
	workflow.UseStep(stepThatThrowsIfAborted),
	workflow.UseStep(stepWaitingOnAbortListener),
	workflow.UseStep(stepWithMetadata),
	workflow.UseStep(throwFatalError),
	workflow.UseStep(throwFatalErrorWithCause),
	workflow.UseStep(throwRetryableError),
	workflow.UseStep(timedDelayStep),
	workflow.UseStep(unwrapValue),
	workflow.UseStep(writeAbortSignal),
	workflow.UseStep(writeBytesToRun),
	workflow.UseStep(writeStream),
	workflow.UseStep(throwWithNoRetries, workflow.StepOptions{MaxRetries: 0}),
}

// ManifestPath is the route the suite reads the manifest from.
const ManifestPath = "/.well-known/workflow/v1/manifest.json"

// Manifest returns the manifest the suite reads to find each fixture's
// workflow name. Fixtures are listed under workflows/99_e2e, which the suite
// matches to workflows/99_e2e.ts by its stem. It strips only .ts and .py
// extensions, so the key has none.
func Manifest() worlds.Manifest {
	workflows := map[string]worlds.ManifestWorkflow{}
	for _, runner := range fixtures {
		name := runner.Name()
		workflows[name[strings.LastIndex(name, "//")+2:]] = worlds.ManifestWorkflow{
			WorkflowID: name,
			Graph:      worlds.ManifestGraph{Nodes: []map[string]any{}, Edges: []map[string]any{}},
		}
	}
	return worlds.Manifest{
		Version:   "1.0.0",
		Workflows: map[string]map[string]worlds.ManifestWorkflow{"workflows/99_e2e": workflows},
		Steps:     map[string]map[string]worlds.ManifestStep{},
	}
}

// ManifestHandler serves Manifest as JSON.
func ManifestHandler() http.Handler {
	manifest := Manifest()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(manifest)
	})
}
