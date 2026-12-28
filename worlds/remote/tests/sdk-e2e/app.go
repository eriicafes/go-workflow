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
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"strings"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
)

// registry holds the fixtures and the steps they call.
type registry struct {
	*workflow.Registry
	// arguments holds, by workflow name, the input fields the fixtures that
	// take arguments read them into, in order.
	arguments map[string][]string
}

func newRegistry() *registry {
	r := &registry{Registry: new(workflow.Registry), arguments: map[string][]string{}}
	registerFixtures(r)
	registerSteps(r.Registry)
	return r
}

// registerArguments registers fn as a fixture whose arguments, as the suite
// passes them, are the exported fields of its input in order. A Go workflow
// takes one input, so Functions makes it from the arguments.
func registerArguments[In worlds.Workflow[Out], Out any](r *registry, fn func(context.Context, In) (Out, error)) {
	workflow.Register(r.Registry, fn)
	var fields []string
	for _, field := range reflect.VisibleFields(reflect.TypeFor[In]()) {
		if field.IsExported() && !field.Anonymous {
			fields = append(fields, field.Name)
		}
	}
	r.arguments[worlds.WorkflowName[In]()] = fields
}

// Functions returns the fixtures and the steps they call.
func Functions() worlds.Functions {
	r := newRegistry()
	functions := r.Registry.Functions()
	for name, fields := range r.arguments {
		functions.Workflows[name] = withArguments(functions.Workflows[name], fields)
	}
	return functions
}

// withArguments returns fixture called with the input whose fields are the
// arguments a run was started with. A run another fixture started already has
// the input as its only argument.
func withArguments(fixture worlds.WorkflowFunction, fields []string) worlds.WorkflowFunction {
	return worlds.NewWorkflowFunction(fixture.Name(), func(ctx context.Context, raw []byte) ([]byte, error) {
		execution, ok := runtime.ExecutionFromContext(ctx)
		if !ok {
			return nil, workflow.ErrNoWorkflow
		}
		var arguments []any
		if err := execution.DecodePayload(raw, &arguments); err != nil {
			return nil, err
		}
		if len(arguments) == 1 {
			if _, ok := arguments[0].(map[string]any); ok {
				return fixture.Call(ctx, raw)
			}
		}
		input := map[string]any{}
		for i, argument := range arguments[:min(len(arguments), len(fields))] {
			input[fields[i]] = argument
		}
		raw, err := execution.EncodePayload([]any{input})
		if err != nil {
			return nil, err
		}
		return fixture.Call(ctx, raw)
	})
}

// registerSteps registers the steps the fixtures call, with the retries the SDK's
// fixtures give them.
func registerSteps(r *workflow.Registry) {
	workflow.RegisterStep(r, abortFromStep)
	workflow.RegisterStep(r, acceptAnyValue)
	workflow.RegisterStep(r, add)
	workflow.RegisterStep(r, addNumbers)
	workflow.RegisterStep(r, awaitWorkflowResult)
	workflow.RegisterStep(r, checkSignalState)
	workflow.RegisterStep(r, closeStream)
	workflow.RegisterStep(r, delayMsStep)
	workflow.RegisterStep(r, doubleValue)
	workflow.RegisterStep(r, fetchJSON)
	workflow.RegisterStep(r, fetchWithSignal)
	workflow.RegisterStep(r, forwardPayloadToOwner)
	workflow.RegisterStep(r, hookGetConflictStep)
	workflow.RegisterStep(r, hookGetConflictTimedStep)
	workflow.RegisterStep(r, hookRaceReminderStep)
	workflow.RegisterStep(r, longStep)
	workflow.RegisterStep(r, metadataHelperStep)
	workflow.RegisterStep(r, noopStep)
	workflow.RegisterStep(r, nullByteStep)
	workflow.RegisterStep(r, parallelHookRaceStep)
	workflow.RegisterStep(r, processAndSignalParent)
	workflow.RegisterStep(r, processPayload)
	workflow.RegisterStep(r, promiseRaceStressTestDelayStep)
	workflow.RegisterStep(r, randomDelay)
	workflow.RegisterStep(r, readWebhookBody)
	workflow.RegisterStep(r, sendWebhookResponse)
	workflow.RegisterStep(r, retryUntilAttempt3)
	workflow.RegisterStep(r, returnUnserializableValue)
	workflow.RegisterStep(r, setAttributeFromStep)
	workflow.RegisterStep(r, setAttributesFromStep)
	workflow.RegisterStep(r, spawnChildWorkflow)
	workflow.RegisterStep(r, specificDelay)
	workflow.RegisterStep(r, startChildWithStepWritable)
	workflow.RegisterStep(r, startChildWithWorkflowWritable)
	workflow.RegisterStep(r, stepPollingThrowIfAborted)
	workflow.RegisterStep(r, stepThatFails)
	workflow.RegisterStep(r, stepThatFetchesWithSignal)
	workflow.RegisterStep(r, stepThatThrowsIfAborted)
	workflow.RegisterStep(r, stepWaitingOnAbortListener)
	workflow.RegisterStep(r, stepWithMetadata)
	workflow.RegisterStep(r, throwFatalError)
	workflow.RegisterStep(r, throwFatalErrorWithCause)
	workflow.RegisterStep(r, throwRetryableError)
	workflow.RegisterStep(r, timedDelayStep)
	workflow.RegisterStep(r, unwrapValue)
	workflow.RegisterStep(r, writeAbortSignal)
	workflow.RegisterStep(r, writeBytesToRun)
	workflow.RegisterStep(r, writeStream)
	workflow.RegisterStep(r, throwWithNoRetries, workflow.StepOptions{MaxRetries: 0})
}

// ManifestPath is the route the suite reads the manifest from.
const ManifestPath = "/.well-known/workflow/v1/manifest.json"

// Manifest returns the manifest the suite reads to find each fixture's
// workflow name. Fixtures are listed under workflows/99_e2e, which the suite
// matches to workflows/99_e2e.ts by its stem. It strips only .ts and .py
// extensions, so the key has none.
func Manifest() worlds.Manifest {
	workflows := map[string]worlds.ManifestWorkflow{}
	for name := range Functions().Workflows {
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
