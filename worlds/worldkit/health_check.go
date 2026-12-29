package worldkit

import (
	"cmp"
	"context"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/eriicafes/go-workflow/internal/nativecore"
	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	"github.com/oklog/ulid/v2"
)

// The Workflow SDK's healthCheck waits.
const (
	// defaultHealthCheckTimeout is how long HealthCheck waits for the answer
	// by default.
	defaultHealthCheckTimeout = 30 * time.Second
	// healthCheckPollInterval is how long HealthCheck waits before it reads
	// the answer's stream again.
	healthCheckPollInterval = 100 * time.Millisecond
	// healthCheckReadTimeout is how long one read of the answer's stream
	// waits for its next chunk or its end.
	healthCheckReadTimeout = 500 * time.Millisecond
)

// WithHealthCheck wraps handler, an app's flow route, to answer a request
// with a __health query parameter as the Workflow SDK's withHealthCheck
// does: 200 with the JSON object {healthy, endpoint, specVersion,
// workflowCoreVersion}, endpoint the request's path and specVersion the
// version world declares (worlds.DeclaredSpecVersion), with CORS headers
// that let another origin check, and 204 to an OPTIONS preflight. The
// native core decides the answer. A nil handler answers other requests with
// 404.
func WithHealthCheck(world worlds.World, handler http.Handler) http.Handler {
	if handler == nil {
		handler = http.NotFoundHandler()
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		specVersion := uint32(worlds.DeclaredSpecVersion(world))
		reply, err := nativecore.Pure(protocol.PureCall{WithHealthCheck: &protocol.PureCallWithHealthCheck{Method: r.Method, URL: r.URL.RequestURI(), SpecVersion: &specVersion}})
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if reply.Response == nil || reply.Response.Response == nil {
			handler.ServeHTTP(w, r)
			return
		}
		answer := reply.Response.Response
		for _, header := range answer.Headers {
			w.Header().Set(header.Name, header.Value)
		}
		w.WriteHeader(int(answer.Status))
		_, _ = w.Write([]byte(answer.Body))
	})
}

// HealthCheckOptions are the options of HealthCheck, the Workflow SDK's
// HealthCheckOptions.
type HealthCheckOptions struct {
	// Timeout is how long to wait for the answer; 30 seconds when zero.
	Timeout time.Duration
	// DeploymentID is the deployment to check; the World's own when empty.
	DeploymentID string
	// RunID is the run the caller is about to create: the answering
	// deployment returns its public key as EncryptionPublicKey.
	RunID worlds.RunID
	// Namespace is the queue namespace of the deployment to check; the one
	// WORKFLOW_QUEUE_NAMESPACE names when empty. A caller outside the
	// deployment's environment names it, since a probe on another
	// namespace's queue is never answered.
	Namespace string
}

// HealthCheckResult is what a deployment's answer to HealthCheck reports,
// the Workflow SDK's HealthCheckResult. Fields the answer does not hold are
// zero.
type HealthCheckResult struct {
	// Healthy reports whether the deployment is healthy.
	Healthy bool
	// Latency is how long the deployment took to answer.
	Latency time.Duration
	// SpecVersion is the deployment's spec version.
	SpecVersion int
	// WorkflowCoreVersion is the deployment's @workflow/core version, which
	// callers detect a run's formats by.
	WorkflowCoreVersion string
	// NodeVersion is the deployment's Node.js version; empty for a
	// deployment not on Node.js.
	NodeVersion string
	// EncryptionPublicKey is the base64 X25519 public key of the run
	// HealthCheckOptions.RunID names, when the deployment encrypts.
	EncryptionPublicKey string
	// HookResumeInputVersion is the deployment's HOOK_RESUME_INPUT_VERSION.
	HookResumeInputVersion int
	// ChildRunCompletionVersion is the deployment's
	// CHILD_RUN_COMPLETION_VERSION.
	ChildRunCompletionVersion int
	// Format is the format the deployment answered in: json, or text for a
	// deployment that predates the JSON answer.
	Format protocol.HealthCheckFormat
	// DynamicWorkflowVersion is the version of dynamic workflow execution
	// the deployment supports, when it executes dynamic workflows.
	DynamicWorkflowVersion int
	// Capabilities are the capabilities of the deployment's World, nil when
	// it declares none. A capability the native core does not know is
	// dropped, and a malformed one reads as unsupported.
	Capabilities *worlds.Capabilities
}

// HealthCheck checks that a deployment executes deliveries, as the Workflow
// SDK's healthCheck does: it queues a probe on world's queue, which the
// deployment's flow route answers on a stream of world, and reads the
// stream until the answer arrives or the timeout passes. Being sent through
// the queue, the probe passes the deployment's protection. The native core
// makes the probe and reads the answer. It returns an error when the probe
// could not be queued, no answer arrived in time, or ctx ended.
func HealthCheck(ctx context.Context, world worlds.World, options HealthCheckOptions) (HealthCheckResult, error) {
	timeout := options.Timeout
	if timeout <= 0 {
		timeout = defaultHealthCheckTimeout
	}
	// A World that tags run IDs with a region names the probe with one, so
	// the reader and the answering deployment reach the same region.
	correlationID := ulid.Make().String()
	if world.Features().RegionalRunIDs {
		id, err := worlds.CreateRunID(ctx, world, worlds.NewRunID(), "")
		if err != nil {
			return HealthCheckResult{}, err
		}
		correlationID = string(id)
	}
	call := &protocol.PureCallHealthCheck{CorrelationID: correlationID, DeploymentID: options.DeploymentID}
	if options.RunID != "" {
		call.ProbeRunID = new(string(options.RunID))
	}
	if namespace := cmp.Or(options.Namespace, os.Getenv("WORKFLOW_QUEUE_NAMESPACE")); namespace != "" {
		call.Namespace = &namespace
	}
	reply, err := nativecore.Pure(protocol.PureCall{HealthCheck: call})
	if err != nil {
		return HealthCheckResult{}, fmt.Errorf("workflow: health check: %w", err)
	}
	probe := reply.Probe
	if probe == nil {
		return HealthCheckResult{}, fmt.Errorf("%w: native core made no health check probe", worlds.ErrInternal)
	}
	params, err := runtime.QueueParams(probe.Queue)
	if err != nil {
		return HealthCheckResult{}, fmt.Errorf("workflow: health check: %w", err)
	}
	start := time.Now()
	if _, err := world.Queue(ctx, params); err != nil {
		return HealthCheckResult{}, fmt.Errorf("workflow: health check: %w", err)
	}
	readCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for {
		if chunks, ok := readHealthCheckAnswer(readCtx, world, worlds.RunID(probe.RunID), probe.StreamName); ok {
			if result, ok := parseHealthCheckResponse(chunks); ok {
				result.Latency = time.Since(start)
				return result, nil
			}
		}
		select {
		case <-readCtx.Done():
			if ctx.Err() != nil {
				return HealthCheckResult{}, ctx.Err()
			}
			return HealthCheckResult{}, fmt.Errorf("workflow: health check timed out after %dms", timeout.Milliseconds())
		case <-time.After(healthCheckPollInterval):
		}
	}
}

// readHealthCheckAnswer reads the answer's stream to its end, and reports
// false when a read fails or waits longer than healthCheckReadTimeout for
// the stream's next chunk or end.
func readHealthCheckAnswer(ctx context.Context, world worlds.World, runID worlds.RunID, name string) ([][]byte, bool) {
	var chunks [][]byte
	cursor := ""
	next := 0
	for {
		// A page without a cursor ends at the chunks stored so far, so the
		// next read starts after the last chunk read.
		readCtx, cancel := context.WithTimeout(ctx, healthCheckReadTimeout)
		page, err := world.StreamsGetChunks(readCtx, worlds.StreamsGetChunksOptions{RunID: runID, Name: name, Cursor: cursor, StartIndex: next, Wait: healthCheckReadTimeout})
		cancel()
		if err != nil {
			return nil, false
		}
		for _, chunk := range page.Data {
			chunks = append(chunks, chunk.Data)
			next = chunk.Index + 1
		}
		if page.Done && !page.HasMore {
			return chunks, true
		}
		if len(page.Data) == 0 && !page.HasMore {
			return nil, false
		}
		cursor = page.Cursor
	}
}

// parseHealthCheckResponse returns what the answer's chunks report, as the
// native core reads them, and false when they hold no answer.
func parseHealthCheckResponse(chunks [][]byte) (HealthCheckResult, bool) {
	payloads := make([]protocol.Payload, len(chunks))
	for i, chunk := range chunks {
		payloads[i] = chunk
	}
	reply, err := nativecore.Pure(protocol.PureCall{ParseHealthCheckResponse: &protocol.PureCallParseHealthCheckResponse{Chunks: payloads}})
	if err != nil || reply.HealthCheckResult == nil || reply.HealthCheckResult.Result == nil {
		return HealthCheckResult{}, false
	}
	answer := reply.HealthCheckResult.Result
	result := HealthCheckResult{
		Healthy:                   answer.Healthy,
		SpecVersion:               intOf(answer.SpecVersion),
		WorkflowCoreVersion:       stringOf(answer.WorkflowCoreVersion),
		NodeVersion:               stringOf(answer.NodeVersion),
		EncryptionPublicKey:       stringOf(answer.EncryptionPublicKey),
		HookResumeInputVersion:    intOf(answer.HookResumeInputVersion),
		ChildRunCompletionVersion: intOf(answer.ChildRunCompletionVersion),
		DynamicWorkflowVersion:    intOf(answer.DynamicWorkflowVersion),
		Capabilities:              answer.Capabilities,
	}
	if answer.Format != nil {
		result.Format = *answer.Format
	}
	return result, true
}

func intOf(value *uint32) int {
	if value == nil {
		return 0
	}
	return int(*value)
}

func stringOf(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}
