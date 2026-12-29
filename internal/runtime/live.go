package runtime

import (
	"context"
	"errors"
	"fmt"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	"go.opentelemetry.io/otel/trace"
)

// liveWorkflow is the workflow a delivery holds: the workflow function,
// running on a goroutine of its own, and its Execution. Between replays the
// goroutine is parked in Execution.Wait, waiting on the jobs of the next
// one.
type liveWorkflow struct {
	execution *Execution
	span      trace.Span
	// results carries where the workflow stopped: parked, or returned.
	results chan liveResult
	// resume carries the jobs of the next replay to a parked workflow.
	resume chan []protocol.Job
	// stop discards the workflow.
	stop chan struct{}
	// done is closed once the workflow's goroutine returned.
	done chan struct{}
}

// liveResult is where a live workflow stopped, or the delivery error it
// ended with.
type liveResult struct {
	result protocol.ReplayResult
	err    error
}

// startWorkflow calls function from its start, on a goroutine of its own,
// with the replay's jobs, which start with StartWorkflow, and returns
// the workflow once it first stops.
func startWorkflow(ctx context.Context, r *Runtime, s *session, function worlds.WorkflowFunction, jobs []protocol.Job) (*liveWorkflow, protocol.ReplayResult, error) {
	start := jobs[0].StartWorkflow
	ctx, span := startWorkflowRunSpan(ctx, start.Run, len(jobs))
	l := &liveWorkflow{
		span:    span,
		results: make(chan liveResult),
		resume:  make(chan []protocol.Job),
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
	}
	l.execution = newExecution(ctx, r.world, start.Run, s, jobs)
	l.execution.live = l
	go l.run(function, start.Input)
	result, err := l.wait()
	return l, result, err
}

// run runs the workflow function and reports how it returned, unless the
// workflow was discarded.
func (l *liveWorkflow) run(function worlds.WorkflowFunction, input []byte) {
	defer close(l.done)
	output, err := l.execution.runWorkflow(function, input)
	endWorkflowRunSpan(l.span, l.execution, err)
	select {
	case l.results <- returned(output, err):
	case <-l.stop:
	}
}

// replay hands a parked workflow the jobs of a replay and returns where it
// stopped next.
func (l *liveWorkflow) replay(jobs []protocol.Job) (protocol.ReplayResult, error) {
	select {
	case l.resume <- jobs:
	case <-l.done:
		return protocol.ReplayResult{}, fmt.Errorf("%w: native core resumed a finished workflow", worlds.ErrInternal)
	}
	return l.wait()
}

// wait returns where the workflow stopped.
func (l *liveWorkflow) wait() (protocol.ReplayResult, error) {
	result := <-l.results
	return result.result, result.err
}

// park reports the workflow suspended and waits for the next replay's
// jobs. It returns false once the workflow is discarded.
func (l *liveWorkflow) park() ([]protocol.Job, bool) {
	select {
	case l.results <- liveResult{result: protocol.ReplayResult{Suspended: &protocol.ReplayResultSuspended{}}}:
	case <-l.stop:
		return nil, false
	}
	select {
	case jobs := <-l.resume:
		return jobs, true
	case <-l.stop:
		return nil, false
	}
}

// discard ends the workflow: a parked one unwinds from where it waits. It
// returns once the workflow's goroutine has.
func (l *liveWorkflow) discard() {
	close(l.stop)
	<-l.done
}

// returned returns how the workflow function returned as a replay's result:
// suspended on jobs it has not received, stopped by a divergence, completed
// or failed, or ended by the delivery's own error.
func returned(output []byte, err error) liveResult {
	if errors.Is(err, errReplaySuspended) {
		return liveResult{result: protocol.ReplayResult{Suspended: &protocol.ReplayResultSuspended{}}}
	}
	if errors.Is(err, errReplayStopped) {
		return liveResult{result: protocol.ReplayResult{Stopped: &protocol.ReplayResultStopped{}}}
	}
	if delivery, ok := errors.AsType[deliveryError](err); ok {
		return liveResult{err: delivery.cause}
	}
	if err != nil {
		return liveResult{result: protocol.ReplayResult{Failed: &protocol.ReplayResultFailed{Error: protocol.DevalueValue(EncodeError(err))}}}
	}
	return liveResult{result: protocol.ReplayResult{Completed: &protocol.ReplayResultCompleted{Output: output}}}
}

// replay replays the run's workflow on jobs and returns where it stopped.
// A replay whose jobs start with StartWorkflow discards the workflow the
// delivery holds and calls the workflow function from its start; any other
// resumes the workflow the delivery holds. The delivery keeps a workflow
// that stopped suspended for its next replay.
func (d *delivery) replay(ctx context.Context, jobs []protocol.Job) (protocol.ReplayResult, error) {
	var result protocol.ReplayResult
	var err error
	if len(jobs) > 0 && jobs[0].StartWorkflow != nil {
		d.discardWorkflow()
		run := jobs[0].StartWorkflow.Run
		function, ok := d.functions.Workflows[run.WorkflowName]
		if !ok {
			return protocol.ReplayResult{}, fmt.Errorf("%w: %q", worlds.ErrWorkflowNotRegistered, run.WorkflowName)
		}
		d.workflow, result, err = startWorkflow(ctx, d.runtime, d.session, function, jobs)
	} else {
		if d.workflow == nil {
			return protocol.ReplayResult{}, fmt.Errorf("%w: native core resumed a workflow this process does not hold", worlds.ErrInternal)
		}
		result, err = d.workflow.replay(jobs)
	}
	if err != nil || result.Suspended == nil {
		// A workflow that returned has nothing to resume.
		d.discardWorkflow()
	}
	return result, err
}

// discardWorkflow discards the workflow the delivery holds, if any.
func (d *delivery) discardWorkflow() {
	if d.workflow != nil {
		d.workflow.discard()
		d.workflow = nil
	}
}
