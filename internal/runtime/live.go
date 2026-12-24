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
// running on a goroutine of its own, and its Execution. Between activations
// the goroutine is parked in Execution.Wait, waiting on the jobs of the
// next one.
type liveWorkflow struct {
	execution *Execution
	span      trace.Span
	// yields carries where the workflow stopped: parked, or returned.
	yields chan liveYield
	// resume carries the jobs of the next activation to a parked workflow.
	resume chan []protocol.Job
	// stop discards the workflow, and done is closed once its goroutine
	// returned.
	stop chan struct{}
	done chan struct{}
}

// liveYield is where a live workflow stopped, or the delivery error it
// ended with.
type liveYield struct {
	result protocol.WorkflowYield
	err    error
}

// startWorkflow calls function from its start, on a goroutine of its own,
// with the activation's jobs, which start with StartWorkflow, and returns
// the workflow once it first stops.
func startWorkflow(ctx context.Context, r *Runtime, s *session, function worlds.WorkflowFunction, jobs []protocol.Job) (*liveWorkflow, protocol.WorkflowYield, error) {
	start := jobs[0].StartWorkflow
	ctx, span := startWorkflowRunSpan(ctx, start.Run, len(jobs))
	l := &liveWorkflow{
		span:   span,
		yields: make(chan liveYield),
		resume: make(chan []protocol.Job),
		stop:   make(chan struct{}),
		done:   make(chan struct{}),
	}
	l.execution = newExecution(ctx, r.world, r.baseURL, start.Run, s, jobs)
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
	case l.yields <- yielded(output, err):
	case <-l.stop:
	}
}

// activate hands a parked workflow the jobs of an activation and returns
// where it stopped next.
func (l *liveWorkflow) activate(jobs []protocol.Job) (protocol.WorkflowYield, error) {
	select {
	case l.resume <- jobs:
	case <-l.done:
		return protocol.WorkflowYield{}, errors.New("workflow: the core resumed a workflow that returned")
	}
	return l.wait()
}

// wait returns where the workflow stopped.
func (l *liveWorkflow) wait() (protocol.WorkflowYield, error) {
	yield := <-l.yields
	return yield.result, yield.err
}

// park reports the workflow blocked and waits for the next activation's
// jobs. It returns false once the workflow is discarded.
func (l *liveWorkflow) park() ([]protocol.Job, bool) {
	select {
	case l.yields <- liveYield{result: protocol.WorkflowYield{Blocked: &protocol.WorkflowYieldBlocked{}}}:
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

// yielded returns how the workflow function returned as a yield: blocked
// on jobs it has not received, stopped by a divergence, completed or
// failed, or ended by the delivery's own error.
func yielded(output []byte, err error) liveYield {
	var delivery deliveryError
	switch {
	case errors.Is(err, errReplaySuspended):
		return liveYield{result: protocol.WorkflowYield{Blocked: &protocol.WorkflowYieldBlocked{}}}
	case errors.Is(err, errReplayStopped):
		return liveYield{result: protocol.WorkflowYield{Stopped: &protocol.WorkflowYieldStopped{}}}
	case errors.As(err, &delivery):
		return liveYield{err: delivery.cause}
	case err != nil:
		return liveYield{result: protocol.WorkflowYield{Failed: &protocol.WorkflowYieldFailed{Error: EncodeError(err)}}}
	}
	return liveYield{result: protocol.WorkflowYield{Completed: &protocol.WorkflowYieldCompleted{Output: output}}}
}

// activate runs the run's workflow on an activation's jobs and returns where
// it stopped. An activation that starts with StartWorkflow discards the
// workflow the delivery holds and calls the workflow function from its
// start; any other resumes the workflow the delivery holds. The delivery
// keeps a workflow that stopped blocked for its next activation.
func (d *delivery) activate(ctx context.Context, workflows map[string]worlds.WorkflowFunction, activation protocol.Activation) (protocol.WorkflowYield, error) {
	jobs := activation.Jobs
	var result protocol.WorkflowYield
	var err error
	if len(jobs) > 0 && jobs[0].StartWorkflow != nil {
		d.discardWorkflow()
		run := jobs[0].StartWorkflow.Run
		function, ok := workflows[run.WorkflowName]
		if !ok {
			return protocol.WorkflowYield{}, fmt.Errorf("workflow: the core activated workflow %q, which is not registered", run.WorkflowName)
		}
		d.workflow, result, err = startWorkflow(ctx, d.runtime, d.session, function, jobs)
	} else {
		if d.workflow == nil {
			return protocol.WorkflowYield{}, errors.New("workflow: the core resumed a workflow the delivery does not hold")
		}
		result, err = d.workflow.activate(jobs)
	}
	if err != nil || result.Blocked == nil {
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
