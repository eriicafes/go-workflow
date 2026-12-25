package runtime

import (
	"context"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// delivery holds what a delivery's loop keeps beside the native core: the
// steps the core started and, for a flow delivery, the live feed of the run's
// log.
type delivery struct {
	runtime       *Runtime
	stepFunctions map[string]worlds.StepFunction
	session       *session
	runID         worlds.RunID
	// flow is set for an orchestrator delivery, which watches the run's log
	// while its inline steps run.
	flow bool
	// ends are the run_completed and run_failed events the delivery wrote.
	ends []RunEnd

	// known holds the events the core has: those the delivery wrote, read
	// from the log, or had reported by a write. An event the feed brings
	// that is not among them is another writer's. knownSlot is the highest
	// slot it knows every slot up to, where the feed starts: a write
	// answered without its skipped slots leaves a gap below it that may
	// hold another writer's event.
	known     map[worlds.EventID]struct{}
	knownSlot uint64
	feed      *liveFeed
	// grew is set when the feed brought another writer's event the core has
	// not been told of.
	grew bool

	steps struct {
		mu     sync.Mutex
		done   []protocol.StepCompletion
		signal chan struct{}
	}

	// workflow is the workflow the delivery holds between activations.
	workflow *liveWorkflow
}

// awaitSteps starts the steps the core asks for and returns once a step
// returns, the core's until passes, or another writer adds to the run's log,
// as the Workflow SDK's awaitInlineProgress waits.
func (d *delivery) awaitSteps(ctx, stepsCtx context.Context, await protocol.NextAwaitSteps) (protocol.HostInput, error) {
	for _, invocation := range await.Start {
		go func() {
			outcome := d.runtime.runStep(stepsCtx, d.stepFunctions, d.session, invocation)
			d.steps.mu.Lock()
			d.steps.done = append(d.steps.done, protocol.StepCompletion{StepID: invocation.StepID, Outcome: outcome})
			d.steps.mu.Unlock()
			select {
			case d.steps.signal <- struct{}{}:
			default:
			}
		}()
	}
	if d.flow && d.feed == nil {
		d.feed = newLiveFeed(ctx, d.runtime.world, d.runID, d.knownSlot)
	}
	var timer <-chan time.Time
	if await.Until != nil {
		t := time.NewTimer(max(0, timeOf(*await.Until).Sub(d.runtime.Now())))
		defer t.Stop()
		timer = t.C
	}
	var feedSignal <-chan struct{}
	if d.feed != nil {
		feedSignal = d.feed.signal
	}
	for {
		d.steps.mu.Lock()
		done := d.steps.done
		d.steps.done = nil
		d.steps.mu.Unlock()
		if len(done) > 0 {
			return protocol.HostInput{StepsCompleted: &protocol.HostInputStepsCompleted{Completed: done}}, nil
		}
		if d.grew {
			d.grew = false
			return protocol.HostInput{Woke: &protocol.HostInputWoke{LogGrew: true}}, nil
		}
		select {
		case <-ctx.Done():
			return protocol.HostInput{}, ctx.Err()
		case <-d.steps.signal:
		case <-feedSignal:
			for _, event := range d.feed.take() {
				if _, ok := d.known[event.EventID]; !ok {
					d.grew = true
				}
			}
		case <-timer:
			return protocol.HostInput{Woke: &protocol.HostInputWoke{}}, nil
		}
	}
}

// observe records the events the core learns from its World calls' results,
// and tells the feed the delivery wrote. The core replays for the other
// writers' events a write reports from the slots it skipped, so the feed
// needn't wake it for them.
func (d *delivery) observe(answers []protocol.EffectCompletion) {
	wrote := false
	for _, completed := range answers {
		if completed.Result.Ok == nil {
			continue
		}
		result := completed.Result.Ok
		switch {
		case result.Events != nil:
			d.know(result.Events.Data)
		case result.Event != nil:
			wrote = true
			d.knowAppended(result.Event)
		case result.EventBatch != nil:
			wrote = true
			for _, item := range result.EventBatch.Results {
				if item.Ok != nil {
					d.knowAppended(item.Ok)
				}
			}
			d.know(result.EventBatch.Events)
		}
	}
	if wrote && d.feed != nil {
		d.feed.noteActivity()
	}
}

func (d *delivery) know(events []protocol.Event) {
	for _, event := range events {
		d.known[worlds.EventID(event.EventID)] = struct{}{}
	}
	for {
		if _, ok := d.known[worlds.EventIDForSlot(d.knownSlot+1)]; !ok {
			return
		}
		d.knownSlot++
	}
}

// knowAppended records the events a write's result reports: the one it
// appended, when it appended one, and those of the slots it skipped.
func (d *delivery) knowAppended(result *protocol.EventResult) {
	if result.Event != nil {
		d.know([]protocol.Event{*result.Event})
	}
	d.know(result.Events)
}

// close stops the feed. It does not wait for steps still running.
func (d *delivery) close() {
	d.discardWorkflow()
	if d.feed != nil {
		d.feed.close()
	}
}
