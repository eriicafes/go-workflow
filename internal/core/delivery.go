package core

import (
	"context"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// delivery holds what a delivery's loop keeps beside the native core: the
// steps the core started, which run on their own goroutines, and, for a
// flow delivery waiting on them, the live feed that tells it another writer
// added to the run's log.
type delivery struct {
	runtime *Runtime
	runners worlds.RunnerSet
	session *session
	runID   worlds.RunID
	// flow is set for an orchestrator delivery, which watches the run's log
	// while its inline steps run.
	flow bool

	// known holds the events the core has seen, through its reads and its
	// writes; an event the feed brings that is not among them is another
	// writer's. knownSlot is the highest slot among them.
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
}

// awaitSteps starts the steps the core asks for and returns the core's
// answer: the steps that returned, or, before any returns, a wake at the
// core's until or once another writer added to the run's log, as the Workflow
// SDK's awaitInlineProgress waits.
func (d *delivery) awaitSteps(ctx, stepsCtx context.Context, await protocol.NextAwaitSteps) (protocol.HostInput, error) {
	for _, invocation := range await.Start {
		go func() {
			outcome := d.runtime.runStep(stepsCtx, d.runners, d.session, invocation)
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
// and tells the feed the delivery wrote.
func (d *delivery) observe(answers []protocol.HostInput) {
	wrote := false
	for _, answer := range answers {
		completed := answer.EffectCompleted
		if completed == nil || completed.Result.Ok == nil {
			continue
		}
		result := completed.Result.Ok
		switch {
		case result.Events != nil:
			d.know(result.Events.Data)
		case result.Event != nil:
			wrote = true
			d.know([]protocol.Event{result.Event.Event})
			d.know(result.Event.Events)
		case result.EventBatch != nil:
			wrote = true
			for _, item := range result.EventBatch.Results {
				if item.Ok != nil {
					d.know([]protocol.Event{item.Ok.Event})
					d.know(item.Ok.Events)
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
		id := worlds.EventID(event.EventID)
		d.known[id] = struct{}{}
		if slot, err := worlds.EventSlot(id); err == nil && slot > d.knownSlot {
			d.knownSlot = slot
		}
	}
}

// close stops the feed. A step a failed delivery leaves running is not
// waited for: its context is cancelled, and the session it would answer is
// freed.
func (d *delivery) close() {
	if d.feed != nil {
		d.feed.close()
	}
}
