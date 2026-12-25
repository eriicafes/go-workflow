package runtime

import (
	"context"
	"errors"
	"fmt"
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

// transact runs the Store transaction next opens, a write the core decides
// in the delivery, and returns the answer to its commit. It answers each of
// the core's reads in the transaction, and observes the events the
// transaction read and committed.
func (d *delivery) transact(ctx context.Context, store worlds.Store, next *protocol.Next) (protocol.StoreAnswer, error) {
	var sessionErr error
	var committed protocol.StoreCommit
	err := store.Transact(ctx, func(read worlds.StoreReader) (protocol.StoreCommit, error) {
		for {
			switch {
			case next.Read != nil:
				records, err := read(next.Read.Reads)
				if err != nil {
					return protocol.StoreCommit{}, err
				}
				for _, record := range records {
					if record.Events != nil {
						d.know(d.own(record.Events.Events))
					}
				}
				if sessionErr = d.answerStore(ctx, protocol.StoreAnswer{Records: &protocol.StoreAnswerRecords{Records: records}}, next); sessionErr != nil {
					return protocol.StoreCommit{}, sessionErr
				}
			case next.Commit != nil:
				committed = next.Commit.Commit
				return committed, nil
			default:
				sessionErr = errors.New("workflow: the core ended a Store transaction without its commit")
				return protocol.StoreCommit{}, sessionErr
			}
		}
	})
	if sessionErr != nil {
		return protocol.StoreAnswer{}, sessionErr
	}
	answer := storeAnswer(err)
	if answer.Committed != nil {
		d.observeCommit(ctx, committed)
	}
	return answer, nil
}

// answerStore answers a read of the core's Store transaction, and sets next
// to what the core asks next.
func (d *delivery) answerStore(ctx context.Context, answer protocol.StoreAnswer, next *protocol.Next) error {
	message, err := protocol.Marshal(protocol.HostMessage{Now: d.runtime.now(), Input: protocol.HostInput{Store: &protocol.HostInputStore{Answer: answer}}})
	if err != nil {
		return err
	}
	output, err := d.session.send(ctx, message)
	if err != nil {
		return err
	}
	*next = protocol.Next{}
	if err := protocol.Unmarshal(output, next); err != nil {
		return fmt.Errorf("workflow: decode the core's request: %w", err)
	}
	return nil
}

// observeCommit records what a committed write of the delivery appended:
// the events of its run, which tell the feed the delivery wrote, the run
// ends it reports, and the run a run_started started, which the delivery's
// span records.
func (d *delivery) observeCommit(ctx context.Context, commit protocol.StoreCommit) {
	own := d.own(commit.Events)
	d.know(own)
	if len(own) > 0 && d.feed != nil {
		d.feed.noteActivity()
	}
	started := false
	for _, event := range own {
		given := protocol.NewEvent{EventType: event.EventType, Data: event.Data}
		d.ends = appendRunEnd(d.ends, event.RunID, given)
		started = started || worlds.EventType(event.EventType) == worlds.EventTypeRunStarted
	}
	if !started {
		return
	}
	for _, write := range commit.Writes {
		if write.PutRun != nil && worlds.RunID(write.PutRun.Record.Run.RunID) == d.runID {
			traceRun(ctx, ToRun(write.PutRun.Record.Run))
		}
	}
}

// own returns the events of events that are of the delivery's run.
func (d *delivery) own(events []protocol.Event) []protocol.Event {
	var own []protocol.Event
	for _, event := range events {
		if worlds.RunID(event.RunID) == d.runID {
			own = append(own, event)
		}
	}
	return own
}
