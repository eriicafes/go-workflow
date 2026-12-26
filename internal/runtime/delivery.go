package runtime

import (
	"bytes"
	"context"
	"fmt"
	"runtime/debug"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	"go.opentelemetry.io/otel/trace"
)

// delivery carries out the native core's turns for one delivery: it makes
// the World calls and Store transactions, replays the workflow, starts the
// steps, arms the timers and subscribes to the push of the run's events the
// core asks for, and feeds the core what each returns.
type delivery struct {
	runtime   *Runtime
	functions worlds.Functions
	session   *session
	runID     worlds.RunID
	store     worlds.Store
	// stepsCtx bounds the steps the core starts: they run until they
	// return, unless the delivery fails first.
	stepsCtx context.Context
	// inbox holds the answers of the steps, timers and push.
	inbox inbox
	// stop ends the timers and push once the delivery ends.
	stop []func()
	// workflow is the workflow the delivery holds between replays.
	workflow *liveWorkflow
	// open holds the spans of the steps that returned, open until the
	// turn that answers their StepDone sets the attributes the core
	// reports for them.
	open sync.Map
	// failed holds the errors of the delivery's failed World calls and
	// Store transactions, so a delivery the core retries for one returns
	// the error the World returned.
	failed *failedCalls
}

// run carries out turns until the core is done with the delivery.
func (d *delivery) run(ctx context.Context, turn protocol.Turn) (protocol.ActionDone, error) {
	queue := turn.Actions
	var answers []protocol.Answer
	// ending holds the steps whose StepDone the last feed brought.
	var ending []protocol.StepID
	defer func() {
		d.open.Range(func(_, span any) bool {
			span.(trace.Span).End()
			return true
		})
	}()
	for {
		var calls []protocol.ActionWorldCall
		for len(queue) > 0 {
			action := queue[0]
			queue = queue[1:]
			switch {
			case action.Done != nil:
				return *action.Done, nil
			case action.WorldCall != nil:
				calls = append(calls, *action.WorldCall)
			case action.Read != nil, action.Commit != nil:
				answer, rest, err := d.transact(ctx, action)
				if err != nil {
					return protocol.ActionDone{}, err
				}
				answers = append(answers, answer)
				queue = append(queue, rest...)
			case action.Replay != nil:
				result, err := d.replay(ctx, action.Replay.Jobs)
				if err != nil {
					return protocol.ActionDone{}, err
				}
				answers = append(answers, protocol.Answer{Replayed: &protocol.AnswerReplayed{Result: result}})
			case action.StartStep != nil:
				invocation := *action.StartStep
				go func() {
					outcome, codeStarted, span := d.runtime.runStep(d.stepsCtx, d.functions.Steps, d.session, invocation)
					if span != nil {
						d.open.Store(invocation.StepID, span)
					}
					d.inbox.put(protocol.Answer{StepDone: &protocol.AnswerStepDone{StepID: invocation.StepID, Outcome: outcome, CodeStartedAt: codeStarted}})
				}()
			case action.StepAttributes != nil:
				if span, ok := d.open.Load(action.StepAttributes.StepID); ok {
					span.(trace.Span).SetAttributes(resumeAttributes(action.StepAttributes.Attributes)...)
				}
			case action.Timer != nil:
				id := action.Timer.ID
				timer := time.AfterFunc(timeOf(action.Timer.At).Sub(d.runtime.clock()), func() {
					d.inbox.put(protocol.Answer{Fired: &protocol.AnswerFired{ID: id}})
				})
				d.stop = append(d.stop, func() { timer.Stop() })
			case action.Watch != nil:
				d.watch(ctx, *action.Watch)
			default:
				return protocol.ActionDone{}, fmt.Errorf("%w: unknown native core action", worlds.ErrInternal)
			}
		}
		for _, stepID := range ending {
			if span, ok := d.open.LoadAndDelete(stepID); ok {
				span.(trace.Span).End()
			}
		}
		ending = ending[:0]
		answers = append(answers, d.calls(ctx, calls)...)
		if len(answers) == 0 {
			select {
			case <-ctx.Done():
				return protocol.ActionDone{}, ctx.Err()
			case <-d.inbox.signal:
			}
		}
		answers = append(answers, d.inbox.take()...)
		if len(answers) == 0 {
			continue
		}
		for _, answer := range answers {
			if answer.StepDone != nil {
				ending = append(ending, answer.StepDone.StepID)
			}
		}
		next, err := d.feed(ctx, answers)
		if err != nil {
			return protocol.ActionDone{}, err
		}
		queue, answers = next.Actions, nil
	}
}

// feed feeds the core answers and returns its next turn.
func (d *delivery) feed(ctx context.Context, answers []protocol.Answer) (protocol.Turn, error) {
	message, err := protocol.Marshal(protocol.Feed{Now: d.runtime.now(), Answers: answers})
	if err != nil {
		return protocol.Turn{}, err
	}
	output, err := d.session.feed(ctx, message)
	if err != nil {
		return protocol.Turn{}, err
	}
	var turn protocol.Turn
	if err := protocol.Unmarshal(output, &turn); err != nil {
		return protocol.Turn{}, fmt.Errorf("%w: decode native core output: %w", worlds.ErrInternal, err)
	}
	return turn, nil
}

// calls makes a turn's World calls at once and returns their answers. A
// lone call runs on the delivery's goroutine.
func (d *delivery) calls(ctx context.Context, calls []protocol.ActionWorldCall) []protocol.Answer {
	results := make([]protocol.ResultWorldResultOrWorldError, len(calls))
	switch len(calls) {
	case 0:
		return nil
	case 1:
		results[0] = d.once(calls[0], func() protocol.ResultWorldResultOrWorldError { return d.failed.keep(d.inlineCall(ctx, calls[0].Call)) })
	default:
		var wg sync.WaitGroup
		for i, call := range calls {
			wg.Go(func() {
				results[i] = d.once(call, func() protocol.ResultWorldResultOrWorldError {
					return d.failed.keep(callWorld(ctx, d.runtime.world, call.Call))
				})
			})
		}
		wg.Wait()
	}
	answers := make([]protocol.Answer, len(calls))
	for i, call := range calls {
		answers[i] = protocol.Answer{WorldResult: &protocol.AnswerWorldResult{ID: call.ID, Result: results[i]}}
	}
	return answers
}

// once makes a call the core keys with once at most once in the process:
// a repeat of a call it made is answered with what a queue answers without
// a message, and a key whose call failed is forgotten.
func (d *delivery) once(call protocol.ActionWorldCall, do func() protocol.ResultWorldResultOrWorldError) protocol.ResultWorldResultOrWorldError {
	if call.Once == nil {
		return do()
	}
	key := *call.Once
	if !sentOnce.add(key) {
		return protocol.ResultWorldResultOrWorldError{Ok: &protocol.WorldResult{Queued: &protocol.QueueResult{}}}
	}
	result := do()
	if result.Err != nil {
		sentOnce.remove(key)
	}
	return result
}

// sentOnce holds the keys of the calls the process made once.
var sentOnce = onceKeys{max: 10_000}

// onceKeys remembers the newest keys, up to max.
type onceKeys struct {
	mu    sync.Mutex
	max   int
	keys  map[string]struct{}
	order []string
}

// add records key and reports whether it was new.
func (k *onceKeys) add(key string) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	if _, ok := k.keys[key]; ok {
		return false
	}
	if k.keys == nil {
		k.keys = make(map[string]struct{})
	}
	k.keys[key] = struct{}{}
	k.order = append(k.order, key)
	for len(k.order) > k.max {
		delete(k.keys, k.order[0])
		k.order = k.order[1:]
	}
	return true
}

// remove forgets key.
func (k *onceKeys) remove(key string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	delete(k.keys, key)
}

// inlineCall makes one World call on the calling goroutine. A panic in the
// call ends the process, as it does in a call on a goroutine of its own,
// rather than unwinding into the delivery's caller, which may recover it:
// the panic is raised again on a new goroutine with the call's stack.
func (d *delivery) inlineCall(ctx context.Context, call protocol.WorldCall) (protocol.ResultWorldResultOrWorldError, error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			stack := debug.Stack()
			go func() { panic(fmt.Sprintf("%v\n\n%s", recovered, stack)) }()
			select {}
		}
	}()
	return callWorld(ctx, d.runtime.world, call)
}

// watch subscribes to the World's push of the run's events, when it has
// one, and feeds the core the IDs of the events it pushes and its failure.
func (d *delivery) watch(ctx context.Context, watch protocol.ActionWatch) {
	subscriber, ok := worlds.EventsFeed(d.runtime.world)
	if !ok {
		return
	}
	ctx, cancel := context.WithCancel(ctx)
	unsubscribe := subscriber.EventsSubscribe(ctx, worlds.RunID(watch.RunID), watch.AfterSlot, func(event worlds.Event) {
		d.inbox.put(protocol.Answer{Events: &protocol.AnswerEvents{EventIDs: []protocol.EventID{protocol.EventID(event.EventID)}}})
	}, func(error) {
		d.inbox.put(protocol.Answer{Watched: &protocol.AnswerWatched{Live: false}})
	})
	d.stop = append(d.stop, func() {
		cancel()
		unsubscribe()
	})
}

// close stops the timers, the push and the workflow. It does not wait for
// steps still running.
func (d *delivery) close() {
	for _, stop := range d.stop {
		stop()
	}
	d.discardWorkflow()
}

// transact runs the Store transaction action opens, a write the core
// decides in the delivery, and returns the answer to its commit with the
// actions of the turns the core returned for its reads other than the
// transaction's own.
func (d *delivery) transact(ctx context.Context, action protocol.Action) (protocol.Answer, []protocol.Action, error) {
	if d.store == nil {
		return protocol.Answer{}, nil, fmt.Errorf("%w: native core read records of a World that is not a Store", worlds.ErrInternal)
	}
	var sessionErr error
	var committed protocol.StoreCommit
	var rest []protocol.Action
	err := d.store.Transact(ctx, func(read worlds.StoreReader) (protocol.StoreCommit, error) {
		for {
			switch {
			case action.Read != nil:
				records, err := read(action.Read.Reads)
				if err != nil {
					return protocol.StoreCommit{}, err
				}
				answer := protocol.StoreAnswer{Records: &protocol.StoreAnswerRecords{Records: records}}
				turn, err := d.feed(ctx, []protocol.Answer{{Store: &protocol.AnswerStore{Answer: answer}}})
				if err != nil {
					sessionErr = err
					return protocol.StoreCommit{}, err
				}
				action = protocol.Action{}
				for _, next := range turn.Actions {
					if (next.Read != nil || next.Commit != nil) && action.Read == nil && action.Commit == nil {
						action = next
					} else {
						rest = append(rest, next)
					}
				}
			case action.Commit != nil:
				committed = action.Commit.Commit
				return committed, nil
			default:
				sessionErr = fmt.Errorf("%w: Store transaction ended without a commit", worlds.ErrInternal)
				return protocol.StoreCommit{}, sessionErr
			}
		}
	})
	if sessionErr != nil {
		return protocol.Answer{}, nil, sessionErr
	}
	answer := storeAnswer(err)
	if answer.Failed != nil {
		d.failed.add(answer.Failed.Error, err)
	}
	if answer.Committed != nil {
		d.observeCommit(ctx, committed)
	}
	return protocol.Answer{Store: &protocol.AnswerStore{Answer: answer}}, rest, nil
}

// observeCommit records the run a committed run_started of the delivery
// started, which the delivery's span records.
func (d *delivery) observeCommit(ctx context.Context, commit protocol.StoreCommit) {
	started := false
	for _, event := range commit.Events {
		if worlds.RunID(event.RunID) != d.runID {
			continue
		}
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

// inbox holds the answers the steps, timers and push send the delivery.
type inbox struct {
	mu      sync.Mutex
	answers []protocol.Answer
	// signal is ready when answers are.
	signal chan struct{}
}

// put adds an answer.
func (i *inbox) put(answer protocol.Answer) {
	i.mu.Lock()
	i.answers = append(i.answers, answer)
	i.mu.Unlock()
	select {
	case i.signal <- struct{}{}:
	default:
	}
}

// take returns the answers held.
func (i *inbox) take() []protocol.Answer {
	i.mu.Lock()
	defer i.mu.Unlock()
	answers := i.answers
	i.answers = nil
	return answers
}

// failedCalls holds the errors World calls and Store transactions failed
// with, by the protocol's form of each.
type failedCalls struct {
	mu     sync.Mutex
	failed []failedCall
}

// failedCall is the error a World call or Store transaction failed with.
type failedCall struct {
	// failure is the encoded protocol form of err the core was given.
	failure []byte
	err     error
}

// keep records the error of a failed call and returns its result.
func (f *failedCalls) keep(result protocol.ResultWorldResultOrWorldError, err error) protocol.ResultWorldResultOrWorldError {
	if result.Err != nil && err != nil {
		f.add(*result.Err, err)
	}
	return result
}

// add records err, which the core was given as failure.
func (f *failedCalls) add(failure protocol.WorldError, err error) {
	encoded, encodeErr := protocol.Marshal(failure)
	if encodeErr != nil {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failed = append(f.failed, failedCall{failure: encoded, err: err})
}

// errorOf returns the error the World returned that the core gave back as
// failure, the latest when several match, or nil when none does.
func (f *failedCalls) errorOf(failure protocol.WorldError) error {
	encoded, err := protocol.Marshal(failure)
	if err != nil {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := len(f.failed) - 1; i >= 0; i-- {
		if bytes.Equal(f.failed[i].failure, encoded) {
			return f.failed[i].err
		}
	}
	return nil
}
