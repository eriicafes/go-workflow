package runtime

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	"go.opentelemetry.io/otel/trace"
)

// delivery carries out the native core's turns for one delivery: it does
// what the core asks for and feeds the core the results.
type delivery struct {
	runtime   *Runtime
	functions worlds.Functions
	session   *session
	runID     worlds.RunID
	store     worlds.Store
	// stepsCtx bounds the steps the core starts: they run until they
	// return, unless the delivery fails first.
	stepsCtx context.Context
	// inbox holds the answers of the World calls, Store transaction, replays,
	// steps, timers and push.
	inbox inbox
	// transaction takes the core's next request of the open Store
	// transaction; it is nil when none is open. The core has one open at a
	// time.
	transaction chan storeRequest
	// working counts the World calls, the Store transaction and the replay in
	// flight.
	working sync.WaitGroup
	// calls is how many World calls have not answered, and replaying
	// whether the replay has not.
	calls     atomic.Int64
	replaying atomic.Bool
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
	// The calls the core no longer waits for, such as a read past its
	// deadline, end with the delivery.
	callsCtx, stopCalls := context.WithCancel(ctx)
	defer d.working.Wait()
	defer stopCalls()
	// reads ends the reads of the run's log the core may cancel.
	reads := make(map[protocol.ActionID]context.CancelFunc)
	defer func() {
		for _, cancel := range reads {
			cancel()
		}
	}()
	// awaitingRun holds the attempts that start once the run did.
	var awaitingRun []protocol.StepInvocation
	// ending holds the steps whose StepDone the last feed brought.
	var ending []protocol.StepID
	defer func() {
		d.open.Range(func(_, span any) bool {
			span.(trace.Span).End()
			return true
		})
	}()
	for {
		for len(queue) > 0 {
			action := queue[0]
			queue = queue[1:]
			switch {
			case action.Done != nil:
				return *action.Done, nil
			case action.WorldCall != nil:
				call := *action.WorldCall
				ctx := callsCtx
				if call.Call.EventsList != nil {
					ctx, reads[call.ID] = context.WithCancel(callsCtx)
				}
				d.call(ctx, call)
			case action.CancelCall != nil:
				if cancel, ok := reads[action.CancelCall.ID]; ok {
					cancel()
				}
			case action.Read != nil, action.Commit != nil:
				request, _ := storeRequestOf(action)
				if err := d.askStore(callsCtx, request); err != nil {
					return protocol.ActionDone{}, err
				}
			case action.Replay != nil:
				// The World calls in flight are answered while it replays.
				jobs := action.Replay.Jobs
				d.replaying.Store(true)
				d.working.Go(func() {
					result, err := d.replay(ctx, jobs)
					d.replaying.Store(false)
					if err != nil {
						d.inbox.fail(err)
						return
					}
					d.inbox.put(protocol.Answer{Replayed: &protocol.AnswerReplayed{Result: result}})
				})
			case action.StartStep != nil:
				// What step code writes to its run needs the run's
				// run_started, so its attempts wait for it.
				if action.StartStep.AwaitsRunStart {
					awaitingRun = append(awaitingRun, *action.StartStep)
					continue
				}
				d.startStep(*action.StartStep)
			case action.RunStarted != nil:
				for _, invocation := range awaitingRun {
					d.startStep(invocation)
				}
				awaitingRun = nil
			case action.StepAttributes != nil:
				if span, ok := d.open.Load(action.StepAttributes.StepID); ok {
					span.(trace.Span).SetAttributes(spanAttributes(action.StepAttributes.Attributes)...)
				}
			case action.Timer != nil:
				id := action.Timer.ID
				timer := time.AfterFunc(timeOf(action.Timer.At).Sub(d.runtime.clock()), func() {
					d.inbox.put(protocol.Answer{Fired: &protocol.AnswerFired{ID: id}})
				})
				d.stop = append(d.stop, func() { timer.Stop() })
			case action.Watch != nil:
				d.watch(ctx, *action.Watch)
			case action.Log != nil:
				for _, record := range action.Log.Records {
					logRecord(ctx, record)
				}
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
		if err := d.wait(ctx); err != nil {
			return protocol.ActionDone{}, err
		}
		answers, err := d.inbox.take()
		if err != nil {
			return protocol.ActionDone{}, err
		}
		if len(answers) == 0 {
			continue
		}
		for _, answer := range answers {
			if answer.StepDone != nil {
				ending = append(ending, answer.StepDone.StepID)
			}
			if answer.Store != nil && answer.Store.Answer.Records == nil {
				d.transaction = nil
			}
		}
		encode := func() ([]byte, error) { return d.encode(answers) }
		var message []byte
		if d.transaction != nil {
			// A large message waits for no place: a transaction is open.
			message, err = encode()
		} else {
			message, err = d.session.instance.message(ctx, encode)
		}
		if err != nil {
			return protocol.ActionDone{}, err
		}
		next, err := d.feed(ctx, message)
		if err != nil {
			return protocol.ActionDone{}, err
		}
		queue = next.Actions
	}
}

// wait waits for an answer or the delivery's failure. A delivery that
// waits only for steps, timers and pushed events lets others start
// meanwhile, and so does one whose call is slow, unless the World is a
// Store: its transactions compete for one database, which more deliveries at
// once would slow down.
func (d *delivery) wait(ctx context.Context) error {
	switch {
	case d.replaying.Load() || d.transaction != nil:
	case d.calls.Load() == 0:
		d.session.instance.park()
	case d.store == nil:
		defer d.session.instance.letStartAfterSlowCall()()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-d.inbox.signal:
		return nil
	}
}

// startStep runs an attempt of a step on a goroutine of its own and sends its
// outcome to the inbox.
func (d *delivery) startStep(invocation protocol.StepInvocation) {
	go func() {
		attempt := d.runtime.runStep(d.stepsCtx, d.functions.Steps, d.session, invocation)
		if attempt.span != nil {
			d.open.Store(invocation.StepID, attempt.span)
		}
		d.inbox.put(protocol.Answer{StepDone: &protocol.AnswerStepDone{
			StepID: invocation.StepID, Outcome: attempt.outcome, CodeStartedAt: attempt.codeStarted, WroteToRun: attempt.wroteToRun,
		}})
	}()
}

// encode returns the message that feeds the core answers.
func (d *delivery) encode(answers []protocol.Answer) ([]byte, error) {
	return protocol.Marshal(protocol.Feed{Now: d.runtime.now(), Answers: answers})
}

// feed feeds the core an encoded message and returns its next turn.
func (d *delivery) feed(ctx context.Context, message []byte) (protocol.Turn, error) {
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

// call makes a World call on a goroutine of its own and sends its answer to
// the inbox. A panic in the call ends the process rather than unwinding into
// the delivery's caller, which may recover it.
func (d *delivery) call(ctx context.Context, call protocol.ActionWorldCall) {
	d.calls.Add(1)
	d.working.Go(func() {
		result := d.once(call, func() protocol.ResultWorldResultOrWorldError {
			return d.failed.keep(callWorld(ctx, d.runtime.world, call.Call))
		})
		// Before its answer arrives, so the delivery that waits after it
		// sees that nothing else is on its way.
		d.calls.Add(-1)
		d.inbox.put(protocol.Answer{WorldResult: &protocol.AnswerWorldResult{ID: call.ID, Result: result}})
	})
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

// watch subscribes to the World's push of the run's events, when it has
// one, and feeds the core the events it pushes, without their data, and its
// failure.
func (d *delivery) watch(ctx context.Context, watch protocol.ActionWatch) {
	subscriber, ok := worlds.EventsFeed(d.runtime.world)
	if !ok {
		return
	}
	ctx, cancel := context.WithCancel(ctx)
	unsubscribe := subscriber.EventsSubscribe(ctx, worlds.RunID(watch.RunID), watch.AfterSlot, func(event worlds.Event) {
		d.inbox.put(protocol.Answer{Events: &protocol.AnswerEvents{Events: []protocol.PushedEvent{{
			EventID: protocol.EventID(event.EventID), EventType: string(event.EventType), CorrelationID: event.CorrelationID,
		}}}})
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

// askStore passes the core's request to the open Store transaction, or opens
// one with it on a goroutine of its own, which sends the records its reads
// find and the answer to its commit to the inbox. The delivery goes on
// meanwhile, so the core takes the steps that return while a write commits,
// and runs ahead of it. A panic in the Store ends the process, as one in a
// World call does.
func (d *delivery) askStore(ctx context.Context, request storeRequest) error {
	if d.store == nil {
		return fmt.Errorf("%w: native core read records of a World that is not a Store", worlds.ErrInternal)
	}
	if d.transaction != nil {
		d.transaction <- request
		return nil
	}
	requests := make(chan storeRequest, 1)
	d.transaction = requests
	send := func(answer protocol.StoreAnswer) {
		d.inbox.put(protocol.Answer{Store: &protocol.AnswerStore{Answer: answer}})
	}
	d.working.Go(func() {
		ended := false
		commit, err := transact(ctx, d.store, request, func(records []protocol.RulesRecord) (storeRequest, error) {
			send(protocol.StoreAnswer{Records: &protocol.StoreAnswerRecords{Records: records}})
			select {
			case request := <-requests:
				return request, nil
			case <-ctx.Done():
				ended = true
				return storeRequest{}, ctx.Err()
			}
		})
		if ended {
			// The delivery is over, and the core's request with it.
			return
		}
		result := storeAnswer(err)
		if result.Failed != nil {
			d.failed.add(result.Failed.Error, err)
		}
		if result.Committed != nil {
			d.observeCommit(ctx, commit)
		}
		send(result)
	})
	return nil
}

// storeRequestOf returns the request action makes of the Store. ok is false for
// any other action.
func storeRequestOf(action protocol.Action) (request storeRequest, ok bool) {
	switch {
	case action.Read != nil:
		return storeRequest{reads: action.Read.Reads}, true
	case action.Commit != nil:
		return storeRequest{commit: &action.Commit.Commit}, true
	}
	return storeRequest{}, false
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

// inbox holds the answers the World calls, Store transaction, replays, steps,
// timers and push send the delivery.
type inbox struct {
	mu      sync.Mutex
	answers []protocol.Answer
	// err is the delivery error a replay ended with.
	err error
	// signal is ready when answers or err are.
	signal chan struct{}
}

// put adds an answer.
func (i *inbox) put(answer protocol.Answer) {
	i.mu.Lock()
	i.answers = append(i.answers, answer)
	i.mu.Unlock()
	i.ready()
}

// fail ends the delivery with err.
func (i *inbox) fail(err error) {
	i.mu.Lock()
	i.err = err
	i.mu.Unlock()
	i.ready()
}

func (i *inbox) ready() {
	select {
	case i.signal <- struct{}{}:
	default:
	}
}

// take returns the answers held, or the error the delivery ends with.
func (i *inbox) take() ([]protocol.Answer, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	answers := i.answers
	i.answers = nil
	return answers, i.err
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
