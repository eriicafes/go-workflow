package runtime

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/eriicafes/go-workflow/internal/nativecore"
	"github.com/eriicafes/go-workflow/worlds"
	native "github.com/eriicafes/workflow-sdk-native/go/core"
)

// instancePool holds the instances of the native core that one kind of
// work runs on: a Runtime's deliveries, or the process's call sessions.
// Each kind has a pool of its own, so a delivery that holds a place while a
// World write it makes runs a call session never waits on its own kind.
//
// Sessions share the instances, and their calls into one take turns. So a
// delivery that waits for its step's code costs what its session holds
// rather than an instance.
//
// The pool bounds a backlog by its places, one for each instance it keeps.
// A session starts on a place and gives it back once it waits: at once for
// steps, timers and pushed events, and after slowCallAfter for a World
// across a network, so sessions that compute hold others back and sessions
// that wait do not.
// The World's queue bounds how many deliveries wait. A session is fed a
// large message on a place of another kind, which it holds until it waits
// for steps, timers and pushed events or ends, since what it holds of
// the message stays in memory while it waits for its World.
//
// Instances are kept for reuse, unless their memory grew past
// largeInstanceBytes: wasm memory grows but never shrinks, so such an
// instance takes no more sessions and is closed after its last. So is one
// that trapped.
type instancePool struct {
	// size is how many instances the pool keeps.
	size int
	// starts holds the sessions that have not waited since they started.
	starts places
	// large holds the sessions that hold a large message.
	large places
	mu    sync.Mutex
	// open holds the instances that take new sessions.
	open []*sharedInstance
}

// newInstancePool returns a pool that keeps at most n instances, or
// defaultInstances when n is zero or less.
func newInstancePool(n int) *instancePool {
	if n <= 0 {
		n = defaultInstances()
	}
	return &instancePool{
		size:   n,
		starts: places{taken: make(chan struct{}, n)},
		large:  places{taken: make(chan struct{}, n)},
	}
}

// defaultInstances is how many instances a pool keeps by default: two per
// processor Go may run on, so that a call seldom waits for another's.
func defaultInstances() int {
	return 2 * runtime.GOMAXPROCS(0)
}

// sharedInstance is an instance of the native core and the sessions on it.
type sharedInstance struct {
	*native.Instance
	// sessions counts the sessions on the instance, guarded by its pool's
	// lock.
	sessions int
	// large counts the sessions on it that hold a large message, whose
	// calls take long.
	large atomic.Int32
	// memory is the size of the instance's memory after its last call.
	memory atomic.Uint32
	// failed reports that a call trapped, which leaves its session unusable.
	failed atomic.Bool
	// calls lets one call run at a time.
	calls sync.Mutex
	// trap is the trap that left the memory of every session in doubt,
	// guarded by calls.
	trap error
}

// spent reports that the instance takes no more sessions.
func (i *sharedInstance) spent() bool {
	return i.failed.Load() || i.memory.Load() > largeInstanceBytes
}

// pooled is one session's use of an instance taken from an instancePool.
type pooled struct {
	*sharedInstance
	// pool is the pool the instance was taken from.
	pool *instancePool
	// starting and holdsLarge report that the session holds one of the
	// pool's starts and large places. Steps' calls read them while the
	// delivery gives them back.
	starting, holdsLarge atomic.Bool
	// trapped reports that a call of the session trapped, guarded by the
	// instance's calls.
	trapped bool
}

// call makes a call of the session into the instance, once no other call
// runs. A call that panics leaves the instance's other sessions as they
// were. After any other trap, such as a stack that ran out, none is
// trusted, and their calls fail.
func (p *pooled) call(do func() ([]byte, error)) ([]byte, error) {
	p.calls.Lock()
	defer p.calls.Unlock()
	if p.trap != nil {
		return nil, fmt.Errorf("%w: another session's call trapped the native core: %w", worlds.ErrInternal, p.trap)
	}
	output, err := do()
	p.progressed()
	p.memory.Store(p.MemorySize())
	if err == nil {
		return output, nil
	}
	status, refused := errors.AsType[*native.StatusError](err)
	if refused && status.Status != native.StatusPanic {
		return nil, err
	}
	p.trapped = true
	p.failed.Store(true)
	if !refused {
		p.trap = err
	}
	return nil, err
}

// free frees the session with do, unless its memory is in doubt.
func (p *pooled) free(do func() error) {
	p.calls.Lock()
	defer p.calls.Unlock()
	if p.trapped || p.trap != nil {
		return
	}
	if err := do(); err != nil {
		p.failed.Store(true)
		p.trap = err
	}
}

// progressed records that the places the session holds progressed.
func (p *pooled) progressed() {
	if p.starting.Load() {
		p.pool.starts.progressed()
	}
	if p.holdsLarge.Load() {
		p.pool.large.progressed()
	}
}

// message returns the message encode encodes, to be fed to the session, once
// the session holds a place among the large if it is one. A message that
// waited is encoded again, so the time it tells is the time it is fed.
func (p *pooled) message(ctx context.Context, encode func() ([]byte, error)) ([]byte, error) {
	message, err := encode()
	if err != nil || len(message) <= largeMessageBytes || p.holdsLarge.Load() {
		return message, err
	}
	took, waited := p.pool.large.try(), false
	if !took {
		waited = true
		if took, err = p.pool.large.take(ctx); err != nil {
			return nil, err
		}
	}
	if took {
		p.holdsLarge.Store(true)
		p.large.Add(1)
	}
	if waited {
		return encode()
	}
	return message, nil
}

// letStart gives the session's place among the starts back, so another
// starts.
func (p *pooled) letStart() {
	if p.starting.Swap(false) {
		p.pool.starts.give()
	}
}

// letStartAfterSlowCall lets another session start once a World call made
// now is slow, unless stop is called before.
func (p *pooled) letStartAfterSlowCall() (stop func() bool) {
	return time.AfterFunc(slowCallAfter, p.letStart).Stop
}

// park gives the session's places back, while it waits for steps, timers
// and pushed events, and when it ends.
func (p *pooled) park() {
	p.letStart()
	if p.holdsLarge.Swap(false) {
		p.large.Add(-1)
		p.pool.large.give()
	}
}

// acquire waits for a place for a new session and returns the instance it
// runs on. It returns ctx's error once ctx is done.
func (p *instancePool) acquire(ctx context.Context) (*pooled, error) {
	took, err := p.starts.take(ctx)
	if err != nil {
		return nil, err
	}
	session := &pooled{pool: p}
	session.starting.Store(took)
	if session.sharedInstance, err = p.share(ctx); err != nil {
		session.park()
		return nil, err
	}
	return session, nil
}

// share returns an open instance for a new session: one without large
// sessions before others, then the one with the fewest sessions. It makes a
// new instance when that one has sessions and the pool keeps more, or has
// maxSessions.
func (p *instancePool) share(ctx context.Context) (*sharedInstance, error) {
	core, err := nativecore.Core(ctx)
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.open = slices.DeleteFunc(p.open, func(open *sharedInstance) bool { return open.sessions > 0 && open.spent() })
	var instance *sharedInstance
	var least [2]int
	for _, open := range p.open {
		load := [2]int{int(open.large.Load()), open.sessions}
		if open.sessions < maxSessions && (instance == nil || slices.Compare(load[:], least[:]) < 0) {
			instance, least = open, load
		}
	}
	if instance == nil || instance.sessions > 0 && len(p.open) < p.size {
		made, err := core.Instantiate(ctx)
		if err != nil {
			return nil, err
		}
		instance = &sharedInstance{Instance: made}
		p.open = append(p.open, instance)
	}
	instance.sessions++
	return instance, nil
}

// release ends a session's use of its instance.
func (p *instancePool) release(ctx context.Context, session *pooled) {
	instance := session.sharedInstance
	p.mu.Lock()
	instance.sessions--
	idle := instance.sessions == 0
	if instance.spent() || idle && len(p.open) > p.size {
		p.open = slices.DeleteFunc(p.open, func(open *sharedInstance) bool { return open == instance })
	}
	closes := idle && !slices.Contains(p.open, instance)
	p.mu.Unlock()
	if closes {
		instance.Close(ctx)
	}
	session.park()
}

// places bounds how many sessions do something at once. They progress
// while their holders make calls, take or give them back. A caller that
// waits while they make no progress for overflowAfter goes on without one,
// and the next waiting caller only after another overflowAfter without
// progress. They stall when every holder waits on something else, such as a
// workflow function that blocks on another run, and this lets that
// progress. While the holders are busy, waiting callers keep waiting
// however many they are.
type places struct {
	// taken holds a token for each place taken.
	taken chan struct{}
	// progress is when the places last progressed, or a caller went on
	// without one, in nanoseconds since the Unix epoch.
	progress atomic.Int64
}

// take waits for a place, and reports false when the caller goes on without
// one. It returns ctx's error once ctx is done.
func (p *places) take(ctx context.Context) (bool, error) {
	if p.try() {
		return true, nil
	}
	timer := time.NewTimer(overflowAfter)
	defer timer.Stop()
	for {
		select {
		case p.taken <- struct{}{}:
			p.progressed()
			return true, nil
		case <-timer.C:
			// One waiter goes on per stall: that is progress, which the
			// others then wait out again.
			last := p.progress.Load()
			if time.Since(time.Unix(0, last)) >= overflowAfter && p.progress.CompareAndSwap(last, time.Now().UnixNano()) {
				return false, nil
			}
			timer.Reset(max(overflowAfter-time.Since(time.Unix(0, p.progress.Load())), time.Millisecond))
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
}

// try takes a place if one is free.
func (p *places) try() bool {
	select {
	case p.taken <- struct{}{}:
		p.progressed()
		return true
	default:
		return false
	}
}

// give gives a place back.
func (p *places) give() {
	p.progressed()
	<-p.taken
}

// progressed records that the places progressed now.
func (p *places) progressed() {
	p.progress.Store(time.Now().UnixNano())
}

const (
	// overflowAfter is how long places make no progress before a waiting
	// caller goes on without one.
	overflowAfter = 50 * time.Millisecond
	// slowCallAfter is how long a session waits for its World before
	// another starts. Calls answer sooner when nothing but the process and
	// its database takes time, so a backlog there runs as many sessions as
	// the pool keeps instances.
	slowCallAfter = 10 * time.Millisecond
	// maxSessions is the most sessions an instance runs at once: a trap
	// that is not a panic fails them all.
	maxSessions = 64
	// largeMessageBytes is the largest message a session is fed without a
	// place among the large.
	largeMessageBytes = 64 << 10
	// largeInstanceBytes is the largest memory an instance keeps for reuse.
	// An instance starts at 1.25 MiB and grows to five to nine times the
	// payload bytes a delivery holds: a delivery of a thousand steps of small
	// payloads grows it to 3.3 MiB, of ten steps of 100 KiB to 5.3 MiB, and
	// of one step of 1 MiB to 9.2 MiB.
	largeInstanceBytes = 8 << 20
)
