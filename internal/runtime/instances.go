package runtime

import (
	"context"
	"runtime"
	"sync/atomic"
	"time"

	native "github.com/eriicafes/workflow-sdk-native/go/core"
)

// instancePool holds the instances of the native core that one kind of
// work runs on: a Runtime's deliveries, or the process's World rules
// decisions. Each kind has a pool of its own, so a delivery that holds an
// instance while its World write decides never waits on its own kind.
//
// At most max instances of a pool live at once, and a caller beyond them
// waits for one to be released. The pool progresses while its instances
// are called, taken or released. A caller that waits while the pool makes
// no progress for overflowAfter runs on an overflow instance of its own,
// closed after it, and the next waiting caller overflows only after
// another overflowAfter without progress. A pool stalls when every holder
// waits on something else, such as a step that waits for another run while
// its delivery holds an instance, and the overflow lets that progress.
// While the instances are busy, waiting callers keep waiting however many
// they are, so the pool bounds the memory of a backlog.
//
// Released instances are kept for reuse, unless a message larger than
// largeInstanceBytes crossed their memory's boundary while they were
// taken: wasm memory grows but never shrinks, so such an instance is
// closed instead.
type instancePool struct {
	// idle holds released instances for reuse.
	idle chan *native.Instance
	// live holds a token for each pooled instance, taken or idle.
	live chan struct{}
	// progress is when the pool last progressed, or an overflow instance
	// was taken, in nanoseconds since the Unix epoch.
	progress atomic.Int64
}

// newInstancePool returns a pool of at most n instances, or of
// defaultInstances when n is zero or less.
func newInstancePool(n int) *instancePool {
	if n <= 0 {
		n = defaultInstances()
	}
	return &instancePool{idle: make(chan *native.Instance, n), live: make(chan struct{}, n)}
}

// defaultInstances is how many instances a pool keeps by default: two per
// processor Go may run on, since a delivery or decision on an instance
// waits on its World as much as it computes.
func defaultInstances() int {
	return 2 * runtime.GOMAXPROCS(0)
}

// pooled is an instance of the native core taken from an instancePool.
type pooled struct {
	*native.Instance
	// pool is the pool the instance was taken from.
	pool *instancePool
	// overflow reports that the instance is beyond the pool's maximum and
	// is closed on release.
	overflow bool
	// largest is the size of the largest message that crossed into or out
	// of the instance's memory while it was taken.
	largest int
}

// add notes messages that crossed the instance's boundary, which is
// progress of its pool.
func (p *pooled) add(messages ...[]byte) {
	for _, message := range messages {
		p.largest = max(p.largest, len(message))
	}
	if !p.overflow {
		p.pool.progressed()
	}
}

// acquire returns an idle instance, a new one while the pool has room, or
// else the first one released while it waits, or an overflow instance once
// the pool has made no progress for overflowAfter. It returns ctx's error
// once ctx is done.
func (p *instancePool) acquire(ctx context.Context) (*pooled, error) {
	select {
	case instance := <-p.idle:
		return p.taken(instance), nil
	default:
	}
	select {
	case p.live <- struct{}{}:
		return p.instantiate(ctx, false)
	default:
	}
	timer := time.NewTimer(overflowAfter)
	defer timer.Stop()
	for {
		select {
		case instance := <-p.idle:
			return p.taken(instance), nil
		case p.live <- struct{}{}:
			return p.instantiate(ctx, false)
		case <-timer.C:
			// One waiter overflows per stall: taking the overflow is
			// progress, which the others then wait out again.
			last := p.progress.Load()
			if time.Since(time.Unix(0, last)) >= overflowAfter && p.progress.CompareAndSwap(last, time.Now().UnixNano()) {
				return p.instantiate(ctx, true)
			}
			timer.Reset(max(overflowAfter-time.Since(time.Unix(0, p.progress.Load())), time.Millisecond))
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// release returns instance to the pool when reusable reports it may decide
// or deliver again and its memory stayed small, and closes it otherwise.
func (p *instancePool) release(ctx context.Context, instance *pooled, reusable bool) {
	if instance.overflow {
		instance.Close(ctx)
		return
	}
	p.progressed()
	if !reusable || instance.largest > largeInstanceBytes {
		instance.Close(ctx)
		<-p.live
		return
	}
	instance.largest = 0
	// The pool's live tokens bound its instances, so idle has room.
	p.idle <- instance.Instance
}

// taken records that instance was taken from the pool.
func (p *instancePool) taken(instance *native.Instance) *pooled {
	p.progressed()
	return &pooled{Instance: instance, pool: p}
}

// progressed records that the pool progressed now.
func (p *instancePool) progressed() {
	p.progress.Store(time.Now().UnixNano())
}

// instantiate returns a new instance of the process's native core. It gives
// back the live token it took when the instance cannot be made.
func (p *instancePool) instantiate(ctx context.Context, overflow bool) (*pooled, error) {
	instance, err := newInstance(ctx)
	if err != nil {
		if !overflow {
			<-p.live
		}
		return nil, err
	}
	p.progressed()
	return &pooled{Instance: instance, pool: p, overflow: overflow}, nil
}

// newInstance returns a new instance of the process's native core.
func newInstance(ctx context.Context) (*native.Instance, error) {
	c, err := nativeCore(ctx)
	if err != nil {
		return nil, err
	}
	return c.Instantiate(ctx)
}

const (
	// overflowAfter is how long a pool makes no progress before a waiting
	// caller runs on an overflow instance.
	overflowAfter = 50 * time.Millisecond
	// largeInstanceBytes is the size of the largest message that may cross
	// an instance's boundary while it is taken for it to be kept for reuse.
	// The core holds a message while it works on it, so its memory grows
	// with the largest: an instance starts at 1.2 MiB, and one that
	// delivered ten steps of 100 KiB payloads grew to 6.7 MiB.
	largeInstanceBytes = 4 << 20
)

// rulesInstances holds the native core instances World rules decide on.
var rulesInstances = newInstancePool(0)
