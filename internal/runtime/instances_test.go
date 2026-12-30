package runtime

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// TestInstancePoolWaitsForAReleasedInstance checks a caller beyond the
// pool's maximum takes the instance released while it waits.
func TestInstancePoolWaitsForAReleasedInstance(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		pool := newInstancePool(1)
		held, err := pool.acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			time.Sleep(overflowAfter / 5)
			pool.release(ctx, held, true)
		}()
		next, err := pool.acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if next.overflow || next.Instance != held.Instance {
			t.Fatalf("the waiting caller got a new instance (overflow %t), want the released one", next.overflow)
		}
		pool.release(ctx, next, true)
	})
}

// TestInstancePoolOverflowsWhileItsInstancesAreHeld checks a caller that
// waits overflowAfter without a released instance runs on one of its own,
// which is closed on release rather than kept.
func TestInstancePoolOverflowsWhileItsInstancesAreHeld(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		pool := newInstancePool(1)
		held, err := pool.acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		began := time.Now()
		extra, err := pool.acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if waited := time.Since(began); !extra.overflow || waited < overflowAfter {
			t.Fatalf("overflow %t after %v, want an overflow instance after %v", extra.overflow, waited, overflowAfter)
		}
		pool.release(ctx, extra, true)
		if len(pool.idle) != 0 || len(pool.live) != 1 {
			t.Fatalf("%d idle and %d live instances after the overflow's release, want 0 and 1", len(pool.idle), len(pool.live))
		}
		pool.release(ctx, held, true)
		if len(pool.idle) != 1 {
			t.Fatalf("%d idle instances, want the released one", len(pool.idle))
		}
	})
}

// TestInstancePoolClosesALargeInstance checks an instance whose memory
// grew past largeInstanceBytes is closed on release, and one whose work
// failed too, freeing their places, while one whose memory stayed small is
// kept.
func TestInstancePoolClosesALargeInstance(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := newInstancePool(2)
	large, err := pool.acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	failed, err := pool.acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// The core refuses zeros as a RulesStart after its memory grew to
	// hold them.
	if _, _, err := large.StartCall(ctx, make([]byte, largeInstanceBytes)); err == nil {
		t.Fatal("the core decoded zeros as a RulesStart")
	}
	if size := large.MemorySize(); size <= largeInstanceBytes {
		t.Fatalf("memory of %d bytes, want more than %d", size, largeInstanceBytes)
	}
	pool.release(ctx, large, true)
	pool.release(ctx, failed, false)
	if len(pool.idle) != 0 || len(pool.live) != 0 {
		t.Fatalf("%d idle and %d live instances, want none", len(pool.idle), len(pool.live))
	}
	small, err := pool.acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := small.StartCall(ctx, make([]byte, largeInstanceBytes/4)); err == nil {
		t.Fatal("the core decoded zeros as a RulesStart")
	}
	pool.release(ctx, small, true)
	if len(pool.idle) != 1 {
		t.Fatalf("%d idle instances, want the small one", len(pool.idle))
	}
}

// TestInstancePoolStopsWaitingWithItsContext checks a waiting caller
// returns its context's error.
func TestInstancePoolStopsWaitingWithItsContext(t *testing.T) {
	t.Parallel()
	pool := newInstancePool(1)
	held, err := pool.acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer pool.release(context.Background(), held, true)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := pool.acquire(ctx); err != context.Canceled {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}

// TestInstancePoolKeepsABacklogWaiting checks callers beyond the pool's
// maximum wait for its instances while they are taken and released, even
// for longer than overflowAfter, rather than run on overflow instances. It
// runs on a fake clock, so a slow machine does not stall the pool.
func TestInstancePoolKeepsABacklogWaiting(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		pool := newInstancePool(1)
		callers := int(4 * overflowAfter / (10 * time.Millisecond))
		overflows := make(chan bool, callers)
		var wg sync.WaitGroup
		for range callers {
			wg.Go(func() {
				instance, err := pool.acquire(t.Context())
				if err != nil {
					t.Error(err)
					return
				}
				overflows <- instance.overflow
				time.Sleep(10 * time.Millisecond)
				pool.release(t.Context(), instance, true)
			})
		}
		wg.Wait()
		close(overflows)
		for overflow := range overflows {
			if overflow {
				t.Fatal("a caller of the backlog ran on an overflow instance")
			}
		}
	})
}
