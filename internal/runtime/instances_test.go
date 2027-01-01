package runtime

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	native "github.com/eriicafes/workflow-sdk-native/go/core"
)

// TestInstancePoolWaitsForAPlace checks a caller beyond the pool's places
// starts once a session ends while it waits, on the same instance.
func TestInstancePoolWaitsForAPlace(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		pool := newInstancePool(1)
		held := acquire(t, pool)
		go func() {
			time.Sleep(overflowAfter / 5)
			pool.release(ctx, held)
		}()
		next := acquire(t, pool)
		if !next.starting.Load() || next.sharedInstance != held.sharedInstance {
			t.Fatalf("the waiting caller holds a place: %t, want one and the released instance", next.starting.Load())
		}
		pool.release(ctx, next)
	})
}

// TestInstancePoolGoesOnWhileItsPlacesAreHeld checks a caller that waits
// overflowAfter without progress starts without a place.
func TestInstancePoolGoesOnWhileItsPlacesAreHeld(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		pool := newInstancePool(1)
		held := acquire(t, pool)
		began := time.Now()
		extra := acquire(t, pool)
		if waited := time.Since(began); extra.starting.Load() || waited < overflowAfter {
			t.Fatalf("place %t after %v, want none after %v", extra.starting.Load(), waited, overflowAfter)
		}
		pool.release(ctx, extra)
		if len(pool.starts.taken) != 1 {
			t.Fatalf("%d places taken after the extra session ended, want the held one", len(pool.starts.taken))
		}
		pool.release(ctx, held)
		if len(pool.starts.taken) != 0 || len(pool.open) != 1 {
			t.Fatalf("%d places taken and %d instances kept, want 0 and 1", len(pool.starts.taken), len(pool.open))
		}
	})
}

// TestInstancePoolStartsOthersWhileSessionsWait checks sessions that wait
// for steps hold no other session back, and share the pool's instances up to
// maxSessions on each.
func TestInstancePoolStartsOthersWhileSessionsWait(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		pool := newInstancePool(2)
		began := time.Now()
		var sessions []*pooled
		for range 2*maxSessions + 1 {
			session := acquire(t, pool)
			session.park()
			sessions = append(sessions, session)
		}
		if waited := time.Since(began); waited != 0 {
			t.Fatalf("the sessions waited %v, want none", waited)
		}
		if len(pool.open) != 3 {
			t.Fatalf("%d instances for %d sessions, want 3", len(pool.open), len(sessions))
		}
		for _, session := range sessions {
			pool.release(ctx, session)
		}
		if len(pool.open) != 2 || len(pool.starts.taken) != 0 {
			t.Fatalf("%d instances kept and %d places taken, want 2 and 0", len(pool.open), len(pool.starts.taken))
		}
	})
}

// TestInstancePoolStartsAnotherAfterASlowCall checks a session whose World
// call is slow lets another start after slowCallAfter, and one whose call
// answers before keeps its place.
func TestInstancePoolStartsAnotherAfterASlowCall(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		pool := newInstancePool(1)
		held := acquire(t, pool)
		stop := held.letStartAfterSlowCall()
		time.Sleep(slowCallAfter / 2)
		stop()
		time.Sleep(slowCallAfter)
		if !held.starting.Load() {
			t.Fatal("a session gave its place back though its call answered in time")
		}
		began := time.Now()
		defer held.letStartAfterSlowCall()()
		next := acquire(t, pool)
		if waited := time.Since(began); waited != slowCallAfter || !next.starting.Load() {
			t.Fatalf("the next session started after %v with a place: %t, want one after %v", waited, next.starting.Load(), slowCallAfter)
		}
		pool.release(ctx, next)
		pool.release(ctx, held)
	})
}

// TestInstancePoolBoundsLargeMessages checks a large message waits for a
// place among the large, though its session holds none among the starts, and
// is encoded again after the wait, while a small one goes on.
func TestInstancePoolBoundsLargeMessages(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		pool := newInstancePool(1)
		first := acquire(t, pool)
		first.letStart()
		second := acquire(t, pool)
		encoded := 0
		encode := func(size int) func() ([]byte, error) {
			return func() ([]byte, error) {
				encoded++
				return make([]byte, size), nil
			}
		}
		send := func(session *pooled, size int) {
			if message, err := session.message(ctx, encode(size)); err != nil || len(message) != size {
				t.Fatalf("message of %d bytes, err = %v, want %d bytes", len(message), err, size)
			}
		}
		send(first, largeMessageBytes+1)
		send(first, largeMessageBytes+1)
		send(second, largeMessageBytes)
		if encoded != 3 {
			t.Fatalf("encoded %d messages, want each of 3 once", encoded)
		}
		began := time.Now()
		go func() {
			time.Sleep(overflowAfter / 5)
			first.park()
		}()
		send(second, largeMessageBytes+1)
		if waited := time.Since(began); waited != overflowAfter/5 || encoded != 5 {
			t.Fatalf("the large message waited %v and was encoded %d times, want %v and twice", waited, encoded-3, overflowAfter/5)
		}
		pool.release(ctx, first)
		pool.release(ctx, second)
		if len(pool.large.taken) != 0 {
			t.Fatalf("%d large places taken after the sessions ended", len(pool.large.taken))
		}
	})
}

// TestInstancePoolClosesALargeInstance checks an instance whose memory
// grew past largeInstanceBytes takes no more sessions and is closed after
// its last, while one whose memory stayed small is kept.
func TestInstancePoolClosesALargeInstance(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := newInstancePool(1)
	large := acquire(t, pool)
	large.park()
	neighbor := acquire(t, pool)
	neighbor.park()
	if neighbor.sharedInstance != large.sharedInstance {
		t.Fatal("two sessions of a pool of one instance did not share it")
	}
	// The core refuses zeros as a CallStart after its memory grew to hold
	// them.
	refuse := func(session *pooled, size int) {
		if _, err := session.call(func() ([]byte, error) {
			_, output, err := session.StartCall(ctx, make([]byte, size))
			return output, err
		}); err == nil {
			t.Fatal("the core decoded zeros as a CallStart")
		}
	}
	refuse(large, largeInstanceBytes)
	if size := large.MemorySize(); size <= largeInstanceBytes {
		t.Fatalf("memory of %d bytes, want more than %d", size, largeInstanceBytes)
	}
	small := acquire(t, pool)
	if small.sharedInstance == large.sharedInstance {
		t.Fatal("a large instance took another session")
	}
	pool.release(ctx, large)
	if _, err := neighbor.ProtocolVersion(ctx); err != nil {
		t.Fatalf("the instance was closed under its other session: %v", err)
	}
	pool.release(ctx, neighbor)
	if _, err := neighbor.ProtocolVersion(ctx); err == nil {
		t.Fatal("the large instance was not closed after its last session")
	}
	refuse(small, largeInstanceBytes/4)
	pool.release(ctx, small)
	if len(pool.open) != 1 || pool.open[0] != small.sharedInstance {
		t.Fatalf("%d instances kept, want the small one", len(pool.open))
	}
}

// TestInstancePoolRetiresATrappedInstance checks a panic fails only its
// own session and another trap every session of the instance, and that
// neither instance takes more sessions.
func TestInstancePoolRetiresATrappedInstance(t *testing.T) {
	t.Parallel()
	works := func() ([]byte, error) { return []byte("output"), nil }
	for _, test := range []struct {
		name          string
		trap          error
		neighborFails bool
	}{
		{"panic", &native.StatusError{Status: native.StatusPanic, Message: "boom"}, false},
		{"trap", errors.New("stack overflow"), true},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			pool := newInstancePool(1)
			trapped := acquire(t, pool)
			trapped.park()
			neighbor := acquire(t, pool)
			if _, err := trapped.call(func() ([]byte, error) { return nil, test.trap }); err != test.trap {
				t.Fatalf("err = %v, want the trap", err)
			}
			trapped.free(func() error { t.Error("freed the session that trapped"); return nil })
			_, err := neighbor.call(works)
			if (err != nil) != test.neighborFails || err != nil && !errors.Is(err, worlds.ErrInternal) {
				t.Fatalf("the other session's call: err = %v, want a failure %t", err, test.neighborFails)
			}
			freed := false
			neighbor.free(func() error { freed = true; return nil })
			if freed == test.neighborFails {
				t.Fatalf("the other session was freed: %t", freed)
			}
			pool.release(ctx, trapped)
			pool.release(ctx, neighbor)
			next := acquire(t, pool)
			defer pool.release(ctx, next)
			if next.sharedInstance == trapped.sharedInstance {
				t.Fatal("a trapped instance took another session")
			}
			if _, err := next.call(works); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestInstancePoolStopsWaitingWithItsContext checks a waiting caller
// returns its context's error.
func TestInstancePoolStopsWaitingWithItsContext(t *testing.T) {
	t.Parallel()
	pool := newInstancePool(1)
	held := acquire(t, pool)
	defer pool.release(context.Background(), held)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := pool.acquire(ctx); err != context.Canceled {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}

// TestInstancePoolKeepsABacklogWaiting checks callers beyond the pool's
// places wait while sessions start and end, even for longer than
// overflowAfter, rather than go on without one. It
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
				overflows <- !instance.starting.Load()
				time.Sleep(10 * time.Millisecond)
				pool.release(t.Context(), instance)
			})
		}
		wg.Wait()
		close(overflows)
		for overflow := range overflows {
			if overflow {
				t.Fatal("a caller of the backlog went on without a place")
			}
		}
	})
}

// acquire starts a session of pool.
func acquire(t *testing.T, pool *instancePool) *pooled {
	t.Helper()
	session, err := pool.acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return session
}
