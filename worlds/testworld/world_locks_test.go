package testworld

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

func TestLocksTickHandsAFreedSlotToTheWaiter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := NewManual(nil)
		defer w.Close()
		a, b := newCallRun(t, w), newCallRun(t, w)
		commit(t, w, a, lockCreated("db", 1, time.Minute))
		waiting, err := write(w, b, lockCreated("db", 1, time.Hour))
		if err != nil || waiting.LockTick == nil {
			t.Fatalf("waiting call = %+v, %v, want a tick", waiting, err)
		}
		tick := waiting.LockTick
		// Due when the holder's lease runs out, which frees the slot.
		if !tick.At.Equal(time.Now().Add(time.Minute)) {
			t.Fatalf("tick at %s, want the lease's end", tick.At)
		}

		// Before then, the tick hands nothing on and names itself again.
		result, err := w.LocksTick(context.Background(), worlds.LocksTickParams{ID: tick.ID, DeploymentID: "dpl_lock"})
		if err != nil || len(result.LockHandoffs) != 0 || result.Next == nil || result.Next.ID != tick.ID {
			t.Fatalf("early tick = %+v, %v", result, err)
		}

		time.Sleep(time.Until(tick.At))
		result, err = w.LocksTick(context.Background(), worlds.LocksTickParams{ID: tick.ID, DeploymentID: "dpl_lock"})
		want := worlds.LockHandoff{RunID: b, CorrelationID: correlationOf(t, w, b, waiting), FencingToken: 2, DeploymentID: "dpl_lock", WorkflowName: "lockWorkflow"}
		if err != nil || len(result.LockHandoffs) != 1 || result.LockHandoffs[0] != want || result.Next != nil {
			t.Fatalf("tick = %+v, %v, want the handoff %+v and no next tick", result, err, want)
		}
		// A wake that was lost is sent again while the slot is unclaimed.
		result, err = w.LocksTick(context.Background(), worlds.LocksTickParams{ID: tick.ID, DeploymentID: "dpl_lock"})
		if err != nil || len(result.LockHandoffs) != 1 || result.LockHandoffs[0] != want {
			t.Fatalf("tick again = %+v, %v", result, err)
		}
		if token := tokenOf(t, commit(t, w, b, lockAcquired(t, w, b, waiting))); token != 2 {
			t.Fatalf("token = %d, want 2", token)
		}
		// Once claimed, nothing is owed.
		result, err = w.LocksTick(context.Background(), worlds.LocksTickParams{ID: tick.ID, DeploymentID: "dpl_lock"})
		if err != nil || len(result.LockHandoffs) != 0 || result.Next != nil {
			t.Fatalf("tick after the claim = %+v, %v", result, err)
		}
	})
}

func TestLocksTickServesOneDeployment(t *testing.T) {
	w := NewManual(nil)
	defer w.Close()
	a, b := newCallRun(t, w), newCallRun(t, w)
	w.mu.Lock()
	run := w.runs[b]
	run.DeploymentID = "dpl_other"
	w.runs[b] = run
	w.mu.Unlock()
	commit(t, w, a, lockCreated("db", 1, time.Hour))
	other, err := write(w, b, lockCreated("db", 1, time.Hour))
	if err != nil || other.LockTick == nil {
		t.Fatalf("waiting call = %+v, %v", other, err)
	}
	waiting, err := write(w, a, lockCreated("db", 1, time.Hour))
	if err != nil || waiting.LockTick == nil || waiting.LockTick.ID == other.LockTick.ID {
		t.Fatalf("waiting call of another deployment = %+v, %v, want a tick of its own", waiting, err)
	}
}

func TestLocksTickRefusesATickItNeverNamed(t *testing.T) {
	w := NewManual(nil)
	defer w.Close()
	for _, id := range []string{"lock:unknown", "not a tick"} {
		if _, err := w.LocksTick(context.Background(), worlds.LocksTickParams{ID: id}); !errors.Is(err, worlds.ErrEventInvalid) {
			t.Fatalf("tick %q = %v, want ErrEventInvalid", id, err)
		}
	}
}

func TestLockTicksRunOnTheWorldsQueue(t *testing.T) {
	w := NewManual(nil)
	defer w.Close()
	runID := newCallRun(t, w)
	commit(t, w, runID, lockCreated("db", 1, time.Hour))
	waiting := commit(t, w, runID, lockCreated("db", 1, time.Hour))
	tick := waiting.LockTick
	idempotencyKey, _ := worlds.LockTickMessageKeys(tick.ID, worlds.LockTickGridTime(tick.At))
	message := worlds.QueueParams{QueueName: worlds.LockTickQueueName(worlds.WorkflowQueueName("lockWorkflow")), Message: worlds.QueuePayload{LockTick: &worlds.LockTickPayload{ID: tick.ID, DeploymentID: "dpl_lock"}}, Opts: worlds.QueueOptions{IdempotencyKey: idempotencyKey}}
	// Waiters that arm one tick within a grid step send one message.
	for range 2 {
		if _, err := w.Queue(context.Background(), message); err != nil {
			t.Fatal(err)
		}
	}
	queued := w.QueuedMessages()
	if len(queued) != 1 || queued[0].Message.LockTick == nil || queued[0].Message.LockTick.ID != tick.ID {
		t.Fatalf("queued = %+v", queued)
	}
}
