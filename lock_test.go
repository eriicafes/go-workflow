package workflow_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow"
	"github.com/eriicafes/go-workflow/internal/testsupport"
)

type lockInput struct{}
type lockOutput struct {
	First, Second   uint64
	FirstRelease    workflow.LockRelease
	SecondRelease   workflow.LockRelease
	ReleasedAgain   workflow.LockRelease
	LeaseExpiresAt  time.Time
	StartedAt       time.Time
	SecondHeldAfter bool
}

type rateInput struct{}
type rateOutput struct {
	Waited   time.Duration
	MaxWait  string
	Acquired bool
}

func TestCreateLockHoldsReleasesAndHandsOnASlot(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ lockInput) (lockOutput, error) {
		startedAt := workflow.Now(ctx)
		first, err := workflow.CreateLock(ctx, "orders", workflow.LockOptions{Lease: 10 * time.Minute}).Value(ctx)
		if err != nil {
			return lockOutput{}, err
		}
		// The second call on the key waits until the first slot is given
		// back.
		waiting := workflow.CreateLock(ctx, "orders")
		firstRelease, err := first.Release(ctx)
		if err != nil {
			return lockOutput{}, err
		}
		again, err := first.Release(ctx)
		if err != nil {
			return lockOutput{}, err
		}
		second, err := waiting.Value(ctx)
		if err != nil {
			return lockOutput{}, err
		}
		secondRelease, err := second.Release(ctx)
		if err != nil {
			return lockOutput{}, err
		}
		return lockOutput{
			First: first.FencingToken, Second: second.FencingToken,
			FirstRelease: firstRelease, SecondRelease: secondRelease, ReleasedAgain: again,
			LeaseExpiresAt: first.LeaseExpiresAt, StartedAt: startedAt,
		}, nil
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 5*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, lockInput{})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if output.First == 0 || output.Second <= output.First {
		t.Fatalf("fencing tokens = %d then %d, want increasing", output.First, output.Second)
	}
	want := workflow.LockRelease{Released: true}
	if output.FirstRelease != want || output.SecondRelease != want || output.ReleasedAgain != want {
		t.Fatalf("releases = %+v %+v %+v, want %+v", output.FirstRelease, output.SecondRelease, output.ReleasedAgain, want)
	}
	if lease := output.LeaseExpiresAt.Sub(output.StartedAt); lease < 10*time.Minute || lease > 11*time.Minute {
		t.Fatalf("lease = %s, want about 10m", lease)
	}
}

func TestCreateRateLimitWaitsForItsSlot(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ rateInput) (rateOutput, error) {
		limit := workflow.RateLimitOptions{Key: "api", Limit: 1, Period: time.Second}
		if _, err := workflow.CreateRateLimit(ctx, limit).Value(ctx); err != nil {
			return rateOutput{}, err
		}
		before := workflow.Now(ctx)
		if _, err := workflow.CreateRateLimit(ctx, limit).Value(ctx); err != nil {
			return rateOutput{}, err
		}
		waited := workflow.Now(ctx).Sub(before)
		// The next slot is a second away, past the call's longest wait.
		limit.MaxWait = 10 * time.Millisecond
		_, err := workflow.CreateRateLimit(ctx, limit).Value(ctx)
		maxWait, _ := errors.AsType[*workflow.RateLimitMaxWaitError](err)
		output := rateOutput{Waited: waited}
		if maxWait != nil {
			output.MaxWait = maxWait.Key
		}
		return output, nil
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), workflow.NewClient(world)), 10*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, rateInput{})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if output.Waited < 900*time.Millisecond {
		t.Fatalf("second call waited %s, want about a second", output.Waited)
	}
	if output.MaxWait != "api" {
		t.Fatalf("call past its max wait = %q, want a RateLimitMaxWaitError on api", output.MaxWait)
	}
}

func TestLockAndRateLimitNeedWorkflowContext(t *testing.T) {
	ctx := context.Background()
	if _, err := workflow.CreateLock(ctx, "k").Value(ctx); !errors.Is(err, workflow.ErrNoWorkflow) {
		t.Fatalf("CreateLock error = %v, want ErrNoWorkflow", err)
	}
	if _, err := workflow.CreateRateLimit(ctx, workflow.RateLimitOptions{Key: "k", Limit: 1, Period: time.Second}).Value(ctx); !errors.Is(err, workflow.ErrNoWorkflow) {
		t.Fatalf("CreateRateLimit error = %v, want ErrNoWorkflow", err)
	}
}

func (lockInput) Workflow(lockOutput) {}
func (rateInput) Workflow(rateOutput) {}
