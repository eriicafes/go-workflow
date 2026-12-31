package workflow_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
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

type heldInput struct{ workflow.Struct[string] }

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
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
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

// TestALockIsHeldFromItsSettlementToItsRelease checks which slots stop the
// run's next step once their lease has passed: one the workflow never read
// does, and one it released doesn't, however often it reads the result
// again.
func TestALockIsHeldFromItsSettlementToItsRelease(t *testing.T) {
	for name, test := range map[string]struct {
		use  func(context.Context, *workflow.Result[*workflow.LockSlot]) error
		lost bool
	}{
		"released": {use: func(ctx context.Context, lock *workflow.Result[*workflow.LockSlot]) error {
			_, err := lock.Unwrap(ctx).Release(ctx)
			return err
		}},
		"read after its release": {use: func(ctx context.Context, lock *workflow.Result[*workflow.LockSlot]) error {
			slot := lock.Unwrap(ctx)
			released, err := slot.Release(ctx)
			if err != nil {
				return err
			}
			again := lock.Unwrap(ctx)
			if again != slot {
				return errors.New("the result returned another slot")
			}
			if release, err := again.Release(ctx); err != nil || release != released {
				return fmt.Errorf("second release = %+v, %w", release, err)
			}
			return nil
		}},
		"joined after its release": {use: func(ctx context.Context, lock *workflow.Result[*workflow.LockSlot]) error {
			if _, err := lock.Unwrap(ctx).Release(ctx); err != nil {
				return err
			}
			return workflow.Join(ctx, lock)
		}},
		"never read": {use: func(context.Context, *workflow.Result[*workflow.LockSlot]) error { return nil }, lost: true},
		"never released": {use: func(ctx context.Context, lock *workflow.Result[*workflow.LockSlot]) error {
			return workflow.Join(ctx, lock)
		}, lost: true},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				registry := new(workflow.Registry)
				work := func(context.Context, string) (string, error) { return "worked", nil }
				workflow.RegisterStep(registry, work)
				workflow.Register(registry, func(ctx context.Context, _ heldInput) (string, error) {
					lock := workflow.CreateLock(ctx, "orders", workflow.LockOptions{Lease: time.Minute})
					if err := test.use(ctx, lock); err != nil {
						return "", err
					}
					if err := workflow.Sleep(ctx, 2*time.Minute); err != nil {
						return "", err
					}
					output, err := workflow.Step(ctx, work, "")
					if lost, ok := errors.AsType[*workflow.LockLostError](err); ok {
						return "lost " + lost.Key, nil
					}
					return output, err
				})
				world := testsupport.New(t, registry)
				defer world.Close()
				ctx := workflow.NewContext(context.Background(), world)
				run, err := workflow.Start(ctx, heldInput{})
				if err != nil {
					t.Fatal(err)
				}
				want := "worked"
				if test.lost {
					want = "lost orders"
				}
				if output, err := run.Value(ctx); err != nil || output != want {
					t.Fatalf("output = %q, %v, want %q", output, err, want)
				}
			})
		})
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
		// The next slot is an hour away, past the call's longest wait.
		limit = workflow.RateLimitOptions{Key: "hourly", Limit: 1, Period: time.Hour, MaxWait: 10 * time.Millisecond}
		if _, err := workflow.CreateRateLimit(ctx, limit).Value(ctx); err != nil {
			return rateOutput{}, err
		}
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
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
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
	if output.MaxWait != "hourly" {
		t.Fatalf("call past its max wait = %q, want a RateLimitMaxWaitError on hourly", output.MaxWait)
	}
}

type refusedCallsInput struct{}
type refusedCallsOutput struct{ Lock, Rate string }

func (refusedCallsInput) Workflow(refusedCallsOutput) {}

func TestRefusedLockAndRateLimitCallsAreWordedWithGoNames(t *testing.T) {
	registry := new(workflow.Registry)
	workflow.Register(registry, func(ctx context.Context, _ refusedCallsInput) (refusedCallsOutput, error) {
		_, lockErr := workflow.CreateLock(ctx, "$reserved").Value(ctx)
		_, rateErr := workflow.CreateRateLimit(ctx, workflow.RateLimitOptions{Limit: 1, Period: time.Second}).Value(ctx)
		if lockErr == nil || rateErr == nil {
			return refusedCallsOutput{}, errors.New("a refused call succeeded")
		}
		return refusedCallsOutput{Lock: lockErr.Error(), Rate: rateErr.Error()}, nil
	})
	world := testsupport.New(t, registry)
	defer world.Close()
	ctx, cancel := context.WithTimeout(workflow.NewContext(context.Background(), world), 30*time.Second)
	defer cancel()
	run, err := workflow.Start(ctx, refusedCallsInput{})
	if err != nil {
		t.Fatal(err)
	}
	output, err := run.Value(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := refusedCallsOutput{
		Lock: `workflow: lock key "$reserved" has the reserved prefix "$" without LockOptions.AllowReservedKey`,
		Rate: "workflow: RateLimitOptions.Key is empty",
	}
	if output != want {
		t.Fatalf("refusals = %+v, want %+v", output, want)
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
