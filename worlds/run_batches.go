package worlds

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// RunReadBatches is an optional World interface of a World that reads
// several runs in one operation. A World that implements it reports
// Features.GetMany.
type RunReadBatches interface {
	// RunsGetMany reads the runs input names as one snapshot, in the order
	// asked, with nil for a run that does not exist.
	RunsGetMany(context.Context, RunsGetManyParams) ([]*Run, error)
}

// RunCancelBatches is an optional World interface of a World that cancels
// several runs in one operation. A World that implements it reports
// Features.CancelMany.
type RunCancelBatches interface {
	// RunsCancelMany cancels the runs input names and reports each one's
	// outcome, in the order asked.
	RunsCancelMany(context.Context, RunsCancelManyRequest) (RunsCancelManyResult, error)
}

type (
	// RunsGetManyParams holds the arguments to RunsGetMany.
	RunsGetManyParams struct {
		RunIDs      []RunID `cbor:"runIds"`
		ResolveData ResolveData
	}
	// RunsCancelManyRequest holds the arguments to RunsCancelMany: one to
	// MaxCancelRunIDs unique run IDs, and the reason recorded on each
	// run_cancelled.
	RunsCancelManyRequest struct {
		RunIDs       []RunID `cbor:"runIds"`
		CancelReason string  `cbor:"cancelReason,omitempty"`
	}
	// RunsCancelManyResult is the result of RunsCancelMany: one result per
	// requested run, in order, and a count of each outcome.
	RunsCancelManyResult struct {
		Summary CancelSummary
		Results []RunsCancelResult
	}
	// CancelSummary counts the outcomes of RunsCancelMany.
	CancelSummary struct {
		Requested        int
		Cancelled        int
		AlreadyCancelled int
		NotCancellable   int
		NotFound         int
		Failed           int
	}
	// RunsCancelResult is the outcome of cancelling one run. Status is set
	// for CancelNotCancellable, and Code and Retryable for CancelFailed.
	RunsCancelResult struct {
		RunID     RunID
		Outcome   CancelOutcome
		Status    Status `cbor:",omitempty"`
		Code      string `cbor:",omitempty"`
		Retryable bool   `cbor:",omitempty"`
	}
)

// MaxCancelRunIDs is the most run IDs one RunsCancelMany call takes.
const MaxCancelRunIDs = 500

// CancelOutcome is the outcome of cancelling one run.
type CancelOutcome string

const (
	// CancelCancelled reports that the call cancelled the run.
	CancelCancelled CancelOutcome = "cancelled"
	// CancelAlreadyCancelled reports that the run was already cancelled.
	CancelAlreadyCancelled CancelOutcome = "already_cancelled"
	// CancelNotCancellable reports that the run had finished otherwise. Its
	// Status is the run's.
	CancelNotCancellable CancelOutcome = "not_cancellable"
	// CancelNotFound reports that no run has the ID.
	CancelNotFound CancelOutcome = "not_found"
	// CancelFailed reports that the run could not be cancelled. Its Code
	// names the failure, and Retryable reports that asking again may
	// cancel it.
	CancelFailed CancelOutcome = "failed"
)

// ErrCancelInvalid is returned for a RunsCancelMany call without run IDs,
// with more than MaxCancelRunIDs of them, or with a repeated one.
var ErrCancelInvalid = errors.New("workflow: invalid cancel request")

// cancelConcurrency is how many runs CancelRuns cancels at once on a World
// that does not cancel them in one operation.
const cancelConcurrency = 20

// CheckCancelInput returns an error wrapping ErrCancelInvalid when input
// cannot be sent to RunsCancelMany.
func CheckCancelInput(input RunsCancelManyRequest) error {
	if len(input.RunIDs) == 0 || len(input.RunIDs) > MaxCancelRunIDs {
		return fmt.Errorf("%w: %d run IDs, want 1 to %d", ErrCancelInvalid, len(input.RunIDs), MaxCancelRunIDs)
	}
	seen := make(map[RunID]bool, len(input.RunIDs))
	for _, id := range input.RunIDs {
		if seen[id] {
			return fmt.Errorf("%w: run ID %s repeated", ErrCancelInvalid, id)
		}
		seen[id] = true
	}
	if len(input.CancelReason) > MaxCancelReasonLength {
		return fmt.Errorf("%w: cancel reason is over %d characters", ErrCancelInvalid, MaxCancelReasonLength)
	}
	return nil
}

// NewCancelResult returns the result of RunsCancelMany for results,
// counting their outcomes.
func NewCancelResult(results []RunsCancelResult) RunsCancelManyResult {
	summary := CancelSummary{Requested: len(results)}
	for _, result := range results {
		switch result.Outcome {
		case CancelCancelled:
			summary.Cancelled++
		case CancelAlreadyCancelled:
			summary.AlreadyCancelled++
		case CancelNotCancellable:
			summary.NotCancellable++
		case CancelNotFound:
			summary.NotFound++
		case CancelFailed:
			summary.Failed++
		}
	}
	return RunsCancelManyResult{Summary: summary, Results: results}
}

// ReadBatches returns world as a RunReadBatches when it implements the
// interface and its Features report GetMany. The Remote World implements
// it whatever its server serves, and reports GetMany only when the server
// lists it.
func ReadBatches(world World) (RunReadBatches, bool) {
	batch, ok := world.(RunReadBatches)
	return batch, ok && world.Features().GetMany
}

// CancelBatches returns world as a RunCancelBatches when it implements the
// interface and its Features report CancelMany.
func CancelBatches(world World) (RunCancelBatches, bool) {
	batch, ok := world.(RunCancelBatches)
	return batch, ok && world.Features().CancelMany
}

// GetRuns reads the runs input names, in the order asked, with nil for a
// run that does not exist: in one operation when ReadBatches reports the
// World reads them so, and with GetRunsEach otherwise.
func GetRuns(ctx context.Context, world World, input RunsGetManyParams) ([]*Run, error) {
	if batch, ok := ReadBatches(world); ok {
		return batch.RunsGetMany(ctx, input)
	}
	return GetRunsEach(ctx, world, input)
}

// GetRunsEach reads the runs input names one at a time with RunsGet, in the
// order asked, with nil for a run that does not exist.
func GetRunsEach(ctx context.Context, world StorageRuns, input RunsGetManyParams) ([]*Run, error) {
	runs := make([]*Run, len(input.RunIDs))
	for index, id := range input.RunIDs {
		run, err := world.RunsGet(ctx, RunsGetParams{RunID: id, ResolveData: input.ResolveData})
		if errors.Is(err, ErrRunNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		runs[index] = &run
	}
	return runs, nil
}

// CancelRuns cancels the runs input names as client.RunsCancel cancels
// each, and reports each one's outcome in the order asked. A Client of a
// World that CancelBatches reports cancels them in one operation, then
// resumes the completion hook of each cancelled run's parent. Otherwise it
// cancels at most 20 at a time: an already cancelled run is reported as
// CancelCancelled, as cancelling it again succeeds, and a run it fails to
// cancel as CancelFailed, retryable.
func CancelRuns(ctx context.Context, client Client, input RunsCancelManyRequest) (RunsCancelManyResult, error) {
	if err := CheckCancelInput(input); err != nil {
		return RunsCancelManyResult{}, err
	}
	if local, ok := client.(worldClient); ok {
		if batch, ok := CancelBatches(local.world); ok {
			result, err := batch.RunsCancelMany(ctx, input)
			if err != nil {
				return RunsCancelManyResult{}, err
			}
			// The batch does not wake the runs waiting on the ones it
			// cancelled, so each is woken here, as RunsCancel does.
			for _, item := range result.Results {
				if item.Outcome == CancelCancelled {
					NotifyRunEnd(ctx, local.world, item.RunID, nil, StatusCancelled)
				}
			}
			return result, nil
		}
	}
	results := make([]RunsCancelResult, len(input.RunIDs))
	var group sync.WaitGroup
	limit := make(chan struct{}, cancelConcurrency)
	for index, id := range input.RunIDs {
		limit <- struct{}{}
		group.Go(func() {
			defer func() { <-limit }()
			results[index] = cancelOne(ctx, client, id, input.CancelReason)
		})
	}
	group.Wait()
	return NewCancelResult(results), nil
}

// cancelOne cancels one run through client and reports its outcome.
func cancelOne(ctx context.Context, client Client, id RunID, reason string) RunsCancelResult {
	err := client.RunsCancel(ctx, ClientRunsCancelParams{RunID: id, Reason: reason})
	if err == nil {
		return RunsCancelResult{RunID: id, Outcome: CancelCancelled}
	}
	if errors.Is(err, ErrRunNotFound) {
		return RunsCancelResult{RunID: id, Outcome: CancelNotFound}
	}
	if expired, ok := errors.AsType[*RunExpiredError](err); ok && expired.RunStatus != "" {
		return RunsCancelResult{RunID: id, Outcome: CancelNotCancellable, Status: expired.RunStatus}
	}
	return RunsCancelResult{RunID: id, Outcome: CancelFailed, Code: "internal_error", Retryable: true}
}
