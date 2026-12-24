package worlds

import (
	"slices"
	"sync"
)

// maxWakeUpRuns is the most runs whose woken waits PendingWakeUpWaits
// keeps, the oldest forgotten first.
const maxWakeUpRuns = 1000

// wakeUps holds the waits of each run that a WakeRun in this process asked
// its orchestrator to complete, the runs in the order they were last woken.
var wakeUps struct {
	mu   sync.Mutex
	runs []wokenRun
}

type wokenRun struct {
	runID RunID
	waits []string
}

// PendingWakeUpWaits returns the waits of runID that a WakeRun in this
// process asked the run's orchestrator to complete, as the Workflow SDK's
// pendingWakeUpWaits lists them. WakeRun returns once it has queued the
// delivery that completes them, before their wait_completed is written, so
// a caller looking for the run's next pending sleep skips these. It keeps
// the waits of the last 1000 runs woken.
func PendingWakeUpWaits(runID RunID) []string {
	wakeUps.mu.Lock()
	defer wakeUps.mu.Unlock()
	for _, run := range wakeUps.runs {
		if run.runID == runID {
			return slices.Clone(run.waits)
		}
	}
	return nil
}

// rememberWakeUp lists waits as being woken, before their delivery is
// queued, and returns the rollback for a queue call that failed, which
// forgets the waits this call added and keeps those an earlier wake listed.
func rememberWakeUp(runID RunID, waits []string) func() {
	wakeUps.mu.Lock()
	defer wakeUps.mu.Unlock()
	var known []string
	if index := slices.IndexFunc(wakeUps.runs, func(run wokenRun) bool { return run.runID == runID }); index >= 0 {
		known = wakeUps.runs[index].waits
		wakeUps.runs = slices.Delete(wakeUps.runs, index, index+1)
	}
	var added []string
	for _, wait := range waits {
		if !slices.Contains(known, wait) && !slices.Contains(added, wait) {
			added = append(added, wait)
		}
	}
	wakeUps.runs = append(wakeUps.runs, wokenRun{runID: runID, waits: append(known, added...)})
	if len(wakeUps.runs) > maxWakeUpRuns {
		wakeUps.runs = slices.Delete(wakeUps.runs, 0, 1)
	}
	return func() {
		wakeUps.mu.Lock()
		defer wakeUps.mu.Unlock()
		index := slices.IndexFunc(wakeUps.runs, func(run wokenRun) bool { return run.runID == runID })
		if index < 0 {
			return
		}
		run := &wakeUps.runs[index]
		run.waits = slices.DeleteFunc(run.waits, func(wait string) bool { return slices.Contains(added, wait) })
		if len(run.waits) == 0 {
			wakeUps.runs = slices.Delete(wakeUps.runs, index, index+1)
		}
	}
}
