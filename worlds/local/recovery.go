package localworld

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/eriicafes/go-workflow/internal/runtime"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// bootedAt is when this process loaded the package. A step started before
// it was started by a process that is gone.
var bootedAt = time.Now()

// orphanedStepMessage is the error a released step's attempt records.
const orphanedStepMessage = "The process running this step exited before it finished."

// maxBackstopDelay is the furthest wait a recovered run's backstop wake is
// queued for, the longest timer delay. A later wait is re-armed by the run's
// recovery flow alone.
const maxBackstopDelay = 2147483647 * time.Millisecond

// recoversActiveRuns reports whether to recover the active runs: configured,
// WORKFLOW_LOCAL_RECOVER_ACTIVE_RUNS unless it is neither on nor off, or true.
func recoversActiveRuns(configured *bool) bool {
	if configured != nil {
		return *configured
	}
	value := os.Getenv("WORKFLOW_LOCAL_RECOVER_ACTIVE_RUNS")
	return value != "0" && !strings.EqualFold(value, "false")
}

// recoverActiveRuns queues every active run of the World's own tag again:
// the queue is in memory, so a restart lost every message a run had queued.
// A run's steps that were running inline in a previous process are released
// first, its recovery flow sends again its step messages and wait timers,
// and each of its open waits due within the longest timer gets a backstop
// wake. Recovery assumes no other live process runs workflows on the
// directory and tag. With Config.MaxRunEndRecords, it first releases what
// the ended runs of its tag still hold: a process that stopped between a
// run's end and its release left that to it.
func (w *World) recoverActiveRuns(ctx context.Context) error {
	if w.limits.MaxRunEndRecords > 0 {
		if err := w.recoverReclaims(ctx); err != nil {
			return err
		}
	}
	var runs []runRecord
	if err := w.read(ctx, func(s *store) error {
		var err error
		runs, err = s.listRuns(runFilter{active: true, ownTag: true})
		return err
	}); err != nil {
		return err
	}
	for _, run := range runs {
		if err := w.releaseOrphanedSteps(ctx, run.RunID); err != nil {
			slog.Warn("workflow/local: release orphaned steps failed", "runId", run.RunID, "error", err)
		}
		flow := runMessage(run, worlds.QueueOptions{})
		flow.Message.WorkflowInvoke.Recovery = true
		if _, err := w.Queue(ctx, flow); err != nil {
			return err
		}
		var waits []worlds.Wait
		if err := w.read(ctx, func(s *store) error {
			var err error
			waits, err = s.openWaits(run.RunID)
			return err
		}); err != nil {
			return err
		}
		now := time.Now()
		for _, wait := range waits {
			resumeAt := now
			if wait.ResumeAt != nil {
				resumeAt = *wait.ResumeAt
			}
			delay, ok := backstopWakeDelay(resumeAt, now)
			if !ok {
				continue
			}
			wake := runMessage(run, worlds.QueueOptions{Delay: delay, IdempotencyKey: fmt.Sprintf("recovery-wait:%s:%s:%d", run.RunID, wait.WaitID, resumeAt.UnixMilli())})
			if _, err := w.Queue(ctx, wake); err != nil {
				slog.Warn("workflow/local: re-arm wait failed", "runId", run.RunID, "waitId", wait.WaitID, "error", err)
			}
		}
	}
	return nil
}

// recoverReclaims continues the release of every ended run of the World's
// tag that still holds an open lock call, or a hook whose token is not
// retained, and wakes the waiting calls that handed slots to.
func (w *World) recoverReclaims(ctx context.Context) error {
	var runIDs []worlds.RunID
	if err := w.read(ctx, func(s *store) error {
		tag, args := "tag IS NULL", []any{}
		if s.tag != "" {
			tag, args = "tag = ?", []any{s.tag}
		}
		args = append(args, millis(s.clock()))
		rows, err := s.q.QueryContext(s.ctx, `SELECT run_id FROM runs WHERE `+tag+` AND status IN ('completed', 'failed', 'cancelled') AND run_id IN (
  SELECT run_id FROM lock_calls WHERE closed_reason IS NULL
  UNION
  SELECT h.run_id FROM hooks h LEFT JOIN hook_tokens t ON t.token = h.token AND t.hook_id = h.hook_id WHERE t.retention_until IS NULL OR t.retention_until <= ?
)`, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var runID string
			if err := rows.Scan(&runID); err != nil {
				return err
			}
			runIDs = append(runIDs, worlds.RunID(runID))
		}
		return rows.Err()
	}); err != nil {
		return err
	}
	for _, runID := range runIDs {
		handoffs, err := runtime.ReclaimRun(ctx, w, runID)
		if err != nil {
			slog.Warn("workflow/local: release lock calls and hooks failed", "runId", runID, "error", err)
		}
		for _, wake := range runtime.LockHandoffWakes(handoffs) {
			if _, err := w.Queue(ctx, wake); err != nil {
				slog.Warn("workflow/local: wake run for its lock slot failed", "runId", wake.Message.WorkflowInvoke.RunID, "error", err)
			}
		}
	}
	return nil
}

// releaseOrphanedSteps hands every step that a previous process was running
// inline back to the queue by recording step_retrying for it: the flow that
// owned it is gone, and a recovery flow sends a step delivery only for a
// step that was retried. A step is released only while it is running, was
// created inline, has no step_retrying or result, and was last started
// before this process loaded.
func (w *World) releaseOrphanedSteps(ctx context.Context, runID worlds.RunID) error {
	var run runRecord
	var running []worlds.StepID
	var events []worlds.Event
	if err := w.read(ctx, func(s *store) error {
		var err error
		if run, err = s.getRun(runID); err != nil {
			return err
		}
		steps, err := s.listSteps(runID)
		if err != nil {
			return err
		}
		for _, step := range steps {
			if step.Status == worlds.StatusRunning {
				running = append(running, step.StepID)
			}
		}
		if len(running) == 0 || run.Status.Terminal() {
			return nil
		}
		events, err = s.readEvents(runID, 1, run.EventCount)
		return err
	}); err != nil || len(running) == 0 || run.Status.Terminal() {
		return err
	}
	owned := map[worlds.StepID]*stepOwnership{}
	for _, event := range events {
		id := worlds.StepID(event.CorrelationID)
		step := owned[id]
		switch event.EventType {
		case worlds.EventTypeStepStarted:
			if step == nil {
				step = &stepOwnership{}
				owned[id] = step
				if worlds.StartCreatesStep(event.Data) {
					var data protocol.StepStartedData
					_ = protocol.Unmarshal(event.Data, &data)
					step.name, step.inline = data.StepName, true
				}
			}
			step.startedAt = event.CreatedAt
		case worlds.EventTypeStepCreated:
			if step == nil {
				var data protocol.StepCreatedData
				_ = protocol.Unmarshal(event.Data, &data)
				owned[id] = &stepOwnership{name: data.StepName, inline: data.Inline}
			}
		case worlds.EventTypeStepRetrying:
			if step != nil {
				step.retried = true
			}
		case worlds.EventTypeStepCompleted, worlds.EventTypeStepFailed:
			if step != nil {
				step.finished = true
			}
		}
	}
	payload := orphanedStepError()
	// Event times are milliseconds, so the boot is compared in milliseconds
	// too: a step started in the millisecond the process booted is its own.
	booted := bootedAt.Truncate(time.Millisecond)
	for _, id := range running {
		step := owned[id]
		if step == nil || !step.inline || step.retried || step.finished || step.startedAt.IsZero() || !step.startedAt.Before(booted) {
			continue
		}
		// The event names the step and its error alone, so the step retries
		// at once.
		data, err := protocol.Marshal(protocol.StepResultData{StepName: step.name, Error: payload})
		if err != nil {
			return err
		}
		_, err = w.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepRetrying, CorrelationID: string(id), Data: data, SpecVersion: run.SpecVersion}})
		// The step finished between the read and this write: nothing to
		// release.
		if err != nil && !errors.Is(err, worlds.ErrEntityConflict) && !errors.Is(err, worlds.ErrStepNotFound) && !is[*worlds.RunExpiredError](err) {
			return err
		}
	}
	return nil
}

// stepOwnership is what a run's events record of a step's inline ownership.
type stepOwnership struct {
	name      string
	inline    bool
	retried   bool
	finished  bool
	startedAt time.Time
}

// runMessage returns an orchestrator message of run, addressed to its
// deployment, with opts.
func runMessage(run runRecord, opts worlds.QueueOptions) worlds.QueueInput {
	opts.DeploymentID, opts.SpecVersion = run.DeploymentID, run.SpecVersion
	return worlds.QueueInput{
		QueueName: worlds.WorkflowQueueName(run.WorkflowName),
		Message:   worlds.QueuePayload{WorkflowInvoke: &worlds.WorkflowInvokePayload{RunID: run.RunID, RunSpecVersion: run.SpecVersion}},
		Opts:      opts,
	}
}

// backstopWakeDelay returns the delay of a recovered wait's backstop wake:
// until the wait is due, or none for an overdue wait. A wait due after the
// longest timer, maxBackstopDelay, gets no wake, and ok is false: a plain
// wake would fire early and re-arm nothing, and the run's recovery flow arms
// that wait's timer.
func backstopWakeDelay(resumeAt, now time.Time) (delay time.Duration, ok bool) {
	delay = max(resumeAt.Sub(now), 0)
	return delay, delay <= maxBackstopDelay
}

// orphanedStepError returns the error payload a released step's attempt
// records, the bytes the Workflow SDK's local World records: the "devl"
// format prefix, then the devalue encoding of an Error with a name and a
// message. It is not encrypted even in a run that has a key, since a payload
// without an encryption prefix is read as it is and the message is fixed.
func orphanedStepError() []byte {
	message, _ := json.Marshal(orphanedStepMessage)
	return []byte(`devl[["Error",1],{"name":2,"message":3},"Error",` + string(message) + `]`)
}

// is reports whether err's chain has an error of type E.
func is[E error](err error) bool {
	_, ok := errors.AsType[E](err)
	return ok
}
