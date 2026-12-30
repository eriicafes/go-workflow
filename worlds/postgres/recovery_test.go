package postgresworld

import (
	"context"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// recoveryFixture inserts runs in every state recovery tells apart and
// returns the IDs of those it recovers.
func recoveryFixture(t *testing.T, world *World) []worlds.RunID {
	t.Helper()
	ctx := context.Background()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := world.pool.Exec(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	type run struct {
		status   string
		spec     int
		hook     bool
		wait     string // "", "future", or "due"
		step     string // "", or the step's status
		wake     bool   // a wake is pending
		flow     string // "", "queued", or "locked"
		recovers bool
	}
	runs := map[string]run{
		"pending":                 {status: "pending", spec: 9, recovers: true},
		"running":                 {status: "running", spec: 9, recovers: true},
		"parked on a hook":        {status: "running", spec: 9, hook: true},
		"parked on a wait":        {status: "running", spec: 9, wait: "future"},
		"parked with a timer":     {status: "running", spec: 9, wait: "future", flow: "queued"},
		"parked, step completed":  {status: "running", spec: 9, hook: true, step: "completed"},
		"hook and a running step": {status: "running", spec: 9, hook: true, step: "running", recovers: true},
		"hook and a pending step": {status: "running", spec: 9, hook: true, step: "pending", recovers: true},
		"wait due":                {status: "running", spec: 9, wait: "due", recovers: true},
		"hook and a wake":         {status: "running", spec: 9, hook: true, wake: true, recovers: true},
		"hook and a locked flow":  {status: "running", spec: 9, hook: true, flow: "locked", recovers: true},
		"completed":               {status: "completed", spec: 9},
		"failed":                  {status: "failed", spec: 9},
		"cancelled":               {status: "cancelled", spec: 9},
	}
	var recovered []worlds.RunID
	for name, value := range runs {
		id := worlds.NewRunID()
		exec(`INSERT INTO workflow_runs (id, status, name, spec_version, deployment_id, wake_pending) VALUES ($1, $2, $3, $4, 'dpl_1', $5)`, id, value.status, name, strconv.Itoa(value.spec), value.wake)
		if value.hook {
			exec(`INSERT INTO workflow_hooks (run_id, hook_id, token, owner_id, project_id, environment) VALUES ($1, $2, $2, '', '', '')`, id, "hook_"+string(id))
		}
		switch value.wait {
		case "future":
			exec(`INSERT INTO workflow_waits (wait_id, run_id, status, resume_at) VALUES ($1, $2, 'waiting', now() + interval '1 hour')`, "wait_"+string(id), id)
		case "due":
			exec(`INSERT INTO workflow_waits (wait_id, run_id, status, resume_at) VALUES ($1, $2, 'waiting', now() - interval '1 second')`, "wait_"+string(id), id)
		}
		if value.step != "" {
			exec(`INSERT INTO workflow_steps (run_id, step_id, step_name, status, attempt) VALUES ($1, $2, 'step', $3, 1)`, id, "step_"+string(id), value.step)
		}
		if value.flow != "" {
			queued, err := world.Queue(ctx, flowInput(id, worlds.QueueOptions{}))
			if err != nil {
				t.Fatal(err)
			}
			if value.flow == "locked" {
				exec(`UPDATE _private_jobs SET locked_at = now(), locked_by = 'worker-stopped' WHERE key = $1`, queued.MessageID)
			}
		}
		if value.recovers {
			recovered = append(recovered, id)
		}
	}
	slices.Sort(recovered)
	return recovered
}

// recoveryFlows returns the startup recovery flows queued, by run.
func recoveryFlows(t *testing.T, world *World) map[worlds.RunID]messageData {
	t.Helper()
	flows := map[worlds.RunID]messageData{}
	for runID, queued := range queuedFlows(t, world) {
		for _, data := range queued {
			if data.JobKey != "" {
				flows[runID] = data
			}
		}
	}
	return flows
}

// TestRecoverActiveRuns checks recovery queues one flow, keyed by its run,
// for every active run but those parked on a hook or a wait, however many
// times it runs.
//
// SDK: packages/world/src/recovery.test.ts > reenqueueActiveRuns > marks each message as a recovery after the queue lost its messages, and only then
// SDK: packages/world-postgres/src/reenqueue.test.ts > re-enqueue active runs on start > re-enqueues active runs via graphile-worker on start
// SDK: packages/world-postgres/src/reenqueue.test.ts > re-enqueue active runs on start > passes the runs with a locked orchestrator job to the recovery listing
func TestRecoverActiveRuns(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	want := recoveryFixture(t, world)
	for range 2 {
		if err := world.recoverActiveRuns(ctx); err != nil {
			t.Fatal(err)
		}
	}
	flows := recoveryFlows(t, world)
	var got []worlds.RunID
	for id, flow := range flows {
		got = append(got, id)
		message, err := flow.message()
		invoke := message.WorkflowInvoke
		if err != nil || flow.Prefix != worlds.WorkflowQueuePrefix("") || invoke == nil || flow.JobKey != "startup-recovery:"+string(id) || flow.DeploymentID != "dpl_1" || invoke.RunSpecVersion == 0 || invoke.Recovery || invoke.StepID != "" {
			t.Errorf("recovery flow of run %s = %#v", id, flow)
		}
	}
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Fatalf("recovered runs = %v, want %v", got, want)
	}
}

// TestRecoveryQueuesOnTheRunsNamespace checks recovery queues a run on the
// queue namespace it records, and one that records none on the World's.
func TestRecoveryQueuesOnTheRunsNamespace(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	world := testWorld(t, testPool(t, url, schema), Config{Namespace: "app"})
	ctx := context.Background()
	want := map[worlds.RunID]string{}
	for recorded, prefix := range map[string]string{"eve": "__eve_wkf_workflow_", "": "__app_wkf_workflow_"} {
		input := worlds.EventsCreateRunInput{RunID: worlds.NewRunID(), WorkflowName: "w", Input: []byte(`[]`)}
		if recorded != "" {
			input.ExecutionContext = map[string]any{worlds.ExecutionContextQueueNamespace: recorded}
		}
		if _, err := world.EventsCreateRun(ctx, input); err != nil {
			t.Fatal(err)
		}
		want[input.RunID] = prefix
	}
	if err := world.recoverActiveRuns(ctx); err != nil {
		t.Fatal(err)
	}
	flows := recoveryFlows(t, world)
	for id, prefix := range want {
		if flows[id].Prefix != prefix {
			t.Errorf("recovery flow of run %s is on %q, want %q", id, flows[id].Prefix, prefix)
		}
	}
}

// TestRecoveryLeavesOtherAppsRuns checks recovery queues only the runs
// created with the World's job prefix, and those that record none.
func TestRecoveryLeavesOtherAppsRuns(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	runs := map[string]worlds.RunID{"workflow_": worlds.NewRunID(), "other_": worlds.NewRunID(), "": worlds.NewRunID()}
	for prefix, id := range runs {
		if _, err := world.pool.Exec(ctx, `INSERT INTO workflow_runs (id, status, name, spec_version, deployment_id, job_prefix) VALUES ($1, 'running', 'wf', '9', '', nullif($2, ''))`, id, prefix); err != nil {
			t.Fatal(err)
		}
	}
	if err := world.recoverActiveRuns(ctx); err != nil {
		t.Fatal(err)
	}
	flows := recoveryFlows(t, world)
	if _, other := flows[runs["other_"]]; other || len(flows) != 2 {
		t.Fatalf("recovery flows = %+v", flows)
	}
}

// TestOpenRecoversActiveRuns checks a World with workers delivers a flow to
// each active run as it opens, and one with SkipWorkers leaves them alone.
func TestOpenRecoversActiveRuns(t *testing.T) {
	t.Parallel()
	for _, skip := range []bool{false, true} {
		url, schema := testSchema(t)
		pool := testPool(t, url, schema)
		world := testWorld(t, pool, Config{})
		ctx := context.Background()
		id := worlds.NewRunID()
		if _, err := world.pool.Exec(ctx, `INSERT INTO workflow_runs (id, status, name, spec_version, deployment_id) VALUES ($1, 'running', 'wf', '9', '')`, id); err != nil {
			t.Fatal(err)
		}
		delivered := make(chan worlds.RunID, 1)
		openWorld(t, pool, Config{SkipWorkers: skip, Executor: executorAdapter(func(_ context.Context, message worlds.QueuePayload, _ worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
			delivered <- message.RunID()
			return worlds.QueueHandlerResult{}, nil
		})})
		timeout := 10 * time.Second
		if skip {
			timeout = 300 * time.Millisecond
		}
		select {
		case recovered := <-delivered:
			if skip || recovered != id {
				t.Fatalf("skip %v: recovered %s", skip, recovered)
			}
		case <-time.After(timeout):
			if !skip {
				t.Fatal("the active run was not recovered")
			}
		}
	}
}

// SDK: packages/world-postgres/src/reenqueue.test.ts > re-enqueue active runs on start > does not enqueue anything when there are no active runs
func TestSDKRecoveryQueuesNothingWithoutActiveRuns(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	if _, err := world.pool.Exec(ctx, `INSERT INTO workflow_runs (id, status, name, spec_version, deployment_id) VALUES ($1, 'completed', 'wf', '9', '')`, worlds.NewRunID()); err != nil {
		t.Fatal(err)
	}
	if err := world.recoverActiveRuns(ctx); err != nil {
		t.Fatal(err)
	}
	if jobs := jobCount(t, world); jobs != 0 {
		t.Fatalf("recovery queued %d messages", jobs)
	}
}

// SDK: packages/world-postgres/src/reenqueue.test.ts > re-enqueue active runs on start > pages through all active runs
func TestSDKRecoveryQueuesEveryActiveRun(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	want := map[worlds.RunID]bool{}
	for i := range 250 {
		id := worlds.NewRunID()
		status := []string{"pending", "running"}[i%2]
		if _, err := world.pool.Exec(ctx, `INSERT INTO workflow_runs (id, status, name, spec_version, deployment_id) VALUES ($1, $2, 'wf', '9', '')`, id, status); err != nil {
			t.Fatal(err)
		}
		want[id] = true
	}
	if err := world.recoverActiveRuns(ctx); err != nil {
		t.Fatal(err)
	}
	flows := recoveryFlows(t, world)
	if len(flows) != len(want) {
		t.Fatalf("recovered %d runs, want %d", len(flows), len(want))
	}
	for id := range flows {
		if !want[id] {
			t.Fatalf("recovered unknown run %s", id)
		}
	}
}

// SDK: packages/world/src/recovery.test.ts > reenqueueActiveRuns > stamps each message with its run's spec version
func TestSDKRecoveryStampsEachFlowWithItsRunsSpecVersion(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	versions := map[worlds.RunID]int{worlds.NewRunID(): worlds.SpecVersionMinSupported, worlds.NewRunID(): worlds.SpecVersionMaxSupported}
	for id, version := range versions {
		if _, err := world.pool.Exec(ctx, `INSERT INTO workflow_runs (id, status, name, spec_version, deployment_id) VALUES ($1, 'running', 'myWorkflow', $2, 'dpl_1')`, id, strconv.Itoa(version)); err != nil {
			t.Fatal(err)
		}
	}
	if err := world.recoverActiveRuns(ctx); err != nil {
		t.Fatal(err)
	}
	flows := recoveryFlows(t, world)
	for id, version := range versions {
		if message, err := flows[id].message(); err != nil || message.WorkflowInvoke.RunSpecVersion != version {
			t.Errorf("recovery flow of a spec %d run = %+v, %v", version, message, err)
		}
	}
}
