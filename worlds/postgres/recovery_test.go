package postgresworld

import (
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"testing"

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
		flow     string // "", "due", "leased", or "future"
		recovers bool
	}
	runs := map[string]run{
		"pending":                 {status: "pending", spec: 9, recovers: true},
		"running":                 {status: "running", spec: 9, recovers: true},
		"parked on a hook":        {status: "running", spec: 9, hook: true},
		"parked on a wait":        {status: "running", spec: 9, wait: "future"},
		"parked with a timer":     {status: "running", spec: 9, wait: "future", flow: "future"},
		"parked, step completed":  {status: "running", spec: 9, hook: true, step: "completed"},
		"hook and a running step": {status: "running", spec: 9, hook: true, step: "running", recovers: true},
		"hook and a pending step": {status: "running", spec: 9, hook: true, step: "pending", recovers: true},
		"wait due":                {status: "running", spec: 9, wait: "due", recovers: true},
		"hook and a due flow":     {status: "running", spec: 9, hook: true, flow: "due", recovers: true},
		"hook and a leased flow":  {status: "running", spec: 9, hook: true, flow: "leased", recovers: true},
		"legacy on a hook":        {status: "running", spec: 1, hook: true, recovers: true},
		"completed":               {status: "completed", spec: 9},
		"failed":                  {status: "failed", spec: 9},
		"cancelled":               {status: "cancelled", spec: 9},
	}
	var recovered []worlds.RunID
	for name, value := range runs {
		id := worlds.NewRunID()
		exec(`INSERT INTO workflow_runs (id, status, name, spec_version, deployment_id) VALUES ($1, $2, $3, $4, 'dpl_1')`, id, value.status, name, strconv.Itoa(value.spec))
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
		switch value.flow {
		case "due":
			exec(`INSERT INTO workflow_queue (id, run_id, payload, serialized, not_before) VALUES ($1, $2, '{}', true, now())`, newMessageID(), id)
		case "leased":
			exec(`INSERT INTO workflow_queue (id, run_id, payload, serialized, not_before, lease_until, running) VALUES ($1, $2, '{}', true, now() - interval '1 minute', now() + interval '1 minute', true)`, newMessageID(), id)
		case "future":
			exec(`INSERT INTO workflow_queue (id, run_id, payload, serialized, not_before) VALUES ($1, $2, '{}', true, now() + interval '1 hour')`, newMessageID(), id)
		}
		if value.recovers {
			recovered = append(recovered, id)
		}
	}
	slices.Sort(recovered)
	return recovered
}

// recoveryFlows returns the startup recovery flows queued, by run.
func recoveryFlows(t *testing.T, world *World) map[worlds.RunID]worlds.QueueInput {
	t.Helper()
	rows, err := world.pool.Query(context.Background(), `SELECT payload FROM workflow_queue WHERE idempotency_key LIKE 'startup-recovery:%'`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	flows := map[worlds.RunID]worlds.QueueInput{}
	for rows.Next() {
		var payload []byte
		var stored storedMessage
		if err := rows.Scan(&payload); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(payload, &stored); err != nil {
			t.Fatal(err)
		}
		runID := stored.Message.RunID()
		if _, ok := flows[runID]; ok {
			t.Fatalf("run %s has two recovery flows", runID)
		}
		flows[runID] = worlds.QueueInput{QueueName: stored.QueueName, Message: stored.Message, Opts: stored.Opts}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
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
		invoke := flow.Message.WorkflowInvoke
		if _, named := worlds.QueueWorkflowName(flow.QueueName); !named || invoke == nil || flow.Opts.IdempotencyKey != "startup-recovery:"+string(id) || flow.Opts.DeploymentID != "dpl_1" || invoke.RunSpecVersion == 0 || invoke.Recovery || invoke.StepID != "" {
			t.Errorf("recovery flow of run %s = %#v", id, flow)
		}
	}
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Fatalf("recovered runs = %v, want %v", got, want)
	}
}

// TestWorkerRecoversActiveRuns checks a Worker's recovery queues a flow for
// each active run, and Config.DisableRecoverActiveRuns leaves them alone.
func TestWorkerRecoversActiveRuns(t *testing.T) {
	t.Parallel()
	for _, skip := range []bool{false, true} {
		url, schema := testSchema(t)
		world := testWorld(t, testPool(t, url, schema), Config{DisableRecoverActiveRuns: skip})
		ctx := context.Background()
		id := worlds.NewRunID()
		if _, err := world.pool.Exec(ctx, `INSERT INTO workflow_runs (id, status, name, spec_version, deployment_id) VALUES ($1, 'running', 'wf', '9', '')`, id); err != nil {
			t.Fatal(err)
		}
		if err := world.recoverOnce(ctx); err != nil {
			t.Fatal(err)
		}
		if flows := recoveryFlows(t, world); len(flows) != map[bool]int{false: 1, true: 0}[skip] {
			t.Fatalf("skip %v: recovery flows = %#v", skip, flows)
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
	if rows := queueRows(t, world); rows != 0 {
		t.Fatalf("recovery queued %d messages", rows)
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
	// 9 is the single-orchestrator spec version, and 8 the one before it.
	versions := map[worlds.RunID]int{worlds.NewRunID(): 9, worlds.NewRunID(): 8}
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
		if flow, ok := flows[id]; !ok || flow.Message.WorkflowInvoke.RunSpecVersion != version {
			t.Errorf("recovery flow of a spec %d run = %+v, %v", version, flow, ok)
		}
	}
}
