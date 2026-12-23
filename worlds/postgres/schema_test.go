package postgresworld

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestMigrate(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	pool := testPool(t, url, schema)
	ctx := context.Background()
	for range 2 {
		if err := migrate(ctx, pool, newQualifier(schema)); err != nil {
			t.Fatal(err)
		}
	}
	var count, version int
	if err := pool.QueryRow(ctx, `SELECT count(*), max(version) FROM workflow_schema_version`).Scan(&count, &version); err != nil {
		t.Fatal(err)
	}
	if count != len(migrations) || version != len(migrations) {
		t.Fatalf("versions = %d max %d, want %d", count, version, len(migrations))
	}
	if _, err := pool.Exec(ctx, `INSERT INTO workflow_schema_version (version) VALUES ($1)`, len(migrations)+1); err != nil {
		t.Fatal(err)
	}
	if err := migrate(ctx, pool, newQualifier(schema)); err == nil || !strings.Contains(err.Error(), "newer") {
		t.Fatalf("migrate over newer schema err = %v", err)
	}
}

// TestMigrateKeepsTheRulesRecords applies the migrations before the World
// rules' records moved into the SDK's tables, writes a record of each kind
// into the tables they leave, migrates, and reads each back through the
// World.
func TestMigrateKeepsTheRulesRecords(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	pool := testPool(t, url, schema)
	ctx := context.Background()
	if err := migrateTo(ctx, pool, newQualifier(schema), migrations[:3]); err != nil {
		t.Fatal(err)
	}
	owner, claimant, refused := worlds.NewRunID(), worlds.NewRunID(), worlds.NewRunID()
	until := time.Now().Add(time.Hour).Truncate(time.Millisecond).UTC()
	disposed, err := worlds.EncodeEventData(worlds.EventTypeHookDisposed, []byte(`{"token":"tok-b","forceClaimedBy":{"runId":"`+string(claimant)+`","hookId":"hook_c"}}`))
	if err != nil {
		t.Fatal(err)
	}
	for _, statement := range []struct {
		query string
		args  []any
	}{
		{`INSERT INTO workflow_runs (id, status, name, spec_version) VALUES ($1, 'running', 'w', 2), ($2, 'running', 'w', 2)`, []any{owner, claimant}},
		{`INSERT INTO workflow_event_slots (run_id) VALUES ($1), ($2)`, []any{owner, claimant}},
		{`INSERT INTO workflow_hooks (run_id, hook_id, token, metadata_slot, resume_context) VALUES ($1, 'hook_a', 'tok-a', 0, $2)`, []any{owner, encodeResumeContext(worlds.HookResumeContext{WorkflowName: "w"})}},
		{`INSERT INTO workflow_hook_tokens (token, hook_id, run_id, retention_until) VALUES ('tok-a', 'hook_a', $1, $2)`, []any{owner, until}},
		{`INSERT INTO workflow_events (run_id, id, type, correlation_id, resume_id) VALUES ($1, $2, 'hook_received', 'hook_a', 'resume_a')`, []any{owner, worlds.EventIDForSlot(2)}},
		{`INSERT INTO workflow_hook_resumes (run_id, resume_id, hook_id, slot, payload_digest) VALUES ($1, 'resume_a', 'hook_a', 2, 'digest')`, []any{owner}},
		{`INSERT INTO workflow_events (run_id, id, type, correlation_id, payload_cbor) VALUES ($1, $2, 'hook_disposed', 'hook_b', $3)`, []any{owner, worlds.EventIDForSlot(3), disposed}},
		{`INSERT INTO workflow_hook_disposals (hook_id, run_id) VALUES ('hook_b', $1)`, []any{owner}},
		{`INSERT INTO workflow_start_hook_rejections (run_id, token, conflicting_run_id) VALUES ($1, 'tok-r', $2)`, []any{refused, owner}},
		{`INSERT INTO workflow_rate_limits (key, tat_us) VALUES ('rk', 123)`, nil},
		{`INSERT INTO workflow_lock_keys (key, state) VALUES ('lk', '{"lastToken":5,"lastSeq":2,"entries":{}}')`, nil},
		{`INSERT INTO workflow_lock_calls (run_id, correlation_id, key, concurrency, lease_ttl_ms) VALUES ($1, 'lock_1', 'lk', 1, 1000)`, []any{owner}},
		{`INSERT INTO workflow_lock_ticks (id, key, deployment_id) VALUES ('lk:tick', 'lk', 'dep')`, nil},
	} {
		if _, err := pool.Exec(ctx, statement.query, statement.args...); err != nil {
			t.Fatalf("%s: %v", statement.query, err)
		}
	}
	world := testWorld(t, pool, Config{})
	read := func(read protocol.RulesRead) protocol.RulesRecord {
		t.Helper()
		var record protocol.RulesRecord
		err := pgx.BeginFunc(ctx, world.pool, func(tx pgx.Tx) error {
			var err error
			record, err = world.newRulesStore(tx, "", nil).Read(ctx, read)
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		return record
	}
	if record := read(protocol.RulesRead{Token: &protocol.RulesReadToken{Token: "tok-a"}}); record.Token == nil || record.Token.Owner.HookID != "hook_a" || record.Token.Owner.RunID != protocol.RunID(owner) ||
		record.Token.Owner.RetentionUntil == nil || int64(*record.Token.Owner.RetentionUntil) != until.UnixMilli() {
		t.Errorf("token = %+v", record.Token)
	}
	if hook, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenParams{Token: "tok-a"}); err != nil || hook.HookID != "hook_a" {
		t.Errorf("hook of the token = %+v err=%v", hook, err)
	}
	if record := read(protocol.RulesRead{Resume: &protocol.RulesReadResume{RunID: protocol.RunID(owner), ResumeID: "resume_a"}}); record.Resume == nil || record.Resume.Resume.HookID != "hook_a" ||
		record.Resume.Resume.Slot != 2 || record.Resume.Resume.PayloadDigest == nil || *record.Resume.Resume.PayloadDigest != "digest" {
		t.Errorf("resume = %+v", record.Resume)
	}
	if record := read(protocol.RulesRead{Disposal: &protocol.RulesReadDisposal{HookID: "hook_b"}}); record.Disposal == nil || record.Disposal.Disposal.RunID != protocol.RunID(owner) ||
		record.Disposal.Disposal.ForceClaimedBy == nil || record.Disposal.Disposal.ForceClaimedBy.RunID != protocol.RunID(claimant) || record.Disposal.Disposal.ForceClaimedBy.HookID != "hook_c" {
		t.Errorf("disposal = %+v", record.Disposal)
	}
	if record := read(protocol.RulesRead{StartHookRejection: &protocol.RulesReadStartHookRejection{RunID: protocol.RunID(refused)}}); record.StartHookRejection == nil ||
		record.StartHookRejection.Rejection.Token != "tok-r" || record.StartHookRejection.Rejection.ConflictingRunID != protocol.RunID(owner) {
		t.Errorf("start hook rejection = %+v", record.StartHookRejection)
	}
	if record := read(protocol.RulesRead{RateKey: &protocol.RulesReadRateKey{Key: "rk"}}); record.RateKey == nil || record.RateKey.State.TatUs != 123 {
		t.Errorf("rate key = %+v", record.RateKey)
	}
	if record := read(protocol.RulesRead{LockKey: &protocol.RulesReadLockKey{Key: "lk", Tag: schema}}); record.LockKey == nil || record.LockKey.State.LastToken != 5 || record.LockKey.State.LastSeq != 2 {
		t.Errorf("lock key = %+v", record.LockKey)
	}
	if record := read(protocol.RulesRead{LockCall: &protocol.RulesReadLockCall{RunID: protocol.RunID(owner), CorrelationID: "lock_1"}}); record.LockCall == nil || record.LockCall.Call.Key != "lk" || record.LockCall.Call.Tag != schema {
		t.Errorf("lock call = %+v", record.LockCall)
	}
	if record := read(protocol.RulesRead{LockTick: &protocol.RulesReadLockTick{ID: "lk:tick"}}); record.LockTick == nil || record.LockTick.Tick.Key != "lk" || record.LockTick.Tick.Tag != schema {
		t.Errorf("lock tick = %+v", record.LockTick)
	}
}

// TestSchemaQualifiesEveryTable uses a pool without the test schema on its
// search path, so a statement that does not name the World's schema fails.
func TestSchemaQualifiesEveryTable(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	pool, err := pgxpool.New(context.Background(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	world := testWorld(t, pool, Config{Schema: schema})
	ctx := context.Background()
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(ctx, worlds.EventRunCreatedRequest{RunID: runID, WorkflowName: "qualified", Input: []byte(`"in"`)}); err != nil {
		t.Fatal(err)
	}
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateParams{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: "hook_q", Data: []byte(`{"token":"qualified"}`)}}); err != nil {
		t.Fatal(err)
	}
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteParams{RunID: runID, Name: "out", Chunk: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	if run, err := world.RunsGet(ctx, worlds.RunsGetParams{RunID: runID}); err != nil || string(run.Input) != `"in"` {
		t.Fatalf("run = %+v err=%v", run, err)
	}
	if _, err := world.HooksGetByToken(ctx, worlds.HooksGetByTokenParams{Token: "qualified"}); err != nil {
		t.Fatal(err)
	}
	var tables int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM information_schema.tables WHERE table_schema = $1 AND table_name LIKE 'workflow_%'`, schema).Scan(&tables); err != nil || tables != 16 {
		t.Fatalf("tables in %s = %d err=%v", schema, tables, err)
	}
}

// TestSchemaIndexesAndColumns checks the indexes the migration creates, by
// name, and the columns whose shape the World relies on.
func TestSchemaIndexesAndColumns(t *testing.T) {
	t.Parallel()
	url, schema := testSchema(t)
	pool := testPool(t, url, schema)
	ctx := context.Background()
	if err := migrate(ctx, pool, newQualifier(schema)); err != nil {
		t.Fatal(err)
	}
	rows, err := pool.Query(ctx, `SELECT indexname FROM pg_indexes WHERE schemaname = $1 AND indexname NOT LIKE '%_pkey' ORDER BY indexname`, schema)
	if err != nil {
		t.Fatal(err)
	}
	got, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"workflow_events_correlation_id_index",
		"workflow_events_correlation_index",
		"workflow_events_hook_resume_unique",
		"workflow_hooks_run_id_index",
		"workflow_hooks_token_claim_unique",
		"workflow_hooks_token_index",
		"workflow_queue_claim_index",
		"workflow_queue_idempotency_key_unique",
		"workflow_queue_run_id_index",
		"workflow_queue_running_unique",
		"workflow_runs_data_expiry_idx",
		"workflow_runs_name_index",
		"workflow_runs_retention_idx",
		"workflow_runs_status_index",
		"workflow_start_hook_admissions_created_at_index",
		"workflow_steps_status_index",
		"workflow_stream_chunks_run_id_index",
		"workflow_waits_run_id_index",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("indexes = %q\nwant %q", got, want)
	}
	column := func(table, name string) (dataType string, nullable bool, found bool) {
		var isNullable string
		err := pool.QueryRow(ctx, `SELECT data_type, is_nullable FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2 AND column_name = $3`, schema, table, name).Scan(&dataType, &isNullable)
		if errors.Is(err, pgx.ErrNoRows) {
			return "", false, false
		}
		if err != nil {
			t.Fatal(err)
		}
		return dataType, isNullable == "YES", true
	}
	if dataType, nullable, _ := column("workflow_stream_chunks", "run_id"); dataType != "character varying" || !nullable {
		t.Errorf("workflow_stream_chunks.run_id is %s, nullable %v", dataType, nullable)
	}
	if dataType, _, _ := column("workflow_hooks", "claimed_from"); dataType != "bytea" {
		t.Errorf("workflow_hooks.claimed_from is %s", dataType)
	}
	// A lock key's state keeps the order of its entries.
	if dataType, _, _ := column("workflow_lock_keys", "state"); dataType != "json" {
		t.Errorf("workflow_lock_keys.state is %s", dataType)
	}
	if dataType, nullable, _ := column("workflow_events", "consumed_through"); dataType != "integer" || !nullable {
		t.Errorf("workflow_events.consumed_through is %s, nullable %v", dataType, nullable)
	}
	if dataType, nullable, _ := column("workflow_runs", "spec_version"); dataType != "integer" || !nullable {
		t.Errorf("workflow_runs.spec_version is %s, nullable %v", dataType, nullable)
	}
	if dataType, nullable, _ := column("workflow_hooks", "claims_token"); dataType != "boolean" || nullable {
		t.Errorf("workflow_hooks.claims_token is %s, nullable %v", dataType, nullable)
	}
	for _, table := range []string{"workflow_rate_limits", "workflow_lock_keys", "workflow_lock_calls", "workflow_lock_ticks"} {
		if dataType, nullable, _ := column(table, "scope"); dataType != "character varying" || nullable {
			t.Errorf("%s.scope is %s, nullable %v", table, dataType, nullable)
		}
	}
	// A queued message does not expire.
	if _, _, found := column("workflow_queue", "expires_at"); found {
		t.Error("workflow_queue has an expires_at column")
	}
}
