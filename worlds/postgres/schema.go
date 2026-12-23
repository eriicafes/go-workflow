package postgresworld

import (
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// defaultSchema is the schema the World's tables live in.
const defaultSchema = "workflow"

// schemaLockKey serializes migrations across processes sharing a database.
const schemaLockKey int64 = 0x676f5f776f726b66

// migrations are applied in order, and the index plus one is the recorded
// version. Never edit a released migration, append a new one instead.
//
// The tables are the Workflow SDK's Postgres World tables, in the World's
// schema, which every statement names as "workflow." and qualify rewrites.
// They differ where Go needs it:
//   - Payloads are stored once, in the events. The run, step, and hook views
//     name the slots of the events carrying them, and reads join
//     workflow_events. A run's input is always slot 1, its run_created.
//   - An event's data is payload_cbor, Go's own CBOR from
//     worlds.EncodeEventData, with payloads as raw bytes. There are no jsonb
//     twins.
//   - Steps are keyed by run and step: the World rules read a step by its
//     run and step ID, and a step ID is unique only within its run. That key
//     leads with the run, so there is no separate index on a step's run.
//   - Hooks fill in resume_context, the run's workflow, deployment, public
//     key, and spec version, which wake the run, where the SDK leaves it
//     empty, and have no owner_id, project_id, or environment.
//   - workflow_runs.data_purged records that a run's rows no longer hold its
//     data, so the World rules do not purge it again, and
//     workflow_runs_data_expiry_idx finds the runs whose expired_at deadline
//     has passed with their data still there.
//   - There are no snapshot, invocation, dynamic workflow code, job lock
//     holder, delivery lease, or graphile-worker tables, and runs carry no
//     job or app prefix and no wake_pending. workflow_queue is Go's own
//     queue, workflow_settings holds its key, and workflow_lock_ticks names
//     the scope, key, and deployment of each lock tick.
//   - A rate limit key, lock key, lock call, and lock tick's scope is the
//     World's schema name, the World rules' tag.
//   - A lock key's state is json rather than jsonb, which keeps the order
//     of its entries, a JSON object's keys.
//   - workflow_events has no workflow_events_entity_creation_unique: the
//     World rules append an attr_set from a step or another non-workflow
//     writer whatever its correlation ID, so that index would refuse what
//     they accept. Beside the SDK's correlation_id index, workflow_events
//     has one on (run_id, correlation_id, id) for the reads of a run's
//     events by correlation ID.
//
// The World rules' records live in these tables: a token's owner is the
// hook row that claims it (claims_token), a committed hook resume is its
// hook_received event, with its digest, a disposal is the hook's
// hook_disposed event, and a refused start hook admission is a rejected
// workflow_start_hook_admissions row.
//
// A queue row keeps its message across redeliveries: payload holds the SDK
// queue name, message and options, with the message's creation time and the
// delivery count its current job began at, queue_name is the worker queue it
// is routed to, deliveries counts every delivery and fences its lease, and
// handoffs counts the deliveries that are not attempts. An idempotency key deduplicates while its
// message lives, and running marks the one serialized flow of a run that
// executes. A message does not expire.
var migrations = []string{`
CREATE TYPE workflow.status AS ENUM ('pending', 'running', 'completed', 'failed', 'cancelled');
CREATE TYPE workflow.step_status AS ENUM ('pending', 'running', 'completed', 'failed', 'cancelled');
CREATE TYPE workflow.wait_status AS ENUM ('waiting', 'completed');

CREATE TABLE workflow.workflow_runs (
	id varchar PRIMARY KEY,
	deployment_id varchar NOT NULL DEFAULT '',
	status workflow.status NOT NULL,
	name varchar NOT NULL,
	spec_version integer NOT NULL,
	execution_context_cbor bytea,
	error_code varchar,
	attributes jsonb NOT NULL DEFAULT '{}'::jsonb,
	encryption_public_key varchar,
	start_hook_cbor bytea,
	result_slot bigint,
	data_purged boolean NOT NULL DEFAULT false,
	created_at timestamptz NOT NULL DEFAULT now(),
	updated_at timestamptz NOT NULL DEFAULT now(),
	completed_at timestamptz,
	started_at timestamptz,
	expired_at timestamptz
);
CREATE INDEX workflow_runs_name_index ON workflow.workflow_runs (name);
CREATE INDEX workflow_runs_status_index ON workflow.workflow_runs (status);
CREATE INDEX workflow_runs_expired_index ON workflow.workflow_runs (expired_at) WHERE expired_at IS NOT NULL AND NOT data_purged;

CREATE TABLE workflow.workflow_events (
	id varchar NOT NULL,
	type varchar NOT NULL,
	correlation_id varchar,
	created_at timestamptz NOT NULL DEFAULT now(),
	run_id varchar NOT NULL,
	payload_cbor bytea,
	spec_version integer,
	resume_id varchar,
	resume_payload_digest varchar,
	consumed_through bigint,
	PRIMARY KEY (run_id, id)
);
CREATE INDEX workflow_events_correlation_id_index ON workflow.workflow_events (correlation_id);
CREATE UNIQUE INDEX workflow_events_hook_resume_unique ON workflow.workflow_events (run_id, resume_id)
	WHERE type = 'hook_received' AND resume_id IS NOT NULL;
CREATE UNIQUE INDEX workflow_events_entity_creation_unique ON workflow.workflow_events (run_id, correlation_id, type)
	WHERE type IN ('step_created', 'hook_created', 'wait_created', 'attr_set');

-- The in-band writer fence of a run: positions accepted from in-band
-- writes, run_created included. A run's next position is its highest event
-- id plus one, read under this row's lock.
CREATE TABLE workflow.workflow_event_slots (
	run_id varchar PRIMARY KEY,
	seq_in_band integer NOT NULL DEFAULT 1
);

-- A start hook candidate's permanent decision: accepted, or rejected because
-- conflicting_run_id held its token. It is written in the transaction that
-- decides it.
CREATE TABLE workflow.workflow_start_hook_admissions (
	run_id varchar PRIMARY KEY,
	token varchar NOT NULL,
	decision varchar NOT NULL,
	conflicting_run_id varchar,
	created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX workflow_start_hook_admissions_created_at_index ON workflow.workflow_start_hook_admissions (created_at);

CREATE TABLE workflow.workflow_steps (
	run_id varchar NOT NULL,
	step_id varchar NOT NULL,
	step_name varchar NOT NULL,
	status workflow.step_status NOT NULL,
	input_slot bigint NOT NULL,
	output_slot bigint,
	error_slot bigint,
	attempt integer NOT NULL DEFAULT 0,
	started_at timestamptz,
	completed_at timestamptz,
	created_at timestamptz NOT NULL DEFAULT now(),
	updated_at timestamptz NOT NULL DEFAULT now(),
	retry_after timestamptz,
	spec_version integer,
	PRIMARY KEY (run_id, step_id)
);
CREATE INDEX workflow_steps_status_index ON workflow.workflow_steps (status);

CREATE TABLE workflow.workflow_hooks (
	run_id varchar NOT NULL,
	hook_id varchar PRIMARY KEY,
	token varchar NOT NULL,
	created_at timestamptz NOT NULL DEFAULT now(),
	token_retention_until timestamptz,
	metadata_slot bigint NOT NULL,
	spec_version integer,
	is_webhook boolean DEFAULT true,
	is_system boolean DEFAULT false,
	claimed_from bytea,
	claims_token boolean NOT NULL DEFAULT false,
	resume_context bytea NOT NULL
);
CREATE INDEX workflow_hooks_run_id_index ON workflow.workflow_hooks (run_id);
CREATE INDEX workflow_hooks_token_index ON workflow.workflow_hooks (token);
CREATE UNIQUE INDEX workflow_hooks_token_claim_unique ON workflow.workflow_hooks (token) WHERE claims_token;

CREATE TABLE workflow.workflow_waits (
	wait_id varchar PRIMARY KEY,
	run_id varchar NOT NULL,
	status workflow.wait_status NOT NULL,
	resume_at timestamptz,
	completed_at timestamptz,
	created_at timestamptz NOT NULL DEFAULT now(),
	updated_at timestamptz NOT NULL DEFAULT now(),
	spec_version integer
);
CREATE INDEX workflow_waits_run_id_index ON workflow.workflow_waits (run_id);

-- A stream's chunks are ordered by their chnk_<ULID> id. An eof chunk, with
-- empty data, closes the stream. Every chunk is written with its run.
CREATE TABLE workflow.workflow_stream_chunks (
	id varchar NOT NULL,
	stream_id varchar NOT NULL,
	run_id varchar,
	data bytea NOT NULL,
	created_at timestamptz NOT NULL DEFAULT now(),
	eof boolean NOT NULL,
	PRIMARY KEY (stream_id, id)
);
CREATE INDEX workflow_stream_chunks_run_id_index ON workflow.workflow_stream_chunks (run_id);

CREATE TABLE workflow.workflow_queue (
	id text PRIMARY KEY,
	run_id text NOT NULL,
	step_id text,
	idempotency_key text NOT NULL DEFAULT '',
	payload bytea NOT NULL,
	serialized boolean NOT NULL DEFAULT false,
	not_before timestamptz NOT NULL,
	deliveries integer NOT NULL DEFAULT 0,
	handoffs integer NOT NULL DEFAULT 0,
	lease_until timestamptz,
	running boolean NOT NULL DEFAULT false,
	created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX workflow_queue_claim_index ON workflow.workflow_queue (not_before, id);
CREATE INDEX workflow_queue_run_id_index ON workflow.workflow_queue (run_id);
CREATE UNIQUE INDEX workflow_queue_idempotency_key_unique ON workflow.workflow_queue (run_id, idempotency_key) WHERE idempotency_key <> '';
CREATE UNIQUE INDEX workflow_queue_running_unique ON workflow.workflow_queue (run_id) WHERE running;

-- A rate limit key's next free slot, GCRA's tat, in microseconds since the
-- Unix epoch. NULL is an idle key, the same as no row: a reservation inserts
-- the row before it locks it.
CREATE TABLE workflow.workflow_rate_limits (
	key varchar PRIMARY KEY,
	tat_us bigint
);

-- A lock key's worlds.LockKeyState: its open calls and counters, as JSON
-- that keeps the order of its entries. A write on a key inserts the row if
-- missing, then locks it before it reads the state. Never deleted, so a
-- key's fencing tokens only go up.
CREATE TABLE workflow.workflow_lock_keys (
	key varchar PRIMARY KEY,
	state json NOT NULL
);

-- Each lock call of a run: its key, so the run's end closes them all, what
-- it asked for, and, once it ended, how, for as long as its run lives.
CREATE TABLE workflow.workflow_lock_calls (
	run_id varchar NOT NULL,
	correlation_id varchar NOT NULL,
	key varchar NOT NULL,
	concurrency bigint NOT NULL,
	lease_ttl_ms bigint NOT NULL,
	closed_reason varchar,
	fencing_token bigint,
	closed_at_ms bigint,
	PRIMARY KEY (run_id, correlation_id)
);

-- The lock ticks the World named: the key and deployment whose queue each
-- serves.
CREATE TABLE workflow.workflow_lock_ticks (
	id varchar PRIMARY KEY,
	key varchar NOT NULL,
	deployment_id varchar NOT NULL
);
`, `
-- The runs Config.MetadataRetention deleted, so a late message for one is
-- refused instead of creating it again.
CREATE TABLE workflow.workflow_swept_runs (
	run_id varchar PRIMARY KEY,
	swept_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX workflow_runs_completed_index ON workflow.workflow_runs (completed_at) WHERE completed_at IS NOT NULL;
-- Values the World keeps once per database, such as the app's queue key.
CREATE TABLE workflow.workflow_settings (
	name varchar PRIMARY KEY,
	value text NOT NULL
);
`, `
-- The records the World rules read and write beside the runs, steps, waits,
-- hooks, lock and rate limit keys, and lock calls: each hook token's owner,
-- each disposed hook, each committed hook resume, and each refused start
-- hook admission. A token's row holds its owner until a claim takes it or
-- the owner's run ends without retaining it.
CREATE TABLE workflow.workflow_hook_tokens (
	token varchar PRIMARY KEY,
	hook_id varchar NOT NULL,
	run_id varchar NOT NULL,
	retention_until timestamptz
);
CREATE INDEX workflow_hook_tokens_run_id_index ON workflow.workflow_hook_tokens (run_id);
INSERT INTO workflow.workflow_hook_tokens (token, hook_id, run_id, retention_until)
	SELECT token, hook_id, run_id, token_retention_until FROM workflow.workflow_hooks WHERE claims_token;

CREATE TABLE workflow.workflow_hook_disposals (
	hook_id varchar PRIMARY KEY,
	run_id varchar NOT NULL,
	force_claimed_by bytea
);
CREATE INDEX workflow_hook_disposals_run_id_index ON workflow.workflow_hook_disposals (run_id);
INSERT INTO workflow.workflow_hook_disposals (hook_id, run_id)
	SELECT DISTINCT correlation_id, run_id FROM workflow.workflow_events WHERE type = 'hook_disposed' AND correlation_id IS NOT NULL
	ON CONFLICT DO NOTHING;

CREATE TABLE workflow.workflow_hook_resumes (
	run_id varchar NOT NULL,
	resume_id varchar NOT NULL,
	hook_id varchar NOT NULL,
	slot bigint NOT NULL,
	payload_digest varchar,
	PRIMARY KEY (run_id, resume_id)
);
INSERT INTO workflow.workflow_hook_resumes (run_id, resume_id, hook_id, slot, payload_digest)
	SELECT run_id, resume_id, correlation_id, substr(id, 6)::bigint, resume_payload_digest FROM workflow.workflow_events
	WHERE type = 'hook_received' AND resume_id IS NOT NULL;

CREATE TABLE workflow.workflow_start_hook_rejections (
	run_id varchar PRIMARY KEY,
	token varchar NOT NULL,
	conflicting_run_id varchar NOT NULL
);
INSERT INTO workflow.workflow_start_hook_rejections (run_id, token, conflicting_run_id)
	SELECT run_id, token, conflicting_run_id FROM workflow.workflow_start_hook_admissions WHERE decision = 'rejected' AND conflicting_run_id IS NOT NULL;
DROP TABLE workflow.workflow_start_hook_admissions;

DROP INDEX workflow.workflow_hooks_token_claim_unique;
DROP INDEX workflow.workflow_hooks_token_index;
ALTER TABLE workflow.workflow_hooks DROP COLUMN claims_token;
DROP INDEX workflow.workflow_events_hook_resume_unique;
DROP INDEX workflow.workflow_events_entity_creation_unique;
DROP INDEX workflow.workflow_events_correlation_id_index;
ALTER TABLE workflow.workflow_events DROP COLUMN resume_payload_digest;
CREATE INDEX workflow_events_correlation_index ON workflow.workflow_events (run_id, correlation_id, id);
`, `
-- A token's owner is the hook row that claims it, with its retention.
ALTER TABLE workflow.workflow_hooks ADD COLUMN claims_token boolean NOT NULL DEFAULT false;
UPDATE workflow.workflow_hooks h SET claims_token = true, token_retention_until = t.retention_until
	FROM workflow.workflow_hook_tokens t WHERE t.hook_id = h.hook_id AND t.token = h.token;
CREATE INDEX workflow_hooks_token_index ON workflow.workflow_hooks (token);
CREATE UNIQUE INDEX workflow_hooks_token_claim_unique ON workflow.workflow_hooks (token) WHERE claims_token;
ALTER TABLE workflow.workflow_hooks ALTER COLUMN resume_context DROP NOT NULL;
DROP TABLE workflow.workflow_hook_tokens;

-- A committed hook resume is its hook_received, which records the
-- payload's digest.
ALTER TABLE workflow.workflow_events ADD COLUMN resume_payload_digest varchar;
UPDATE workflow.workflow_events e SET resume_id = r.resume_id, resume_payload_digest = r.payload_digest
	FROM workflow.workflow_hook_resumes r
	WHERE e.run_id = r.run_id AND e.id = 'evnt_' || lpad(r.slot::text, 26, '0') AND e.type = 'hook_received';
CREATE UNIQUE INDEX workflow_events_hook_resume_unique ON workflow.workflow_events (run_id, resume_id)
	WHERE type = 'hook_received' AND resume_id IS NOT NULL;
DROP TABLE workflow.workflow_hook_resumes;

-- A hook's disposal is its hook_disposed, found by its correlation ID.
CREATE INDEX workflow_events_correlation_id_index ON workflow.workflow_events (correlation_id);
DROP TABLE workflow.workflow_hook_disposals;
ALTER TABLE workflow.workflow_events ALTER COLUMN consumed_through TYPE integer;

-- A start hook candidate's decision: accepted, written with the run it
-- admits, or rejected because conflicting_run_id held its token.
CREATE TABLE workflow.workflow_start_hook_admissions (
	run_id varchar PRIMARY KEY,
	token varchar NOT NULL,
	decision varchar NOT NULL,
	conflicting_run_id varchar,
	created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX workflow_start_hook_admissions_created_at_index ON workflow.workflow_start_hook_admissions (created_at);
INSERT INTO workflow.workflow_start_hook_admissions (run_id, token, decision, conflicting_run_id)
	SELECT run_id, token, 'rejected', conflicting_run_id FROM workflow.workflow_start_hook_rejections;
DROP TABLE workflow.workflow_start_hook_rejections;

-- Rate limit and lock keys, lock calls and lock ticks are scoped to the
-- World's schema name.
ALTER TABLE workflow.workflow_rate_limits ADD COLUMN scope varchar NOT NULL DEFAULT {{scope}};
ALTER TABLE workflow.workflow_rate_limits ALTER COLUMN scope DROP DEFAULT;
ALTER TABLE workflow.workflow_rate_limits DROP CONSTRAINT workflow_rate_limits_pkey, ADD PRIMARY KEY (scope, key);
ALTER TABLE workflow.workflow_lock_keys ADD COLUMN scope varchar NOT NULL DEFAULT {{scope}};
ALTER TABLE workflow.workflow_lock_keys ALTER COLUMN scope DROP DEFAULT;
ALTER TABLE workflow.workflow_lock_keys DROP CONSTRAINT workflow_lock_keys_pkey, ADD PRIMARY KEY (scope, key);
ALTER TABLE workflow.workflow_lock_calls ADD COLUMN scope varchar NOT NULL DEFAULT {{scope}};
ALTER TABLE workflow.workflow_lock_calls ALTER COLUMN scope DROP DEFAULT;
ALTER TABLE workflow.workflow_lock_ticks ADD COLUMN scope varchar NOT NULL DEFAULT {{scope}};
ALTER TABLE workflow.workflow_lock_ticks ALTER COLUMN scope DROP DEFAULT;

ALTER TABLE workflow.workflow_runs ALTER COLUMN spec_version DROP NOT NULL;
ALTER INDEX workflow.workflow_runs_completed_index RENAME TO workflow_runs_retention_idx;
ALTER INDEX workflow.workflow_runs_expired_index RENAME TO workflow_runs_data_expiry_idx;
`}

// qualifier rewrites the "workflow." of the World's statements to its
// schema. scope is the schema's name, the scope of the World's rate limit
// and lock keys.
type qualifier struct{ prefix, scope string }

func newQualifier(schema string) qualifier {
	return qualifier{prefix: pgx.Identifier{schema}.Sanitize() + ".", scope: schema}
}

// q returns statement naming the World's schema.
func (s qualifier) q(statement string) string {
	if s.prefix == `"`+defaultSchema+`".` {
		return statement
	}
	return strings.ReplaceAll(statement, "workflow.", s.prefix)
}

// migrate creates the schema and applies pending migrations in one
// transaction under a transaction-scoped advisory lock, so concurrent
// processes migrate once.
func migrate(ctx context.Context, pool *pgxpool.Pool, schema qualifier) error {
	return migrateTo(ctx, pool, schema, migrations)
}

// migrateTo creates the schema and applies the pending migrations of list,
// as migrate does.
func migrateTo(ctx context.Context, pool *pgxpool.Pool, schema qualifier, list []string) error {
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, schemaLockKey); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS "+strings.TrimSuffix(schema.prefix, ".")); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, schema.q(`CREATE TABLE IF NOT EXISTS workflow.workflow_schema_version (
			version integer PRIMARY KEY,
			applied_at timestamptz NOT NULL DEFAULT now()
		)`)); err != nil {
			return err
		}
		var current int
		if err := tx.QueryRow(ctx, schema.q(`SELECT coalesce(max(version), 0) FROM workflow.workflow_schema_version`)).Scan(&current); err != nil {
			return err
		}
		if current > len(list) {
			return fmt.Errorf("database schema version %d is newer than supported version %d", current, len(list))
		}
		for version := current + 1; version <= len(list); version++ {
			statement := strings.ReplaceAll(schema.q(list[version-1]), "{{scope}}", literal(schema.scope))
			if _, err := tx.Exec(ctx, statement); err != nil {
				return fmt.Errorf("migration %d: %w", version, err)
			}
			if _, err := tx.Exec(ctx, schema.q(`INSERT INTO workflow.workflow_schema_version (version) VALUES ($1)`), version); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("workflow/postgres: migrate: %w", err)
	}
	return nil
}

// literal returns s as an SQL string literal.
func literal(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}
