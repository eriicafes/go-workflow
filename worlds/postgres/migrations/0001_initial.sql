CREATE TYPE workflow.status AS ENUM ('pending', 'running', 'completed', 'failed', 'cancelled');
CREATE TYPE workflow.step_status AS ENUM ('pending', 'running', 'completed', 'failed', 'cancelled');
CREATE TYPE workflow.wait_status AS ENUM ('waiting', 'completed');

CREATE TABLE workflow.workflow_runs (
	id varchar PRIMARY KEY,
	output_cbor bytea,
	deployment_id varchar NOT NULL,
	status workflow.status NOT NULL,
	name varchar NOT NULL,
	spec_version varchar,
	execution_context_cbor bytea,
	input_cbor bytea,
	error_cbor bytea,
	error_code varchar,
	attributes jsonb NOT NULL DEFAULT '{}'::jsonb,
	encryption_public_key varchar,
	job_prefix varchar,
	app_prefix varchar,
	wake_pending boolean NOT NULL DEFAULT false,
	start_hook_cbor bytea,
	created_at timestamptz NOT NULL DEFAULT now(),
	updated_at timestamptz NOT NULL DEFAULT now(),
	completed_at timestamptz,
	started_at timestamptz,
	expired_at timestamptz
);
CREATE INDEX workflow_runs_name_index ON workflow.workflow_runs (name);
CREATE INDEX workflow_runs_status_index ON workflow.workflow_runs (status);
CREATE INDEX workflow_runs_retention_idx ON workflow.workflow_runs (completed_at)
	WHERE completed_at IS NOT NULL;
CREATE INDEX workflow_runs_data_retention_idx ON workflow.workflow_runs (completed_at)
	WHERE completed_at IS NOT NULL AND expired_at IS NULL;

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
	consumed_through integer,
	CONSTRAINT workflow_events_run_id_id_pk PRIMARY KEY (run_id, id)
);
CREATE INDEX workflow_events_correlation_id_index ON workflow.workflow_events (correlation_id);
CREATE INDEX workflow_events_run_correlation_index ON workflow.workflow_events (run_id, correlation_id, id);
CREATE UNIQUE INDEX workflow_events_entity_creation_unique ON workflow.workflow_events (run_id, correlation_id, type)
	WHERE type IN ('step_created', 'hook_created', 'wait_created', 'attr_set');
CREATE UNIQUE INDEX workflow_events_hook_resume_unique ON workflow.workflow_events (run_id, resume_id)
	WHERE type = 'hook_received' AND resume_id IS NOT NULL;

CREATE TABLE workflow.workflow_event_slots (
	run_id varchar PRIMARY KEY,
	seq_in_band integer NOT NULL DEFAULT 1
);

CREATE TABLE workflow.workflow_rate_limits (
	scope varchar NOT NULL,
	key varchar NOT NULL,
	tat_us bigint,
	CONSTRAINT workflow_rate_limits_scope_key_pk PRIMARY KEY (scope, key)
);

CREATE TABLE workflow.workflow_lock_keys (
	scope varchar NOT NULL,
	key varchar NOT NULL,
	state jsonb NOT NULL,
	CONSTRAINT workflow_lock_keys_scope_key_pk PRIMARY KEY (scope, key)
);

CREATE TABLE workflow.workflow_lock_calls (
	run_id varchar NOT NULL,
	correlation_id varchar NOT NULL,
	scope varchar NOT NULL,
	key varchar NOT NULL,
	concurrency bigint NOT NULL,
	lease_ttl_ms bigint NOT NULL,
	closed_reason varchar,
	fencing_token bigint,
	closed_at_ms bigint,
	CONSTRAINT workflow_lock_calls_run_id_correlation_id_pk PRIMARY KEY (run_id, correlation_id)
);

CREATE TABLE workflow.workflow_start_hook_admissions (
	run_id varchar PRIMARY KEY,
	token varchar NOT NULL,
	decision varchar NOT NULL,
	conflicting_run_id varchar,
	created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX workflow_start_hook_admissions_created_at_index
	ON workflow.workflow_start_hook_admissions (created_at);

CREATE TABLE workflow.workflow_steps (
	run_id varchar NOT NULL,
	step_id varchar PRIMARY KEY,
	step_name varchar NOT NULL,
	status workflow.step_status NOT NULL,
	input_cbor bytea,
	output_cbor bytea,
	error_cbor bytea,
	attempt integer NOT NULL,
	started_at timestamptz,
	completed_at timestamptz,
	created_at timestamptz NOT NULL DEFAULT now(),
	updated_at timestamptz NOT NULL DEFAULT now(),
	retry_after timestamptz,
	spec_version integer
);
CREATE INDEX workflow_steps_run_id_index ON workflow.workflow_steps (run_id);
CREATE INDEX workflow_steps_status_index ON workflow.workflow_steps (status);

CREATE TABLE workflow.workflow_hooks (
	run_id varchar NOT NULL,
	hook_id varchar PRIMARY KEY,
	token varchar NOT NULL,
	owner_id varchar NOT NULL,
	project_id varchar NOT NULL,
	environment varchar NOT NULL,
	created_at timestamptz NOT NULL DEFAULT now(),
	token_retention_until timestamptz,
	metadata_cbor bytea,
	spec_version integer,
	is_webhook boolean DEFAULT true,
	is_system boolean DEFAULT false,
	resume_context bytea,
	claimed_from bytea,
	claims_token boolean NOT NULL DEFAULT false
);
CREATE INDEX workflow_hooks_run_id_index ON workflow.workflow_hooks (run_id);
CREATE INDEX workflow_hooks_token_index ON workflow.workflow_hooks (token);
CREATE UNIQUE INDEX workflow_hooks_token_claim_unique ON workflow.workflow_hooks (token)
	WHERE claims_token;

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

CREATE TABLE workflow.workflow_stream_chunks (
	id varchar NOT NULL,
	stream_id varchar NOT NULL,
	run_id varchar,
	data bytea NOT NULL,
	created_at timestamptz NOT NULL DEFAULT now(),
	eof boolean NOT NULL,
	CONSTRAINT workflow_stream_chunks_stream_id_id_pk PRIMARY KEY (stream_id, id)
);
CREATE INDEX workflow_stream_chunks_run_id_index ON workflow.workflow_stream_chunks (run_id);

CREATE TABLE workflow.workflow_swept_runs (
	run_id varchar PRIMARY KEY,
	swept_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE workflow.workflow_run_delivery_leases (
	run_id varchar PRIMARY KEY,
	owner_job_id bigint NOT NULL,
	wake jsonb,
	wake_resume boolean NOT NULL DEFAULT false,
	deferred jsonb NOT NULL DEFAULT '[]'::jsonb,
	claimed_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE workflow.workflow_stream_writers (
	stream_id varchar NOT NULL,
	writer_id varchar NOT NULL,
	run_id varchar NOT NULL,
	stored bigint NOT NULL,
	PRIMARY KEY (stream_id, writer_id)
);
CREATE INDEX workflow_stream_writers_run_id_index ON workflow.workflow_stream_writers (run_id);

-- Values the World keeps once per database, such as the app's queue key.
CREATE TABLE workflow.workflow_settings (
	name varchar PRIMARY KEY,
	value text NOT NULL
);
