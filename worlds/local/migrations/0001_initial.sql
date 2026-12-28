-- The Workflow SDK's local World schema, with rate limits and locks.

CREATE TABLE runs (
  run_id TEXT PRIMARY KEY,
  tag TEXT,
  workflow_name TEXT NOT NULL,
  status TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  seq INTEGER NOT NULL DEFAULT 0,
  seq_in_band INTEGER NOT NULL DEFAULT 1,
  output_slot INTEGER NOT NULL DEFAULT 0,
  error_slot INTEGER NOT NULL DEFAULT 0,
  doc BLOB NOT NULL
);
CREATE INDEX runs_by_created ON runs (created_at, run_id);
CREATE INDEX runs_by_status ON runs (status, created_at);

CREATE TABLE events (
  run_id TEXT NOT NULL,
  seq INTEGER NOT NULL,
  event_type TEXT NOT NULL,
  correlation_id TEXT,
  data BLOB,
  created_at INTEGER NOT NULL,
  spec_version INTEGER NOT NULL,
  resume_id TEXT,
  consumed_through INTEGER,
  PRIMARY KEY (run_id, seq)
) WITHOUT ROWID;
CREATE INDEX events_by_correlation ON events (run_id, correlation_id, seq);

CREATE TABLE steps (
  run_id TEXT NOT NULL,
  step_id TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  input_slot INTEGER NOT NULL DEFAULT 0,
  output_slot INTEGER NOT NULL DEFAULT 0,
  error_slot INTEGER NOT NULL DEFAULT 0,
  doc BLOB NOT NULL,
  PRIMARY KEY (run_id, step_id)
) WITHOUT ROWID;

CREATE TABLE waits (
  run_id TEXT NOT NULL,
  wait_id TEXT NOT NULL,
  doc TEXT NOT NULL,
  PRIMARY KEY (run_id, wait_id)
) WITHOUT ROWID;

CREATE TABLE hooks (
  hook_id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL,
  token TEXT NOT NULL,
  tag TEXT,
  created_at INTEGER NOT NULL,
  doc TEXT NOT NULL
);
CREATE INDEX hooks_by_run ON hooks (run_id);
CREATE INDEX hooks_by_token ON hooks (token);
CREATE INDEX hooks_by_created ON hooks (created_at, hook_id);

CREATE TABLE hook_disposals (
  hook_id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL,
  force_claimed_by TEXT
);
CREATE INDEX hook_disposals_by_run ON hook_disposals (run_id);

CREATE TABLE hook_tokens (
  token TEXT PRIMARY KEY,
  hook_id TEXT NOT NULL,
  run_id TEXT NOT NULL,
  retention_until INTEGER
);
CREATE INDEX hook_tokens_by_run ON hook_tokens (run_id);

CREATE TABLE hook_resumes (
  run_id TEXT NOT NULL,
  resume_id TEXT NOT NULL,
  hook_id TEXT NOT NULL,
  seq INTEGER NOT NULL,
  payload_digest TEXT,
  PRIMARY KEY (run_id, resume_id)
) WITHOUT ROWID;

CREATE TABLE start_hook_rejections (
  run_id TEXT PRIMARY KEY,
  tag TEXT,
  token TEXT NOT NULL,
  conflicting_run_id TEXT NOT NULL
);

CREATE TABLE stream_chunks (
  name TEXT NOT NULL,
  idx INTEGER NOT NULL,
  run_id TEXT,
  tag TEXT,
  data BLOB,
  eof INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (name, idx)
) WITHOUT ROWID;
CREATE INDEX stream_chunks_by_run ON stream_chunks (run_id);

-- One snapshot envelope per run, from worlds.EncodeSnapshotEnvelope.
CREATE TABLE snapshots (
  run_id TEXT PRIMARY KEY,
  envelope BLOB NOT NULL
);

-- Rate limit and lock keys are scoped to the tag of the World that made the
-- call, the empty tag when untagged.

-- A key's next free slot, in microseconds since the Unix epoch.
CREATE TABLE rate_limits (
  tag TEXT NOT NULL,
  key TEXT NOT NULL,
  tat_us INTEGER NOT NULL,
  PRIMARY KEY (tag, key)
) WITHOUT ROWID;

-- A key's worlds.LockKeyState as JSON. A row is never deleted: its lastToken
-- keeps the key's fencing tokens increasing.
CREATE TABLE locks (
  tag TEXT NOT NULL,
  key TEXT NOT NULL,
  state TEXT NOT NULL,
  PRIMARY KEY (tag, key)
) WITHOUT ROWID;

-- Every lock call a run made: the key it is on, so the run's end finds the
-- calls to reclaim, what it asked for, and how it ended once it did, as a
-- worlds.LockClosedCall in JSON.
CREATE TABLE lock_calls (
  run_id TEXT NOT NULL,
  correlation_id TEXT NOT NULL,
  tag TEXT NOT NULL,
  key TEXT NOT NULL,
  concurrency INTEGER NOT NULL,
  lease_ttl_ms INTEGER NOT NULL,
  closed TEXT,
  PRIMARY KEY (run_id, correlation_id)
) WITHOUT ROWID;

-- The key and deployment of each lock tick the World named.
CREATE TABLE lock_ticks (
  tick_id TEXT PRIMARY KEY,
  tag TEXT NOT NULL,
  key TEXT NOT NULL,
  deployment_id TEXT NOT NULL
) WITHOUT ROWID;
