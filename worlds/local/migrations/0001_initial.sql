CREATE TABLE runs (
  run_id TEXT PRIMARY KEY,
  tag TEXT,
  workflow_name TEXT NOT NULL,
  status TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  -- The highest event position in the run's log.
  seq INTEGER NOT NULL DEFAULT 0,
  -- The in-band writer fence (spec 9): positions accepted from in-band
  -- writes, run_created included.
  seq_in_band INTEGER NOT NULL DEFAULT 1,
  doc TEXT NOT NULL
);
CREATE INDEX runs_by_created ON runs (created_at, run_id);
CREATE INDEX runs_by_status ON runs (status, created_at);

CREATE TABLE events (
  run_id TEXT NOT NULL,
  seq INTEGER NOT NULL,
  event_type TEXT NOT NULL,
  correlation_id TEXT,
  doc TEXT NOT NULL,
  PRIMARY KEY (run_id, seq)
) WITHOUT ROWID;
-- Named by INDEXED BY in storage/store.ts: dropping or renaming it breaks correlation lookups.
CREATE INDEX events_by_correlation ON events (run_id, correlation_id, seq);

CREATE TABLE steps (
  run_id TEXT NOT NULL,
  step_id TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  doc TEXT NOT NULL,
  PRIMARY KEY (run_id, step_id)
) WITHOUT ROWID;

CREATE TABLE waits (
  run_id TEXT NOT NULL,
  wait_id TEXT NOT NULL,
  doc TEXT NOT NULL,
  PRIMARY KEY (run_id, wait_id)
) WITHOUT ROWID;

-- Live hooks, and hooks kept past their run's end by token retention.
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

-- Hooks whose disposal committed: disposal is permanent. A forced claim
-- names the hook that took the token.
CREATE TABLE hook_disposals (
  hook_id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL,
  force_claimed_by TEXT
);
CREATE INDEX hook_disposals_by_run ON hook_disposals (run_id);

-- Token ownership, unique across runs. A row outlives its hook's run while
-- the hook's token retention lasts.
CREATE TABLE hook_tokens (
  token TEXT PRIMARY KEY,
  hook_id TEXT NOT NULL,
  run_id TEXT NOT NULL,
  retention_until INTEGER
);
CREATE INDEX hook_tokens_by_run ON hook_tokens (run_id);

-- hook_received deduplication on (runId, resumeId).
CREATE TABLE hook_resumes (
  run_id TEXT NOT NULL,
  resume_id TEXT NOT NULL,
  hook_id TEXT NOT NULL,
  seq INTEGER NOT NULL,
  payload_digest TEXT,
  PRIMARY KEY (run_id, resume_id)
) WITHOUT ROWID;

-- A refused start({ hook }) candidate: its decision is permanent.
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

CREATE TABLE snapshots (
  run_id TEXT PRIMARY KEY,
  envelope BLOB NOT NULL
);

-- experimental_rateLimit(): each key's next free slot (GCRA's tat), in
-- epoch microseconds. Keys are scoped to the World's tag ('' untagged),
-- like everything else a tagged World sees.
CREATE TABLE rate_limits (
  tag TEXT NOT NULL,
  key TEXT NOT NULL,
  tat_us INTEGER NOT NULL,
  PRIMARY KEY (tag, key)
) WITHOUT ROWID;

-- experimental_lock(): each key's state (its open calls and its counters,
-- a LockKeyState as codec.encode writes it). Keys are scoped
-- to the World's tag ('' untagged), as rate_limits keys are. A row is
-- never deleted, even once the key has no open calls: its lastToken keeps
-- the key's fencing tokens increasing.
CREATE TABLE locks (
  tag TEXT NOT NULL,
  key TEXT NOT NULL,
  state TEXT NOT NULL,
  PRIMARY KEY (tag, key)
) WITHOUT ROWID;

-- Every lock call a run made: the key it is on, so a run that ends finds
-- the calls to reclaim, what it asked for, and how it ended once it did
-- (closed_reason, the fencing_token it got, closed_at_ms). Kept with its
-- run rather than in its key's state, so a key's state holds only its open
-- calls and a retry, a replay or a late release still finds its answer.
CREATE TABLE lock_calls (
  run_id TEXT NOT NULL,
  correlation_id TEXT NOT NULL,
  tag TEXT NOT NULL,
  key TEXT NOT NULL,
  concurrency INTEGER NOT NULL,
  lease_ttl_ms INTEGER NOT NULL,
  closed_reason TEXT,
  fencing_token INTEGER,
  closed_at_ms INTEGER,
  PRIMARY KEY (run_id, correlation_id)
) WITHOUT ROWID;

-- How many chunks each writer of a stream has stored, so a write sent again
-- stores none of them twice. It goes with the run's data.
CREATE TABLE stream_writers (
  name TEXT NOT NULL,
  writer_id TEXT NOT NULL,
  run_id TEXT NOT NULL,
  tag TEXT,
  stored INTEGER NOT NULL,
  PRIMARY KEY (name, writer_id)
) WITHOUT ROWID;
CREATE INDEX stream_writers_by_run ON stream_writers (run_id);

-- The sizes of a run's data, saved when the data is deleted.
CREATE TABLE run_usage_purged (
  run_id TEXT PRIMARY KEY,
  -- The last log position the sizes below cover.
  seq INTEGER NOT NULL,
  run_bytes INTEGER NOT NULL,
  step_bytes INTEGER NOT NULL,
  hook_bytes INTEGER NOT NULL,
  stream_bytes INTEGER NOT NULL
);
