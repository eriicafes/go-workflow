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
