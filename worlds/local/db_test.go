package localworld

import (
	"database/sql"
	"path/filepath"
	"testing"
)

// TestStreamChunksAllowNoRun checks a chunk row needs no run: the column is
// nullable, and the stream is still read by its name.
func TestStreamChunksAllowNoRun(t *testing.T) {
	t.Parallel()
	world := storageWorld(t, Config{})
	if required := scalar[int](t, world, `SELECT "notnull" FROM pragma_table_info('stream_chunks') WHERE name = 'run_id'`); required != 0 {
		t.Fatal("stream_chunks.run_id is NOT NULL")
	}
	if _, err := world.db.write.ExecContext(t.Context(), "INSERT INTO stream_chunks (name, idx, run_id, data, eof) VALUES ('orphan', 1, NULL, x'61', 0)"); err != nil {
		t.Fatal(err)
	}
	var count int
	var closed bool
	if err := world.read(t.Context(), func(s *store) error {
		var err error
		count, closed, err = s.streamState("orphan")
		return err
	}); err != nil || count != 1 || closed {
		t.Fatalf("stream without a run = %d chunks closed=%v err=%v", count, closed, err)
	}
}

// TestMigratesAVersionOneDatabase checks a database written before the lock,
// rate limit and snapshot tables runs the migrations that add them, and
// keeps its rows.
func TestMigratesAVersionOneDatabase(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	db, err := sql.Open("sqlite", filepath.Join(dir, databaseFile))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(schema); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO runs (run_id, workflow_name, status, created_at, doc) VALUES ('wrun_old', 'wf', 'pending', 0, '{}')"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("PRAGMA user_version = 1"); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()
	world := storageWorld(t, Config{Dir: dir})
	if version := scalar[int](t, world, "PRAGMA user_version"); version != 3 || schemaVersion != 3 {
		t.Fatalf("user_version = %d, want 3", version)
	}
	for _, table := range []string{"rate_limits", "locks", "lock_calls", "lock_ticks", "snapshots"} {
		if found := scalar[int](t, world, "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = ?", table); found != 1 {
			t.Errorf("table %s missing", table)
		}
	}
	if runs := scalar[int](t, world, "SELECT count(*) FROM runs WHERE run_id = 'wrun_old'"); runs != 1 {
		t.Fatal("the migration lost the database's run")
	}
}
