package localworld

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/internal/migration"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

// databaseFile is the World's database in its data directory.
const databaseFile = "world.db"

// busyTimeout is how long a write waits for another connection, in this
// process or another, to release the database.
const busyTimeout = 30 * time.Second

//go:embed migrations/*.sql
var migrationFiles embed.FS

// migrations are the files of migrations in order: a database at version n
// has run the first n.
var migrations = migration.MustLoad(migrationFiles)

// schemaVersion is PRAGMA user_version once every migration ran. A
// database with a higher version was written by a newer release and is
// refused.
var schemaVersion = len(migrations)

// maxStatements is the most statements a pool keeps prepared. A query
// beyond it is prepared each time it runs.
const maxStatements = 512

// database is the World's SQLite database: one connection for writes, which
// serializes this process's writers and holds BEGIN IMMEDIATE transactions,
// and a pool for reads, each a snapshot of the WAL.
type database struct {
	write *sql.DB
	read  *sql.DB
	// writes and reads are the statements prepared on write and read.
	writes, reads *statements
	// watch is the connection waiters read version on.
	watch *sql.DB
	// version reads the data version, which moves when another connection
	// commits.
	version *sql.Stmt
}

// dataVersion returns the database's data version as the watching
// connection sees it: it moves when another connection, of this process or
// another, commits a change.
func (db *database) dataVersion(ctx context.Context) (int64, error) {
	var version int64
	err := db.version.QueryRowContext(ctx).Scan(&version)
	return version, err
}

// configure sets the database's persistent modes and creates its schema.
// Incremental vacuum is set before the schema exists, and WAL mode and the
// vacuum mode are set only when missing: setting either takes a lock.
func (db *database) configure(ctx context.Context) error {
	conn, err := db.write.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	var vacuum int
	if err := conn.QueryRowContext(ctx, "PRAGMA auto_vacuum").Scan(&vacuum); err != nil {
		return err
	}
	if vacuum != 2 {
		if _, err := conn.ExecContext(ctx, "PRAGMA auto_vacuum = INCREMENTAL"); err != nil {
			return err
		}
	}
	var mode string
	if err := conn.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode); err != nil {
		return err
	}
	if !strings.EqualFold(mode, "wal") {
		if err := whileBusy(ctx, func() error {
			_, err := conn.ExecContext(ctx, "PRAGMA journal_mode = WAL")
			return err
		}); err != nil {
			return err
		}
	}
	return migrate(ctx, conn)
}

func (db *database) close() error {
	var errs []error
	for _, prepared := range []*statements{db.writes, db.reads} {
		if prepared != nil {
			errs = append(errs, prepared.close())
		}
	}
	if db.version != nil {
		errs = append(errs, db.version.Close())
	}
	for _, conns := range []*sql.DB{db.watch, db.read} {
		if conns != nil {
			errs = append(errs, conns.Close())
		}
	}
	return errors.Join(append(errs, db.write.Close())...)
}

// update runs fn in a write transaction, which holds the database's write
// lock from its start, and commits it when fn returns nil.
func (db *database) update(ctx context.Context, fn func(*sql.Tx) error) error {
	return whileBusy(ctx, func() error {
		tx, err := db.write.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		if err := fn(tx); err != nil {
			_ = tx.Rollback()
			return err
		}
		return tx.Commit()
	})
}

// view runs fn in a read transaction, a snapshot of the database.
func (db *database) view(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := db.read.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	return fn(tx)
}

// maintain checkpoints the WAL into the database and returns freed pages to
// the file system, after a purge deleted data.
func (db *database) maintain(ctx context.Context) {
	_, _ = db.write.ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)")
	_, _ = db.write.ExecContext(ctx, "PRAGMA incremental_vacuum")
}

// sqlTx is a transaction of the database.
type sqlTx = sql.Tx

// statements keeps a pool's statements prepared, by their SQL, so a query
// is parsed once rather than each time it runs. A query a transaction runs
// unprepared is prepared once the transaction ends, when the pool has a
// connection free for it.
type statements struct {
	db      *sql.DB
	mu      sync.Mutex
	byQuery map[string]*sql.Stmt
	missed  map[string]struct{}
	closed  bool
}

// in returns a querier that runs tx's queries through the statements.
func (p *statements) in(tx *sql.Tx) querier { return preparedTx{tx: tx, statements: p} }

// get returns query's statement, or nil when it is not prepared yet.
func (p *statements) get(query string) *sql.Stmt {
	p.mu.Lock()
	defer p.mu.Unlock()
	stmt, ok := p.byQuery[query]
	if !ok && !p.closed && len(p.byQuery)+len(p.missed) < maxStatements {
		if p.missed == nil {
			p.missed = map[string]struct{}{}
		}
		p.missed[query] = struct{}{}
	}
	return stmt
}

// prepare prepares the queries transactions ran unprepared. It holds no
// connection when called: preparing waits for one. A query that does not
// prepare is left to run unprepared.
func (p *statements) prepare(ctx context.Context) {
	p.mu.Lock()
	missed := p.missed
	p.missed = nil
	p.mu.Unlock()
	for query := range missed {
		stmt, err := p.db.PrepareContext(ctx, query)
		if err != nil {
			continue
		}
		p.mu.Lock()
		if _, ok := p.byQuery[query]; ok || p.byQuery == nil && p.closed {
			_ = stmt.Close()
		} else {
			if p.byQuery == nil {
				p.byQuery = map[string]*sql.Stmt{}
			}
			p.byQuery[query] = stmt
		}
		p.mu.Unlock()
	}
}

func (p *statements) close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	var errs []error
	for _, stmt := range p.byQuery {
		errs = append(errs, stmt.Close())
	}
	p.byQuery, p.missed, p.closed = nil, nil, true
	return errors.Join(errs...)
}

// preparedTx runs a transaction's queries through its pool's prepared
// statements.
type preparedTx struct {
	tx         *sql.Tx
	statements *statements
}

func (q preparedTx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	if stmt := q.statements.get(query); stmt != nil {
		return q.tx.StmtContext(ctx, stmt).ExecContext(ctx, args...)
	}
	return q.tx.ExecContext(ctx, query, args...)
}

func (q preparedTx) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if stmt := q.statements.get(query); stmt != nil {
		return q.tx.StmtContext(ctx, stmt).QueryContext(ctx, args...)
	}
	return q.tx.QueryContext(ctx, query, args...)
}

func (q preparedTx) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	if stmt := q.statements.get(query); stmt != nil {
		return q.tx.StmtContext(ctx, stmt).QueryRowContext(ctx, args...)
	}
	return q.tx.QueryRowContext(ctx, query, args...)
}

// openDatabase opens dir's database, configures it, and
// creates its schema when it has none.
func openDatabase(ctx context.Context, dir string) (*database, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, fmt.Errorf("workflow/local: create data directory: %w", err)
	}
	file := filepath.Join(dir, databaseFile)
	write, err := sql.Open("sqlite", dsn(file, "immediate"))
	if err != nil {
		return nil, err
	}
	write.SetMaxOpenConns(1)
	db := &database{write: write}
	if err := db.configure(ctx); err != nil {
		_ = write.Close()
		return nil, err
	}
	if db.read, err = sql.Open("sqlite", dsn(file, "deferred")); err != nil {
		_ = write.Close()
		return nil, err
	}
	db.read.SetMaxOpenConns(8)
	// An idle connection keeps the schema it parsed.
	db.read.SetMaxIdleConns(8)
	db.writes, db.reads = &statements{db: write}, &statements{db: db.read}
	if db.watch, err = sql.Open("sqlite", dsn(file, "deferred")); err != nil {
		return nil, errors.Join(err, db.close())
	}
	db.watch.SetMaxOpenConns(1)
	db.watch.SetConnMaxIdleTime(0)
	if db.version, err = db.watch.PrepareContext(ctx, "PRAGMA data_version"); err != nil {
		return nil, errors.Join(err, db.close())
	}
	return db, nil
}

// dsn returns the connection string of file, with the pragmas every
// connection sets and the given transaction locking.
func dsn(file, lock string) string {
	query := url.Values{}
	for _, pragma := range []string{
		fmt.Sprintf("busy_timeout(%d)", busyTimeout.Milliseconds()),
		"journal_size_limit(67108864)",
		"synchronous(NORMAL)",
		"secure_delete(ON)",
		"foreign_keys(ON)",
	} {
		query.Add("_pragma", pragma)
	}
	query.Set("_txlock", lock)
	return "file:" + file + "?" + query.Encode()
}

// migrate runs the migrations a database has not run under the write lock,
// re-reading the version there: another process may have run them.
func migrate(ctx context.Context, conn *sql.Conn) error {
	version := func() (int, error) {
		var value int
		err := conn.QueryRowContext(ctx, "PRAGMA user_version").Scan(&value)
		if err == nil && value > schemaVersion {
			err = fmt.Errorf("workflow/local: database schema version %d is newer than supported version %d", value, schemaVersion)
		}
		return value, err
	}
	if current, err := version(); err != nil || current == schemaVersion {
		return err
	}
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return err
	}
	current, err := version()
	for index := current; err == nil && index < schemaVersion; index++ {
		_, err = conn.ExecContext(ctx, migrations[index])
	}
	if err == nil && current < schemaVersion {
		_, err = conn.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version = %d", schemaVersion))
	}
	if err != nil {
		_, _ = conn.ExecContext(ctx, "ROLLBACK")
		return err
	}
	_, err = conn.ExecContext(ctx, "COMMIT")
	return err
}

// whileBusy retries fn while the database is busy past its busy timeout's
// handler, such as a lock SQLite does not wait for, for up to busyTimeout.
func whileBusy(ctx context.Context, fn func() error) error {
	deadline := time.Now().Add(busyTimeout)
	for attempt := 0; ; attempt++ {
		err := fn()
		if !isBusy(err) || time.Now().After(deadline) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(min(50*time.Millisecond, time.Millisecond<<min(attempt, 6))):
		}
	}
}

func isBusy(err error) bool {
	var sqliteErr *sqlite.Error
	if errors.As(err, &sqliteErr) {
		code := sqliteErr.Code() & 0xff
		return code == sqlite3.SQLITE_BUSY || code == sqlite3.SQLITE_LOCKED
	}
	return false
}

// clearTag deletes a tag's runs, everything they own, and its hooks and
// streams, or every row when tag is empty.
func clearTag(ctx context.Context, tx *sqlTx, tag string) error {
	exec := func(query string, args ...any) error {
		_, err := tx.ExecContext(ctx, query, args...)
		return err
	}
	if tag == "" {
		for _, table := range []string{"events", "steps", "waits", "hooks", "hook_disposals", "hook_tokens", "hook_resumes", "start_hook_rejections", "stream_chunks", "stream_writers", "snapshots", "lock_calls", "rate_limits", "locks", "run_usage_purged", "runs"} {
			if err := exec("DELETE FROM " + table); err != nil {
				return err
			}
		}
		return nil
	}
	const runs = "SELECT run_id FROM runs WHERE tag = ?"
	for _, table := range []string{"events", "steps", "waits", "hook_disposals", "hook_resumes", "snapshots", "lock_calls", "run_usage_purged"} {
		if err := exec("DELETE FROM "+table+" WHERE run_id IN ("+runs+")", tag); err != nil {
			return err
		}
	}
	for _, statement := range []string{
		"DELETE FROM hook_tokens WHERE run_id IN (" + runs + ") OR hook_id IN (SELECT hook_id FROM hooks WHERE tag = ?)",
		"DELETE FROM hooks WHERE tag = ?",
		"DELETE FROM start_hook_rejections WHERE tag = ?",
		"DELETE FROM stream_chunks WHERE tag = ?",
		"DELETE FROM stream_writers WHERE tag = ?",
		"DELETE FROM rate_limits WHERE tag = ?",
		"DELETE FROM locks WHERE tag = ?",
		"DELETE FROM runs WHERE tag = ?",
	} {
		args := []any{tag}
		if strings.Count(statement, "?") == 2 {
			args = append(args, tag)
		}
		if err := exec(statement, args...); err != nil {
			return err
		}
	}
	return nil
}

// hookRetentionLimit returns the cap on a hook's token retention:
// configured, WORKFLOW_LOCAL_HOOK_RETENTION_LIMIT_DAYS, or 30 days.
func hookRetentionLimit(configured time.Duration) (time.Duration, error) {
	if configured > 0 {
		return configured, nil
	}
	if raw := os.Getenv("WORKFLOW_LOCAL_HOOK_RETENTION_LIMIT_DAYS"); raw != "" {
		days, err := strconv.ParseFloat(raw, 64)
		if err != nil || days <= 0 {
			return 0, fmt.Errorf("workflow/local: WORKFLOW_LOCAL_HOOK_RETENTION_LIMIT_DAYS must be a positive number of days, got %q", raw)
		}
		return time.Duration(days * float64(24*time.Hour)), nil
	}
	return 30 * 24 * time.Hour, nil
}
