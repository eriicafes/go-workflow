package postgresworld

import (
	"context"
	"embed"
	"fmt"
	"strings"

	"github.com/eriicafes/go-workflow/internal/migration"
	"github.com/eriicafes/go-workflow/worlds/postgres/internal/graphile"
	"github.com/jackc/pgx/v5"
)

// defaultSchema is the schema the World's tables live in.
const defaultSchema = "workflow"

// schemaLockKey serializes migrations across processes sharing a database.
const schemaLockKey int64 = 0x676f5f776f726b66

//go:embed migrations/*.sql
var migrationFiles embed.FS

// migrations are the files of migrations in order: a schema at version n has
// run the first n.
var migrations = migration.MustLoad(migrationFiles)

// qualifier rewrites the "workflow." and "graphile_worker." of the World's
// statements to its schema and Graphile Worker's, which it holds quoted and
// with the dot, and the name of Graphile Worker's.
type qualifier struct{ schema, graphile, graphileName string }

func newQualifier(schema, graphileSchema string) qualifier {
	return qualifier{schema: pgx.Identifier{schema}.Sanitize() + ".", graphile: pgx.Identifier{graphileSchema}.Sanitize() + ".", graphileName: graphileSchema}
}

// q returns statement naming the World's schemas.
func (s qualifier) q(statement string) string {
	if s.schema != `"`+defaultSchema+`".` {
		statement = strings.ReplaceAll(statement, defaultSchema+".", s.schema)
	}
	if s.graphile != `"`+graphile.DefaultSchema+`".` {
		statement = strings.ReplaceAll(statement, graphile.DefaultSchema+".", s.graphile)
	}
	return statement
}

// migrate creates the schemas and applies pending migrations in one
// transaction under a transaction-scoped advisory lock, so concurrent
// processes migrate once.
func migrate(ctx context.Context, db interface {
	Begin(context.Context) (pgx.Tx, error)
}, schema qualifier) error {
	err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, schemaLockKey); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS "+strings.TrimSuffix(schema.schema, ".")); err != nil {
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
		if current > len(migrations) {
			return fmt.Errorf("workflow/postgres: database schema version %d is newer than supported version %d", current, len(migrations))
		}
		for version := current + 1; version <= len(migrations); version++ {
			if _, err := tx.Exec(ctx, schema.q(migrations[version-1])); err != nil {
				return fmt.Errorf("workflow/postgres: migration %d: %w", version, err)
			}
			if _, err := tx.Exec(ctx, schema.q(`INSERT INTO workflow.workflow_schema_version (version) VALUES ($1)`), version); err != nil {
				return err
			}
		}
		return graphile.Migrate(ctx, tx, schema.graphileName)
	})
	if err != nil {
		return fmt.Errorf("workflow/postgres: migrate: %w", err)
	}
	return nil
}
