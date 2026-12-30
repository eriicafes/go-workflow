package graphile

import (
	"context"
	"embed"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
)

// migrations are the migrations of Graphile Worker 0.16, numbered as it
// numbers them.
//
//go:embed migrations/*.sql
var migrations embed.FS

// latest is the last of migrations.
const latest = 18

// breaking are the migrations Graphile Worker marks as breaking, which its
// older versions refuse to run on.
var breaking = map[int]bool{1: true, 3: true, 11: true, 13: true, 14: true, 16: true}

// Migrate creates Graphile Worker's schema and applies its pending
// migrations in tx. It refuses a schema that a later Graphile Worker changed
// in a way this package doesn't support.
func Migrate(ctx context.Context, tx pgx.Tx, schema string) error {
	return migrate(ctx, tx, schema, latest)
}

// migrate is Migrate up to a version.
func migrate(ctx context.Context, tx pgx.Tx, schema string, target int) error {
	q := qualify(schema)
	if _, err := tx.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS "+pgx.Identifier{schema}.Sanitize()); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, q(`CREATE TABLE IF NOT EXISTS graphile_worker.migrations (
		id int PRIMARY KEY,
		ts timestamptz NOT NULL DEFAULT now(),
		breaking boolean NOT NULL DEFAULT false
	)`)); err != nil {
		return err
	}
	var current, lastBreaking int
	if err := tx.QueryRow(ctx, q(`SELECT coalesce(max(id), 0), coalesce(max(id) FILTER (WHERE breaking), 0) FROM graphile_worker.migrations`)).Scan(&current, &lastBreaking); err != nil {
		return err
	}
	if lastBreaking > latest {
		return fmt.Errorf("graphile: the schema is at version %d, whose change %d this version doesn't support", current, lastBreaking)
	}
	for version := current + 1; version <= target; version++ {
		statements, err := migrations.ReadFile(fmt.Sprintf("migrations/%06d.sql", version))
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, strings.ReplaceAll(string(statements), ":GRAPHILE_WORKER_SCHEMA.", pgx.Identifier{schema}.Sanitize()+".")); err != nil {
			return fmt.Errorf("graphile: migration %d: %w", version, err)
		}
		if _, err := tx.Exec(ctx, q(`INSERT INTO graphile_worker.migrations (id, breaking) VALUES ($1, $2)`), version, breaking[version]); err != nil {
			return err
		}
	}
	return nil
}
