package postgresworld

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// sdkSchemaDifferences are the allowed differences from world-postgres's
// schema: the tables, columns and indexes that only one of the two has, or that
// they define another way, each with its reason.
var sdkSchemaDifferences = map[string]string{
	"workflow_events.payload":                  deprecatedColumn,
	"workflow_hooks.metadata":                  deprecatedColumn,
	"workflow_runs.error":                      deprecatedColumn,
	"workflow_runs.execution_context":          deprecatedColumn,
	"workflow_runs.input":                      deprecatedColumn,
	"workflow_runs.output":                     deprecatedColumn,
	"workflow_steps.error":                     deprecatedColumn,
	"workflow_steps.input":                     deprecatedColumn,
	"workflow_steps.output":                    deprecatedColumn,
	"workflow_runs.dynamic_workflow_code_cbor": "Go has no dynamic workflow code",
	"workflow_invocations":                     "Go has no request and response invocations",
	"workflow_snapshots":                       "Go has no QuickJS snapshots",
	"workflow_job_lock_holders":                "every worker renews its jobs' locks, so none is told apart",
	"workflow_events_run_correlation_index":    "reads a run's events by correlation ID",
	"workflow_settings":                        "holds the queue key the World generates",
	"workflow_stream_writers":                  "a stream write sent again stores nothing twice",
}

const deprecatedColumn = "world-postgres reads it only in rows of earlier releases"

// schemaObjects lists the workflow schema's columns, indexes and enums, with
// the table each belongs to.
const schemaObjects = `
	SELECT c.relname, c.relname || '.' || a.attname, format_type(a.atttypid, a.atttypmod)
		|| CASE WHEN a.attnotnull THEN ' not null' ELSE '' END
		|| coalesce(' default ' || pg_get_expr(d.adbin, d.adrelid), '')
	FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid
		LEFT JOIN pg_attrdef d ON d.adrelid = c.oid AND d.adnum = a.attnum
	WHERE c.relnamespace = 'workflow'::regnamespace AND c.relkind = 'r' AND a.attnum > 0 AND NOT a.attisdropped
	UNION ALL SELECT tablename, indexname, indexdef FROM pg_indexes WHERE schemaname = 'workflow'
	UNION ALL SELECT '', t.typname, string_agg(e.enumlabel, ', ' ORDER BY e.enumsortorder)
	FROM pg_type t JOIN pg_enum e ON e.enumtypid = t.oid WHERE t.typnamespace IN ('workflow'::regnamespace, 'public'::regnamespace)
	GROUP BY t.typname`

type schemaObject struct{ table, definition string }

// TestSchemaMatchesSDK checks the World's tables against those the migrations
// of world-postgres create, in the checkout of the Workflow SDK that SDK_DIR
// names. A change to them is either made here too, or listed in
// sdkSchemaDifferences.
func TestSchemaMatchesSDK(t *testing.T) {
	t.Parallel()
	checkout := os.Getenv("SDK_DIR")
	if checkout == "" {
		t.Skip("set SDK_DIR to a checkout of github.com/vercel/workflow to check the schema")
	}
	files, err := filepath.Glob(filepath.Join(checkout, "packages/world-postgres/src/drizzle/migrations/*.sql"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no migrations in %s, err=%v", checkout, err)
	}
	var sdkMigrations []string
	for _, file := range files {
		statements, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		sdkMigrations = append(sdkMigrations, string(statements))
	}
	ours := append([]string{"CREATE SCHEMA workflow"}, migrations...)
	sdk, own := schemaOf(t, "sdk", sdkMigrations), schemaOf(t, "own", ours)

	names := maps.Clone(sdk)
	maps.Copy(names, own)
	found := map[string]bool{}
	for _, name := range slices.Sorted(maps.Keys(names)) {
		if sdk[name] == own[name] {
			continue
		}
		table := names[name].table
		found[name], found[table] = true, true
		if sdkSchemaDifferences[name] == "" && sdkSchemaDifferences[table] == "" {
			t.Errorf("%s is not in sdkSchemaDifferences:\nSDK: %s\nGo:  %s", name, sdk[name].definition, own[name].definition)
		}
	}
	for name := range sdkSchemaDifferences {
		if !found[name] {
			t.Errorf("%s is no longer a difference", name)
		}
	}
}

// schemaOf runs migrations in a database of its own, as world-postgres's name
// their schema, and returns the objects they create by name.
func schemaOf(t *testing.T, database string, migrations []string) map[string]schemaObject {
	t.Helper()
	ctx := context.Background()
	url, _ := testSchema(t)
	admin, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close(ctx) })
	database = fmt.Sprintf("go_workflow_test_%s_%d", database, time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+database); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(ctx, "DROP DATABASE "+database+" WITH (FORCE)"); err != nil {
			t.Error(err)
		}
	})
	config, err := pgx.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	config.Database = database
	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	for _, statements := range migrations {
		if _, err := conn.Exec(ctx, statements, pgx.QueryExecModeSimpleProtocol); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := conn.Query(ctx, schemaObjects)
	if err != nil {
		t.Fatal(err)
	}
	objects := map[string]schemaObject{}
	var table, name, definition string
	if _, err := pgx.ForEachRow(rows, []any{&table, &name, &definition}, func() error {
		objects[name] = schemaObject{table, strings.NewReplacer("workflow.", "", "public.", "").Replace(definition)}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return objects
}
