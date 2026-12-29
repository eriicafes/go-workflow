package localworld

import (
	"database/sql"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// sdkSchemaDifferences are the tables and indexes that world-local's database
// doesn't have, or has another way, each with its reason.
var sdkSchemaDifferences = map[string]string{
	"stream_writers":        "a stream write sent again stores nothing twice",
	"stream_writers_by_run": "finds a run's stream_writers",
}

// TestSchemaMatchesSDK checks the World's tables against those world-local
// creates, in the checkout of the Workflow SDK that SDK_DIR names. A change
// to them is either made here too, or listed in sdkSchemaDifferences.
func TestSchemaMatchesSDK(t *testing.T) {
	t.Parallel()
	checkout := os.Getenv("SDK_DIR")
	if checkout == "" {
		t.Skip("set SDK_DIR to a checkout of github.com/vercel/workflow to check the schema")
	}
	source := func(file string) string {
		data, err := os.ReadFile(filepath.Join(checkout, "packages/world-local/src", file))
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	// The statements are in template literals of the source.
	_, list, _ := strings.Cut(source("db/schema.ts"), "const MIGRATIONS: string[] = [")
	list, _, _ = strings.Cut(list, "\n];")
	var statements []string
	for i, part := range strings.Split(list, "`") {
		if i%2 == 1 {
			statements = append(statements, part)
		}
	}
	purged := regexp.MustCompile("(?s)CREATE_TABLE_SQL = `(.*?)`").FindStringSubmatch(source("storage/purged-usage.ts"))
	if len(statements) == 0 || purged == nil {
		t.Fatal("world-local's schema was not found in its source")
	}
	statements = append(statements, strings.ReplaceAll(purged[1], "${TABLE}", "run_usage_purged"))

	sdk, own := schemaOf(t, statements), schemaOf(t, migrations)
	names := maps.Clone(sdk)
	maps.Copy(names, own)
	for _, name := range slices.Sorted(maps.Keys(names)) {
		switch reason := sdkSchemaDifferences[name]; {
		case sdk[name] != own[name] && reason == "":
			t.Errorf("%s is not in sdkSchemaDifferences:\nSDK: %s\nGo:  %s", name, sdk[name], own[name])
		case sdk[name] == own[name] && reason != "":
			t.Errorf("%s is no longer a difference", name)
		}
	}
}

// schemaOf runs statements in a new database and returns the statement of
// each table and index they create, by name, without comments and spacing.
func schemaOf(t *testing.T, statements []string) map[string]string {
	t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "schema.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, statement := range statements {
		if _, err := db.Exec(statement); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := db.Query(`SELECT name, sql FROM sqlite_master WHERE sql IS NOT NULL`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	comment := regexp.MustCompile(`--[^\n]*`)
	schema := map[string]string{}
	for rows.Next() {
		var name, statement string
		if err := rows.Scan(&name, &statement); err != nil {
			t.Fatal(err)
		}
		schema[name] = strings.Join(strings.Fields(comment.ReplaceAllString(statement, "")), " ")
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return schema
}
