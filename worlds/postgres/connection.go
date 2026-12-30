package postgresworld

import (
	"cmp"
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// connectionStrings returns the connection string of the World's pool, empty
// with Config.Pool or when nothing names one, and that of its direct
// connections, empty when they use the pool's. The environment's direct
// variables are used only with the variable they pair with, so the two never
// name different databases.
func connectionStrings(config Config, getenv func(string) string) (url, direct string) {
	env := func(name string) string { return strings.TrimSpace(getenv(name)) }
	direct = strings.TrimSpace(config.DirectConnectionString)
	if config.Pool != nil {
		return "", direct
	}
	if url = strings.TrimSpace(config.ConnectionString); url != "" {
		return url, direct
	}
	workflowDirect := env("WORKFLOW_POSTGRES_DIRECT_URL")
	if url = env("WORKFLOW_POSTGRES_URL"); url != "" {
		return url, cmp.Or(direct, workflowDirect)
	}
	postgresURL, nonPooling := env("POSTGRES_URL"), env("POSTGRES_URL_NON_POOLING")
	if url = env("DATABASE_URL"); url != "" {
		if postgresURL != "" && postgresURL != url {
			nonPooling = ""
		}
		return url, cmp.Or(direct, workflowDirect, env("DATABASE_URL_UNPOOLED"), nonPooling)
	}
	if postgresURL != "" {
		return postgresURL, cmp.Or(direct, workflowDirect, nonPooling)
	}
	return workflowDirect, cmp.Or(direct, workflowDirect)
}

// preparedStatements reports whether the World's queries use named prepared
// statements.
func preparedStatements(config Config, getenv func(string) string) bool {
	if config.PreparedStatements != nil {
		return *config.PreparedStatements
	}
	switch strings.ToLower(strings.TrimSpace(getenv("WORKFLOW_POSTGRES_PREPARED_STATEMENTS"))) {
	case "0", "false":
		return false
	}
	return true
}

// directConfig parses the connection string of the World's direct
// connections, which may hold pool settings as a pool's does. It returns nil
// for an empty one.
func directConfig(url string, prepared bool) (*pgx.ConnConfig, error) {
	if url == "" {
		return nil, nil
	}
	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("workflow/postgres: direct connection: %w", err)
	}
	if !prepared {
		config.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeCacheDescribe
	}
	return config.ConnConfig, nil
}

// migrateDirect migrates over a direct connection, or over pool without one.
func migrateDirect(ctx context.Context, direct *pgx.ConnConfig, pool *pgxpool.Pool, schema qualifier) error {
	if direct == nil {
		return migrate(ctx, pool, schema)
	}
	conn, err := pgx.ConnectConfig(ctx, direct)
	if err != nil {
		return fmt.Errorf("workflow/postgres: direct connection: %w", err)
	}
	defer conn.Close(context.WithoutCancel(ctx))
	return migrate(ctx, conn, schema)
}
