package postgresworld

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// SDK: packages/world-postgres/src/config.test.ts > connection string resolution > auto-discovers Neon DATABASE_URL + DATABASE_URL_UNPOOLED
// SDK: packages/world-postgres/src/config.test.ts > connection string resolution > auto-discovers Supabase POSTGRES_URL + POSTGRES_URL_NON_POOLING
// SDK: packages/world-postgres/src/config.test.ts > connection string resolution > pairs DATABASE_URL with WORKFLOW_POSTGRES_DIRECT_URL (e.g. PlanetScale)
// SDK: packages/world-postgres/src/config.test.ts > connection string resolution > does not mix WORKFLOW_POSTGRES_URL with app DATABASE_URL_UNPOOLED or POSTGRES_URL_NON_POOLING
// SDK: packages/world-postgres/src/config.test.ts > connection string resolution > pairs WORKFLOW_POSTGRES_URL with WORKFLOW_POSTGRES_DIRECT_URL
// SDK: packages/world-postgres/src/config.test.ts > connection string resolution > does not pull env direct URLs when caller passes connectionString or pool explicitly
// SDK: packages/world-postgres/src/config.test.ts > connection string resolution > treats whitespace-only env vars and empty connectionString as unset
// SDK: packages/world-postgres/src/config.test.ts > connection string resolution > uses WORKFLOW_POSTGRES_DIRECT_URL for both queries and LISTEN when set alone
// SDK: packages/world-postgres/src/config.test.ts > connection string resolution > does not cross-pair DATABASE_URL with POSTGRES_URL_NON_POOLING when POSTGRES_URL points to a different DB
// SDK: packages/world-postgres/src/config.test.ts > migration connection string resolution > prefers direct/unpooled URLs for Neon and Supabase
// SDK: packages/world-postgres/src/config.test.ts > migration connection string resolution > keeps WORKFLOW_POSTGRES_URL ahead of app DATABASE_URL_UNPOOLED unless WORKFLOW_POSTGRES_DIRECT_URL is set
func TestSDKConnectionStrings(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		config      Config
		env         map[string]string
		url, direct string
	}{
		"DATABASE_URL and DATABASE_URL_UNPOOLED": {
			env: map[string]string{"DATABASE_URL": "pooled", "DATABASE_URL_UNPOOLED": "direct"},
			url: "pooled", direct: "direct",
		},
		"POSTGRES_URL and POSTGRES_URL_NON_POOLING": {
			env: map[string]string{"POSTGRES_URL": "pooled", "POSTGRES_URL_NON_POOLING": "direct"},
			url: "pooled", direct: "direct",
		},
		"POSTGRES_URL ignores DATABASE_URL_UNPOOLED": {
			env: map[string]string{"POSTGRES_URL": "pooled", "POSTGRES_URL_NON_POOLING": "direct", "DATABASE_URL_UNPOOLED": "other"},
			url: "pooled", direct: "direct",
		},
		"DATABASE_URL and WORKFLOW_POSTGRES_DIRECT_URL": {
			env: map[string]string{"DATABASE_URL": "pooled", "WORKFLOW_POSTGRES_DIRECT_URL": "direct", "DATABASE_URL_UNPOOLED": "unpooled"},
			url: "pooled", direct: "direct",
		},
		"WORKFLOW_POSTGRES_URL ignores the app's direct variables": {
			env: map[string]string{"WORKFLOW_POSTGRES_URL": "workflow", "DATABASE_URL": "app", "DATABASE_URL_UNPOOLED": "app-direct", "POSTGRES_URL_NON_POOLING": "app-direct2"},
			url: "workflow",
		},
		"WORKFLOW_POSTGRES_URL and WORKFLOW_POSTGRES_DIRECT_URL": {
			env: map[string]string{"WORKFLOW_POSTGRES_URL": "pooled", "WORKFLOW_POSTGRES_DIRECT_URL": "direct", "DATABASE_URL_UNPOOLED": "app-direct"},
			url: "pooled", direct: "direct",
		},
		"ConnectionString ignores the environment": {
			config: Config{ConnectionString: "config"},
			env:    map[string]string{"WORKFLOW_POSTGRES_DIRECT_URL": "direct", "DATABASE_URL_UNPOOLED": "unpooled"},
			url:    "config",
		},
		"Pool ignores the environment": {
			config: Config{Pool: &pgxpool.Pool{}},
			env:    map[string]string{"DATABASE_URL": "app", "WORKFLOW_POSTGRES_DIRECT_URL": "direct"},
		},
		"Pool and DirectConnectionString": {
			config: Config{Pool: &pgxpool.Pool{}, DirectConnectionString: "config"},
			env:    map[string]string{"WORKFLOW_POSTGRES_DIRECT_URL": "direct"},
			direct: "config",
		},
		"DirectConnectionString over the environment": {
			config: Config{DirectConnectionString: "config"},
			env:    map[string]string{"DATABASE_URL": "pooled", "DATABASE_URL_UNPOOLED": "unpooled"},
			url:    "pooled", direct: "config",
		},
		"nothing": {},
		"blank values": {
			config: Config{ConnectionString: "  "},
			env:    map[string]string{"WORKFLOW_POSTGRES_URL": "  ", "DATABASE_URL": " pooled ", "WORKFLOW_POSTGRES_DIRECT_URL": " ", "DATABASE_URL_UNPOOLED": "direct"},
			url:    "pooled", direct: "direct",
		},
		"WORKFLOW_POSTGRES_DIRECT_URL alone": {
			env: map[string]string{"WORKFLOW_POSTGRES_DIRECT_URL": "direct"},
			url: "direct", direct: "direct",
		},
		"DATABASE_URL and another database's POSTGRES_URL": {
			env: map[string]string{"DATABASE_URL": "app", "POSTGRES_URL": "other", "POSTGRES_URL_NON_POOLING": "other-direct"},
			url: "app",
		},
		"DATABASE_URL and the same POSTGRES_URL": {
			env: map[string]string{"DATABASE_URL": "app", "POSTGRES_URL": "app", "POSTGRES_URL_NON_POOLING": "direct"},
			url: "app", direct: "direct",
		},
	} {
		url, direct := connectionStrings(test.config, func(name string) string { return test.env[name] })
		if url != test.url || direct != test.direct {
			t.Errorf("%s: connection strings = %q, %q, want %q, %q", name, url, direct, test.url, test.direct)
		}
	}
}

// The World migrates and listens over DirectConnectionString, which may hold
// pool settings, and opens nothing when it can't connect to it.
//
// SDK: packages/world-postgres/src/reenqueue.test.ts > re-enqueue active runs on start > wires directConnectionString into createSharedListener and passes the shared listener to createStreamer
// SDK: packages/world-postgres/src/listen.test.ts > createSharedListener > multiplexes multiple channels onto one client and routes payloads by channel
func TestDirectConnectionString(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	url, schema := testSchema(t)
	pool := testPool(t, url, schema)
	separator := "?"
	if strings.Contains(url, "?") {
		separator = "&"
	}
	world := testWorld(t, pool, Config{DirectConnectionString: url + separator + "pool_max_conns=2&application_name=" + schema})
	_, release := world.notifier.wait(channelRuns, "wrun_1")
	defer release()
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		var listening int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE application_name = $1 AND query LIKE 'LISTEN%'`, schema).Scan(&listening); err != nil {
			t.Fatal(err)
		}
		if listening == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("listening direct connections = %d, want 1", listening)
		}
	}

	unreachable := "postgres://nobody@127.0.0.1:1/none?sslmode=disable&connect_timeout=1"
	if world, err := Open(ctx, Config{Pool: pool, DirectConnectionString: unreachable, Schema: schema, GraphileSchema: schema + "_jobs"}); err == nil {
		world.Close()
		t.Fatal("Open migrated without its direct connection")
	}
}

// The World listens again on every channel after its connection drops, and
// wakes the waiters of the outage.
//
// SDK: packages/world-postgres/src/listen.test.ts > createSharedListener > reconnects once and re-subscribes every active channel after a drop
func TestListenerReconnects(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	url, schema := testSchema(t)
	pool := testPool(t, url, schema)
	separator := "?"
	if strings.Contains(url, "?") {
		separator = "&"
	}
	world := testWorld(t, pool, Config{DirectConnectionString: url + separator + "application_name=" + schema})
	// listener returns the backend that listens, once it is on the last
	// channel and is not previous.
	last := "LISTEN " + pgx.Identifier{listenChannels[len(listenChannels)-1]}.Sanitize()
	listener := func(previous int) (pid int) {
		t.Helper()
		for {
			err := pool.QueryRow(ctx, `SELECT pid FROM pg_stat_activity WHERE application_name = $1 AND query = $2 AND state = 'idle' AND pid <> $3`, schema, last, previous).Scan(&pid)
			if err == nil {
				return pid
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				t.Fatal(err)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	wake := func(ch <-chan struct{}, what string) {
		t.Helper()
		select {
		case <-ch:
		case <-ctx.Done():
			t.Fatalf("no wake %s", what)
		}
	}
	_, release := world.notifier.wait(channelRuns, "start")
	defer release()
	first := listener(0)
	dropped, release := world.notifier.wait(channelRuns, "dropped")
	defer release()
	if _, err := pool.Exec(ctx, `SELECT pg_terminate_backend($1)`, first); err != nil {
		t.Fatal(err)
	}
	wake(dropped, "after the connection dropped")
	listener(first)
	for _, channel := range []string{channelRuns, channelEvents} {
		payload := schema + channel
		ch, release := world.notifier.wait(channel, payload)
		defer release()
		if _, err := pool.Exec(ctx, `SELECT pg_notify($1, $2)`, channel, payload); err != nil {
			t.Fatal(err)
		}
		wake(ch, "on "+channel+" after the reconnect")
	}
}

// SDK: packages/world-postgres/src/config.test.ts > preparedStatements env parsing > parses 0/false and 1/true and ignores unset or unknown values
// SDK: packages/world-postgres/src/reenqueue.test.ts > re-enqueue active runs on start > lets explicit preparedStatements: true override WORKFLOW_POSTGRES_PREPARED_STATEMENTS=0
func TestSDKPreparedStatementsEnv(t *testing.T) {
	t.Parallel()
	for value, want := range map[string]bool{"": true, "0": false, "false": false, " FALSE ": false, "1": true, "true": true, "maybe": true} {
		if got := preparedStatements(Config{}, func(string) string { return value }); got != want {
			t.Errorf("prepared statements with %q = %t, want %t", value, got, want)
		}
	}
	for configured, value := range map[bool]string{false: "1", true: "0"} {
		if got := preparedStatements(Config{PreparedStatements: new(configured)}, func(string) string { return value }); got != configured {
			t.Errorf("PreparedStatements %t with %q in the environment = %t", configured, value, got)
		}
	}
}

// SDK: packages/world-postgres/src/prepared-statements.test.ts > storage preparedStatements option > registers named prepared statements by default
// SDK: packages/world-postgres/src/prepared-statements.test.ts > storage preparedStatements option > skips named prepared statements and executes plain queries when preparedStatements is false
func TestSDKPreparedStatements(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, prepared := range []bool{true, false} {
		url, schema := testSchema(t)
		world, err := Open(ctx, Config{ConnectionString: url, Schema: schema, GraphileSchema: schema + "_jobs", MaxPoolSize: 1, SkipWorkers: true, PreparedStatements: new(prepared)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(world.Close)
		run := retentionRun(t, world, "prepared")
		complete(t, world, run)
		var named int
		if err := world.pool.QueryRow(ctx, `SELECT count(*) FROM pg_prepared_statements`, pgx.QueryExecModeSimpleProtocol).Scan(&named); err != nil {
			t.Fatal(err)
		}
		if prepared != (named > 0) {
			t.Errorf("PreparedStatements %t left %d named statements", prepared, named)
		}
	}
}
