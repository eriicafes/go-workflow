# Postgres world

`postgresworld` stores workflow state in PostgreSQL and is safe to use from
many processes at once: API servers, workers, or both in one binary.

## Setup

```go
world, err := postgresworld.Open(ctx, postgresworld.Config{
	BaseURL:          "https://app.example.com",
	ConnectionString: os.Getenv("DATABASE_URL"),
}, workflow.Registered())
if err != nil {
	log.Fatal(err)
}
defer world.Close()
if err := world.Start(ctx); err != nil {
	log.Fatal(err)
}

mux := http.NewServeMux()
mux.Handle("/v1/workflow/", remoteworld.Serve(world))
mux.Handle(worldkit.BasePath, postgresworld.Handler(world, workflow.Registered()))
log.Fatal(http.ListenAndServe(":8081", mux))
```

`Open` creates and owns a `pgxpool`. `New(ctx, pool, config, executor)` uses an
existing pool and leaves it open on `Close`. `Start` recovers the active runs,
then executes deliveries in the background until ctx ends or `Close`. A
process that only starts and reads runs need not call it.

With a nil executor, the World posts each delivery to the app's flow route at
`Config.FlowURL` (default `worldkit.FlowPath` under `http://localhost:$PORT`), which
`Handler(world, workflow.Registered())` serves, mounted at `worldkit.BasePath`.

When the application and worker share a process, pass the World directly to
`workflow.Middleware`. When they are separate, serve it from the worker with
`remoteworld.Serve(world)` and use `remoteworld.Connect` in the application, or
open the same database from both.

The tables are world-postgres's, in `Config.Schema` (default `workflow`), and
its queue is Graphile Worker's, in `Config.GraphileSchema` (default
`graphile_worker`).
See [Postgres World](https://go-workflow.vercel.app/docs/worlds/postgres) for the
configuration, the schema and how it differs from world-postgres's, the
worker model, retention, and notifications.

## Differences from world-postgres

The World keeps world-postgres's tables, columns, stored formats, channels and
Graphile Worker jobs, so that what changes there can be followed here.
`TestSchemaMatchesSDK` checks the tables against the SDK's migrations and lists
every allowed difference. A database still belongs to one language's Worlds: a
Go process cannot run a JavaScript app's workflows, and each records its schema
version its own way.

- **Tables and columns Go has no use for are gone:** the deprecated `jsonb`
  columns, `dynamic_workflow_code_cbor`, and the invocation and snapshot
  tables.
- **Every stale job lock is released** after `Config.JobLockStale`, 5 minutes
  by default. world-postgres releases by default only those of jobs that own a
  run's delivery lease, for the sake of workers that predate its lock renewal,
  and leaves a crashed step's job for Graphile Worker's 4 hours. So there is no
  `workflow_job_lock_holders`.
- **`workflow_stream_writers`** counts the chunks each writer of a stream has
  stored, so a stream write sent again stores nothing twice.
- **`workflow_settings`** holds the queue key the World generates for the app's
  flow route.
- **The schema name is configurable** with `Config.Schema`, which
  world-postgres hardcodes, so tests can each use their own.
- **A step retried in place starts its `Attempt` over,** where world-postgres
  counts on, so that a step retried many times on one message is not failed by
  the runtime's limit of 48 deliveries.
- **Retention runs in each started World, every minute,** rather than as a
  Graphile Worker cron task every 5 minutes.
- **A purge removes the payloads from each event's data** and keeps the rest of
  it, where world-postgres clears the whole column.
- **A run ID that names a run created without a start hook is refused** when
  it is created again with one (`ErrStartHookRejected`), as world-local does.
  world-postgres answers with the existing run, for runs created by workers
  that predate start hooks, which Go has none of.
- **A stream cursor is the index of the next chunk,** in decimal, as in every
  Go World, and the last page has one, so a reader can wait for more.
  world-postgres's is base64 JSON of the last chunk's ID and the next index,
  and is absent on the last page.
- **It appends batches** (`EventsCreateBatch`), which world-postgres does
  not, since Go's runtime records a flow's steps and timers in one fenced
  write.
- **It serves analytics,** which world-postgres does not: runs and
  attributes from its tables, and steps, events, hooks, and waits from the
  event log.
- **A failed chunk notification is ignored.** world-postgres fails the stream
  write after the chunk committed, so a writer that retries writes it twice.
  Readers also poll, so a lost notification only delays them.
