# Integration and testing

## Application and worker

Reuse the application's selected World. For a new local setup, open
`worlds/local` with `workflow.Registered()` as its `Executor`, and close it
on shutdown. Persistent Worlds have their own worker/queue setup; opening storage
alone does not necessarily execute deliveries.

Give external callers the World with `workflow.NewContext(ctx, world)` or wrap
HTTP routes in `workflow.Middleware(handler, world)`. In a process that does not
hold the World, use the one `remoteworld.Connect(ctx, rpc.NewClient(url),
remoteworld.Config{})` returns for a worker's. A request
handler imports the workflows package to `Start` its types; a binary that
never reads `workflow.Registered()` does not link the workflow functions' code.

Persistent Worlds keep finished runs forever unless retention is set. Set
`Config.DataRetention`, which deletes a finished run's data and keeps the run,
and `Config.MetadataRetention`, which deletes the run. Keep them at least a few minutes, since
callers read a run's result and streams after it finishes, and longer for
workflows whose finished runs are inspected or read later. Check the selected
World's documentation for whether it supports retention and what it needs.

Mount handlers when providing webhooks or serving the World to other processes:
`Webhook(world)` at `worldkit.WebhookPath+"{token}"`
(`/.well-known/workflow/v1/webhook/{token}`) and
`remoteworld.Serve(world)` at `/v1/workflow/`, or another base path, which is
the URL clients use. Set PublicURL to the app's absolute
public URL. A local or Postgres World with a `BaseURL` and no `Executor`
posts deliveries to the app's flow route. `Handler(world, workflow.Registered())` of the local, Postgres and
remote Worlds serves it and the webhooks at `worldkit.BasePath`. Follow the selected adapter's setup for its worker. A served World
requires `WORKFLOW_REMOTE_TOKEN`'s token and refuses every request when that is
unset. To preserve the application's own access controls instead, pass
`remoteworld.WithoutToken()` with `remoteworld.WithMiddleware`.

## Streams

Use `workflow.Writer` and `Reader` inside steps. Each write is one chunk;
`ReaderOptions.StartIndex` picks the first chunk, negative from the end, and
`StreamReader.Next` and `TailIndex` support resuming by chunk index. Writers
do not wait for each other and buffer their writes: `Flush` waits for them to
be stored, `Close` gives up the writer leaving the stream open (a step closes
its writers when it returns), and `CloseStream` ends the stream for all
writers. Readers block until data arrives or the closed
stream reaches EOF. External callers can read or write through a Run handle.
Stream I/O does not belong in the workflow body.

`StreamReader` and `StreamWriter` are values, encoded as the Workflow SDK's
`ReadableStream` and `WritableStream`: declare them as step or workflow
arguments, results or struct fields. A step makes a stream with
`workflow.NewStream` (closed when it returns) and returns its reader;
`workflow.Values[T]` decodes a reader's values. In workflow code,
`workflow.Writer` returns a writer to pass to a step or child run, and
readers and writers refuse to read or write there. A decoded reader starts at
its start index, not where the sender stopped. `workflow.ReaderFrom(seq)` and
`ReaderFromBytes(r)` make readers to pass to `Start`, which pipes the source
after the run is created, to return from a step, which pipes it into the
step's run, or to send with `ResumeHook`; `workflow.Piped` waits for it, and
returns `ErrStreamNotPiped` when the start failed or was refused. A reader of
a run's stream passed to another run, in a `Start`'s arguments, a step's return
value or a hook's payload, names a copy in that run that is piped until the
stream closes; a reader of the run's own stream keeps its name.

## Workflow tests

Use `workflowtest` (`github.com/eriicafes/go-workflow/workflowtest`) inside
a `testing/synctest` bubble. `workflowtest.New(t)` opens a Local World in the
test's temporary directory that runs every delivery in-process, and closes it
when the test ends. Open it with the bubble's `t` so its workers and timers use
the fake clock:

```go
func TestGreeting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := workflowtest.New(t)

		ctx := w.Context(t.Context())
		run, err := workflow.Start(ctx, GreetingInput{Name: "Ada"})
		if err != nil {
			t.Fatal(err)
		}
		got, err := run.Value(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if got != "Hello, Ada" {
			t.Fatalf("greeting = %q", got)
		}
	})
}
```

Import `testing`, `testing/synctest`, the root SDK, and
`github.com/eriicafes/go-workflow/workflowtest`. This example is a test in
the workflows package, with a `//use:workflow` workflow `greeting` and a
`GreetingInput` type whose marker declares a string output; adapt them to the
application's package. The World executes `workflow.Registered()`, which holds
every marked workflow when the tests run with `go tool workflow test`. To test
workflow functions in isolation, register them by hand in a registry of their
own, whose zero value is ready to use: `registry := new(workflow.Registry)`,
then `workflow.Register(registry, greeting)` and
`workflow.RegisterStep(registry, ...)` for each step, and open the World with
`workflowtest.New(t, workflowtest.WithExecutor(registry))`.

The World's helpers match `@workflow/vitest`:

- `w.WaitForSleep(ctx, run)` returns the correlation ID of the run's pending
  sleep, skipping one a `WakeUp` is already completing; pass it to
  `run.WakeUp(ctx, workflow.StopSleepOptions{CorrelationIDs: []string{id}})`.
- `w.WaitForHook(ctx, run, workflowtest.WaitForHookOptions{Token: ..., NotHookID: ...})`
  returns a hook that hasn't received a payload, skipping system hooks; resume
  it with `workflow.ResumeHook(ctx, hook.Token, value)`.
- `w.ResumeWebhook(token, request)` sends an `*http.Request` to a webhook in
  process and returns its `*http.Response` (202, its static or step-written
  response, or 404 for an unknown token).
- `w.Events(ctx, run)` returns the run's event log, oldest first.

The wait helpers fail with `workflowtest.ErrWaitTimeout` after 30 seconds,
reading every 100ms (`Timeout`, `PollInterval` options); inside the bubble
that is fake time.

Use realistic timer and retry durations: synctest advances the fake clock
when the bubble is blocked. `run.Value` and stream readers check the World's
database for other processes' writes every 100ms while they wait, so the clock
advances in 100ms steps under them; sleep the test past a long workflow sleep before waiting on the
run. A real `httptest.Server` can stall fake time through network I/O; prefer
`httptest.NewRecorder`, direct handler calls and `w.ResumeWebhook` inside the
bubble.

Test step business logic directly. Check durable outcomes and external
idempotency rather than assuming a step callback is called exactly once.

## Static checks

Run relevant Go tests and `go vet` for the changed packages. Also run the
SDK's `workflowcheck` analyzer to catch replay violations. Use a binary built
from the application's selected SDK version. Install
`github.com/eriicafes/go-workflow/cmd/workflowcheck` at that version, then run:

```sh
go vet -vettool="$(command -v workflowcheck)" ./...
```
