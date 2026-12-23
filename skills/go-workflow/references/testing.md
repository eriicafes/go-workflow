# Integration and testing

## Application and worker

Reuse the application's selected World. For a new local setup, open
`worlds/local` with `workflow.Registered()`, call `Prepare(ctx)`, and close it
on shutdown. Persistent Worlds have their own worker/queue setup; opening storage
alone does not necessarily execute deliveries.

Give external callers a client with `workflow.NewContext(ctx, client)` or wrap
HTTP routes in `workflow.Middleware(handler, client)`. Use `NewClient(world)`
for direct access or `NewHTTPClient(endpoint)` for a remote worker. A request
handler imports the workflows package to `Start` its types; a binary that
never reads `workflow.Registered()` does not link the workflow functions' code.

Persistent Worlds keep finished runs forever unless retention is set. Set
`Config.DataRetention`, which deletes a finished run's data and keeps the run,
and `Config.MetadataRetention`, which deletes the run. Keep them at least a few minutes, since
callers read a run's result and streams after it finishes, and longer for
workflows whose finished runs are inspected or read later. Check the selected
World's documentation for whether it supports retention and what it needs.

Mount the World's handlers when providing webhooks or remote RPC:
`Webhook(world)` at `core.WebhookPath+"{token}"`
(`/.well-known/workflow/v1/webhook/{token}`) and `RPC(world)` under
`/v1/workflow` (or `Config.HTTPPrefix`). Set BaseURL to the app's absolute
public URL. A World opened without an executor posts deliveries to the app's
flow route, which `Flow(world, workflow.Registered())` serves at
`core.FlowPath`. Follow the selected adapter's setup for its worker. The RPC handler has no built-in
application authorization, so preserve the application's access controls when
mounting it.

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

## Workflow tests

Use `testing/synctest` with the Local World (`worlds/local`) in the test's
temporary directory. Open, prepare and close the World with the bubble's `t`
so its workers and timers use the fake clock:

```go
// openWorld opens a Local World in the test's temporary directory.
func openWorld(t *testing.T, registry *workflow.Registry) *localworld.World {
	t.Helper()
	world, err := localworld.Open(localworld.Config{Dir: t.TempDir()}, registry)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = world.Close() })
	if err := world.Prepare(t.Context()); err != nil {
		t.Fatal(err)
	}
	return world
}

func TestGreeting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		world := openWorld(t, workflow.Registered())

		ctx := workflow.NewContext(t.Context(), workflow.NewClient(world))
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
`localworld "github.com/eriicafes/go-workflow/worlds/local"`. This example is a test in
the workflows package, with a `//use:workflow` workflow `greeting` and a
`GreetingInput` type whose marker declares a string output; adapt them to the
application's package. `workflow.Registered()` holds every marked workflow
when the tests run with `go tool workflow test`. To test workflow functions in isolation, register
them by hand in a registry of their own, whose zero value is ready to use:
`registry := new(workflow.Registry)`, then `workflow.Register(registry, greeting)`
and `workflow.RegisterStep(registry, ...)` for each step, and pass `registry`
to `openWorld`.

Use realistic timer and retry durations: synctest advances the fake clock
when the bubble is blocked. `run.Value` and stream readers check the World's
database for other processes' writes every 100ms while they wait, so the clock
advances in 100ms steps under them; sleep the test past a long workflow sleep before waiting on the
run. Use `synctest.Wait()` before an external hook
resume when the test must let the workflow register its hook first. A real
`httptest.Server` can stall fake time through network I/O; prefer
`httptest.NewRecorder` and direct handler calls inside the bubble.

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
