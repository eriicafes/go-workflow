# go-workflow

go-workflow is a Go implementation of the [Workflow SDK](https://workflow-sdk.dev)
(vercel/workflow). Runs are event-sourced: a run's progress is an event log, and
workflow code replays against it. The aim is parity with the SDK: Go runs store
the same data as JS runs (event shapes, payload envelope, stream names,
attributes such as `$retention`), so the SDK's web UI and Vercel's dashboard can
read them.

## Layout

- `*.go` at the root: the `workflow` package that workflow code calls
  (`Register`, `RegisterStep`, `Start`, `Step`, `Sleep`, hooks, webhooks,
  streams, cancellation, `CreateLock`, `CreateRateLimit`).
- `worlds/`: the `World` interface, the logic Worlds share, and the client.
  - `worlds/worldkit`: what World packages are built with: the Runtime that
    executes deliveries through the Workflow SDK's native core
    (`internal/runtime`), the route paths, the webhook route's handler and
    the flow route's health check (`internal/flowroute` holds the flow
    route's format).
  - `worlds/rpc`: a World's RPC over HTTP: the handler of its RPC and stream
    routes, and the client that calls them.
  - World backends: `local` (SQLite), `postgres`, `aws` (DynamoDB, SQS,
    Scheduler), `vercel`, `remote`.
- `workflowtest/`: a Local World for testing workflows (`New`) with
  `@workflow/vitest`'s wait helpers.
- `worlds/testing/` (`testingworld`): the World conformance cases and the
  World vectors. Topic files (`steps.go`, `hooks.go`, …) hold the cases,
  those ported from the SDK marked by their `// SDK:` comments. No World package
  imports the root package.
- `workflowai/`: a durable AI agent on go-ai
  (`github.com/digitallysavvy/go-ai`), ported from `@ai-sdk/workflow`'s
  WorkflowAgent.
- `workflowdev/`: a go-dev target that builds with the registration, a hook
  that runs the analyzer, and the web UI.
- `workflowcheck/` and `cmd/workflowcheck`: a `go vet` analyzer for workflow code.
- `cmd/workflow`: runs `go build`, `test` and the other build commands with
  the registration of functions marked with `//use:` directives, added
  with `-overlay` (`internal/workflowgen`, `internal/directive`). Tests of
  packages with directives that use `workflow.Registered()` need it.
- `internal/testsupport`: `AppendOnlyWorld`, the in-memory Store World the
  module's tests of the runtime and of code built on the World contract run
  on, modelled on the Workflow SDK's `test-support/append-only-world.ts`.
  Tests of a World's own behaviour run on that World.
- `internal/`: `devalue` (the SDK's payload format), `stream` (references
  to a run's streams and its byte streams), `webhook` (the values a
  webhook's requests are recorded as),
  `sdkerror`, and `sdkdrift` (checks that every upstream test is ported or
  skipped, and that the SDK's World interfaces and exports are mirrored).
- `worlds/remote/`: the remote World, a World another process serves with
  `rpc.Handler`, its flow route, and `Executor`, which posts deliveries to a
  Workflow SDK app's flow route. It also holds the tests that drive
  a Go World served by `rpc.Handler` through `@eriicafes/workflow-world-remote`, the JS World of the world-remote protocol,
  which lives in `../workflow-sdk-native/js/world-remote`. `testdata/` holds the
  Go server and the harness of the SDK's suites, `tests/` the vitest tests, the
  SDK's World test suite and the Go ports of the SDK's e2e fixtures.
- `docs/`: the docs site (Fumadocs on Next.js; see `docs/AGENTS.md`). Guides
  are in `docs/content/docs`.
- `skills/`: agent skills for users of the library.
- `examples/`: `basic` and `durable-agent`, each its own Go module.

## Commands

```sh
go vet ./...
go test ./...                    # Postgres and AWS tests need their services; see below
go test ./... -run SDK           # only tests ported from the SDKs
npm ci && npm run check          # type-check worlds/remote/tests
npm test                         # worlds/remote tests (vitest)
pnpm --dir docs dev              # docs dev server
```

The module and `@eriicafes/workflow-world-remote` come from releases of
workflow-sdk-native. To build against a checkout beside this one, with its
wasm module (`scripts/build-wasm.sh`) and `js/world-remote` built, write a
`go.work`, which git ignores:

```
go 1.26.0

use (
	.
	./examples/basic
	./examples/durable-agent
)

replace github.com/eriicafes/workflow-sdk-native/go => ../workflow-sdk-native/go
```

and run
`npm install --no-save --no-package-lock ../workflow-sdk-native/js/world-remote`.
`cmd/workflow`'s Vercel build test needs a module without a workspace, so it
runs with `GOWORK=off`, on a released version.

After a release, `go get github.com/eriicafes/workflow-sdk-native/go@vX.Y.Z`,
`go mod tidy` here and in each example, and `npm install` update both.

CI (`.github/workflows/main.yml`) runs `go test -race ./...` with Postgres and
DynamoDB Local services. Running those locally is not expected: test the
packages you changed and leave `worlds/postgres` and `worlds/aws` to CI. CI also
runs the SDK's World test suite (`npm run test:world-testing`), the SDK's e2e
suite against each World (`npm run test:sdk-e2e`), and the drift check below.

## SDK parity and the drift check

When a Go design differs from the SDK, follow the SDK's format and behavior.
Read the SDK's source (vercel/workflow, or vercel/ai `packages/workflow` for
`workflowai`) before deciding. Non-goals: resuming runs between JS and Go, and
reading data written by older go-workflow versions, so no migrations are needed.

`internal/sdkdrift` checks that every upstream test is either ported or
skipped, and that every member of the SDK's World interfaces and every export
of `workflow`, `workflow/api` and `workflow/runtime` is mirrored or skipped:

```sh
SDK_DIR=/path/to/vercel/workflow AI_SDK_DIR=/path/to/vercel/ai \
  go test ./internal/sdkdrift -count=1
```

CI pins both commits (`SDK_COMMIT`, `AI_SDK_COMMIT`).

- A ported test goes in the test file of the source it tests
  (`worlds/world_locks_test.go` for `world_locks.go`). Its name starts with `TestSDK` (conformance cases with `SDK`), and it carries one
  comment line per upstream test it covers:
  `// SDK: <upstream file> > <describe> > <test name>` for the Workflow SDK, or
  `// AI SDK: ...` for `@ai-sdk/workflow`.
- An upstream test that has no Go counterpart goes in a skip file:
  `internal/sdkdrift/skips*.txt` for the Workflow SDK, or `ai-sdk-skips*.txt`
  for the AI SDK. Write one `<file>[ > <name>] -- <reason>` per line.
- An SDK interface member or export goes in its `internal/sdkdrift/surface-*.txt`
  file: `<name> = <package>.<identifier>[.<member>]` for the Go identifier that
  mirrors it, where package is `workflow` or `worlds`, or `<name> -- <reason>`.
  The check fails when the identifier does not exist.
- Don't leave a port behind `t.Skip("DRIFT: ...")`. Fix the drift, or move the
  test to a skip file with the reason.

## Code conventions

- Name test files after the file they test (`world_streamer_test.go`), never
  after a topic. Tests of a file that need its package's unexported names go
  in `<file>_internal_test.go` when its other tests are external. Shared test helpers live once in one of those files; don't add
  catch-all files like `export_test.go`. In `worlds/remote/tests`, shared
  helpers are in `helpers.ts`.
- Put a file's main content first and helpers at the bottom. Split large files
  by component, and keep a class's members inside the class.
- Write plain comments that state the rule or what the code does. Don't narrate
  ("a spec 9 run says ...").
- The API is pre-1.0. Change signatures directly, without compatibility shims
  or deprecated aliases.
- Worlds keep run, step and hook payloads only in the event log. Views hold
  metadata and event slots, and reads decode them with `worlds.EventPayload`.
  Don't copy payloads into views.

## Commits, changesets and releases

- Write a single short subject line with no body.
- Before pushing, fold fix-ups into the unpushed commit they belong to. Never
  rewrite pushed commits.
- Add a changeset (`.changeset/*.md`) only for a change to the public API,
  written as one short sentence. Bug fixes and internal changes get none.
- Never edit `CHANGELOG.md`; changesets generates it. Pushing to `main`
  publishes through `changeset publish`.
