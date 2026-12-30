---
name: go-workflow-worlds
description: Implement, debug, or test go-workflow World backends and delivery adapters. Use when changing worlds.World storage, event admission, hook claims, queues, locks, rate limits, streams, or runtime integration; ordinary workflow authoring does not require this skill.
---

# go-workflow Worlds

Use the application's installed SDK version. A World stores append-only run
event logs, derives run/step/hook views, delivers queued work, and stores
streams. Implement the atomic admission and replay contracts described below.

## Inspect the contract

Use `go doc github.com/eriicafes/go-workflow/worlds.World` and the relevant
symbols (`StorageEvents`, `QueueInput`, `QueuePayload`, `Streamer`, `Locks`, or
`Runtime`) to inspect the installed contract.
`go doc github.com/eriicafes/go-workflow/worlds/testing` (package `testingworld`) describes the public conformance test entry points.

`World` embeds `Storage`, `Queue`, and `Streamer` and exposes Analytics,
Capabilities, Features, and DeploymentID. A World passes the app's public URL
to its runtime with `worldkit.WithPublicURL`; run metadata reports it and webhook
URLs are made under it, `<PublicURL>/.well-known/workflow/v1/webhook/<token>`.
`Capabilities()` returns
`worlds.Capabilities`, the Workflow SDK's WorldCapabilities, which the runtime
adapts to; `Features()` returns `worlds.Features`, the optional members the
World implements, such as `CreateBatch`, `DeleteData` and `MaxQueueDelayMs`.
Declare only what the World does: each is off when unset. A World creates
runs at `worlds.MintedSpecVersion(capabilities)`. A World with
deployment affinity can implement `worlds.LatestDeployments` so runs started
with `workflow.LatestDeployment` start on its newest deployment, and
`worlds.StreamWriteSessionCreator` to hold a connection for each stream writer.
A World that declares `LockTicks` implements `worlds.Locks`. Unsupported
attribute writes are successful no-ops; unsupported analytics returns nil.

`remoteworld.Serve(world, options...)` (`worlds/remote`) serves any World to
other processes at a base path the app chooses, behind the token
`WORKFLOW_REMOTE_TOKEN` holds, and `remoteworld.Connect(ctx,
rpc.NewClient(url), config)` is that World in another process. They are built on
`rpc.NewServer` and `rpc.NewClient`, whose `Spec` returns the World's
`worlds.Spec`: spec version, environment, capabilities and features. Each World
package exports `Webhook(world)`, which is `worldkit.Webhook` mounted at
`worldkit.WebhookPath+"{token}"`, and `Flow`, which executes its deliveries. One that
serves both over HTTP also exports `Handler(world, executor)`, mounted at
`worldkit.BasePath`.

Read [backend contracts](references/contracts.md) for the transaction,
ownership, delivery, lock, rate limit, stream, and retention invariants. Reuse
the SDK's exported `Data*` event payload types when recording or reading
events.

## Validate the implementation

Run `testingworld.Conformance` with a fresh, isolated backend per callback.
Use a unique schema, prefix, table, or directory where necessary. Register
cleanup for every created resource.

For storage shared between processes, also run
`testingworld.ConformanceShared` with two independent World instances pointing
at the same isolated data. Run `testingworld.ConformanceDelivery` with a World
whose queue delivers each message to the given executor, to check
redeliveries, handoffs, attempts, retries, delays, and serialized flows.

Add targeted tests for changed semantics: concurrent fenced appends, contested
hook claims, concurrent stream writers, concurrent lock and rate limit writes
on one key, a run ending while it holds or waits for a slot, and delivery
failures after a committed append are useful boundaries. Verify that retrying a delivery recovers from a
committed write whose acknowledgement was lost. Assert recorded outcomes and
invariants rather than exactly-once callback execution.

For precise delivery control, give the World a queue that holds its
messages, and execute, acknowledge or redeliver each yourself. A World's consumer hands each delivery's
`worlds.QueuePayload` and `worlds.QueueMeta` to its `worlds.Executor` with its
one `worldkit.NewRuntime(world)` (`worlds.BoundExecutor` pairs them), setting
`MessageID`, `QueueName`, the 1-based `Attempt` and `DeliveryCount`,
`CreatedAt` and `DeploymentID` in the meta. It acknowledges a
`worlds.QueueHandlerResult` without a Timeout, delivers the same message
again after a Timeout (a handoff when zero), and retries on an error.
A World that delivers over HTTP posts each delivery to the app's flow route,
`worldkit.FlowPath`, as the Workflow SDK's queue does, and its `Flow` serves that
route and answers `?__health` as `worldkit.WithHealthCheck(world, handler)` does. Store the message and its
`QueueOptions` unchanged, and keep the same message ID on every redelivery.

Run the adapter's tests and relevant conformance tests; use `-race` for local
concurrency changes. Integration tests that require services must use the
project's configured test infrastructure. State which backend checks ran and
which could not run.
