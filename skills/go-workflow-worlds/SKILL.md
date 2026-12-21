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
symbols (`StorageEvents`, `QueueParams`, `QueuePayload`, `Streamer`, `Locks`, or
`Runtime`) to inspect the installed contract.
`go doc github.com/eriicafes/go-workflow/workflowtest` describes the public conformance test entry points.

`World` embeds `Storage`, `Queue`, and `Streamer` and exposes BaseURL,
Analytics, Capabilities, Features, and DeploymentID. `BaseURL()` is the app's
public URL, without a trailing slash, which run metadata reports and webhook
URLs are made under (`worlds.WebhookURL`), or "" when the World has none, so
runs cannot create webhooks. `Capabilities()` returns
`worlds.Capabilities`, the Workflow SDK's WorldCapabilities, which the runtime
adapts to; `Features()` returns `worlds.Features`, the optional members the
World implements, such as `CreateBatch`, `DeleteData` and `MaxQueueDelay`.
Declare only what the World does: each is off when unset. A World creates
runs at `worlds.MintedSpecVersion(capabilities)`. A World with
deployment affinity can implement `worlds.LatestDeployments` so runs started
with `workflow.LatestDeployment` start on its newest deployment, and
`worlds.StreamWriteSessionCreator` to hold a connection for each stream writer.
A World that declares `LockTicks` implements `worlds.Locks`. Unsupported
attribute writes are successful no-ops; unsupported analytics returns nil.

`worlds.HTTPHandler` serves a World's RPC under a prefix and its webhooks at
`worlds.WebhookPath`, and `worlds.NewHTTPClient` returns
a `*worlds.HTTPClient` that calls it; its `Spec` returns the World's
`worlds.Spec`: spec version, capabilities and features. `worlds/remote` is a
World over that RPC.

Read [backend contracts](references/contracts.md) for the transaction,
ownership, delivery, lock, rate limit, stream, and retention invariants. Reuse
the SDK's exported `Data*` event payload types when recording or reading
events.

## Validate the implementation

Run `workflowtest.Conformance` with a fresh, isolated backend per callback.
Use a unique schema, prefix, table, or directory where necessary. Register
cleanup for every created resource.

For storage shared between processes, also run
`workflowtest.ConformanceShared` with two independent World instances pointing
at the same isolated data. Run `workflowtest.ConformanceDelivery` with a World
whose queue delivers each message to the given executor, to check
redeliveries, handoffs, attempts, retries, delays, and serialized flows.

Add targeted tests for changed semantics: concurrent fenced appends, contested
hook claims, concurrent stream writers, concurrent lock and rate limit writes
on one key, a run ending while it holds or waits for a slot, and delivery
failures after a committed append are useful boundaries. Verify that retrying a delivery recovers from a
committed write whose acknowledgement was lost. Assert recorded outcomes and
invariants rather than exactly-once callback execution.

Exercise runtime integration with `testworld.NewManual` when precise delivery
control is needed: execute `QueuedMessages` yourself and `Acknowledge` or
`Redeliver` each. A World's consumer hands each delivery's
`worlds.QueuePayload` and `worlds.QueueMeta` to its `worlds.Executor` with its
one `core.NewRuntime(world)` (`worlds.BoundExecutor` pairs them), setting
`MessageID`, `QueueName`, the 1-based `Attempt` and `DeliveryCount`,
`CreatedAt` and `DeploymentID` in the meta. It acknowledges a
`worlds.QueueHandlerResult` without a Timeout, delivers the same message
again after a Timeout (a handoff when zero), and retries on an error.
`worlds.NewQueueHandler(prefix, handler)` serves that exchange over HTTP as
the Workflow SDK's queue route does. Store the message and its
`QueueOptions` unchanged, and keep the same message ID on every redelivery.

Run the adapter's tests and relevant conformance tests; use `-race` for local
concurrency changes. Integration tests that require services must use the
project's configured test infrastructure. State which backend checks ran and
which could not run.
