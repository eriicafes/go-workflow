# Backend contracts

## Events and materialized views

Admission checks, event append, and updates to derived run, step, and hook
views form one atomic operation. `EventsCreateBatch` appends none of its events
when one is invalid, the run is missing, or the fence refuses the block.
Otherwise each event gets its own `EventBatchItemResult` outcome: refused events
leave the others appended, and once an event is refused, every later event of
the batch with the same correlation ID is refused too.

An event that repeats a creation the log holds is refused with
`ErrEntityConflict`: a second `step_created`, `wait_created`,
`wait_completed`, or `hook_created`, an inline step's creating `step_started`
(`worlds.StartCreatesStep`), or a workflow `attr_set` with a recorded
correlation ID. A `run_started` of
a running run appends nothing and returns no event (or `ErrEntityConflict`), a
`run_cancelled` of a cancelled run is appended without changing the run, and
a `step_started` for a started step is a new attempt, not a repeat.
A finished run refuses events: a
transition or a new step, wait, hook, or attribute with `ErrEntityConflict`
(also matching a `*RunExpiredError`), another attempt or a result of a step that
is not running with a `*RunExpiredError`, and a `wait_completed` with
`ErrEventNotFound`. It records a running step's result or retry. A
`wait_completed` needs its `wait_created` (`ErrEventNotFound`), and on a run
of spec version 9 or later only an in-band one is accepted
(`ErrWaitCompletionOutOfBand`). A step event needs its step
(`ErrStepNotFound`), is refused with `ErrEntityConflict` for a finished step,
and a `step_started` before a retry is due with a `*worlds.TooEarlyError`. A
new run needs a ULID run ID minted within `worlds.RunIDMaxAge` (a day) before
and `worlds.RunIDMaxLead` (five minutes) after now, and attributes within
`worlds.CheckAttributes`' limits; an `attr_set` follows `worlds.CheckAttrSet`
(`ErrAttributeInvalid`). A World may refuse a resume whose digest is not
`worlds.ResumeDigest` of its payload, as the SDK's Postgres World does and the
Postgres and AWS Worlds do. The local, Postgres and AWS Worlds are
`worlds.Store`s: the native core decides all of this with the Workflow SDK's
World rules in a session that reads the World's records and returns the
commit inside one `Store.Transact`, a delivery's writes in the delivery's
session and other writes in a call session (`runtime.Call` and the helpers in
`internal/runtime/store.go`). `hook_disposed`
and `hook_received` need a hook of the same run (`*HookNotFoundError`), so a repeated disposal is refused.

Preserve event order, correlation IDs, timestamps, pagination, ResolveData,
and catch-up results. `EventsCreateParams.EventCount` takes precedence over
SinceCursor. Its returned catch-up events exclude the primary returned event;
see the interface for force-claim disposal inclusion.

Keep run, step, and hook payloads only in their events: views store the
event slots (run result, step created and latest result, hook created; run
input is slot 1) and reads decode them with `worlds.EventPayload`, skipping
input, output, and metadata under `ResolveDataNone` but keeping errors.

A backend that cannot store an event's whole Data rebuilds what it dropped:
replay matches declarations by ID and reads a wait's cancellation contexts
from the replay, so a wait needs only its resume time.

Event `Data` is the CBOR the native core writes. Store it as given and return
it unchanged; a backend whose wire carries JSON converts it at its edge with
`worlds.EventDataJSON` and `worlds.EventDataFromJSON`.

Use SDK payload types such as `DataStepCreated`, `DataStepResult`,
`DataRunCreated`, `DataRunCompleted`, `DataRunFailed`, `DataHookCreated`,
`DataHookReceived`, `DataAttrSet`, and `DataWaitCreated` from
`worlds/event_data.go` as its JSON view, with `worlds.MarshalEventData` and
`worlds.UnmarshalEventData`. Materialize run output and error with
`worlds.DecodeRunCompleted` and `worlds.DecodeRunFailed`, decode webhook
receipts with `worlds.DecodeHookReceived`, and build attr_set data with
`worlds.EncodeAttrSet`. Error fields hold encoded error JSON.
Preserve the complete encoded error through storage. Apply
`worlds.ResolveEventData` for `EventsResolveDataNone`, which drops payload
fields and keeps metadata.

## In-band fencing

Each run has an in-band position, kept by the World and never on `worlds.Run`,
1 once `run_created` is written. `InBand` with `ExpectedSeqInBand` fences an
orchestrator append or batch. Compare and append atomically, advance by the
positions actually allocated, report them in `Allocated`, and return
`*InBandSupersededError` with `Seq` and `SeqInBand` without writing on
mismatch. An out-of-band write leaves the in-band position unchanged. It still must pass
lifecycle admission checks. Every `EventsList` page carries the counters, `Seq` and
`SeqInBand`, in `Snapshot`, read before the page. An in-band write with `EventCount` reports
the events between that count and its own position (`HasMore` when
incomplete) and is stored with its `OccurredAt` as `CreatedAt`. A World that
declares `ConsumedThrough` stores an event's `ConsumedThrough` with it and
returns it on reads. Every run records the spec version
`worlds.MintedSpecVersion` picks from the World's capabilities.

## Hook ownership and webhooks

Hook claims happen through `hook_created` event admission.
The token index and hook registration must agree atomically;
exactly one active hook owns a token. The runtime handles conflict recording
from the admission result.

A forced claim transfers ownership and appends `hook_disposed` with
ForceClaimedBy to the old owner's run, preserving ClaimedFrom metadata on the
new hook. If the backend cannot update both runs in one transaction, use a
recoverable protocol that preserves the same observable contract. An
uncoordinated read-then-write token lookup is insufficient.

The World rules read and write a token's owner, a hook's disposal, a
committed resume and a refused start hook admission as records. A World may
keep them in tables of their own, as the local World does, or in what the SDK's
Postgres World keeps: the Postgres World answers a token's owner from the hook
row that claims it (`workflow_hooks.claims_token`), a resume from its
`hook_received` (`resume_id`, `resume_payload_digest`), a disposal from the
hook's `hook_disposed`, and a refusal from a `rejected` row of
`workflow_start_hook_admissions`. A forced claim of a token a finished run
retains appends no `hook_disposed`, so there the old hook's disposal is not
kept and a payload sent to it finds no hook (`*HookNotFoundError`), as in the
SDK's Postgres World.

Disposal deletes the hook and releases its token immediately, but the World
remembers a forced claim's disposal: a delivery to a force-claimed hook gets
*HookForceClaimedError, and one to another disposed hook *HookNotFoundError. A finished run's hooks are
deleted once their token retention ends.
A hook's TokenRetentionUntil can preserve token ownership after run
termination; it does not
keep a completed webhook available for another request or response.

Static/default webhook receipt and endpoint deactivation must be admitted
together. Manual webhooks remain active for their response after the request
is received; admit only one completed response. Preserve request/response
event identity and enforce duplicate-response rules atomically.

## Cancellation and terminal runs

Managed cancellation uses durable hooks for replay state and closed streams
for immediate notification to running steps. Both mechanisms need to work
across World instances.

Cancelled steps are recorded as `step_failed`. A cancelled run rejects new
work, while already admitted running steps may still record completion or
failure.

## Queue delivery

The queue carries the Workflow SDK's message. `Queue` takes a
`worlds.QueueParams`: the `QueueName`, the `worlds.QueuePayload` (a run's
`WorkflowInvoke`, a `HealthCheck` or a `LockTick`), and the `QueueOptions`
kept outside it (`DeploymentID`, `IdempotencyKey`, `Delay`, `Retention`,
`SpecVersion`). Store the payload and options unchanged, including recovery
counters such as `ReplayDivergence` and `DeploymentMismatchRetryCount`.
`QueuePayload` encodes as the SDK writes it, as JSON for a flow route and as
CBOR for the RPC. A World that picks a queue per workflow reads it with
`worlds.QueueWorkflowName`; lock ticks go to `worlds.LockTickQueueName`.

Deliver at least once, not before `Delay`, and redeliver failures.
Deduplicate by `IdempotencyKey` while the first message with the key lives,
for at least `worlds.MinDeduplicationWindow`. `QueueBatch` returns one result
per item and an error only when no item's outcome is known. Queued deliveries
are never cancelled.

Each delivery calls the World's `worlds.Executor` with the payload and a
`worlds.QueueMeta`: the `QueueName`, a `MessageID` stable across
redeliveries, the 1-based `DeliveryCount` (every redelivery) and `Attempt`
(every redelivery but a handoff), `CreatedAt`, and the `DeploymentID`. The
runtime fails a step whose message is delivered more than 48 times without the
step starting with a fatal `MAX_DELIVERIES_EXCEEDED` error. The `worlds.QueueHandlerResult` acknowledges
the message without a `Timeout`, and asks for it again after one, a handoff
when zero. An error is retried as the queue retries failures.
`remoteworld.Executor` sends deliveries to a Workflow SDK app's flow route,
and a World's `Flow` serves that route for a Go app, at `worldkit.FlowPath`.

Deliver one serialized flow of a run at a time (`QueuePayload.SerializedFlow`),
and one delivery of a lock tick at a time (`worlds.LockTickConcurrencyKey`).
Report the furthest delay the queue accepts as `Features.MaxQueueDelay` when
it has a limit, which caps the hops a wait's timer takes: 23 hours, as the
Workflow SDK hops on every World, or what
`WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS` sets. Every World copies
the run's resume context onto the hooks it creates (Hook.ResumeContext, built
with Run.HookResumeContext, or EventRunCreatedRequest.HookResumeContext for a
start hook), which ResumeHook uses instead of reading the run. A Workflow SDK
resume reads the runtime versions in it to choose the payload formats it
writes, so a World stores every field.

## Locks and rate limits

Locks and rate limits are shared by every run of the World. A World that
admits them declares `Capabilities.RateLimits` and `Capabilities.Locks`, and
then creates runs at `SpecVersionRateLimits` (10) or `SpecVersionLocks` (11)
through `worlds.MintedSpecVersion`. `RateEventsInBatch` declares that rate
events may come in an `EventsCreateBatch`, and `LockTicks` that the World
implements `worlds.Locks`. Every World in this module implements both (the
remote World when the World it calls does); read their `Capabilities()` and
lock files as references.

The World decides each call and commits the decision in place of the
request, atomically with the event write, in one transaction or under one
lock on the key. The local, Postgres and AWS Worlds decide them with the
Workflow SDK's World rules, run by the native core in sessions on the World's
`worlds.Store`:

- Rate limits: store each key's tat. A `rate_created` is checked
  (`ErrRateLimitCallInvalid`, and a key in the reserved `$` namespace unless
  the call allows it), reserved by GCRA, and commits `rate_acquired` when the
  slot is now, `rate_created` with `AcquireAt` when it is later, or
  `rate_failed` past the call's deadline, which reserves nothing. A
  `rate_acquired` before its slot is a `*worlds.TooEarlyError`; after it, the
  call goes ahead within its grace, is reserved again, or fails.
- Locks (`worlds/lock_entries.go`): store each key's `LockKeyState`, and each
  call's `LockClosedCall` with its run. A `lock_created` is checked
  (`ErrLockCallInvalid`) and holds a slot, waits in the key's queue, or fails
  with a full waitlist. A `lock_acquired` while the call still waits keeps
  the key's new state but commits nothing: refuse it with a
  `*worlds.TooEarlyError` carrying `RetryAt`, `LockTick` and `LockHandoffs`.
  A `lock_released` gives the slot back, or reports a lease that ran out.
- Refuse a lock write for good, committing nothing, with a
  `*worlds.LockRefusedError` and its SDK code: `LockRequestMismatch`,
  `LockAcquiredWithoutCreated`, `LockNotHeld` or `LockCallUnknown`.
- Return the decision's handoffs on the write's result (`LockHandoffs`), and
  with `LockTicks` the tick that serves the key's queue (`LockTick`), so the
  runtime wakes the waiters' runs.
- When a run ends, release its lock calls as `LockClosedReclaimed`, and its
  hooks and their tokens, in the transaction that ends it. With a
  `MaxRunEndRecords` limit the rules release only that many records there
  and leave `ReclaimPending`: call `runs.reclaim` after the commit, a
  transaction each, until none is pending (`runtime.ReclaimRun`), return its
  handoffs with the write that ended the run, and give the World a way to
  finish a release a stopped process left, such as at startup or in a sweep.
- The World's tag (`runtime.NewRulesStart`) partitions its lock keys: a
  lock call and a lock tick record the tag of their key, and rate limit keys
  are kept under the World's tag. The Postgres World's tag is its schema
  name, the `scope` of its key, call and tick rows.
- `LocksTick` runs a tick the World named through the rules
  (`runtime.RulesLocksTick`, answering the `lockTick` read from the World's
  tick record): it closes ended runs' calls on the key, does the key's
  housekeeping, returns the handoffs, and names the next tick while calls of
  the deployment still wait. Tick IDs pass `worlds.IsLockTickID`; the rules
  refuse one the World never named with an error matching `ErrEventInvalid`.
  The tick helpers in `worlds/world_locks.go` place ticks on the grid and
  build their queue keys.

## Streams

Maintain ordered chunks and cursor continuation. Streams have no exclusive
writers: concurrent writes interleave, each writer's chunks staying in order.
A write to a closed stream, or to a stream of a run whose data was deleted,
is dropped (a deleted run's new stream is closed as it is first written), or
refused with `ErrStreamClosed` where the backend refuses it, as Vercel's does. Closing a closed stream does nothing. Lists take their defaults
from `Pagination.WithDefaults`: newest first for runs and steps, oldest first
for hooks and events, with each World's own default page size. Refuse
events on a run of a spec version newer than `worlds.SpecVersionLocks` with a
`*RunNotSupportedError`. A `StreamWriteSession` from `StreamsCreateWriteSession` keeps its
writes in order; Release ends the writer without closing the stream, Dispose
does so after a failed write, and Close closes it for every writer. To store
a write a remote client sends again once, make the session a
`worlds.StreamWriteDeduper`, which keeps each writer's stored chunk count in the
transaction that appends.

For a reader draining data, stop only after processing the returned chunks
and observing `Done && !HasMore`: a closed stream may still have unread
chunks. Keep long-poll cancellation and RetryAfter behavior consistent with
the Streamer contract.

## Retention

Retention is optional. A World that supports it takes `DataRetention` and
`MetadataRetention` in its Config. `DataRetention` is how long after a run
finishes its data is deleted: its inputs, outputs, errors, event payloads,
hook metadata and stream chunks, while the run reads as expired
(`worlds.RunDataExpired`). `MetadataRetention` is how long until the run and
everything recorded for it are deleted. Zero keeps them. A run whose
`$retention` attribute is `"0"` (`worlds.RetainNone`) loses its data as it
finishes.

Delete a run only once it is terminal and its retention has passed since
`CompletedAt`. Never delete a pending or running run, however old. A hook whose
`TokenRetentionUntil` has not passed keeps its run until then. Delete
everything recorded for the run together: its event log, views, hooks and the
tokens those hooks still own, streams, queued deliveries, and index entries,
so a read finds the whole run or none of it. Make the deletion safe to repeat
and to interrupt, since it runs at least once, and keep late writes to a
finished run from extending or escaping its expiry.

The built-in Worlds let the World rules decide retention: they pass the
retentions as `worlds.StoreLimits` in their `StoreConfig`, which sets
`ExpiredAt` in the write that ends a run, and decide each candidate run with
`runtime.ExpireRun` (`runs.expire`, followed by `runs.reclaim` while the run still holds more than
one transaction releases) and each run of `RunsDeleteDataMany` with
`runtime.DeleteRunsData` (`runs.deleteData`), one transaction per decision.
The World applies `PurgeRun` by deleting the run's payloads and stream chunks
and setting the run record's `DataPurged`, and `DeleteRun` by deleting every
record of the run except lock and rate limit keys and lock ticks. The rules
keep no memory of a deleted run, so a World that refuses a deleted run's ID
records it itself and reads it as `Swept`, as the Postgres World's
`workflow_swept_runs` does. The commit that ends a run carries in `Expire`
when `runs.expire` first has something to do for it, or nil when nothing ever
will, so a World that schedules each run's expiry, as the AWS World does,
queues the first then. A commit that leaves the rest of the run's release to
`runs.reclaim` names the run in `Reclaim`, which the AWS World records as a
delayed delivery that finishes the release if the process stops first.
