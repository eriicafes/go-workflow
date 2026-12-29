# AWS world

`awsworld` stores workflow state in one DynamoDB table, delivers queue
messages through SQS, and uses EventBridge Scheduler for messages due more
than 15 minutes in the future. Any number of Lambda functions or processes can
share one table. The Workflow SDK's World rules, run by the native core,
decide every append from the items they read, and the World commits the
decision in one DynamoDB transaction conditioned on the version of every item
read, so concurrent writers never lose or reorder events and exactly one
concurrent hook claimant wins. A write that loses a race is decided again
from fresh reads.

## Usage

Construct the world from AWS clients that already carry your region,
credentials, retry policy, and endpoints.

```go
world, err := awsworld.New(awsworld.Config{
	PublicURL:   os.Getenv("WORKFLOW_PUBLIC_URL"), // required: https://api.example.com, where webhooks are served
	TableName: os.Getenv("WORKFLOW_TABLE"),
	QueueURL:  os.Getenv("WORKFLOW_QUEUE_URL"),
	Scheduler: &awsworld.SchedulerConfig{ // optional, see below
		Client:    scheduler.NewFromConfig(cfg),
		Group:     os.Getenv("WORKFLOW_SCHEDULER_GROUP"), // empty uses "default"
		TargetARN: os.Getenv("WORKFLOW_QUEUE_ARN"),
		RoleARN:   os.Getenv("WORKFLOW_SCHEDULER_ROLE_ARN"),
	},
}, dynamodb.NewFromConfig(cfg), sqs.NewFromConfig(cfg))
if err != nil {
	return err
}
```

Entrypoints:

| Function | Purpose |
|---|---|
| `awsworld.Flow(world, registry)` | SQS Lambda handler that executes workflows |
| `remoteworld.Serve(world)` | the World, to other processes (package `worlds/remote`) |
| `awsworld.Webhook(world)` | webhook endpoint; mount it at `worldkit.WebhookPath+"{token}"` (`/.well-known/workflow/v1/webhook/{token}`) |

```go
// Queue worker: runs every registered workflow implementation.
registry := workflow.Registered()
lambda.Start(awsworld.Flow(world, registry))

// App-facing API: needs no workflow implementations.
mux := http.NewServeMux()
mux.Handle(worldkit.WebhookPath+"{token}", awsworld.Webhook(world))
mux.Handle("/v1/workflow/", remoteworld.Serve(world)) // optional: other processes
lambda.Start(lambdaurl.Wrap(mux))
```

The basic example keeps these in `examples/basic/cmd/worker/aws/queue` and
`examples/basic/cmd/worker/aws/api`. Code that already has the world in
process can pass it to `workflow.NewContext` directly without the HTTP API.

### Queue delivery

`Queue` writes a `QUEUE#<id>` record holding the SDK queue name, the message
as its JSON and its `QueueOptions`, then publishes the message ID:

- due within 15 minutes: `SendMessage` with `DelaySeconds`;
- due later: a one-time EventBridge schedule (`at(...)` in UTC, flexible time
  window off, deleted after it runs) that sends the message to the queue.
  The schedule name, `go-workflow-<id>`, is stored on the record. A schedule
  takes at most 8 KB of input, so a delivery too large for it (such as a step
  delivery carrying its input) is sent as its ID alone; the record holds the
  delivery either way.

If publishing fails the record is deleted and the error returned.
`Features().MaxQueueDelay` is unset with `Config.Scheduler`: any delay is
scheduled directly, and the runtime reaches a later wait in 23-hour hops, as
the Workflow SDK does on every World, or the hop
`WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS` sets. Without it, `MaxQueueDelay` is 15
minutes: a wait's timer hops every 15 minutes, a delivery due up to an hour
ahead is sent with a 15-minute delay, arrives early, and is sent again for
the rest until it is due, and a delivery due more than an hour ahead, or a
hop of a wait due later, is refused with `workflow/aws: a delivery due more
than 1h ahead requires Config.Scheduler`. The runtime fails
the run that queued it, since no retry brings it closer: a sleep, a step
retry, a rate limit wait, or a hook or lock timeout due more than an hour
ahead needs `Scheduler`. `New` rejects a `SchedulerConfig` without a client,
target ARN, and role ARN.

**Deduplication.** A delivery with an `IdempotencyKey` claims the key with a
`DEDUPE#<runID>#<sha256(key)>` item that lasts 24 hours
(`worlds.MinDeduplicationWindow`), through a conditional put. Queueing the
same key of the same run again while the claim lasts and its message lives
(its `QUEUE#` record exists) stores and sends nothing, and returns the first
message's ID. A claim whose window has passed, or whose message was
acknowledged or never published, is taken over by the next message. A
delivery without a key is never deduplicated.

**Delivery.** The `Flow` handler loads the record for each SQS message. A
missing record (already done or cancelled) is acknowledged, and so is a
record past its `Retention`, counted from when the message is first due,
without executing it. A message that arrives before its due time is sent
again for the rest of the delay. Otherwise the handler counts the delivery on
the record (`deliveries`) and executes it with a `MessageID` that stays the
same across redeliveries, a `DeliveryCount` of `deliveries`, and an `Attempt`
of `deliveries` minus the handoffs recorded on the record (`handoffs`). On
success it deletes the record. On failure it reports the message in
`BatchItemFailures` and sets its visibility to a backoff that grows with its
receive count, so SQS redelivers only that message, and a redrive policy
still moves one that keeps failing to the dead-letter queue. Malformed
messages are dropped.

**Redelivery.** When the runtime asks for its message again (a
`QueueHandlerResult` with a `Timeout`, as `worlds.RedeliverAfter` builds), the
handler records it and sends the same message ID
again as a new SQS message, then acknowledges the old one, so redeliveries
never count toward the redrive policy and are not bound by SQS's 12-hour
visibility limit:

- a handoff (`Timeout` zero) adds one to `handoffs`, so it does not count as an
  attempt, and is sent again at once;
- a redelivery after a delay sets the record's due time and is sent again
  after it: through SQS within 15 minutes, through Scheduler beyond that, or,
  without Scheduler, after 15 minutes, arriving early and waiting again for
  the rest.


**One flow of a run at a time.** Before executing a serialized flow
(`QueuePayload.SerializedFlow`), the handler takes the run's flow lease, a
`LEASE#<runID>` item put on condition that no lease exists or the one there
has expired. The lease lasts two minutes and is renewed every 30 seconds
while the flow executes, then deleted. A flow that finds the lease taken is
sent again two seconds later without counting a delivery. Step deliveries,
intermediate hops of a wait's timer, and retention and reclaim deliveries
never take the lease. The lease makes overlapping flows rare and the run's
in-band fence keeps them safe.

## Table

Single table with string keys `pk` and `sk` and two global secondary indexes
that project only keys and `status`:

| Item | `pk` | `sk` |
|---|---|---|
| run view, event count and hook IDs | `RUN#<runID>` | `META` |
| event | `RUN#<runID>` | `EVENT#<slot, 26 digits>` |
| step | `RUN#<runID>` | `STEP#<stepID>` |
| wait | `RUN#<runID>` | `WAIT#<correlationID>` |
| deduplicated hook resume | `RUN#<runID>` | `RESUME#<resumeID>` |
| refused start hook | `RUN#<runID>` | `STARTHOOK` |
| lock call | `RUN#<runID>` | `LOCKCALL#<correlationID>` |
| stream state | `RUN#<runID>` | `STREAM#<base64url(name)>` |
| stream chunk | `RUN#<runID>` | `CHUNK#<base64url(name)>#<index, 10 digits>` |
| chunks a stream writer has stored | `RUN#<runID>` | `WRITER#<base64url(name)>#<writerID>` |
| hook | `HOOK#<hookID>` | `META` |
| hook disposal | `HOOK#<hookID>` | `DISPOSAL` |
| token owner | `TOKEN#<token>` | `META` |
| rate limit key | `RATE#<key>` | `META` |
| lock key state | `LOCK#<key>` | `META` |
| lock tick | `LOCKTICK#<tickID>` | `META` |
| queue record | `QUEUE#<messageID>` | `META` |
| idempotency-key claim | `DEDUPE#<runID>#<base64url(sha256(key))>` | `META` |
| run's flow lease | `LEASE#<runID>` | `META` |

An event item's `data` is a binary attribute holding the event data the native
core writes, as it writes it: CBOR with payloads as byte strings.

Events are the only copy of payloads. Run, step and hook items hold no
input, output, error or metadata; they name the events that recorded them. A
run's input is its `run_created` event (slot 1) and `resultEventId` names its
`run_completed` or `run_failed` event. A step's `createdEventId` names its
`step_created` event, or the `step_started` that created an inline step, and
`resultEventId` its latest `step_completed`,
`step_failed` or `step_retrying` event. A hook's `createdEventId` names its
`hook_created` event. Reads load these events with one consistent
`BatchGetItem` per page; `ResolveDataNone` skips all but a failure's error.

| Index | Partition key values | Sort key |
|---|---|---|
| `list` (`list_pk`, `list_sk`) | `RUNS`, `HOOKS` | `<createdAt>#<id>` |
| `list_group` (`list_group_pk`, `list_group_sk`) | `RUNS#<workflow>`, `HOOKS#<runID>` | `<createdAt>#<id>` |

`RunsList` and analytics read `list` (all runs) or `list_group` (one workflow),
bounded by creation time, with status filtered on the index. `HooksList`
reads `HOOKS` or `HOOKS#<runID>`. Matching keys are then read from the table
with consistent `BatchGetItem` calls, so returned items are current; index
membership itself is eventually consistent, so a run created a moment ago may
be missing from a listing. Since only `status` is projected, ordinary appends
do not write to the indexes. All other reads are consistent reads of the base
table. Stream names are base64url-encoded in keys so names containing `#` do
not overlap.

Every item the World rules read carries a `version` attribute, which each
write of the item replaces. A run's `META` item covers its events, hooks and
lock calls: every append changes it, and it lists the run's hook IDs in
`hookIds`, so the run's hooks are read without a query. The end of a run
deletes its waits and its hooks whose token is not retained. A disposed
hook's `DISPOSAL` item refuses its later deliveries. A finished run's hooks
are hidden once their token retention ends.

Claims and leases carry a `ttl` attribute (epoch seconds) after which they
are no longer needed. The World checks their expiry itself, so enabling the
table's TTL on `ttl`, as the Terraform module does, only reclaims their space.

Create the table with the [Terraform module](#infrastructure), or with
`awsworld.CreateTable(ctx, dynamoClient, name)`, which creates the same table
on demand and waits until it is active (handy for DynamoDB Local
and tests). `CreateTable` does not enable TTL.

## Retention

The World rules decide retention, and the World deletes what they decide.
When a run's data is deleted, the run's items stay,
the payloads in its `EVENT#` items are removed, and its chunk and
writer items are deleted, leaving each `STREAM#` item empty and closed. `expiredAt` is set
first and `dataPurged` last. `$retention: "0"` deletes the data right after the
commit that finishes the run, `RunsDeleteDataMany` deletes it on demand, a
transaction per run, and `Config.DataRetention` sets `expiredAt` when the run
finishes. A run whose end leaves something to expire, its data, the run itself
or a hook whose token it retains, gets a `QUEUE#expire-<runID>` delivery, due
when the first of them expires (through Scheduler beyond 15 minutes: `New`
refuses a retention without `Scheduler`, and the World a hook whose token is
retained more than an hour), whether
or not a retention is configured; a run with nothing to expire gets none. The
delivery deletes the run's data once `expiredAt` has passed, its hooks once
their token retention ends, and, `Config.MetadataRetention` after the run
finished, or at the end of a hook's token retention or of the run ID's 24-hour
creation window when that is later, every item of the run: its partition, its
hooks, their disposals and tokens, its lease and its reclaim message. Lock and
rate limit keys stay. The delivery is queued again for the run's next expiry.
A deleted run's ID can't be used again, since run creation already refuses it.
Its due times, and the delays they are published with, follow `Config.Now`.
See the [docs](https://go-workflow.vercel.app/docs/worlds/aws#retention).

## Infrastructure

[`terraform/`](terraform) is a Terraform module that provisions the table,
the task queue with a dead-letter queue, the worker's SQS event source
mapping, the Scheduler group and role, and least-privilege IAM policies for
the worker and API roles. Its `environment` output holds the variables the
example entrypoints read.

```hcl
module "workflow" {
  source = "github.com/eriicafes/go-workflow//worlds/aws/terraform"

  worker_function_name = aws_lambda_function.worker.function_name
  worker_role_name     = aws_iam_role.worker.name
  api_role_name        = aws_iam_role.api.name
}
```

The event source mapping must use `ReportBatchItemFailures`, as the module's
does: without it a single failed record makes Lambda retry the whole batch.
The `queue_arn` and `scheduler_role_arn` outputs are
`SchedulerConfig.TargetARN` and `SchedulerConfig.RoleARN`.

`Scheduler` can be omitted when the world is only used for `RPC` or
`Webhook`, or when no workflow sleeps, times out or retries more than 15
minutes ahead. The queue worker is the component that creates long timers.

## IAM

Both Lambda roles need, on the table and its indexes (`<table-arn>` and
`<table-arn>/index/*`): `dynamodb:GetItem`, `PutItem`, `UpdateItem`,
`DeleteItem`, `Query` and `BatchGetItem` (transactions are authorized per
action). Both need `sqs:SendMessage` on the queue, and `dynamodb:BatchWriteItem` to
delete a finished run's stream chunks and the items of a deleted run. With
`Scheduler`, the API role needs `scheduler:CreateSchedule` if it cancels runs,
since a finished run with something to expire schedules its own expiry.

The queue worker additionally needs `sqs:ReceiveMessage`, `DeleteMessage`
and `GetQueueAttributes` (for the event source mapping), and, with
`Scheduler`, `scheduler:CreateSchedule` on
`arn:aws:scheduler:<region>:<account>:schedule/<group>/go-workflow-*` plus
`iam:PassRole` on the Scheduler role.

## Limits

- **400 KB per item.** Each event and stream chunk is one item, so one
  payload must fit an event item. Writes that
  would exceed the limit return an error wrapping `worlds.ErrEventInvalid`
  for appends; nothing is truncated or dropped. Keep large payloads in S3 and
  pass references.
- **100 actions per transaction (4 MB total).** One append writes each event
  and each item the World rules change in one transaction, with a condition
  check of each item they read and did not change. A decision that needs more
  than 100 actions returns `worlds.ErrEventInvalid` and appends nothing. The
  transaction that ends a run releases at most `Config.MaxRunEndRecords`
  (default 20) of the lock calls, lock key states, hooks and tokens it holds;
  the World releases the rest right after, a transaction each, and a reclaim
  message queued with the end, delivered a minute later, releases what a
  process that stopped first left.
- **Lock keys.** A lock key's state is one item holding its holders and
  waiters, so a call may ask for a concurrency up to
  `Config.MaxLockConcurrency` (default 500) and at most
  `Config.MaxLockWaiters` (default 150) calls wait on a key; past them a call
  fails with `lock_failed` reason `concurrency_too_high` or `waitlist_full`.
  At both defaults the state stays under 300 KB. A stream write of more
  than 97 chunks takes several transactions, so readers may see part of it
  first.
- **15-minute SQS delay.** Without `Scheduler`, a delivery is due at most an
  hour ahead, reached in 15-minute hops; a run whose timer is due later fails,
  `DataRetention` and `MetadataRetention` are refused by `New`, and a hook
  whose token is retained more than an hour is refused. A longer redelivery
  waits in 15-minute hops.
- **Hot keys.** Appends to one run are serialized by the version of its
  `META` item and retried with jittered backoff (up to 64 attempts), so heavy concurrent
  appends to one run trade throughput for retries. Run and hook creation writes to the `RUNS` and
  `HOOKS` index partitions.

## Testing

The tests expect DynamoDB Local at `http://localhost:8000`; set
`DYNAMODB_ENDPOINT` to use another address. Credentials and region are fixed
test values, so no AWS configuration is needed.

```sh
docker run -p 8000:8000 amazon/dynamodb-local
go test -race ./worlds/aws/...
```

Each test creates and deletes its own table and runs the `testingworld`
conformance suites against it. SQS and Scheduler are faked.

## Webhooks

Webhook URLs are `<PublicURL>/.well-known/workflow/v1/webhook/<token>`. The
queue worker runs the workflows that create them, so it needs `PublicURL`: the
public URL the route is served under, and `New` requires it. The Terraform
module's `public_url` passes it to the worker as `WORKFLOW_PUBLIC_URL`.

Serve the route from a function running `awsworld.Webhook(world)`, publicly
and with no authorizer: the token in the URL is its authorization. On an API
Gateway HTTP API:

```hcl
resource "aws_apigatewayv2_integration" "webhook" {
  api_id                 = aws_apigatewayv2_api.app.id
  integration_type       = "AWS_PROXY"
  integration_uri        = aws_lambda_function.webhook.invoke_arn
  payload_format_version = "2.0"
}

resource "aws_apigatewayv2_route" "webhook" {
  api_id    = aws_apigatewayv2_api.app.id
  route_key = "ANY /.well-known/workflow/v1/webhook/{token}"
  target    = "integrations/${aws_apigatewayv2_integration.webhook.id}"
}

resource "aws_lambda_permission" "webhook" {
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.webhook.function_name
  principal     = "apigateway.amazonaws.com"
  source_arn    = "${aws_apigatewayv2_api.app.execution_arn}/*/*/.well-known/workflow/v1/webhook/*"
}

module "workflow" {
  source = "github.com/eriicafes/go-workflow//worlds/aws/terraform"
  # ...
  public_url = "https://api.example.com" # the API's custom domain
}
```

```go
lambda.Start(lambdaurl.Wrap(awsworld.Webhook(world)))
```

`lambdaurl.Wrap` reads payload format 2.0, which Function URLs and HTTP APIs
share. A Function URL with auth `NONE` serves the route too, with its URL as
`public_url`. That URL changes when the Function URL is created again, which
breaks the webhook URLs of runs in flight, so prefer a custom domain in
production.

The function receives the path the client requested. Through an API's
execute-api endpoint, a named stage is part of it, as in
`/prod/.well-known/...`, and through a custom domain, an API mapping's path
is, as in `/payments/.well-known/...`. Include that prefix in `public_url`.
`Webhook(world)` reads the token after
`/.well-known/workflow/v1/webhook/`, and
`remoteworld.Serve(world)` the method after `/rpc/`, so both serve any prefix.

## Security

`awsworld.Flow` is an SQS event-source handler, not an HTTP handler. Attach
it only through an event source mapping; AWS polls the queue and invokes the
Lambda.

A World served with `remoteworld.Serve` requires `WORKFLOW_REMOTE_TOKEN`'s
token, or what its options say, and does not authorize single workflows or runs. Prefer an internal Function URL
with `AWS_IAM` auth or an API Gateway route with an IAM or JWT authorizer, and
enforce workflow and run ownership in that layer.

Webhooks are served at `/.well-known/workflow/v1/webhook/{token}`. The token is the only
authorization for that route: treat the URL as a bearer capability, and verify
the provider's signature, timestamp, and replay protection in the workflow
before acting on a request. `Webhook(world)` lets you expose only that route
publicly while keeping RPC private.

Use least-privilege IAM as above, scope the queue and table resource policies
to these roles, and enable encryption at rest (default for DynamoDB and SQS
with SSE) with a customer managed KMS key if your data requires it.
