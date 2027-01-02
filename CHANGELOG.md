# go-workflow

## 0.16.0

### Minor Changes

- 367a239: `RunsSetAttributes` updates the run without adding an `attr_set` event, also for a finished run, as in the Workflow SDK.

## 0.15.1

### Patch Changes

- 68ee752: A run's first delivery no longer reads the run's log again when Postgres announces its creation.

## 0.15.0

### Minor Changes

- 953aca7: On the Local World `Analytics().RunsList` and `AttributesList` page, order and refuse input as the Workflow SDK's do, and on the Local and Postgres Worlds their time window selects the runs active in it.
- 7cb6797: The Postgres World refuses a run list whose status filter names an unknown status, as the Workflow SDK does.
- a5d2a45: A replay no longer encodes the inputs of recorded steps, so a marshal method nested in an input runs only when its step is created.
- 1ab8cd6: On the Local, Postgres and AWS Worlds a run starts its next steps while earlier results are still being written, so a crash may repeat up to 10 finished steps.
- 8904c92: Deliveries that wait for their steps no longer hold others back, and `worldkit.WithConcurrency` sets how many deliveries compute at once.

## 0.14.5

### Patch Changes

- dfdb43a: The AWS World commits batches of more than 49 steps, and sends messages whose process stopped before the send.
- dfdb43a: A payload is refused when it holds a sparse array longer than 100,000, as in the Workflow SDK, or is far too large as JSON.
- dfdb43a: The Postgres World delivers jobs a lost connection left locked, and Workflow SDK readers receive the stream chunks it writes.
- dfdb43a: Runs in progress may replay differently: `WithDeadline` and `WithTimeout` keep to the replay clock, a cancelled timer stays cancelled, and a lock's slot counts as held until its release even when its result was never read.
- dfdb43a: `Run.Value` and stream readers retry transient World errors, as the Workflow SDK's do.

## 0.14.4

### Patch Changes

- dea60aa: A run no longer fails with a replay divergence when a child it awaits ends while it reads its children's statuses.

## 0.14.3

### Patch Changes

- 3f29891: Event feeds of the Postgres, Local and AWS Worlds end at a hook resume and never skip an event still committing, and the Postgres World keeps half of its workers free of them.

## 0.14.2

### Patch Changes

- 57c80a1: `workflow vercel` and `workflow local` print what they build and how long it took.

## 0.14.1

### Patch Changes

- c143015: The Local World keeps its read connections open, so concurrent runs are faster.

## 0.14.0

### Minor Changes

- fa42b64: Check `//use:` directives and their generated registration in the analyzer.
- 98391b0: The AWS World pushes a run's events as they commit with `EventsSubscribe`.
- 13da59c: The AWS Terraform module takes `public_url` and passes it as `WORKFLOW_PUBLIC_URL`.
- b8c4006: Add `CancelRuns`.
- 750fa60: Report deferred compensations that check an error other than the runner's named error result.
- fa3b804: `StartOptions.CompressArguments` replaces `NoArgumentCompression`.
- b90219a: The Postgres and AWS Worlds take `DataRetention` and `MetadataRetention` in place of `Retention`, which the Vercel World no longer has.
- fa42b64: Add `Config.DeploymentAffinity` to the local, Postgres and AWS Worlds.
- 13da59c: The Postgres and AWS Worlds take dated root keys in `EncryptionKeys`, or an `EncryptionKeyForRun` callback, in place of `EncryptionKey` and `EncryptionScope`.
- 13da59c: Worlds store and return event data as CBOR, which `protocol.Marshal` and `protocol.Unmarshal` convert to and from the native core's types, such as `protocol.StepResultData`, in place of the `worlds.Data*` types.
- 613f73d: Replace `Hook.ResumeDedup` with `Hook.ResumeCapabilities`.
- 13da59c: Fence in-band writes with the Workflow SDK's `InBand` and `ExpectedSeqInBand` in place of `InBandCount`.
- 7001679: Add `ErrInternal`, matched by failures of the runtime's own invariants.
- 9d03ff8: Add `RegisterLifecycleHooks`, which calls handlers when this process completes or fails a run.
- cfa050e: Add `Config.Analytics`, on by default, to the Local World.
- a3a296b: The Local World reports the deployment ID `dpl_local@<version>`, as the Workflow SDK's does.
- fa42b64: Remove encryption from the local World, as the SDK's local World has none.
- b90219a: `localworld.Open` takes the executor in its `Config` and starts the World, replacing `Prepare`, and a World without one posts deliveries to the flow route of the app at `Config.BaseURL`, which `localworld.Flow` serves.
- fa42b64: Add `workflow.CreateLock` and `workflow.CreateRateLimit`, which the Postgres and AWS Worlds bound with `Config.MaxLockWaiters` and `MaxLockConcurrency`, and the AWS World with `MaxRunEndRecords`.
- fa42b64: Replace `SetMaxInlineSteps` and `SetMaxInlineStepsDuration` with the SDK's `WORKFLOW_MAX_INLINE_STEPS`, `WORKFLOW_V2_TIMEOUT_MS` and `WORKFLOW_INLINE_STEP_DEADLINE_MARGIN_MS` environment variables.
- 1673d6d: Execute deliveries through the Workflow SDK's native core, whose compile cache directory `WORKFLOW_CORE_CACHE_DIR` sets.
- 9eb9826: Add `Config.DirectConnectionString` to the Postgres World for migrations and `LISTEN`, and read `POSTGRES_URL`, `WORKFLOW_POSTGRES_DIRECT_URL`, `DATABASE_URL_UNPOOLED` and `POSTGRES_URL_NON_POOLING`.
- 13da59c: The Postgres World queues deliveries as Graphile Worker jobs, with `Config.JobPrefix`, `Config.GraphileSchema` and `Config.JobLockStale` in place of `Config.LeaseDuration`.
- f710253: Add `Config.MaxPoolSize`, 10 by default, and `Config.ShutdownGrace`, 5 seconds by default, to the Postgres World.
- 9eb9826: Add `Config.PreparedStatements` to the Postgres World.
- b90219a: `postgresworld.Open` takes the executor and an optional pool in its `Config` and starts the World's workers, replacing `New`, `Worker` and `WorkerOptions`, and `Config.BaseURL` and `Config.SkipWorkers` choose whether they post to the app's flow route or don't run.
- 13da59c: Each World's `Config.PublicURL`, or `WORKFLOW_PUBLIC_URL`, is the public URL webhook links are made under, in place of `Config.BaseURL` and `World.BaseURL`.
- 68a7d4c: Add queue namespaces, set with `WORKFLOW_QUEUE_NAMESPACE`, `StartOptions.Namespace` or the Postgres World's `Config.Namespace`, and `vercelworld.TriggerTopic` is a function of one.
- 9efb69f: Queue the Workflow SDK's `worlds.QueuePayload`, which an `Executor` handles with a `worlds.QueueMeta` and answers with a `worlds.QueueHandlerResult`.
- 13da59c: Add `workflow.RandomUUID`.
- 07c5948: Replace `workflow.Use` with `workflow.Register` on a `workflow.Registry`, with `workflow.Registered` as the default, and refuse to execute deliveries with an empty one.
- 13da59c: Move `worlds.RemoteExecutor` to `remoteworld.Executor`, which takes a `FlowURL` in place of `URL`.
- 3ec8961: Add `worlds/remote`, whose `Serve` serves any World to other processes behind the token `WORKFLOW_REMOTE_TOKEN` holds and whose `Connect` returns the World a process serves.
- 1673d6d: Remove `workflow.InlineStep`, `workflow.InlineBackground` and `workflowai.ExecuteInlineStep`: a flow runs the first steps it declares inline.
- 4bb6ddd: Remove `workflow.Rollback`; defer a compensation step that runs when the workflow returns an error.
- b90219a: Remove per-workflow retention and queue routing: `worlds.Retain`, `Retentions`, `Route`, `Routes`, `vercelworld.Retain`, every World's `Retentions`, `Routes`, `Queues` and `Topics`, and the AWS Terraform module's `queues`.
- 48231a0: Remove `workflow.StructArgs`: a workflow takes one input struct, declared with `workflow.Struct`.
- 6b95773: Remove `worlds.ErrMaxDeliveriesExceeded`, `worlds.ErrReplayTimeout` and `workflow.ErrRunNotFinished`, which nothing returns.
- 13da59c: Remove the `worlds` helpers the native core replaces, such as `CheckEncryptionKey`, `CheckStepEvent`, `EncodeRunFailed` and `RunDeploymentID`.
- fa42b64: Remove the `world-http` npm package, which `@eriicafes/workflow-world-remote` replaces, also in `workflowdev.Web`.
- b90219a: Export `workflow.Promise` and `workflow.Group`, and rename `ErrInvalidStartOptions` to `ErrStartOptionsInvalid`.
- 64299e4: Add `worlds.Environments`, so a run's first delivery in another environment than its creator's is acknowledged without running.
- 15fe54f: Add `RunNotFoundError` and `MaxEventsExceededError`, which name the run and the event limit.
- af0655d: Rename `Get` to `GetRun`, `WakeOptions` to `StopSleepOptions`, `CancelOptions.Reason` to `CancelRunOptions.CancelReason` and the option types to `HookOptions`, `WebhookOptions`, `WriterOptions` and `ReaderOptions`, and return `StopSleepResult` from `WakeUp`, as the SDK names them.
- 1eb00c6: Add `Run.CreatedAt`, `StartedAt`, `CompletedAt` and `Delete`, as the SDK's run has.
- fa42b64: Add `worlds.RunUsage`.
- 13da59c: Run first deliveries in turbo mode with optimistic step starts, and read the Workflow SDK's runtime variables, such as `WORKFLOW_TURBO`, `WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS` and `WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS`.
- 13da59c: The local and Postgres Worlds' tables follow the Workflow SDK's; a database of an earlier version isn't migrated and must be recreated.
- ff42d40: `RunsSetAttributes` returns the run's attributes after the changes.
- db1cedf: Add `WORKFLOW_SPEC_VERSION`, and support only runs of spec versions 9 to 11.
- 4950007: Add `StartOptions.AllowSpeculativeDecisions`, which defaults to `WORKFLOW_ALLOW_SPECULATIVE_DECISIONS`.
- 3ece5d5: Refuse a hook that opens its run's start hook with `Metadata` with `ErrStartHookOptions`.
- 9b52781: Add `StartOptions.SpecVersion`.
- eeefe19: Add `workflow.Frozen[T]` and `workflow.Freeze`, which store a step argument or result as a state reference.
- b28e81b: Add `StepNotRegisteredError`, the error a step of an unregistered name fails with.
- 1673d6d: Register every step a workflow calls with `workflow.RegisterStep`, which takes the `StepOptions` that `Step`, `Background`, `Go` and `workflowai.ExecuteStep` took.
- 0888fd5: Buffer up to 8 MiB in a stream writer and store at most 1 MiB at once, and read the Workflow SDK's `WORKFLOW_STREAM_MAX_*` variables.
- 2edd800: Add `workflow.NewStream`, `Piped`, `Values` and `ReaderFromBytes`.
- ea8a7a6: Pass stream readers and writers as workflow and step values, including as `Start` arguments made with `ReaderFrom`.
- 20ea77b: A stream write whose answer is lost is sent again only when the World stores it once, and otherwise fails with the new `*StreamWriteOutcomeUnknownError`.
- 13da59c: Replace `worlds.StreamWriter` with `StreamWriteSession`, whose `Write` takes the writer's `chunkSeq`, which can write after `Release` and which `Dispose` ends.
- e27a6b7: Move the World conformance suites from `workflowtest` to `worlds/testing` (`testingworld`), and add `testingworld.WorldVectors`.
- 4bb6ddd: Mark functions with `//use:workflow` and `//use:step`.
- b264368: `worlds.UserStreamName` returns an error.
- bb555f8: Add `workflow vercel`, which builds a Vercel deployment's flow and webhook functions into its Build Output API directory, with `-public-url` setting the functions' public URL.
- 20dccfa: The Vercel World's `Config` holds `Token`, `VercelAPIURL`, `ProjectConfig`, `HTTPClient`, `QueueURL` and `PublicURL`, and everything else comes from the environment.
- 1880c98: `WORKFLOW_EVENTS_TRANSPORT=http` turns off the Vercel World's live event socket, and runs poll instead.
- 786627d: The Vercel World resolves the latest deployment with Vercel's API as the Workflow SDK does, and `Deployment(world)` and the deployment route are removed.
- 26e0da1: The Vercel World takes the OIDC token Vercel sends with a request, through its handlers, `workflow.Middleware` or the new `workflow.NewRequestContext`, or reads `VERCEL_OIDC_TOKEN_FILE`, in place of `Config.OIDCToken`, `OIDCTokenFromEnv` and `DefaultOIDCTokenEnv`.
- bb555f8: The Vercel World publishes to the Workflow SDK's queue topics, and `Config.Topic` is removed.
- b4b6c4f: Add the `workflow` command, which runs `go build`, `run`, `test` and the other build commands with the registration of the functions marked `//use:workflow` or `//use:step`.
- 773d74a: Replace `worlds.Runner`, `RunnerSet` and `Runners` with `WorkflowFunction`, `StepFunction` and `Functions`.
- 2c5008f: Add `workflowdev.Local` and `workflow local`, which run an app's workflows on a Local World in a process of its own.
- 4f3a674: Rename the `check` package to `workflowcheck`.
- b4b6c4f: Add `workflowdev.Package`, which builds a go-dev process with the registration of its `//use:` directives.
- 8d84d2a: `workflowtest` now tests workflows on a Local World in a temporary directory, with `WaitForSleep`, `WaitForHook`, `ResumeWebhook` and `Events`, in place of `worlds/testworld`.
- fa42b64: Add `Config.Now` to the local, Postgres and AWS Worlds.
- 00c50d6: Rename the Local and Postgres Worlds' `Config` fields to the Workflow SDK's names, such as `DataDir`, `ConnectionString` and `QueueConcurrency`, and replace `SkipRecovery` with the Local World's `RecoverActiveRuns`.
- 654602d: Set the deployment ID of the Postgres and AWS Worlds with `Config.DeploymentID`, which pins a Postgres World's runs to the workers of their deployment.
- b90219a: Worlds serve webhooks at the Workflow SDK's route with `Webhook`, deliveries with `Flow`, which replaces `vercelworld.Queue` and `awsworld.Queue`, and both with the local, Postgres and remote Worlds' `Handler`, and no longer have `HTTP`, `HTTPPrefix` or `RPC`.
- 13da59c: Add `worlds.ErrInvalidArgument`, `ErrWorldContract`, `ErrQueueDelayUnsupported` and `ErrWaitCompletionOutOfBand`, which Worlds return.
- fa42b64: Worlds declare the Workflow SDK's `worlds.Capabilities` and the new `World.Features`, whose `MaxQueueDelayMs` replaces `Capabilities.MaxQueueDelay`, and can implement the new `RunsGetMany` and `RunsCancelMany`.
- 20ea77b: Remove `Client`: `workflow.NewContext` and `workflow.Middleware` take a World, and `ErrNoWorld` replaces `ErrNoClient`.
- af0655d: Rename `LatestDeploymentID` to `ResolveLatestDeploymentID` and `RegionRunID` to `CreateRunID`, which takes a context and returns an error, and move `RegionForRunID` to `worlds.RunRegions`.
- a790fdf: Rename World types to the Workflow SDK's names, such as `PaginatedResponse`, `EventsListResponse` and `StreamInfoResponse`.
- e0850c8: Add the experimental `worlds.Snapshots` interface, which the local World implements.
- 145e930: Move `worlds.WithHealthCheck` to `worldkit`, where it takes the World, and add `worldkit.HealthCheck`, which probes a deployment through a World's queue.
- 232377e: Replace `worlds/core` with `worlds/worldkit`, the package World packages are built with, without the durable primitives.
- a92918c: Add `worlds.Store`, a World whose writes the native core decides.
- 43d34c7: Move the World RPC to `worlds/rpc`, where `rpc.NewServer` and `rpc.NewClient` replace `worlds.HTTPHandler`, `RPCHandler` and `NewHTTPClient`, and `rpc.Version` replaces `worlds.RPCVersion`; they speak the World Remote protocol, which earlier servers and clients don't.

## 0.13.0

### Minor Changes

- c82f86b: Record the Workflow SDK's OpenTelemetry spans, metrics and baggage, with `WORKFLOW_TRACE_MODE` choosing linked or continuous traces.
- b9eec45: Step spans are renamed from `step <fn>` to `step.execute <fn>`.

## 0.12.0

### Minor Changes

- 722a759: `ResumeHook` and webhook requests run in a `hook.resume` span linked to the trace the hook's run was started in, and `HookResumeContext` carries the run's `TraceCarrier`.

## 0.11.1

### Patch Changes

- c141b0f: `Run.Status`, `Run.Exists` and `Run.WorkflowName` read a run without its input and output.

## 0.11.0

### Minor Changes

- a2503d5: Remove FIFO queue support from the AWS World: `awsworld.QueueConfig` drops `FIFO`, and routed queues are standard queues.
- be385b1: Add `Run.ReturnValue`, and wait for the run in `Run.Value` from workflow code.
- c385036: Add `workflowtest.ConformanceDelivery`.
- 165f547: Add `EventResult.Event` and `EventResult.Run`.
- 91b8dc5: Add `IsFatal` and the fatal `SerializationError`, `RunFailedError`, `RunCancelledError` and `EncryptionKeyLookupError`.
- af0d277: Add `worlds.WithHealthCheck`, `ParseHealthCheck` and `AnswerHealthCheck`.
- f7cbefe: Add `HookOption.Metadata`.
- 0522cc9: Add `HookResumeContext.WorkflowCoreVersion` and `NodeVersion`, and `Run.HookResumeContext`.
- be385b1: Add `URL` and `Features` to `WorkflowMetadata` and `MaxAttempts` to `StepMetadata`.
- bf9d933: Take a `worlds.Executor` in Worlds instead of runners, and add `worlds.RemoteExecutor` to run a Workflow SDK app's workflows through `world-http`.
- e1e6269: Name workflows and steps in the Workflow SDK's form, and add `worlds.StepName` and `workflow.StructArgs`.
- c462139: Add `StreamWriter.WriteValue`.
- 7f31515: Change `workflowai.WorkflowAgentOptions.ToolApprovalSecret` to a `*workflowai.ToolApprovalSecret` naming the environment variable that holds the secret, and add `CallOptions.ToolApprovalSecret`.
- 1e73a61: Pass a `workflowai.EndEvent` to `OnEnd`, with the call's `Result` and contexts.
- 1e73a61: Embed `GenerationSettings` in `workflowai.CallOptions` and `PrepareStepResult`, add `InstructionMessages` to `PrepareStepResult`, and add the instructions and initial messages to `PrepareStepInfo`.
- 7a1211b: Add `workflowai.Tool.Provider` to send a provider-executed go-ai tool, such as Anthropic's web search, to the model.
- 343d12b: Add `workflowai.TelemetryIDGenerator` and `workflowai.NewTelemetrySpanProcessor`, which report a workflow agent's root, step and tool spans with their recorded times when the call ends.
- 1e73a61: Add the model, files, sources, warnings, provider metadata, `Performance` and contexts to `workflowai.StepResult`, and the model, steps, messages and contexts to the callback events.
- 1e73a61: `workflowai` `Stream` returns no error when its call is aborted, and model calls download unsupported file URLs with go-ai's `DefaultDownload` when `Download` is nil.
- a2f00d5: Add `workflowai.ToolApprovalAlways` to decide every call of a tool with a fixed `ToolApprovalStatus`.
- 64f6f54: Add `ToolApproval` and `ToolApprovals` to `workflowai.WorkflowAgentOptions` and `CallOptions` to approve or deny tool calls in code.
- 1e73a61: Add `workflowai.Tool.ToModelOutput` and `Tool.ContextSchema`.

## 0.10.1

### Patch Changes

- fef30cb: Fix the Vercel World's event writes being refused for not declaring `inBand`.

## 0.10.0

### Minor Changes

- 8db36f5: Move `Runners`, `RunnerSet`, `Runner`, and `NewRunner` from `worlds/core` to `worlds`.

## 0.9.0

### Minor Changes

- 8e22d09: Report runs and waits in the Workflow SDK's analytics shapes, and add `Run.ErrorCode`.
- 13ea9b0: Report steps, events, and hooks in the Workflow SDK's analytics shapes.
- 1e2804d: Store a run's cancellation in the `abrt_` hook and the `system_abort` stream.
- 39cb07e: Add `workflow.CancelOptions`, so `Run.Cancel` can record a reason.
- 11ac7c5: Rename `WithRPCToken` and `WithRPCMiddleware` to `WithClientToken` and `WithClientMiddleware`.
- 1789808: Add `workflow.DeleteRuns` and `worlds.RetainNone` to delete a run's data.
- 99c101d: Wake waiting flows from the events a World pushes.
- 39cb07e: Add `workflow.Version`, and record each run's execution context.
- 08f82eb: Refuse events on a finished run.
- 1103048: Delete disposed hooks, and drop `Hook.DisposedAt` and `Hook.ForceClaimedBy`.
- a65eedb: Deduplicate hook resumes by resume ID and payload digest.
- bad8732: Keep the local World open after `Clear`.
- 98f6fc4: Store the local World in SQLite on world-local's schema.
- 11ac7c5: Fail a run or step after 48 deliveries.
- 23e96ad: Draw step, wait, and hook IDs and tokens from the run's seed.
- 5af35a9: Add `Config.EncryptionKey` to encrypt run data.
- 39cb07e: Default the Postgres World to 50 workers and a 500 ms poll.
- 2a3a6e3: Store the Postgres World in world-postgres's tables.
- 39cb07e: Report each refused message of `QueueBatch` on its result.
- 11ac7c5: Remove `QueueCancel` from Worlds.
- e3dd2ba: Add `workflow.RandReader` for deterministic random bytes in workflow code.
- bd5fa00: Add `QueueInput.Recovery` for a World that lost its queue.
- 5f95359: Refuse a repeated creation event with `ErrEntityConflict`.
- d7da9be: Use the replay clock for `workflow.Now`, sleeps, and timeouts in workflow code.
- d986301: Retention deletes a run's data instead of the run in the Postgres and AWS Worlds.
- d842644: Rename the RPC version to `worlds.RPCVersion`, and remove `World.SpecVersion`.
- d5921b2: Let flows run ahead of their inline steps' writes.
- 39cb07e: Fail runs past 25,000 events or a replay time limit.
- adde901: Match no runs with an empty status filter.
- 3e7fd0e: Replace sentinel errors that have a Workflow SDK class with its error types.
- 77360e3: Record a spec version on every event, step, and hook.
- cdd1d3d: Align World reads, refusals, and retries with the Workflow SDK's Worlds.
- 5af35a9: Record run data in the Workflow SDK's format, readable by its web UI and Vercel's dashboard.
- 6ea9e15: Name streams and compress payloads in the Workflow SDK's formats.
- 11ac7c5: Make `workflow.Writer` return a buffered `workflow.StreamWriter`.
- 822457d: Drop writes to closed streams, and refuse runs of a newer spec version.
- 02331c6: Validate run IDs, attributes, resumes, and step events in every World.
- 5af35a9: Let webhooks take any number of requests, and remove `WebhookOption.Method`.
- 16aa2ea: Add `workflow.SetAttributes` to set a run's attributes.
- 5c22077: Record runs as spec 9 runs, and move the runtime to `worlds/core`.
- 0d8a08e: Replace `workflow.StartOnLatest` with `StartOptions.Deployment`.
- 59c8ad3: Add `StartOptions.Hook` to create a hook with the run.
- fc5f97d: Add `workflow.StartOptions`.
- ca40a1f: Add `StartOptions.Region`, and tag Vercel run IDs with their region.
- b790971: Add `StartOptions.ReplayedFromRunID`.
- 39cb07e: Wait a second between step retries, and name the retry count when a step runs out.
- 11ac7c5: Serve stream writes over a WebSocket.
- cc942a7: Add `*worlds.ThrottleError`, and wait out rate limits before retrying a delivery.
- 1584f15: Support `Analytics()` in the Vercel World.
- 11ac7c5: Store the Vercel World's runs in Vercel's managed workflow storage instead of Redis.
- 39cb07e: Send Vercel queue requests through the API proxy when given an access token.

### Patch Changes

- 39cb07e: Refuse an `attr_set` over 8192 bytes in every World.
- 8006067: Default the AWS module's `max_receive_count` to 50.
- 39cb07e: Write integers beyond 2^53 as `BigInt`, so JavaScript tools read them exactly.
- 39cb07e: Keep queued messages in the local and Postgres Worlds until they are delivered.
- 39cb07e: Record errors under the Workflow SDK's class names.
- 39cb07e: Retry and time out requests to the Vercel backend.
- 39cb07e: Make world-http compatible with the Workflow SDK's spec 9 client.
- 39cb07e: Fail instead of redelivering when the World refuses attributes or a hook as invalid.

## 0.8.0

### Minor Changes

- 3440879: Deliver timers longer than six days in hops of up to six days on Vercel Queues in the Vercel World, so QStash is no longer required for them.

## 0.7.0

### Minor Changes

- 6f133e3: Add `workflow.StartOnLatest` to start a workflow's new runs on the latest deployment.
- 6f133e3: Support `workflow.StartOnLatest` in the Vercel World.

## 0.6.0

### Minor Changes

- cef51ec: Add `worlds.WithRPCToken` and `worlds.WithRPCMiddleware` to protect the RPC endpoint, and send `WORKFLOW_HTTP_TOKEN` as a bearer token from world-http.
- 0060621: Add `Config.Retention` and per-workflow `Config.Retentions` to the Postgres, Vercel, and AWS Worlds, which delete a finished run's data that long after it completes.

## 0.5.2

### Patch Changes

- 9b61bcf: Check the bodies of method runners passed to `workflow.Use`, such as `workflow.Use(f.Report)`, like function runners.

## 0.5.1

### Patch Changes

- 3b5641b: Fix concurrent deliveries of one flow message in a process both running a step the first started inline.

## 0.5.0

### Minor Changes

- e4564ee: Add `SetMaxInlineStepsDuration`, and stop running new steps inline halfway to the delivery's ctx deadline.

### Patch Changes

- e4564ee: Leave the rest of an SQS batch to another invocation once the AWS world's `Queue` handler is halfway to the Lambda deadline.
- 602e63d: Fix an inline step's retry never running when its flow arrives while the failed attempt is still being recorded.

## 0.4.0

### Minor Changes

- 1844cc8: Route workflows to further standard or FIFO SQS queues in the AWS world with `Config.Queues` and `Config.Routes`, provisioned by the Terraform module's `queues`.
- 1844cc8: Add `Hook.ResumeContext` with the run's deployment and workflow, so `ResumeHook` no longer reads the run.
- 1844cc8: Route workflows to named queues in the Postgres world with `Config.Routes`, and claim them with `WorkerOptions.Queues`.
- 1844cc8: Route workflows to further topics in the Vercel world with `Config.Topics` and `Config.Routes`.
- 1844cc8: Add `worlds.WorkflowName`, `worlds.Route`, and `worlds.Routes` to route workflows to queues, and `QueueInput.WorkflowName` for Worlds that route.

## 0.3.0

### Minor Changes

- 2281a0f: Run each step attempt in an OpenTelemetry span, parented under the span context the runner passes to the step.
- 2281a0f: Add the `workflowai` package to run AI SDK `WorkflowAgent` agents as durable runs with Go AI SDK.
- c32cc83: Run new steps inline in the flow delivery up to `SetMaxInlineSteps` (default 3), and add `InlineBackground`.
- c32cc83: Add `workflowai.ExecuteInlineStep` to run a tool's calls as inline steps.

## 0.2.0

### Minor Changes

- 32d039a: Add `worlds.HTTPHandler` with CBOR RPC and webhook endpoints for `World` and
  client operations.
- 7f14818: Add `workflow.Middleware` and context-bound `workflow.Get` run handles.
- 21b843b: Add `Run.InBandCount`, `InBandCount` on event appends, and `worlds.ErrInBandSuperseded` to fence concurrent flows of one run.
- ff939a4: Add `HTTPPrefix(world, prefix)` to every World package to serve the RPC, webhook and callbacks endpoints.
- 4d2fc59: Add `aws.CreateTable` and a Terraform module for the AWS world's DynamoDB, SQS, and EventBridge Scheduler resources.
- 32d039a: Add the event-sourced `worlds.World` interface with `Storage`, `Queue`,
  `Streamer`, `Analytics`, and `Capabilities` APIs.
- 370e7a8: Add typed `Hook` and `Webhook` APIs with lazy hook registration, token ownership checks, repeated payloads, and durable disposal.
- 84095e4: Add deployment affinity to pin runs to the deployment that starts them, with `worlds.ErrDeploymentMismatch` for runs that cannot reach it.
- 4d2fc59: Add `worlds.RPCHandler` and `worlds.WebhookHandler`, and `RPC` and `Webhook` handlers in each world package, to serve the RPC and webhook endpoints separately.
- 4f18970: Add `@eriicafes/go-workflow/world-http`, a CBOR RPC `worlds.World` client for
  `worlds.HTTPHandler`.
- 4d2fc59: Add `World.BaseURL` so webhook URLs are absolute.
- 32d039a: Add `Result[T]` with `Value` and `Unwrap` for durable step and timer outcomes, and `Run.Value` for run outputs.
- 32d039a: Add `workflow.Client` with `workflow.NewClient` and `workflow.NewHTTPClient` constructors.
- 7f14818: Add `workflow.WithCancel`, `WithCancelCause`, `CancelAny`, and `CancelFunc` for durable step and timer cancellation, with explicit `Run.Cancel` for runs.
- 4d2fc59: Add `vercel.OIDCTokenFromEnv` and make `Config.OIDCToken` a function so the Vercel world reads its OIDC token on each request.
- a91564b: Add run streams with `Writer` and `Reader` for steps and `Run.Writer` and `Run.Reader` for use outside a run.
- 1743d44: Add `Client.Spec` to read a World's RPC spec version and capabilities, and `worlds.ResumeHook`.
- 7f14818: Add `workflow.WithTimeout`, `WithDeadline`, and their Cause variants for durable cancellation deadlines.
- 4d2fc59: Add `workflowtest.Conformance` and `workflowtest.ConformanceShared` for testing `worlds.World` implementations.
- e7e679c: Add `MapResults`, `WaitGroup`, `ErrGroup`, and `Go`, with durable cancellation through `ErrGroupWithContext`.
- 4d2fc59: Add `workflow.InlineStep` for durable step outcomes and retries without a separate step delivery.
- 2579e07: Add `workflowdev.Web` for running the Workflow SDK web UI with `npx workflow web --noBrowser`.
- 84095e4: Detect replay divergence and fail runs whose event log no longer matches their runner with `worlds.ErrCorruptedEventLog`.
- 7f14818: Add `Select`, `SelectOk`, `Join`, and `JoinOk` for racing and waiting on durable outcomes.
- 32d039a: Add `workflow.WorkflowMetadata` and `workflow.StepMetadata` for workflow
  execution contexts.
- 9a3d8ab: Make the in-memory test World testable with `testing/synctest`.
- 8270eb7: Add `workflow.Error` so `errors.Is` and `errors.As` match the errors of failed steps and runs after replay.
- 7f14818: Add `Config.RedisURL`, `Config.RedisRESTURL`, and `Config.RedisRESTToken` for TCP-or-REST Redis transport selection in the Vercel world.
- 32d039a: Add `Webhook.Request` and serializable `WebhookRequest[T]` with `JSON` and step-only `RespondWith`.
- 7287812: Add `workflow.Then` to chain result-returning callbacks and `NewResult` for immediately settled outcomes.
- 370e7a8: Add `workflow.Rollback` for deferred durable compensation when a workflow fails or panics.
- 32d039a: Add `workflow.Now` for durable workflow timestamps.

### Patch Changes

- 50de1c1: Decode run and step `input`, `output`, and `error` in the HTTP world, wait for `runs.waitForTerminalStatus` across bounded requests, and report RPC errors with their HTTP status and Go sentinel.
