# go-workflow

go-workflow is a Go implementation of the
[Workflow SDK](https://workflow-sdk.dev). It follows the SDK's behavior and
stores the same data, so the Workflow SDK's tools, like its web UI, can read Go
runs. Workflows are Go functions whose progress is persisted step by step. A run
can suspend on a timer or a hook without holding a process and resumes when it
can continue.

```sh
go get github.com/eriicafes/go-workflow
```

Read the docs at [go-workflow.vercel.app](https://go-workflow.vercel.app).

Agent skills are available for [writing workflows](skills/go-workflow/SKILL.md)
and [implementing World backends](skills/go-workflow-worlds/SKILL.md).

## Workflows

A workflow is a struct type that embeds `workflow.Struct[Out]` to declare its
output `Out`. Its package path and type name are the workflow name, and a value of it is the
input of a run. Keep workflows, their workflow functions and their steps in a `workflows`
package.

```go
package workflows

type GenerateReport struct {
	workflow.Struct[GenerateReportResult]
	Topic string
}

type GenerateReportResult struct {
	Summary string
}
```

## Workflows and steps

A workflow function executes a workflow. It is a plain function that takes the
workflow as input and calls steps, which do the real work and side effects. Keep
each workflow function in a file with the steps it calls, and mark them with `//use:workflow` and
`//use:step` in their doc comments. Like `//go:` directives, these have no
space after `//`; the analyzer reports `// use:step`, which is a plain comment.

```go
package workflows

//use:workflow
func generateReport(ctx context.Context, input GenerateReport) (GenerateReportResult, error) {
	sources, err := workflow.Step(ctx, findSources, input.Topic)
	if err != nil {
		return GenerateReportResult{}, err
	}
	return GenerateReportResult{Summary: strings.Join(sources, ", ")}, nil
}

//use:step
func findSources(ctx context.Context, topic string) ([]string, error) {
	return search(ctx, topic)
}
```

The `workflow` command runs `go` with the registration of the marked functions,
`workflow.Register` and `workflow.RegisterStep` calls in the default registry,
added to that one build. Build, run and test the binaries that execute
workflows with it:

```sh
go get -tool github.com/eriicafes/go-workflow/cmd/workflow
go tool workflow build -o bin/worker ./cmd/worker
```

`workflow.Registered()` returns that registry, holding the workflows and steps
of every package the binary imports, for the World that executes them.

```go
registry := workflow.Registered()
```

A binary that only starts and reads runs imports the same package, and since
it never reads `workflow.Registered()`, the linker leaves the workflow functions' code out.

Each step's result is persisted once it completes, so a run continues from its
last completed step and never repeats finished work. Waiting on a step, a
timer, or a hook suspends the run without consuming any resources until it can
continue. For this to work, a workflow does side effects only through steps and
reads time only through `workflow.Now`, and the [analyzer](#development) checks
these rules.

If a deployed change makes a workflow replay differently from what its run
recorded, the runtime detects the divergence and fails the run with a
`worlds.ErrCorruptedEventLog` instead of matching results to the wrong calls.
Runs can also be pinned to the deployment that started them using DeploymentID,
so in-flight runs keep replaying the code that recorded them, while runs
started with `workflow.LatestDeployment` start on the latest deployment.

Register every step a workflow calls with `workflow.RegisterStep` beside the
workflow's `workflow.Register`. Steps run at least once and retry on error, three
times by default. Register a step with `workflow.StepOptions{MaxRetries: n}`
to change that, return
`workflow.FatalError(err)` to fail without retrying, or return
`workflow.RetryableError(err, after)` to retry after a delay. These wrappers
only apply to errors returned by steps: a workflow
that returns an error fails its run without retrying, wrapped or not. Step
functions should be idempotent, and `workflow.StepID(ctx)` is a stable
idempotency key.

Wrap the state a workflow passes from step to step in `workflow.Frozen[T]`
(`workflow.Freeze(v)`, `.Value()`):
a frozen step argument or result is stored as its changes from the version
it was made from, as the Workflow SDK stores frozen values, rather than
whole each time. A frozen value has an identity:
the value a step returned, passed on, is known for the version it was
read as, while `Freeze` makes a new value, however equal. Its pointers, maps
and slices keep their identities too, so keep the parts state carries from
version to version as pointers, maps or slices. Within one payload, a
pointer, map, slice or frozen value is encoded once wherever it recurs and
decoded as one Go value.

A flow delivery runs the first few steps it declares itself, without a
separate step delivery, and queues the rest. Failed attempts are retried
like any step's.

## Running workflows

Every run is recorded in a World. The local World stores runs in a SQLite
database in a local directory and delivers work in-process, so it needs no
database server or worker.

```go
world, err := localworld.Open(ctx, localworld.Config{Executor: workflow.Registered(), DataDir: ".workflows"})
if err != nil {
	log.Fatal(err)
}
defer world.Close()

ctx = workflow.NewContext(ctx, world)
run, err := workflow.Start(ctx, workflows.GenerateReport{Topic: "workflows"})
if err != nil {
	log.Fatal(err)
}
result, err := run.Value(ctx)
```

`workflow.Start` needs only the workflow type and a World in ctx. A `Run`
handle reads and controls the run with `Value`, `Status`, `Cancel`, and
`WakeUp`, and `workflow.GetRun` returns the handle of an existing run by ID.

## Worlds

| Package | Storage and delivery | Entry points |
| --- | --- | --- |
| [`worlds/local`](worlds/local) | SQLite, in-memory queue | `localworld.Open` |
| [`worlds/postgres`](worlds/postgres) | PostgreSQL, Graphile Worker jobs | `postgresworld.Open` |
| [`worlds/vercel`](worlds/vercel) | Vercel workflow storage, Vercel Queues | `vercelworld.Flow` |
| [`worlds/aws`](worlds/aws) | DynamoDB, SQS, optional EventBridge Scheduler | `awsworld.Flow` |

`remoteworld.Serve(world)`, in [`worlds/remote`](worlds/remote), serves any
World to other processes, behind the token `WORKFLOW_REMOTE_TOKEN` holds. Every
World package also exports
`Webhook(world)`, which serves webhook requests; mount it at the Workflow
SDK's `/.well-known/workflow/v1/webhook/{token}`, `worldkit.WebhookPath+"{token}"`.
`Flow` executes the deliveries of a World that delivers over HTTP or a queue.
The local, Postgres and remote Worlds also export `Handler(world, executor)`,
which serves both routes; mount it at `worldkit.BasePath`.
`Config.PublicURL` is the app's public URL, such as `https://app.example.com`,
which webhook URLs are made under. The local and Postgres Worlds default it to
`https://$VERCEL_URL`, or `http://localhost:$PORT`, the Vercel World to
`https://$VERCEL_URL`, and the AWS and remote Worlds require it.

### Postgres

Any number of application and worker processes share one database. A World
with an `Executor` executes deliveries in the background until it closes, one with
a `BaseURL` posts them to the app's flow route, and one with neither leaves them
to other processes.

```go
world, err := postgresworld.Open(ctx, postgresworld.Config{
	Executor:         workflow.Registered(),
	PublicURL:        "https://app.example.com",
	ConnectionString: os.Getenv("DATABASE_URL"),
})
if err != nil {
	log.Fatal(err)
}
defer world.Close()

mux := http.NewServeMux()
mux.Handle("/v1/workflow/", remoteworld.Serve(world))
mux.Handle(worldkit.BasePath, postgresworld.Handler(world, workflow.Registered()))
log.Fatal(http.ListenAndServe(":8081", mux))
```

### Vercel

Runs are stored in Vercel's managed workflow storage and delivered through
Vercel Queues, to the Workflow SDK's topics. Code that starts workflows passes
the World to `workflow.NewContext` or `workflow.Middleware`:

```go
world, err := vercelworld.New(vercelworld.Config{})
if err != nil {
	log.Fatal(err)
}
```

The `workflow` command's `vercel` build, which `withWorkflow` from
`@eriicafes/workflow-native/vercel/go` adds to a `vercel.ts` build command, writes the
functions that execute the marked workflows and resume webhooks into the
deployment's Build Output API directory:

```ts
import { withWorkflow } from "@eriicafes/workflow-native/vercel/go";

export const config = withWorkflow({ buildCommand: "pnpm build" });
```

Vercel Queues delays deliveries by at most 23 hours here. The runtime reaches
timers due later in hops of up to 23 hours.


### AWS

Install `Flow` as the SQS handler of one Lambda function, and
`remoteworld.Serve` and `Webhook` behind a Function URL of another. The [Terraform module](worlds/aws/terraform) creates
the table, queues, scheduler group, and IAM policies, and
`awsworld.CreateTable` creates the table for tests and DynamoDB Local.

```go
world, err := awsworld.New(awsworld.Config{PublicURL: os.Getenv("WORKFLOW_PUBLIC_URL"), TableName: os.Getenv("WORKFLOW_TABLE"), QueueURL: os.Getenv("WORKFLOW_QUEUE_URL")}, dynamodb.NewFromConfig(cfg), sqs.NewFromConfig(cfg))
if err != nil {
	log.Fatal(err)
}

// The queue consumer function.
lambda.Start(awsworld.Flow(world, workflow.Registered()))

// The app-facing function.
mux := http.NewServeMux()
mux.Handle("/v1/workflow/", remoteworld.Serve(world))
mux.Handle(worldkit.WebhookPath+"{token}", awsworld.Webhook(world))
lambdaurl.Start(mux)
```

SQS delays deliveries by at most 15 minutes, and without `Config.Scheduler` the
World reaches an hour in 15-minute hops and refuses a delivery due later,
failing its run. Set `Config.Scheduler` to deliver work due later through
EventBridge Scheduler, where waits hop every 23 hours as the Workflow SDK's
do; retention needs it too.

### Retention

Runs are kept forever by default. The Postgres and AWS Worlds delete a
finished run's data, its inputs, outputs, errors, event payloads and stream
chunks, `Config.DataRetention` after it completes, fails, or is cancelled, and
the run itself `Config.MetadataRetention` after, so storage stays bounded:

```go
config.DataRetention = 24 * time.Hour
config.MetadataRetention = 30 * 24 * time.Hour
```

Runs still pending or running are never deleted, and a hook's token retention
keeps its run until it ends. A few minutes is the shortest practical
retention, since callers read a run's result and streams right after it
finishes. Each World's README describes how and when it deletes.

## Application and worker

An application that only starts and reads runs needs the workflow types and a
World, not the workflow functions. `remoteworld.Connect` returns the World that
`remoteworld.Serve` serves in the worker, at the URL it is mounted under without
`/rpc`, and `Middleware` puts it in every request context. Both read their token
from `WORKFLOW_REMOTE_TOKEN`; without one, a served World refuses every request.

```go
client := rpc.NewClient("http://workflow-worker:8081/v1/workflow")
world, err := remoteworld.Connect(ctx, client, remoteworld.Config{})
if err != nil {
	log.Fatal(err)
}

mux := http.NewServeMux()
mux.HandleFunc("POST /reports", func(w http.ResponseWriter, r *http.Request) {
	run, err := workflow.Start(r.Context(), workflows.GenerateReport{Topic: r.FormValue("topic")})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusAccepted)
	w.Write([]byte(run.ID()))
})
log.Fatal(http.ListenAndServe(":8080", workflow.Middleware(mux, world)))
```

[`examples/basic`](examples/basic) has the full application with a worker for
each World.

## Concurrency and time

`workflow.Background` starts a step without waiting and returns a `*Result[T]`.
`Map` starts one step per input. `All` collects outputs in input order and cancels the remaining steps if any fails. `Join`,
`JoinOk`, and the `Select` functions wait on several promises at once.

```go
results, err := workflow.All(ctx, findSources, []string{"go", "rust"})
```

`MapResults` converts a Map result slice for `Join`, `Select`, or group `Add`.
`WaitGroup` waits for every outcome; `ErrGroup` waits for every outcome and
returns the first failure. Use `workflow.Go(ctx, &group, step, input)` to start
and track steps. `workflow.ErrGroupWithContext(ctx)` returns an
ErrGroup and a durable context cancelled on failure or when its Wait returns.

`workflow.Sleep` suspends the run for a duration, `Timer` returns a promise that
settles after one, and `WithTimeout` and `WithDeadline` return a cancellation context and cancel function, using a timer to cancel work that uses that context. A sleeping run consumes no resources, so it can sleep for days or months.

## Locks and rate limits

`workflow.CreateLock` holds one of a key's slots, shared by every run. A call
that can't hold one at once waits its turn, first come first served, and the
run suspends like `Sleep`. `LockOptions.Concurrency` sets how many calls hold
the key at once, one by default, and `Lease` how long a slot is held at most,
an hour by default. Release the slot with `Release`, usually deferred; a run
that ends frees the slots it still holds. Pass `FencingToken` to steps whose
resource must never see two holders at once.

```go
slot, err := workflow.CreateLock(ctx, "account:"+input.AccountID).Value(ctx)
if err != nil {
	return Result{}, err
}
defer slot.Release(ctx)

_, err = workflow.Step(ctx, debit, Debit{AccountID: input.AccountID, FencingToken: slot.FencingToken})
```

`workflow.CreateRateLimit` waits for a slot under a rate shared by every run:
calls with the same key go ahead at most `Limit` per `Period`, and a run
whose slot is later sleeps until it. A call whose slot would come after
`MaxWait` fails with a `*workflow.RateLimitMaxWaitError` instead.

```go
limit := workflow.RateLimitOptions{Key: "email-api", Limit: 10, Period: time.Minute}
if _, err := workflow.CreateRateLimit(ctx, limit).Value(ctx); err != nil {
	return Result{}, err
}
```

A lock call fails with a `*LockWaitlistFullError`, a
`*LockConcurrencyTooHighError` or a `*LockFailedError` when it ends without a
slot, and once a held slot's lease runs out, the run's next durable call
returns a `*LockLostError`. Locks need a World that keeps them, and runs
created at spec version 11 or later; rate limits need spec version 10. Every
built-in World keeps both.

## Errors

A failed step's error is persisted with the step and comes back as a
`*workflow.Error`, and so does a failed run's error from `Run.Value`. It keeps
the message, type, and exported fields of every error in the original chain, so
`errors.Is` and `errors.As` work on it in the workflow and across child runs.

```go
var ErrCardDeclined = errors.New("card declined")

type LimitError struct{ Limit int }

func (e *LimitError) Error() string { return fmt.Sprintf("over limit %d", e.Limit) }
```

Inspect the recorded error in the workflow:

```go
_, err := workflow.Step(ctx, charge, order)
var limit *LimitError
switch {
case errors.Is(err, ErrCardDeclined):
	// ...
case errors.As(err, &limit):
	// limit.Limit is decoded from the recorded error.
}
```

## Compensations

A compensation is a step like any other, marked `//use:step`, that reverses
work a run did. Name the workflow's error result and defer a function that calls
the compensation when it is set, right after the work it reverses. If the run
later fails, the compensations run as durable steps in Go's defer order, with
the last defer first, and the run fails with its original error.

```go
func placeOrder(ctx context.Context, input Order) (_ Receipt, err error) {
	invoice, err := workflow.Step(ctx, createInvoice, input)
	if err != nil {
		return Receipt{}, err
	}
	defer func() {
		if err != nil {
			workflow.Step(ctx, voidInvoice, invoice.ID)
		}
	}()
	return workflow.Step(ctx, shipOrder, invoice.ID)
}
```

The defer runs when a delivery ends while the workflow waits on a step too,
since the runtime ends a waiting workflow by panicking through it, but `err`
is not set then, so the compensation does not run. Set `err` only by returning, so the check sees the
workflow's real result. The analyzer reports a compensation that checks any error
other than the named result. A cancelled run ends without returning to the workflow, so
its compensations do not run, and neither do they after a panic in workflow
code.

## Streams

Steps write run-owned streams that readers consume while the run is still
going. Writers and readers use the run's default stream unless their option
names another. Writers do not wait for each other so their can chunks interleave.

```go
func writeProgress(ctx context.Context, count int) (struct{}, error) {
	writer, err := workflow.Writer(ctx)
	if err != nil {
		return struct{}{}, err
	}
	defer writer.Close()
	_, err = fmt.Fprintf(writer, "found %d sources\n", count)
	return struct{}{}, err
}
```

Outside a run, such as in a route handler, `run.Reader` reads a stream. Each
write is one chunk, and `ReaderOptions.StartIndex` picks the first chunk, where a
negative index counts from the end. Reads wait for new data until the stream
closes.

```go
// The last three writes onward.
reader, err := run.Reader(ctx, workflow.ReaderOptions{StartIndex: -3})
```

Readers and writers are values too, encoded as the Workflow SDK's
`ReadableStream` and `WritableStream`, so they pass between workflow code,
steps, clients and runs. A step makes a new stream with `workflow.NewStream`
and returns its reader; workflow code passes it to other steps, which decode
its values with `workflow.Values`, and a client reads it from the run's
result. Workflow code gets its run's writer with `workflow.Writer` and passes
it to a step, or to a child run, to write.

```go
func produce(ctx context.Context, count int) (workflow.StreamReader, error) {
	writer, numbers, err := workflow.NewStream(ctx)
	if err != nil {
		return nil, err
	}
	for n := range count {
		if err := writer.WriteValue(n); err != nil {
			return nil, err
		}
	}
	return numbers, nil // the stream closes when the step returns
}
```

A stream can be a `Start` argument: `workflow.ReaderFrom` makes a reader of an
`iter.Seq2[T, error]` and `workflow.ReaderFromBytes` of an `io.Reader`. Once
the run is created the source is piped into a stream of the run in the
background, and `workflow.Piped` waits for it. A start that fails, or a hooked
start that is refused, leaves the source unread. A reader of another run's
stream, from a client, a step or workflow code, is copied into the new run the
same way, and so is one a step returns, into the step's run, or one sent to a
hook, into the hook's run.

```go
run, err := workflow.Start(ctx, Summarize{Body: workflow.ReaderFromBytes(request.Body)})
```

## Hooks and webhooks

A hook receives repeated typed payloads. Declare reusable hook definitions beside workflow structs in a shared package.
Pass a token when the caller must know it in advance.

```go
hook := workflow.CreateHook[Approval](ctx, workflow.HookOptions{Token: "approve:" + input.OrderID})
defer hook.Dispose(ctx)

approval, err := hook.Next(ctx) // registers the hook and waits for a payload
```

Creation is local and returns only a handle. Receiving from or selecting that hook registers it; unrelated waits do not. Use `GetConflict(ctx)` before starting work that requires ownership or exposes the token; it registers without waiting for a payload and returns the conflicting run, or nil. `Dispose` propagates failures by panicking, including when deferred.

```go
err := workflow.ResumeHook(ctx, "approve:"+orderID, Approval{Approved: true})
```

A webhook is a hook resumed by each HTTP request to its URL. Each request's body is a stream of the run, so a step reads it with `JSON` or `Body`. `WebhookOptions` can set a static response, or hold each request until a step calls `WebhookRequest.RespondWith`. The token in the URL is its only authorization, so verify provider signatures before trusting the payload.

```go
webhook, err := workflow.CreateWebhook[Payment](ctx)
if err != nil {
	return Result{}, err
}
defer webhook.Dispose(ctx)

if _, err := workflow.Step(ctx, registerCallback, webhook.URL()); err != nil {
	return Result{}, err
}
request, err := webhook.Request(ctx)
if err != nil {
	return Result{}, err
}
payment, err := workflow.Step(ctx, func(ctx context.Context, request *workflow.WebhookRequest[Payment]) (Payment, error) {
	return request.JSON(ctx)
}, request)
```

`WithCancel` and `WithCancelCause` return a durable cancellation context, a cancel function, and a creation error. Their cancel functions also return errors. Pass cancellation contexts to steps; cancel runs explicitly with `Run.Cancel`; use `CancelAny(ctx, sources...)` to combine cancellation while preserving base values. Cancelled steps fail without retrying; cancelled runs let running steps finish naturally. `Then` follows the result returned by `func(T, error) *Result[U]`; use `NewResult(value, err)` for immediate values and failures.

## Composing workflows

A workflow can compose another workflow in two ways: by calling its workflow
function directly, or by starting it as a child run.

Calling the other workflow's function directly runs its steps in the current run.

```go
report, err := generateReport(ctx, GenerateReport{Topic: input.Topic})
```

`workflow.Start` in workflow context starts a child run, which carries the
`$parentRunId` and `$rootRunId` attributes. `Run.Value` waits for the child:
the parent suspends on a system hook that the child resumes when it finishes,
so a waiting parent holds no worker.

```go
//use:workflow
func parent(ctx context.Context, input Parent) (ParentResult, error) {
	child, err := workflow.Start(ctx, Child{Item: input.Item})
	if err != nil {
		return ParentResult{}, err
	}
	result, err := child.Value(ctx)
	return ParentResult{Value: result.Value}, err
}
```

`Run.ReturnValue` returns the wait as a promise, to wait for several children
together with `workflow.JoinOk`.

## AI agents

The [`workflowai`](workflowai) package runs AI SDK style agents as
durable runs: every model call and tool step is recorded, the response streams
through the run's stream, and tool approvals wait for the user across turns. It matches `@ai-sdk/workflow`'s `WorkflowAgent` and is
built on the [Go AI SDK](https://goaisdk.com).
[`examples/durable-agent`](examples/durable-agent) serves it to a React
`useChat` client, and the
[AI Agents guide](https://go-workflow.vercel.app/docs/ai-agents) covers it in
depth.

## Testing

[`workflowtest`](workflowtest) tests workflows end to end, as the Workflow
SDK's `@workflow/vitest` does. `workflowtest.New(t)` opens a Local World in the test's temporary directory that runs every delivery
in-process with `workflow.Registered()`, and closes it when the test ends.
Inside a `testing/synctest` bubble, sleeps and retry delays of any length pass
on the fake clock.

```go
synctest.Test(t, func(t *testing.T) {
	w := workflowtest.New(t)
	ctx := w.Context(t.Context())
	run, err := workflow.Start(ctx, ReviewOrder{OrderID: "42"})
	if err != nil {
		t.Fatal(err)
	}
	hook, err := w.WaitForHook(ctx, run)
	if err != nil {
		t.Fatal(err)
	}
	if err := workflow.ResumeHook(ctx, hook.Token, Approval{Approved: true}); err != nil {
		t.Fatal(err)
	}
	result, err := run.Value(ctx)
	// ...
})
```

`WaitForSleep` returns a pending sleep's ID for `run.WakeUp`, `ResumeWebhook`
sends a webhook a request in process, and `Events` reads a run's log. The
conformance suites a World implementation runs are in
[`testingworld`](worlds/testing) (`worlds/testing`). The
[Testing guide](https://go-workflow.vercel.app/docs/testing) covers it.

## Development

The analyzer checks that every workflow passed to `workflow.Register` is a named
function whose input is a workflow, and reports goroutines, `select`, map
iteration, `time.Now`, I/O outside steps, and steps that capture variables
instead of taking them as input. Run it as a vet tool.

```sh
go install github.com/eriicafes/go-workflow/cmd/workflowcheck@latest
go vet -vettool=$(which workflowcheck) ./...
```

The `workflow` command (`build`, `install`, `run`, `test`, `vet`, `list`)
generates the registration of the functions marked `//use:workflow` or
`//use:step [maxRetries=N]` in every package of the build, and passes it to
`go` with `-overlay`, so it is never written to your packages. A binary built with plain `go build` registers nothing, and the
Worlds refuse to execute deliveries with an empty `workflow.Registered()`.
`workflow overlay` writes the overlay and prints its path, for tools that run
`go` themselves.

The [`workflowdev`](workflowdev) package integrates with
[go-dev](https://github.com/eriicafes/go-dev). `workflowdev.Package` builds a
process with the registration, `workflowdev.Check` runs the analyzer before
every start or reload, `workflowdev.Local` executes the workflows of an app that
does not open a World itself, such as one of API functions, on a Local World in
a process of its own, and `workflowdev.Web` runs the Workflow
SDK web UI against a World served by `remoteworld.Serve`, sending the
`WORKFLOW_REMOTE_TOKEN` of its environment. The web UI needs the Workflow SDK
CLI and `@eriicafes/workflow-world-remote`, installed in the directory go-dev runs from.

```sh
npm install --save-dev workflow @eriicafes/workflow-world-remote
```

```go
session := dev.New()
task := session.NewTask(dev.Cmd{
	Run:        dev.Package("./cmd/app"),
	Watch:      dev.Values("cmd", "workflows"),
	ServerAddr: ":8080",
	Commands: dev.Commands(
		dev.Cmd{
			Run:     workflowdev.Package("./cmd/worker/pg"),
			Prepare: dev.Hooks(workflowdev.Check()),
			Watch:   dev.Values("cmd", "workflows"),
			Phase:   dev.Before,
		},
		workflowdev.Web("http://localhost:8081/v1/workflow"),
	),
})
session.Catch(task.Run())
session.Catch(session.Wait())
```
