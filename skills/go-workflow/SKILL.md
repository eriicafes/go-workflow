---
name: go-workflow
description: Build, review, and test durable Go workflows using github.com/eriicafes/go-workflow. Use for workflow functions, steps, concurrency, locks, rate limits, hooks, webhooks, cancellation, compensation, and application or worker integration with this SDK.
---

# go-workflow

Use the application's installed SDK version as the API authority. Inspect its
`go.mod`, existing workflow definitions, workflow functions, and World setup before making
changes. Use `go doc github.com/eriicafes/go-workflow.Step` or the relevant
package symbol to confirm signatures against that version.

## Structure the workflow

- Define workflow input structs in a `workflows` package, embedding
  `workflow.Struct[Out]` to declare the output:
  `type GenerateReport struct { workflow.Struct[GenerateReportResult]; Topic string }`.
  Put shared `workflow.DefineHook[T]` definitions there too.
- Implement a workflow in the same package as a named
  `func(context.Context, Input) (Output, error)`, usually the input type's
  name unexported (`generateReport`), and mark it `//use:workflow` in its
  doc comment. Mark every step it calls `//use:step` (with
  `maxRetries=N` to change its retries), compensations included. A
  directive has no space after `//`: `// use:step` is a plain comment that
  marks nothing.
  Build, run and test the binaries that execute them with the `workflow`
  command (`go get -tool github.com/eriicafes/go-workflow/cmd/workflow`, then
  `go tool workflow build|run|test ...`), or `workflowdev.Package` under
  go-dev, which add their registration in the default registry to the build
  with `-overlay`. Nothing is generated into the package. A binary built with
  plain `go build` registers nothing, and the Worlds refuse to start with an
  empty `workflow.Registered()`.
- Executing processes pass `workflow.Registered()`, the default registry
  holding every workflow registered in the binary, to their World, and import
  the workflows package. Register workflow functions directives cannot mark, such as
  methods whose receiver holds dependencies, by hand with
  `workflow.Register(nil, fn)` or `workflow.RegisterStep(nil, fn, options...)`;
  a nil `*workflow.Registry` means the default one. A step the registry
  doesn't hold fails as fatal. Binaries that only start and read runs import
  the same package; as they never read `workflow.Registered()`, the linker
  leaves the workflow functions out.
- Keep step inputs and outputs serializable. Pass business data explicitly
  instead of capturing it in closures. Prefer named step functions beside the
  workflow that uses them.
- Wrap a state object that steps pass on, each changing it a little, in
  `workflow.Frozen[T]` (`workflow.Freeze(v)`, read with `.Value()`, change a
  copy): it is stored as each step's change, not whole. Pass on the value a
  step returned rather than freezing a copy, which is a new value, and keep
  parts carried from version to version as pointers, maps or slices, which
  keep their identity. Leave small or one-off values unfrozen.

## Respect replay boundaries

Workflow bodies execute again from the beginning on replay. Put network,
database, filesystem, random, and other external operations in steps. Use
`workflow.Now`, `Sleep`, `Timer`, and the workflow concurrency and cancellation
APIs in the workflow body. Keep native goroutines, channel coordination,
`time.Sleep`, `time.Now`, and standard context cancellation constructors in
step or external application code. Sort map keys before using their order to
schedule durable operations.

`Step` waits for its result. `Background` returns `*workflow.Result[T]` without
waiting; read it with `Value(ctx)` or `Unwrap(ctx)`. A flow delivery runs up
to three new steps inline at once when the workflow waits and queues the rest;
the `WORKFLOW_MAX_INLINE_STEPS` environment variable changes the limit and 0
turns it off. A step's mode is fixed when it is recorded, and a failed inline attempt that may
retry runs its retry as a step delivery.

Step attempts are delivered at least once. Use `workflow.StepID(ctx)` as a
stable external idempotency key where supported. Omitted `StepOptions` allows
three retries; an explicit zero-valued option disables retries. In step
functions, compensations included, return
`FatalError(err)` to stop retries and `RetryableError(err, delay)` to choose a
retry delay. They have no effect on a workflow's error: runs are never retried,
and a workflow that returns an error fails its run, so return it unwrapped. Step
panics follow the step failure and retry path.

Do not swallow SDK suspension panics with a blanket `recover`. Plain deferred
side effects can repeat on replay; durable cleanup belongs in SDK operations.
If changing an existing deployed workflow, consider its in-flight event logs:
reordering durable operations can break replay. Use a separate workflow type
for incompatible changes when old runs still need to execute. On a World with
deployment affinity, a workflow that starts its own next run, such as a daily
chain, stays on its first deployment unless it starts its next run with
`workflow.StartOptions{Deployment: workflow.LatestDeployment}`, which starts it
on the latest deployment. Use it only for runs nothing waits on the output of.

## Deferred cleanup

- In the workflow function, put `defer hook.Dispose(ctx)` immediately after hook
  creation. For a webhook, check the creation error first, then put
  `defer webhook.Dispose(ctx)` directly after the error check.
- For a compensation, name the workflow's error result and put
  `defer func() { if err != nil { workflow.Step(ctx, undo, input) } }()`
  immediately after the successful step it compensates and its error check.
  Compensations execute when the workflow returns an error, in reverse
  acquisition order. Set `err` only by returning it. The analyzer reports a
  compensation that checks any error other than the named result.
- Put `defer slot.Release(ctx)` immediately after a lock's error check.
- Keep these defers in the workflow so cleanup follows the workflow's lifetime.
  SDK cleanup handles replay suspension. A defer in a helper runs when that
  helper exits instead.

Dispose releases the token when the workflow exits successfully or fails. Omit
it when deliberately retaining the token with `MinRetention`. Calling Dispose
directly releases the hook immediately. See the bundled hooks reference for examples and exit
behavior.

## Locks and rate limits

`workflow.CreateLock(ctx, key, workflow.LockOptions{...})` returns a
`*Result[*LockSlot]` that settles once the call holds one of the key's slots.
The key is shared by every run; a call that can't hold a slot waits its turn,
first come first served, suspended like `Sleep`. `Concurrency` defaults to one
holder and `Lease` to an hour, from a minute to a day. Pass
`slot.FencingToken` to steps that need to refuse a stale holder. A run that
ends frees its slots, and once a held slot's lease runs out, the run's next
step, sleep, hook, lock or rate limit call returns a `*LockLostError`.

```go
slot, err := workflow.CreateLock(ctx, "account:"+input.AccountID).Value(ctx)
if err != nil {
	return Output{}, err
}
defer slot.Release(ctx)
```

`workflow.CreateRateLimit(ctx, workflow.RateLimitOptions{...})` returns a
`*Result[struct{}]` that settles at the call's slot: at most `Limit` calls per
`Period` per key, with an optional `Burst`. A slot later than `MaxWait`
(30 days at most) fails at once with a `*RateLimitMaxWaitError`.

```go
limit := workflow.RateLimitOptions{Key: "email-api", Limit: 10, Period: time.Minute}
if _, err := workflow.CreateRateLimit(ctx, limit).Value(ctx); err != nil {
	return Output{}, err
}
```

Use one setting per key everywhere it is used, and keep personal data out of
keys, since they are stored in events. Keys starting with `$` are reserved.
Lock calls also fail with `*LockWaitlistFullError`,
`*LockConcurrencyTooHighError` or `*LockFailedError`. Locks need a World whose
Capabilities report `Locks` and runs at spec version 11; rate limits need
`RateLimits` and spec version 10. Every World in this module has both, and
the remote World has those of the World it calls.

## Choose the relevant pattern

- For waiting, racing, chaining, deadlines, or child runs, read
  [concurrency and cancellation](references/concurrency.md).
- For token ownership, repeated signals, webhook responses, or cleanup, read
  [hooks and compensation](references/hooks.md).
- For application/worker setup, streams, deterministic tests, or analyzer checks,
  read [integration and testing](references/testing.md).
