# Hooks and compensation

## Claim before exposing a token

`CreateHook[T](ctx, options...)` and `HookDefinition.Create(ctx)` return a local
hook without an error return. Its token is available immediately, but it is
not yet registered. First use through `Next`, `Values`, a combinator, or
`GetConflict` attempts registration. An unrelated durable operation does not
register the hook.

Use `GetConflict` before a step exposes the token to another system or performs
work that requires exclusive ownership:

```go
hook := workflow.CreateHook[Approval](ctx, workflow.HookOptions{
	Token: "approval:" + orderID,
})
defer hook.Dispose(ctx)
owner, err := hook.GetConflict(ctx)
if err != nil {
	return Approval{}, err
}
if owner != nil {
	return Approval{}, &workflow.HookConflictError{}
}
if _, err := workflow.Step(ctx, requestApproval, hook.Token()); err != nil {
	return Approval{}, err
}
return hook.Next(ctx)
```

`Approval` is the application's shared payload type; `requestApproval` is a
named step that sends the token. A conflicting owner is a `*Run[any]`, with nil
error from `GetConflict`; the workflow chooses whether to reject or inspect it.
Waiting directly on a conflicting hook instead returns a `*HookConflictError`.

`Next(ctx) (T, error)` consumes one payload. Call it again for the next payload,
or range over `Values(ctx)` and handle its error. Selecting or joining a hook
checks readiness without consuming the payload; follow with Next. Payloads
received before a forced takeover are delivered before a `*HookForceClaimedError`.

`HookOptions{Force: true}` displaces the existing token owner atomically.
`ClaimedFrom` records the previous run and hook IDs. Prefer that metadata over
extra lookups. `GetHook`, `ResumeHook`, and `ResumeHookWithRetries` are for
steps or external callers, not the workflow body. The retry helper takes
`attempts` and a fixed `interval`; only hook-not-found errors are retried.

## Disposal and retention

Place `defer hook.Dispose(ctx)` in the workflow runner directly after creation.
This releases the token on successful return
or failure while preserving the hook across replay suspensions. Dispose is a
workflow-only durable operation the flow records; it returns nothing and
panics on failure. Call it directly to release the hook before the runner exits.
Disposal stops further delivery and makes a generated webhook endpoint
inactive. Disposing a local, unregistered hook needs no durable registration.

Do not defer Dispose when relying on `MinRetention` after the workflow exits:
disposal releases the token immediately. Use an intentional lifecycle instead.

## Webhooks

`CreateWebhook[T](ctx, options...)` returns `(*Webhook[T], error)` and eagerly
registers a random public token. Webhooks expose `Request(ctx)`, not `Next` or
`GetConflict`. Their absolute URL is
`<BaseURL>/.well-known/workflow/v1/webhook/<token>`, under the World's BaseURL,
the app's public URL.

A webhook takes any number of requests; call `Request(ctx)` again for the
next. It returns a `*WebhookRequest[T]` with `Method`, `URL`, and `Header`. Its body is a stream of the run,
so `Body(ctx)` and `JSON(ctx)` are step-only: pass the request into a step,
which is also where signature verification belongs. It is serializable as a
step input, including as a struct field.

For `WebhookOptions{Manual: true}`, call `request.RespondWith(ctx, response)`
inside a step and return its error. The request answers with the first
response written, so a retried attempt's response is ignored. A static
`Response` answers every request; the default is 202.

Defer disposal after checking the creation error so an abandoned webhook is
also cleaned up when the runner exits:

```go
webhook, err := workflow.CreateWebhook[Approval](ctx)
if err != nil {
	return Approval{}, err
}
defer webhook.Dispose(ctx)
request, err := webhook.Request(ctx)
if err != nil {
	return Approval{}, err
}
// The request body is a stream of the run, read in a step.
return workflow.Step(ctx, func(ctx context.Context, request *workflow.WebhookRequest[Approval]) (Approval, error) {
	return request.JSON(ctx)
}, request)
```

Keep this defer in the workflow runner, not in a helper that returns the
webhook. Call Dispose directly if the endpoint should become inactive earlier.

## Compensation and deferred cleanup

Defer compensation in the workflow runner immediately after successful
reversible work and its error check:

```go
invoice, err := workflow.Step(ctx, createInvoice, orderID)
if err != nil {
	return "", err
}
defer workflow.Rollback(ctx, voidInvoice, invoice.ID)
return workflow.Step(ctx, shipOrder, invoice.ID)
```

The rollback function has signature `func(context.Context, In) error`, and is
marked `//workflow:rollback` or registered with `workflow.RegisterRollback`.
`Rollback` registers work and returns nothing; it does not execute the callback
at the call site. Use `defer workflow.Rollback(...)` directly, so registrations
yield reverse acquisition order. A direct call registers immediately and
changes that order.
Compensations run as durable, retrying steps when the workflow returns an
error or has an application panic. They do not run after success or run
cancellation. Exhausted compensation failures are recorded while remaining
compensations continue, preserving the original workflow failure.

| Runner exit | Deferred Dispose | Deferred Rollback |
| --- | --- | --- |
| Success | Releases the hook. | Registers compensation; callbacks do not run. |
| Error or application panic | Releases the hook. | Registers compensation; callbacks run as durable steps. |
| Replay suspension | Skips disposal. | Registers compensation for replay; callbacks do not run during suspension. |

Arbitrary Go defers also run during replay suspension. Keep external side
effects in durable steps rather than plain deferred callbacks.
