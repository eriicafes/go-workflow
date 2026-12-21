---
"go-workflow": minor
---

Rename `Get` to `GetRun`, `WakeOptions` to `StopSleepOptions`, `CancelOptions.Reason` to `CancelRunOptions.CancelReason` and the option types to `HookOptions`, `WebhookOptions`, `WriterOptions` and `ReaderOptions`, and return `StopSleepResult` from `WakeUp`, as the SDK names them.
