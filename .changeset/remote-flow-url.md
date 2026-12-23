---
"go-workflow": minor
---

Move `worlds.RemoteExecutor` to `remoteworld.Executor`, which takes a `FlowURL`, `FlowURLString` or `FlowURLFunc` of the delivery's deployment in place of `URL`.
