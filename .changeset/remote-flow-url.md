---
"go-workflow": minor
---

`worlds.RemoteExecutor` takes a `FlowURL`, either `worlds.FlowURLString` or a `worlds.FlowURLFunc` of the delivery's deployment, in place of `URL`, and the local, Postgres and AWS Worlds take `Config.DeploymentAffinity`.
