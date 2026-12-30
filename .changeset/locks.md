---
"go-workflow": minor
---

Add `workflow.CreateLock` and `workflow.CreateRateLimit`, which the Postgres and AWS Worlds bound with `Config.MaxLockWaiters` and `MaxLockConcurrency`, and the AWS World with `MaxRunEndRecords`.
