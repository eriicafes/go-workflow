---
"go-workflow": minor
---

Add `workflow.CreateLock` and `workflow.CreateRateLimit`, which the local, Postgres and AWS Worlds bound with `Config.MaxLockWaiters`, `MaxLockConcurrency` and `MaxRunEndRecords`.
