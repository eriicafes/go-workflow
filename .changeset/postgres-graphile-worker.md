---
"go-workflow": minor
---

The Postgres World queues deliveries as Graphile Worker jobs, with `Config.JobPrefix`, `Config.GraphileSchema` and `Config.JobLockStale` in place of `Config.LeaseDuration`.
