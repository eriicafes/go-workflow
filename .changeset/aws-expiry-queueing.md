---
"go-workflow": patch
---

The AWS World queues a run's expiry whenever its end leaves something due, including a hook retained with no retention configured, and publishes expiry and reclaim delays from `Config.Now`.
