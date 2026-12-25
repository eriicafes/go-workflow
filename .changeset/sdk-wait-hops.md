---
"go-workflow": patch
---

The Local, Postgres and AWS (with `Config.Scheduler`) Worlds reach long waits in 23-hour hops, as the Workflow SDK does on every World, and `WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS` and `WORKFLOW_NEAR_ELAPSED_WAIT_THRESHOLD_SECONDS` tune the hops as they do in the SDK. The AWS World without `Scheduler` hops every 15 minutes and refuses a delivery due more than an hour ahead, which fails its run; `New` refuses `DataRetention` and `MetadataRetention` without `Scheduler`, and the World a hook whose token is retained more than an hour.
