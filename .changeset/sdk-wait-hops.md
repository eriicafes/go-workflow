---
"go-workflow": patch
---

Long waits are reached in 23-hour hops on every World, as the Workflow SDK does, and `WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS` sets the hop, higher or lower, as it does in the SDK. Only a World whose queue reaches less far declares `Features.MaxQueueDelay`, which caps the hop: the Local, Postgres and AWS (with `Config.Scheduler`) Worlds declare none, and `WORKFLOW_NEAR_ELAPSED_WAIT_THRESHOLD_SECONDS` tunes waits as it does in the SDK. The AWS World without `Scheduler` hops every 15 minutes and refuses a delivery due more than an hour ahead, which fails its run; `New` refuses `DataRetention` and `MetadataRetention` without `Scheduler`, and the World a hook whose token is retained more than an hour.
