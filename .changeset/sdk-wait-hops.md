---
"go-workflow": minor
---

Read `WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS` and `WORKFLOW_NEAR_ELAPSED_WAIT_THRESHOLD_SECONDS`, add `Features.MaxQueueDelay`, and refuse deliveries due more than an hour ahead on an AWS World without `Scheduler`.
