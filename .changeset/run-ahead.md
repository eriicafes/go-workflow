---
"go-workflow": minor
---

On the Local, Postgres and AWS Worlds a run starts its next steps while earlier results are still being written, so a crash may repeat up to 10 finished steps.
