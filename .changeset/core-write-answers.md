---
"go-workflow": patch
---

The Local, Postgres, and AWS Worlds no longer read back the payloads of the run, step, or hook a delivery's write answers with, which the core doesn't read (`EventsCreateParams.OmitEntityPayloads`).
