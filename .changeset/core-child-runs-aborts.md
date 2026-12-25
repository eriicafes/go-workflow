---
"go-workflow": patch
---

The native core awaits runs and records aborts: `Run.Value` in workflow code and the durable cancellation contexts send it one command each, and the abort's payload is the Workflow SDK's `{ aborted, reason }`.
