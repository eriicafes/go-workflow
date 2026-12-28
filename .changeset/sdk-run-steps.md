---
"go-workflow": patch
---

`Run.Value` in workflow code returns the run's `*RunFailedError`, `*RunCancelledError` or `*RunExpiredError`.
