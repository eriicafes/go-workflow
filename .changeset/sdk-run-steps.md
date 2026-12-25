---
"go-workflow": patch
---

Awaited runs are read with the Workflow SDK's `Run.readFinishedRunIds` and `Run#readReturnValue` steps and inputs, and `Run.Value` in workflow code returns the run's `*RunFailedError`, `*RunCancelledError` or `*RunExpiredError` from the recorded error.
