---
"go-workflow": patch
---

A step's abort, recorded as the Workflow SDK's FatalError "Aborted: " and the abort's message, matches `context.Canceled` or `context.DeadlineExceeded` again with `errors.Is`.
