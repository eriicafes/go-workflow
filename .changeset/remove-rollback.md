---
"go-workflow": minor
---

Remove `workflow.Rollback` and `RegisterRollback`; defer a compensation step that runs when the runner returns an error.
