---
"go-workflow": minor
---

Register every step a workflow calls with `workflow.UseStep`, and every compensation with `workflow.UseRollback`, which take the `StepOptions` that `Step`, `Background`, `Go` and `Rollback` no longer accept; a step the runners do not register fails as fatal.
