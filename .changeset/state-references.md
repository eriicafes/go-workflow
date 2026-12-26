---
"go-workflow": patch
---

Add `workflow.Frozen[T]` and `workflow.Freeze`, which mark a value frozen, as a JavaScript workflow freezes one: a frozen step argument or step result is stored as a state reference, as the Workflow SDK stores frozen values, so a state object passed from step to step is stored as each step's change.
