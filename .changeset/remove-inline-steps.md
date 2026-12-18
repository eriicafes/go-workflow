---
"go-workflow": minor
---

Remove `workflow.InlineStep`, `workflow.InlineBackground` and `workflowai.ExecuteInlineStep`: a flow delivery runs the first steps it declares inline, and `SetMaxInlineSteps` and `SetMaxInlineStepsDuration` now apply only on the ctx a World's handler executes deliveries with.
